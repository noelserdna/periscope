//! Continuous cross-check against the public Gateway, and latency probe.
//!
//! - Every `check_interval_secs`: for each ready component, the public Gateway's stream (same filter, events) between
//!   the last checked state version and our indexed tip, compared item by item with ours. The same with
//!   `affected_global_entities_filter` and `raw_hex` (what a watcher reads), which also compares the notarized
//!   payload. Items are rebuilt from their serialized bytes one range at a time (no copy of the index).
//! - Every `deep_check_interval_secs`: a sample of recently indexed transactions through our own
//!   `committed-details` (output, fee summary, events, new global entities, error) and `transaction/status`, and the
//!   `entity/details` of every component, compared with the public Gateway's answers to the same requests.
//! - Differences go to `check.jsonl` (rotated), to the counters of `/lite/health` and `/lite/metrics`, and the last
//!   round's count turns `/lite/health` to `degraded`.
//! - Every second: transactions indexed in the last minutes that the public Gateway has not shown yet are looked up
//!   there, to compare when each source first had them (`latency.jsonl`: confirmed, indexed here, seen there).
use crate::api::Api;
use crate::core::post;
use crate::index::{now_ms, CompState, Store};
use crate::logf::Logs;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Checker {
    pub public: String,
    pub store: Arc<Store>,
    pub api: Arc<Api>,
    pub logs: Arc<Logs>,
    pub interval: Duration,
    pub deep_interval: Duration,
    pub deep_sample: usize,
    pub stats: Arc<Mutex<Value>>,
}

/// Fields compared (the rest, like manifest_classes, are not produced by periscope).
const FIELDS: &[&str] = &["state_version", "epoch", "round", "round_timestamp", "transaction_status", "fee_paid", "confirmed_at",
    "payload_hash", "intent_hash"];

#[derive(Default)]
struct Totals {
    lite: u64,
    public: u64,
    diffs: u64,
    deep_compared: u64,
    deep_diffs: u64,
}

impl Checker {
    fn append(&self, file: &str, v: Value) {
        self.logs.append(file, &v);
    }

    fn public_stream(&self, comp: &str, from: u64, at: u64, affected: bool) -> Result<Vec<Value>, String> {
        let mut out = vec![];
        let mut body = json!({"from_ledger_state": {"state_version": from}, "at_ledger_state": {"state_version": at}, "order": "Asc",
            "limit_per_page": 100, "opt_ins": {"receipt_events": true}});
        if affected {
            body["affected_global_entities_filter"] = json!([comp]);
            body["opt_ins"]["raw_hex"] = json!(true);
        } else {
            body["event_global_emitters_filter"] = json!([comp]);
        }
        loop {
            let (c, r) = post(&format!("{}/stream/transactions", self.public), &body, Duration::from_secs(30))?;
            if c != 200 {
                return Err(format!("public gateway {c}: {}", crate::core::short(&r)));
            }
            out.extend(r["items"].as_array().cloned().unwrap_or_default());
            match r["next_cursor"].as_str() {
                Some(cur) => body["cursor"] = json!(cur),
                None => return Ok(out),
            }
        }
    }

    fn public_tip(&self) -> Result<u64, String> {
        let (_, r) = post(&format!("{}/status/gateway-status", self.public), &json!({}), Duration::from_secs(20))?;
        r["ledger_state"]["state_version"].as_u64().ok_or_else(|| "no public tip".into())
    }

    pub fn compare(comp: &str, ours: &[Value], theirs: &[Value]) -> Vec<Value> {
        let mut diffs = vec![];
        let by = |v: &[Value]| -> BTreeMap<u64, Value> { v.iter().map(|i| (i["state_version"].as_u64().unwrap_or(0), i.clone())).collect() };
        let (a, b) = (by(ours), by(theirs));
        for (sv, x) in &a {
            let Some(y) = b.get(sv) else {
                diffs.push(json!({"component": comp, "state_version": sv, "diff": "only in periscope"}));
                continue;
            };
            for f in FIELDS {
                if x[f] != y[f] {
                    diffs.push(json!({"component": comp, "state_version": sv, "field": f, "lite": x[f], "public": y[f]}));
                }
            }
            if x.get("raw_hex").is_some() && y.get("raw_hex").is_some() && x["raw_hex"] != y["raw_hex"] {
                diffs.push(json!({"component": comp, "state_version": sv, "field": "raw_hex"}));
            }
            if x["receipt"]["status"] != y["receipt"]["status"] {
                diffs.push(json!({"component": comp, "state_version": sv, "field": "receipt.status", "lite": x["receipt"]["status"], "public": y["receipt"]["status"]}));
            }
            let (ex, ey) = (&x["receipt"]["events"], &y["receipt"]["events"]);
            if ex != ey {
                let n = ex.as_array().map(|v| v.len()).unwrap_or(0).max(ey.as_array().map(|v| v.len()).unwrap_or(0));
                let k = (0..n).find(|&k| ex[k] != ey[k]).unwrap_or(0);
                diffs.push(json!({"component": comp, "state_version": sv, "field": "receipt.events", "first_differing_event": k,
                    "lite": ex[k], "public": ey[k]}));
            }
        }
        for sv in b.keys().filter(|s| !a.contains_key(s)) {
            diffs.push(json!({"component": comp, "state_version": sv, "diff": "only in public gateway"}));
        }
        diffs
    }

    fn check_once(&self, last: &mut BTreeMap<String, u64>, t: &mut Totals) -> u64 {
        let (tip, started) = {
            let ix = self.store.index.read().unwrap();
            (ix.ledger.state_version, ix.started)
        };
        if !started {
            return 0;
        }
        let at = match self.public_tip() {
            Ok(p) => p.min(tip),
            Err(e) => {
                self.append("check.jsonl", json!({"t": now_ms(), "error": e}));
                return 0;
            }
        };
        let comps: Vec<(String, u64)> = self.store.comps.read().unwrap().iter().filter(|(_, c)| c.state == CompState::Ready)
            .map(|(a, c)| (a.clone(), c.since)).collect();
        let mut round = 0;
        for ((comp, since), aff) in comps.iter().flat_map(|c| [(c, false), (c, true)]) {
            let key = if aff { format!("affected:{comp}") } else { comp.clone() };
            let from = (last.get(&key).copied().unwrap_or(0) + 1).max(*since);
            if from > at {
                continue;
            }
            let theirs = match self.public_stream(comp, from, at, aff) {
                Ok(v) => v,
                Err(e) => {
                    self.append("check.jsonl", json!({"t": now_ms(), "component": comp, "affected": aff, "error": e}));
                    continue;
                }
            };
            let sel: Vec<_> = {
                let ix = self.store.index.read().unwrap();
                let k = ix.lower_bound(from);
                ix.items[k..].iter().take_while(|i| i.state_version <= at)
                    .filter(|i| if aff { i.affected.contains(comp) } else { i.emitters.contains(comp) }).cloned().collect()
            };
            let ours: Vec<Value> = sel.iter().map(|i| {
                let raw = if aff { self.store.raw_hex(i) } else { None };
                i.value(raw.as_deref())
            }).collect();
            let diffs = Self::compare(comp, &ours, &theirs);
            t.lite += ours.len() as u64;
            t.public += theirs.len() as u64;
            t.diffs += diffs.len() as u64;
            round += diffs.len() as u64;
            self.append("check.jsonl", json!({"t": now_ms(), "component": comp, "affected": aff, "from": from, "at": at, "lite": ours.len(),
                "public": theirs.len(), "diffs": diffs.len()}));
            for d in diffs {
                eprintln!("CHECK DIFF {d}");
                self.append("check.jsonl", json!({"t": now_ms(), "diff": d}));
            }
            last.insert(key, at);
        }
        round
    }

    /// The same request to us (in-process) and to the public Gateway; differences in the listed JSON pointers.
    fn deep_one(&self, path: &str, body: Value, pointers: &[&str]) -> Result<Vec<Value>, String> {
        let ours = self.api.handle(path, &body);
        let ours: Value = serde_json::from_slice(&ours.body).map_err(|e| e.to_string())?;
        let (c, theirs) = post(&format!("{}{path}", self.public), &body, Duration::from_secs(30))?;
        if c != 200 {
            return Err(format!("public {path} {c}"));
        }
        let mut d = vec![];
        // `…/output#hex`: only the hex of each output. The node's Core API also decodes each output
        // (`programmatic_json`), which periscope forwards, while the public Gateway gives `null` there (found by
        // this check); clients read the hex.
        let hexes = |v: &Value| -> Value { Value::Array(v.as_array().into_iter().flatten().map(|o| o["hex"].clone()).collect()) };
        for p in pointers {
            let (a, b) = match p.strip_suffix("#hex") {
                Some(q) => (hexes(ours.pointer(q).unwrap_or(&Value::Null)), hexes(theirs.pointer(q).unwrap_or(&Value::Null))),
                None => (ours.pointer(p).cloned().unwrap_or(Value::Null), theirs.pointer(p).cloned().unwrap_or(Value::Null)),
            };
            if a != b {
                d.push(json!({"path": path, "request": body, "field": p, "lite": a, "public": b}));
            }
        }
        Ok(d)
    }

    /// Committed-details, status and entity details of a sample, against the public Gateway.
    fn deep_check(&self, done: &mut BTreeSet<u64>, t: &mut Totals) -> u64 {
        let public_tip = match self.public_tip() {
            Ok(p) => p,
            Err(_) => return 0,
        };
        let sample: Vec<(u64, String)> = {
            let ix = self.store.index.read().unwrap();
            ix.items.iter().rev().filter(|i| i.state_version <= public_tip && !done.contains(&i.state_version))
                .filter_map(|i| i.intent_hash.as_ref().map(|h| (i.state_version, h.to_string()))).take(self.deep_sample).collect()
        };
        let mut diffs = vec![];
        let mut errors = 0;
        for (sv, h) in &sample {
            let r = self.deep_one("/transaction/committed-details", json!({"intent_hash": h, "opt_ins": {"receipt_fee_summary": true,
                "receipt_events": true, "receipt_output": true, "receipt_state_changes": true}}),
                &["/transaction/state_version", "/transaction/epoch", "/transaction/round", "/transaction/round_timestamp",
                  "/transaction/transaction_status", "/transaction/fee_paid", "/transaction/payload_hash", "/transaction/intent_hash",
                  "/transaction/receipt/status", "/transaction/receipt/fee_summary", "/transaction/receipt/output#hex",
                  "/transaction/receipt/events", "/transaction/receipt/state_updates/new_global_entities", "/transaction/receipt/error_message"])
                .and_then(|mut d| {
                    d.extend(self.deep_one("/transaction/status", json!({"intent_hash": h}),
                        &["/status", "/intent_status", "/committed_state_version", "/error_message"])?);
                    Ok(d)
                });
            match r {
                Ok(d) => {
                    t.deep_compared += 1;
                    diffs.extend(d);
                    done.insert(*sv);
                }
                Err(e) => {
                    errors += 1;
                    self.append("check.jsonl", json!({"t": now_ms(), "deep": "transaction", "state_version": sv, "error": e}));
                }
            }
        }
        let comps: Vec<String> = self.store.comps.read().unwrap().keys().filter(|a| a.starts_with("component_")).cloned().collect();
        for chunk in comps.chunks(20) {
            // the details (package, blueprint) of every component of the chunk, in one request to each side
            let ptrs: Vec<String> = (0..chunk.len()).flat_map(|k| ["address", "details/type", "details/package_address",
                "details/blueprint_name", "details/blueprint_version"].into_iter().map(move |f| format!("/items/{k}/{f}"))).collect();
            let p: Vec<&str> = ptrs.iter().map(String::as_str).collect();
            match self.deep_one("/state/entity/details", json!({"addresses": chunk}), &p) {
                Ok(d) => {
                    t.deep_compared += chunk.len() as u64;
                    diffs.extend(d);
                }
                Err(e) => {
                    errors += 1;
                    self.append("check.jsonl", json!({"t": now_ms(), "deep": "entity", "error": e}));
                }
            }
        }
        let n = diffs.len() as u64;
        t.deep_diffs += n;
        self.append("check.jsonl", json!({"t": now_ms(), "deep": "round", "transactions": sample.len(), "components": comps.len(),
            "diffs": n, "errors": errors}));
        for d in diffs {
            eprintln!("CHECK DIFF {d}");
            self.append("check.jsonl", json!({"t": now_ms(), "deep_diff": d}));
        }
        if done.len() > 10_000 {
            let keep: BTreeSet<u64> = done.iter().rev().take(5_000).copied().collect();
            *done = keep;
        }
        n
    }

    /// Looks for recently indexed transactions in the public Gateway.
    fn probe(&self, pending: &mut BTreeMap<u64, (String, i64, i64, String)>, seen: &mut BTreeSet<u64>) {
        let now = now_ms();
        let probe: BTreeSet<String> = self.store.comps.read().unwrap().iter().filter(|(_, c)| c.probe).map(|(a, _)| a.clone()).collect();
        {
            let ix = self.store.index.read().unwrap();
            for i in ix.items.iter().rev().take_while(|i| now - i.indexed_ms < 120_000) {
                if !seen.contains(&i.state_version) && !pending.contains_key(&i.state_version) {
                    // the first probed component among the transaction's emitters (any one finds it with its own query)
                    // (transactions indexed long after they were confirmed, as when catching up or reindexing, say
                    // nothing about latency at the tip)
                    let fresh = i.indexed_ms - i.confirmed_ms < 60_000;
                    match i.emitters.iter().find(|e| probe.contains(*e)).filter(|_| fresh) {
                        Some(comp) => {
                            pending.insert(i.state_version, (i.intent_hash.as_deref().unwrap_or("").into(), i.confirmed_ms, i.indexed_ms, comp.clone()));
                        }
                        None => {
                            seen.insert(i.state_version);
                        }
                    }
                }
            }
        }
        if pending.is_empty() {
            return;
        }
        // One query per component: the Gateway's emitter filter is an AND (every listed emitter must appear in the
        // transaction), so a single query with several components would only return transactions touching all of
        // them and the others would wrongly count as "not seen".
        let comps: BTreeSet<String> = pending.values().map(|p| p.3.clone()).collect();
        for comp in comps {
            let Some(from) = pending.iter().find(|(_, p)| p.3 == comp).map(|(sv, _)| *sv) else { continue };
            let body = json!({"from_ledger_state": {"state_version": from}, "order": "Asc", "limit_per_page": 100,
                "event_global_emitters_filter": [comp]});
            let Ok((200, r)) = post(&format!("{}/stream/transactions", self.public), &body, Duration::from_secs(10)) else { continue };
            let t = now_ms();
            for it in r["items"].as_array().into_iter().flatten() {
                let sv = it["state_version"].as_u64().unwrap_or(0);
                if pending.get(&sv).is_some_and(|p| p.3 == comp) {
                    let (intent, conf, idx, comp) = pending.remove(&sv).unwrap();
                    seen.insert(sv);
                    self.append("latency.jsonl", json!({"state_version": sv, "intent_hash": intent, "component": comp,
                        "confirmed_ms": conf, "lite_ms": idx - conf, "public_ms_upper": t - conf}));
                }
            }
        }
        // give up after 3 minutes
        pending.retain(|sv, p| {
            if now - p.2 > 180_000 {
                self.append("latency.jsonl", json!({"state_version": sv, "intent_hash": p.0, "public": "not seen in 3 min"}));
                seen.insert(*sv);
                false
            } else {
                true
            }
        });
        if seen.len() > 100_000 {
            let keep: BTreeSet<u64> = seen.iter().rev().take(50_000).copied().collect();
            *seen = keep;
        }
    }

    pub fn run(self) {
        let mut last = BTreeMap::new();
        let mut totals = Totals::default();
        let mut pending = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut deep_done = BTreeSet::new();
        // items indexed before this run do not count for latency
        {
            let ix = self.store.index.read().unwrap();
            seen.extend(ix.items.iter().map(|i| i.state_version));
        }
        let mut next_check = Instant::now();
        let mut next_deep = Instant::now() + Duration::from_secs(30);
        loop {
            if Instant::now() >= next_check {
                let round = self.check_once(&mut last, &mut totals);
                next_check = Instant::now() + self.interval;
                let mut s = self.stats.lock().unwrap();
                s["checked_up_to"] = json!(last);
                s["items_compared_lite"] = json!(totals.lite);
                s["items_compared_public"] = json!(totals.public);
                s["differences"] = json!(totals.diffs);
                s["last_round_differences"] = json!(round + s["last_deep_differences"].as_u64().unwrap_or(0));
                s["last_round_ms"] = json!(now_ms());
            }
            if self.deep_sample > 0 && Instant::now() >= next_deep {
                let n = self.deep_check(&mut deep_done, &mut totals);
                next_deep = Instant::now() + self.deep_interval;
                let mut s = self.stats.lock().unwrap();
                s["deep_compared"] = json!(totals.deep_compared);
                s["deep_differences"] = json!(totals.deep_diffs);
                s["last_deep_differences"] = json!(n);
                s["last_deep_ms"] = json!(now_ms());
            }
            self.probe(&mut pending, &mut seen);
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}
