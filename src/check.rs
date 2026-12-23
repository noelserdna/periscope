//! Cross-check against the public Gateway, and latency probe.
//!
//! - Every `check_interval_secs`: for each component, the public Gateway's stream (same filter, events) between the
//!   last checked state version and our indexed tip, compared item by item with ours. Differences go to
//!   `check.jsonl` and to the counters of `/lite/health`.
//! - Every second: transactions indexed in the last minutes that the public Gateway has not shown yet are looked up
//!   there, to compare when each source first had them (`latency.jsonl`: confirmed, indexed here, seen there).
use crate::core::post;
use crate::index::{now_ms, Shared};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Checker {
    pub public: String,
    pub components: BTreeSet<String>,
    /// Components whose transactions the latency probe looks up in the public Gateway (`"probe"` in config.json,
    /// default true).
    pub probe: BTreeSet<String>,
    pub index: Shared,
    pub dir: PathBuf,
    pub interval: Duration,
    pub stats: Arc<Mutex<Value>>,
}

/// Fields compared (the rest, like manifest_classes, are not produced by gateway-lite).
const FIELDS: &[&str] = &["state_version", "epoch", "round", "round_timestamp", "transaction_status", "fee_paid", "confirmed_at",
    "payload_hash", "intent_hash"];

fn append(dir: &PathBuf, file: &str, v: Value) {
    let mut f = OpenOptions::new().create(true).append(true).open(dir.join(file)).unwrap();
    writeln!(f, "{v}").unwrap();
}

impl Checker {
    fn public_stream(&self, comp: &str, from: u64, at: u64) -> Result<(Vec<Value>, u64), String> {
        let mut out = vec![];
        let mut body = json!({"from_ledger_state": {"state_version": from}, "at_ledger_state": {"state_version": at}, "order": "Asc",
            "limit_per_page": 100, "event_global_emitters_filter": [comp], "opt_ins": {"receipt_events": true}});
        loop {
            let (c, r) = post(&format!("{}/stream/transactions", self.public), &body, Duration::from_secs(30))?;
            if c != 200 {
                return Err(format!("public gateway {c}: {}", crate::core::short(&r)));
            }
            out.extend(r["items"].as_array().cloned().unwrap_or_default());
            match r["next_cursor"].as_str() {
                Some(cur) => body["cursor"] = json!(cur),
                None => return Ok((out, at)),
            }
        }
    }

    fn public_tip(&self) -> Result<u64, String> {
        let (_, r) = post(&format!("{}/status/gateway-status", self.public), &json!({}), Duration::from_secs(20))?;
        r["ledger_state"]["state_version"].as_u64().ok_or_else(|| "no public tip".into())
    }

    fn compare(&self, comp: &str, ours: &[Value], theirs: &[Value]) -> Vec<Value> {
        let mut diffs = vec![];
        let by = |v: &[Value]| -> BTreeMap<u64, Value> { v.iter().map(|i| (i["state_version"].as_u64().unwrap_or(0), i.clone())).collect() };
        let (a, b) = (by(ours), by(theirs));
        for (sv, x) in &a {
            let Some(y) = b.get(sv) else {
                diffs.push(json!({"component": comp, "state_version": sv, "diff": "only in gateway-lite"}));
                continue;
            };
            for f in FIELDS {
                if x[f] != y[f] {
                    diffs.push(json!({"component": comp, "state_version": sv, "field": f, "lite": x[f], "public": y[f]}));
                }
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

    fn check_once(&self, last: &mut BTreeMap<String, u64>, totals: &mut (u64, u64, u64)) {
        let (tip, started) = {
            let ix = self.index.read().unwrap();
            (ix.ledger.state_version, ix.started)
        };
        if !started {
            return;
        }
        let at = match self.public_tip() {
            Ok(p) => p.min(tip),
            Err(e) => {
                append(&self.dir, "check.jsonl", json!({"t": now_ms(), "error": e}));
                return;
            }
        };
        for comp in &self.components {
            let from = last.get(comp).copied().unwrap_or(0) + 1;
            if from > at {
                continue;
            }
            let theirs = match self.public_stream(comp, from, at) {
                Ok((v, _)) => v,
                Err(e) => {
                    append(&self.dir, "check.jsonl", json!({"t": now_ms(), "component": comp, "error": e}));
                    continue;
                }
            };
            let ours: Vec<Value> = {
                let ix = self.index.read().unwrap();
                ix.items.iter().filter(|i| i.state_version >= from && i.state_version <= at && i.emitters.contains(comp)).map(|i| i.item.clone()).collect()
            };
            let diffs = self.compare(comp, &ours, &theirs);
            totals.0 += ours.len() as u64;
            totals.1 += theirs.len() as u64;
            totals.2 += diffs.len() as u64;
            append(&self.dir, "check.jsonl", json!({"t": now_ms(), "component": comp, "from": from, "at": at, "lite": ours.len(),
                "public": theirs.len(), "diffs": diffs.len()}));
            for d in diffs {
                eprintln!("CHECK DIFF {d}");
                append(&self.dir, "check.jsonl", json!({"t": now_ms(), "diff": d}));
            }
            last.insert(comp.clone(), at);
        }
        let mut s = self.stats.lock().unwrap();
        s["checked_up_to"] = json!(last);
        s["items_compared_lite"] = json!(totals.0);
        s["items_compared_public"] = json!(totals.1);
        s["differences"] = json!(totals.2);
    }

    /// Looks for recently indexed transactions in the public Gateway.
    fn probe(&self, pending: &mut BTreeMap<u64, (String, i64, i64, String)>, seen: &mut BTreeSet<u64>) {
        let now = now_ms();
        {
            let ix = self.index.read().unwrap();
            for i in ix.items.iter().rev().take_while(|i| now - i.indexed_ms < 120_000) {
                if !seen.contains(&i.state_version) && !pending.contains_key(&i.state_version) {
                    // the first probed component among the transaction's emitters (any one finds it with its own query)
                    // (transactions indexed long after they were confirmed, as when catching up or reindexing, say
                    // nothing about latency at the tip)
                    let fresh = i.indexed_ms - i.confirmed_ms < 60_000;
                    match i.emitters.iter().find(|e| self.probe.contains(*e)).filter(|_| fresh) {
                        Some(comp) => {
                            pending.insert(i.state_version, (i.item["intent_hash"].as_str().unwrap_or("").into(), i.confirmed_ms, i.indexed_ms, comp.clone()));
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
                    append(&self.dir, "latency.jsonl", json!({"state_version": sv, "intent_hash": intent, "component": comp,
                        "confirmed_ms": conf, "lite_ms": idx - conf, "public_ms_upper": t - conf}));
                }
            }
        }
        // give up after 3 minutes
        pending.retain(|sv, p| {
            if now - p.2 > 180_000 {
                append(&self.dir, "latency.jsonl", json!({"state_version": sv, "intent_hash": p.0, "public": "not seen in 3 min"}));
                seen.insert(*sv);
                false
            } else {
                true
            }
        });
    }

    pub fn run(self) {
        let mut last = BTreeMap::new();
        let mut totals = (0, 0, 0);
        let mut pending = BTreeMap::new();
        let mut seen = BTreeSet::new();
        // items indexed before this run do not count for latency
        {
            let ix = self.index.read().unwrap();
            seen.extend(ix.items.iter().map(|i| i.state_version));
        }
        let mut next_check = Instant::now();
        loop {
            if Instant::now() >= next_check {
                self.check_once(&mut last, &mut totals);
                next_check = Instant::now() + self.interval;
            }
            self.probe(&mut pending, &mut seen);
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}
