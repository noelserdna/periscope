//! The Gateway API subset periscope serves, with Gateway-compatible requests and responses,
//! plus the `lite_*` extensions (documented in docs/design.md):
//! - `lite_wait_ms` in `/transaction/status`: waits in the server until the intent is committed **and indexed**
//!   (read-your-writes: a `Committed*` answer comes with `ledger_state.state_version ≥ committed_state_version`);
//! - `lite_wait_ms` in `/stream/transactions` (order Asc): long-poll, waits for the first item after the cursor;
//! - `/lite/health` (status, 503 when not ok), `/lite/metrics` (Prometheus) and `/lite/stream/subscribe` (SSE).
use crate::config::Config;
use crate::core::{Node, NETWORK, NODE_ERRORS};
use crate::decode::{base_item, status_of, Decoder};
use crate::index::{now_ms, CompState, Item, Store};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct Api {
    pub node: Node,
    pub decoder: Arc<Decoder>,
    pub store: Arc<Store>,
    pub cfg: Config,
    pub stats: Arc<std::sync::Mutex<Value>>,
    pub waits: AtomicUsize,
    pub sse: AtomicUsize,
    pub started_ms: i64,
}

pub struct Reply {
    pub code: u16,
    pub body: Vec<u8>,
    pub ctype: &'static str,
    pub headers: Vec<(&'static str, String)>,
    /// For the request log (errors only).
    pub message: Option<String>,
}

impl Reply {
    pub fn json(code: u16, v: Value) -> Reply {
        let message = if code >= 400 { v["message"].as_str().map(String::from) } else { None };
        Reply { code, body: v.to_string().into_bytes(), ctype: "application/json", headers: vec![], message }
    }

    fn bytes(code: u16, body: Vec<u8>, ctype: &'static str) -> Reply {
        Reply { code, body, ctype, headers: vec![], message: None }
    }

    fn header(mut self, k: &'static str, v: impl Into<String>) -> Reply {
        self.headers.push((k, v.into()));
        self
    }
}

pub fn bad(msg: impl Into<String>) -> Reply {
    Reply::json(400, json!({"message": msg.into(), "code": 400, "details": {"type": "InvalidRequestError"}}))
}

fn internal(msg: impl Into<String>) -> Reply {
    Reply::json(500, json!({"message": msg.into(), "code": 500, "details": {"type": "InternalServerError"}}))
}

fn unavailable(msg: impl Into<String>, retry_secs: u64) -> Reply {
    Reply::json(503, json!({"message": msg.into(), "code": 503, "details": {"type": "ServiceUnavailable"}}))
        .header("Retry-After", retry_secs.to_string())
}

const STREAM_KEYS: &[&str] = &["at_ledger_state", "from_ledger_state", "cursor", "limit_per_page", "kind_filter", "order", "opt_ins",
    "event_global_emitters_filter", "affected_global_entities_filter", "lite_wait_ms"];

/// Stream opt-ins served: events, the notarized payload and the fee summary (what a bot or a
/// watcher reads).
pub const STREAM_OPT_INS: &[&str] = &["receipt_events", "raw_hex", "receipt_fee_summary"];

/// Preview fields of the Gateway request forwarded to the Core API (same names in both APIs).
const PREVIEW_KEYS: &[&str] = &["manifest", "blobs_hex", "start_epoch_inclusive", "end_epoch_exclusive", "notary_public_key",
    "notary_is_signatory", "tip_percentage", "nonce", "signer_public_keys", "message", "flags"];

/// A stream selection: the filters of a query, checked against the configured components.
pub struct Filter {
    pub emitters: Option<BTreeSet<String>>,
    pub affected: Option<BTreeSet<String>>,
    /// `since` of every listed component: an item before it is outside that component's history.
    pub since: u64,
}

impl Filter {
    pub fn ok(&self, i: &Item) -> bool {
        i.state_version >= self.since && self.emitters.as_ref().is_none_or(|f| f.is_subset(&i.emitters))
            && self.affected.as_ref().is_none_or(|f| f.is_subset(&i.affected))
    }
}

/// A slot for a request that waits (long-poll, `lite_wait_ms`); `None` when all are taken (then it answers at once).
pub struct WaitSlot<'a>(&'a AtomicUsize);

impl Drop for WaitSlot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Api {
    pub fn handle(&self, path: &str, body: &Value) -> Reply {
        match path {
            "/status/gateway-status" => self.gateway_status(),
            "/status/network-configuration" => self.network_configuration(),
            "/stream/transactions" => self.stream(body),
            "/transaction/submit" => self.submit(body),
            "/transaction/preview" => self.preview(body),
            "/transaction/status" => self.status(body),
            "/transaction/committed-details" => self.committed_details(body),
            "/state/entity/details" => self.entity_details(body),
            "/lite/health" => self.health(),
            "/lite/metrics" => self.metrics(),
            _ => Reply::json(404, json!({"message": format!("{path} is not part of periscope's Gateway API subset"), "code": 404})),
        }
    }

    /// Takes a wait slot, checked before blocking a thread : beyond `max_waits` the request is answered at
    /// once, so a burst of waits never starves the plain reads.
    pub fn wait_slot(&self) -> Option<WaitSlot<'_>> {
        let n = self.waits.fetch_add(1, Ordering::SeqCst);
        if n >= self.cfg.max_waits {
            self.waits.fetch_sub(1, Ordering::SeqCst);
            self.store.metrics.waits_skipped.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        self.store.metrics.waits_total.fetch_add(1, Ordering::Relaxed);
        Some(WaitSlot(&self.waits))
    }

    fn wait_ms(&self, b: &Value) -> Result<u64, Reply> {
        match b.get("lite_wait_ms") {
            None | Some(Value::Null) => Ok(0),
            Some(v) => v.as_u64().map(|w| w.min(self.cfg.max_wait_ms)).ok_or_else(|| bad("lite_wait_ms must be a non-negative integer")),
        }
    }

    fn ledger(&self) -> Value {
        self.store.index.read().unwrap().ledger.json()
    }

    fn gateway_status(&self) -> Reply {
        Reply::json(200, json!({"ledger_state": self.ledger(), "release_info": {"release_version": concat!("periscope ", env!("CARGO_PKG_VERSION")),
            "open_api_schema_version": "subset", "image_tag": "none",
            // extensions a client may use when it sees them here
            "lite_extensions": ["lite_wait_ms", "sse"]}}))
    }

    fn network_configuration(&self) -> Reply {
        match self.node.core("/status/network-configuration", json!({})) {
            Ok(v) => Reply::json(200, json!({"network_id": v["network_id"], "network_name": v["network"], "well_known_addresses": v["well_known_addresses"]})),
            Err(e) => internal(e),
        }
    }

    /// Filters of a stream query (or of an SSE subscription): at least one, non-empty, only indexed components, none
    /// still backfilling.
    pub fn filter(&self, emitters: Option<BTreeSet<String>>, affected: Option<BTreeSet<String>>) -> Result<Filter, Reply> {
        if emitters.is_none() && affected.is_none() {
            return Err(bad("periscope: event_global_emitters_filter or affected_global_entities_filter is required (only the configured components are indexed)"));
        }
        let comps = self.store.comps.read().unwrap();
        let mut since = 0;
        for x in emitters.iter().chain(affected.iter()).flatten() {
            match comps.get(x) {
                // Right after start the HTTP workers already answer while the indexer is still loading the index:
                // a configured component is then missing from `comps` for a moment. That is "not ready yet" (503),
                // not a bad request (400), or a client would take it as permanent.
                None if comps.is_empty() && self.cfg.components.contains_key(x) => {
                    return Err(unavailable(format!("periscope: index still loading ({x} not ready yet)"), 2));
                }
                None => return Err(bad(format!("periscope: {x} is not an indexed component"))),
                Some(c) => {
                    if let CompState::Backfilling { at, to, .. } = c.state {
                        return Err(unavailable(format!("periscope: {x} is being backfilled ({at} of {to})"), 5));
                    }
                    since = since.max(c.since);
                }
            }
        }
        Ok(Filter { emitters, affected, since })
    }

    fn stream(&self, b: &Value) -> Reply {
        if let Some(o) = b.as_object() {
            if let Some(k) = o.keys().find(|k| !STREAM_KEYS.contains(&k.as_str())) {
                return bad(format!("periscope: filter {k} is not supported"));
            }
        }
        let set = |k: &str| -> Result<Option<BTreeSet<String>>, Reply> {
            let Some(a) = b.get(k) else { return Ok(None) };
            let Some(a) = a.as_array() else { return Err(bad(format!("{k} must be a list"))) };
            let s: BTreeSet<String> = a.iter().filter_map(|x| x.as_str().map(String::from)).collect();
            if s.is_empty() {
                return Err(bad(format!("periscope: empty {k}")));
            }
            Ok(Some(s))
        };
        let (emitters, affected) = match (set("event_global_emitters_filter"), set("affected_global_entities_filter")) {
            (Ok(e), Ok(a)) => (e, a),
            (Err(r), _) | (_, Err(r)) => return r,
        };
        let filter = match self.filter(emitters, affected) {
            Ok(f) => f,
            Err(r) => return r,
        };
        match b["kind_filter"].as_str() {
            None | Some("User") | Some("All") => {}
            Some(k) => return bad(format!("periscope: kind_filter {k} is not supported")),
        }
        let asc = match b["order"].as_str() {
            Some("Asc") => true,
            None | Some("Desc") => false,
            Some(o) => return bad(format!("bad order {o}")),
        };
        let limit = b["limit_per_page"].as_u64().unwrap_or(100).clamp(1, 100) as usize;
        let opt = |k: &str| b["opt_ins"][k].as_bool() == Some(true);
        let (events, raw_hex, fees) = (opt("receipt_events"), opt("raw_hex"), opt("receipt_fee_summary"));
        if let Some(o) = b["opt_ins"].as_object() {
            if let Some((k, _)) = o.iter().find(|(k, v)| !STREAM_OPT_INS.contains(&k.as_str()) && v.as_bool() == Some(true)) {
                return bad(format!("periscope: opt-in {k} is not supported"));
            }
        }
        let wait = match self.wait_ms(b) {
            Ok(w) => w,
            Err(r) => return r,
        };
        // cursor = the next state version to return (inclusive), in the stream's direction
        let cursor = match b["cursor"].as_str() {
            Some(c) => match c.strip_prefix("gl1:").and_then(|x| x.parse::<u64>().ok()) {
                Some(v) => Some(v),
                None => return bad("bad cursor"),
            },
            None => None,
        };
        let from = cursor.or(b["from_ledger_state"]["state_version"].as_u64());
        let at_req = b["at_ledger_state"]["state_version"].as_u64();
        let deadline = Instant::now() + Duration::from_millis(wait);
        let mut slot = None;
        loop {
            let seq = self.store.notify.seq();
            let (sel, ledger, next) = {
                let ix = self.store.index.read().unwrap();
                if !ix.started {
                    return unavailable("periscope: still catching up to the configured start state version", 10);
                }
                let tip = ix.ledger.state_version;
                let at = at_req.unwrap_or(tip);
                if at > tip {
                    return bad(format!("periscope: at_ledger_state {at} is ahead of the indexed tip {tip}"));
                }
                let ledger = if at == tip { ix.ledger.json() } else { json!({"network": NETWORK, "state_version": at}) };
                // Gateway semantics: every listed emitter must have emitted an event in the transaction (AND), and every
                // listed entity must be affected by it (AND); both filters together are an AND too.
                let ok = |i: &&Arc<Item>| i.state_version <= at && filter.ok(i);
                let mut sel: Vec<Arc<Item>> = if asc {
                    let k = ix.lower_bound(from.unwrap_or(0));
                    ix.items[k..].iter().take_while(|i| i.state_version <= at).filter(ok).take(limit + 1).cloned().collect()
                } else {
                    let k = from.map(|f| ix.items.partition_point(|i| i.state_version <= f)).unwrap_or(ix.items.len());
                    ix.items[..k].iter().rev().filter(ok).take(limit + 1).cloned().collect()
                };
                let next = if sel.len() > limit { sel.pop().map(|i| format!("gl1:{}", i.state_version)) } else { None };
                (sel, ledger, next)
            };
            // long-poll: nothing after the cursor yet, the caller asked to wait, and the view is not pinned
            if sel.is_empty() && asc && wait > 0 && at_req.is_none() && Instant::now() < deadline {
                if slot.is_none() {
                    slot = self.wait_slot();
                    if slot.is_none() {
                        return self.page(&ledger, &sel, next, events, fees, raw_hex).header("X-Lite-Wait", "busy");
                    }
                }
                self.store.notify.wait(seq, deadline);
                continue;
            }
            return self.page(&ledger, &sel, next, events, fees, raw_hex);
        }
    }

    /// A stream page by concatenating the items' bytes: the same bytes the `Value` of format 2 serialized to.
    fn page(&self, ledger: &Value, sel: &[Arc<Item>], next: Option<String>, events: bool, fees: bool, raw_hex: bool) -> Reply {
        let mut out = Vec::with_capacity(4096 + sel.iter().map(|i| i.head.len() + i.events.as_ref().map_or(0, |e| e.len())).sum::<usize>());
        out.extend_from_slice(b"{\"ledger_state\":");
        out.extend_from_slice(ledger.to_string().as_bytes());
        out.extend_from_slice(b",\"items\":[");
        for (k, i) in sel.iter().enumerate() {
            if k > 0 {
                out.push(b',');
            }
            let raw = if raw_hex { self.store.raw_hex(i) } else { None };
            i.write_json(&mut out, events, fees, raw.as_deref());
        }
        out.push(b']');
        if let Some(n) = next {
            out.extend_from_slice(b",\"next_cursor\":");
            out.extend_from_slice(json!(n).to_string().as_bytes());
        }
        out.push(b'}');
        Reply::bytes(200, out, "application/json")
    }

    fn submit(&self, b: &Value) -> Reply {
        let Some(h) = b["notarized_transaction_hex"].as_str() else { return bad("notarized_transaction_hex is required") };
        match self.node.core_raw("/transaction/submit", json!({"network": NETWORK, "notarized_transaction_hex": h})) {
            Ok((200, v)) => Reply::json(200, json!({"duplicate": v["duplicate"]})),
            Ok((c, v)) => Reply::json(c, json!({"message": v["message"], "code": c, "details": v["details"]})),
            Err(e) => internal(e),
        }
    }

    /// Gateway `/transaction/preview`: the request has the Core API's fields (minus `network`), and the Gateway's
    /// answer is the Core API's (`receipt` with `status` and `output[].hex`, `resource_changes`, `logs`,
    /// `encoded_receipt`), so it is forwarded with the Gateway's key names. Rejections (4xx) keep the node's code and
    /// message.
    fn preview(&self, b: &Value) -> Reply {
        let Some(o) = b.as_object() else { return bad("body must be an object") };
        if let Some(k) = o.keys().find(|k| !PREVIEW_KEYS.contains(&k.as_str())) {
            return bad(format!("periscope: preview field {k} is not supported"));
        }
        if !o.contains_key("manifest") {
            return bad("manifest is required");
        }
        let mut body = Value::Object(o.clone());
        body["network"] = json!(NETWORK);
        match self.node.core_raw("/transaction/preview", body) {
            // the Gateway's keys: encoded_receipt, receipt, resource_changes (the Core API's instruction_resource_changes), logs
            Ok((200, v)) => Reply::json(200, json!({"encoded_receipt": v["encoded_receipt"], "receipt": v["receipt"],
                "resource_changes": v["instruction_resource_changes"], "logs": v["logs"]})),
            Ok((c, v)) => Reply::json(c, json!({"message": v["message"], "code": c, "details": v["details"]})),
            Err(e) => internal(e),
        }
    }

    fn core_status(&self, id: &str) -> Result<Value, Reply> {
        match self.node.core_raw("/transaction/status", json!({"network": NETWORK, "intent_hash": id})) {
            Ok((200, v)) => Ok(v),
            Ok((c, v)) => Err(Reply::json(c, json!({"message": v["message"], "code": c}))),
            Err(e) => Err(internal(e)),
        }
    }

    /// `/transaction/status`. With `lite_wait_ms`, waits in the server:
    /// - committed by the node but not yet indexed: until the index reaches its state version;
    /// - not committed yet (pending, unknown): until the indexer sees the intent, then asks the node again; when the
    ///   wait expires (rejected or never seen), asks the node once more, so a rejection costs one wait, not a loop;
    /// - permanently rejected: answers at once.
    ///
    /// The answer then carries `lite_index_caught_up` (index ≥ committed state version).
    fn status(&self, b: &Value) -> Reply {
        let Some(id) = b["intent_hash"].as_str() else { return bad("intent_hash is required") };
        let wait = match self.wait_ms(b) {
            Ok(w) => w,
            Err(r) => return r,
        };
        let mut v = match self.core_status(id) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let mut busy = false;
        if wait > 0 {
            let deadline = Instant::now() + Duration::from_millis(wait);
            let committed = committed_sv(&v);
            let final_reject = v["intent_status"] == "PermanentRejection";
            let done = |sv: Option<u64>| -> bool {
                let ix = self.store.index.read().unwrap();
                match sv {
                    Some(s) => ix.ledger.state_version >= s,
                    None => ix.intents.get(id).is_some_and(|s| ix.ledger.state_version >= s),
                }
            };
            if !final_reject && !done(committed) {
                match self.wait_slot() {
                    None => busy = true,
                    Some(_slot) => {
                        loop {
                            let seq = self.store.notify.seq();
                            if done(committed) || Instant::now() >= deadline {
                                break;
                            }
                            self.store.notify.wait(seq, deadline);
                        }
                        if committed.is_none() {
                            // seen by the indexer, or the wait expired: the node's answer now
                            match self.core_status(id) {
                                Ok(x) => v = x,
                                Err(r) => return r,
                            }
                            if let Some(s) = committed_sv(&v) {
                                // committed in the meantime: give the index the rest of the wait to reach it
                                loop {
                                    let seq = self.store.notify.seq();
                                    if done(Some(s)) || Instant::now() >= deadline {
                                        break;
                                    }
                                    self.store.notify.wait(seq, deadline);
                                }
                            }
                        }
                    }
                }
            }
        }
        let mut out = status_json(&v, self.ledger());
        if wait > 0 {
            let sv = self.store.index.read().unwrap().ledger.state_version;
            out["lite_index_caught_up"] = json!(committed_sv(&v).map(|s| sv >= s));
        }
        let r = Reply::json(200, out);
        if busy { r.header("X-Lite-Wait", "busy") } else { r }
    }

    /// The round of a committed transaction: the last round update before it.
    fn epoch_round(&self, sv: u64) -> (u64, u64) {
        let mut from = sv.saturating_sub(200).max(1);
        for _ in 0..5 {
            let r = self.node.core("/stream/transactions", json!({"network": NETWORK, "from_state_version": from, "limit": (sv - from + 1).min(1000),
                "transaction_format_options": {"manifest": false, "blobs": false, "message": false, "raw_system_transaction": false,
                    "raw_notarized_transaction": false, "raw_ledger_transaction": false},
                "substate_format_options": {"raw": false, "hash": false, "typed": false, "previous": false}}));
            if let Ok(r) = r {
                let last = r["transactions"].as_array().into_iter().flatten()
                    .rfind(|t| t["ledger_transaction"]["type"] == "RoundUpdate").cloned();
                if let Some(t) = last {
                    let u = &t["ledger_transaction"]["round_update_transaction"];
                    return (u["epoch"].as_u64().unwrap_or(0), u["round_in_epoch"].as_u64().unwrap_or(0));
                }
            }
            if from == 1 {
                break;
            }
            from = from.saturating_sub(1000).max(1);
        }
        (0, 0)
    }

    fn committed_details(&self, b: &Value) -> Reply {
        let Some(id) = b["intent_hash"].as_str() else { return bad("intent_hash is required") };
        let v = match self.node.core_raw("/transaction/receipt", json!({"network": NETWORK, "intent_hash": id,
            "transaction_format_options": {"manifest": false, "blobs": false, "message": false, "raw_system_transaction": false,
                "raw_notarized_transaction": false, "raw_ledger_transaction": false}})) {
            Ok((200, v)) => v,
            Ok((404, _)) => return Reply::json(404, json!({"message": format!("Transaction not found: {id}"), "code": 404,
                "details": {"type": "TransactionNotFoundError"}})),
            Ok((c, v)) => return Reply::json(c, json!({"message": v["message"], "code": c})),
            Err(e) => return internal(e),
        };
        let tx = &v["committed"];
        let sv = tx["resultant_state_identifiers"]["state_version"].as_u64().unwrap_or(0);
        // epoch and round from the index if it has the transaction, otherwise from the stream
        let known = {
            let ix = self.store.index.read().unwrap();
            let k = ix.lower_bound(sv);
            ix.items.get(k).filter(|i| i.state_version == sv).map(|i| (i.epoch, i.round))
        };
        let (epoch, round) = known.unwrap_or_else(|| self.epoch_round(sv));
        let mut m = base_item(tx, epoch, round);
        let r = &tx["receipt"];
        let o = &b["opt_ins"];
        let mut rc = Map::new();
        rc.insert("status".into(), json!(status_of(r)));
        if o["receipt_fee_summary"] == true {
            rc.insert("fee_summary".into(), r["fee_summary"].clone());
        }
        if o["receipt_state_changes"] == true {
            // only new_global_entities (the Gateway also lists substate changes, which periscope does not map)
            rc.insert("state_updates".into(), json!({"new_global_entities": r["state_updates"]["new_global_entities"]}));
        }
        if o["receipt_output"] == true && r.get("output").is_some() {
            rc.insert("output".into(), r["output"].clone());
        }
        if o["receipt_events"] == true {
            let evs: Result<Vec<Value>, String> = r["events"].as_array().into_iter().flatten().map(|e| self.decoder.event(e)).collect();
            match evs {
                Ok(e) => rc.insert("events".into(), json!(e)),
                Err(e) => return internal(e),
            };
        }
        if let Some(e) = r.get("error_message") {
            rc.insert("error_message".into(), e.clone());
        }
        m.insert("receipt".into(), Value::Object(rc));
        Reply::json(200, json!({"ledger_state": self.ledger(), "transaction": m}))
    }

    fn entity_details(&self, b: &Value) -> Reply {
        let Some(addrs) = b["addresses"].as_array() else { return bad("addresses is required") };
        if let Some(a) = b["aggregation_level"].as_str() {
            if a != "Global" {
                return bad("periscope: only aggregation_level Global");
            }
        }
        let keys: Vec<String> = b["opt_ins"]["explicit_metadata"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect();
        let mut items = vec![];
        for a in addrs.iter().filter_map(|x| x.as_str()) {
            let mut it = json!({"address": a});
            if a.starts_with("account_") {
                match self.node.core("/lts/state/account-all-fungible-resource-balances", json!({"network": NETWORK, "account_address": a})) {
                    Ok(v) => {
                        let fr: Vec<Value> = v["fungible_resource_balances"].as_array().into_iter().flatten().map(|x| json!({
                            "aggregation_level": "Global", "resource_address": x["fungible_resource_address"], "amount": x["amount"]})).collect();
                        it["fungible_resources"] = json!({"total_count": fr.len(), "items": fr});
                    }
                    // an account never used is not on ledger: no balances
                    Err(e) if e.contains("404") || e.contains("not found") || e.contains("NotFound") => {
                        it["fungible_resources"] = json!({"total_count": 0, "items": []});
                    }
                    Err(e) => return internal(e),
                }
            }
            // details of components (their package and blueprint) and packages (their code), as the Gateway gives
            // them: what a client needs to check that the deployed code is the one it was built from
            if a.starts_with("component_") || a.starts_with("package_") {
                match self.details(a) {
                    Ok(d) => it["details"] = d,
                    Err(e) => return internal(e),
                }
            }
            if !keys.is_empty() {
                let mut md = vec![];
                for k in &keys {
                    match self.node.engine("/object/attached-modules/metadata/entry", json!({"entity_address": a, "key": k})) {
                        Ok(v) => {
                            let c = &v["content"];
                            md.push(json!({"key": k, "value": {"typed": c}, "is_locked": v["is_locked"]}));
                        }
                        Err(e) if e.contains(" 404") || e.contains(" 400") => {}
                        Err(e) => return internal(e),
                    }
                }
                it["explicit_metadata"] = json!({"total_count": md.len(), "items": md});
            }
            items.push(it);
        }
        Reply::json(200, json!({"ledger_state": self.ledger(), "items": items}))
    }

    /// `details` of a component (`type`, `package_address`, `blueprint_name`, `blueprint_version`) or of a package
    /// (`type`, `codes.items[]` with `vm_type`, `code_hash_hex`, `code_hex`, and the first code also at the top
    /// level, as the Gateway does), from the Engine State API.
    fn details(&self, a: &str) -> Result<Value, String> {
        let info = self.node.engine("/entity/info", json!({"entity_address": a}))?;
        if a.starts_with("component_") {
            let r = &info["info"]["blueprint_reference"];
            return Ok(json!({"type": "Component", "package_address": r["package_address"], "blueprint_name": r["blueprint_name"],
                "blueprint_version": r["blueprint_version"]}));
        }
        let it = self.node.engine("/object/collection/iterator", json!({"entity_address": a, "collection_name": "code_original_code"}))?;
        let mut codes = vec![];
        for k in it["page"].as_array().into_iter().flatten() {
            let key = &k["key"]["programmatic_json"];
            let hash = key["hex"].as_str().ok_or("code hash key")?.to_string();
            let entry = |coll: &str| -> Result<Value, String> {
                let v = self.node.engine("/object/collection/entry", json!({"entity_address": a, "collection_name": coll,
                    "key": {"kind": "KeyValueStore", "key": {"programmatic_json": key}}}))?;
                Ok(v["content"]["programmatic_json"]["fields"][0].clone())
            };
            let code = entry("code_original_code")?["hex"].as_str().ok_or("code bytes")?.to_string();
            let vm = entry("code_vm_type")?["variant_name"].as_str().unwrap_or("").to_string();
            codes.push(json!({"vm_type": vm, "code_hash_hex": hash, "code_hex": code}));
        }
        if it["continuation_token"].is_string() {
            return Err("periscope: package with more codes than one page".into());
        }
        let mut d = json!({"type": "Package", "codes": {"total_count": codes.len(), "items": codes.clone()}});
        if let Some(c) = codes.first() {
            for f in ["vm_type", "code_hash_hex", "code_hex"] {
                d[f] = c[f].clone();
            }
        }
        Ok(d)
    }

    /// Health that does not lie: `ok`, `degraded` or `down`, and 503 when not `ok`.
    /// - `down`: the indexer loop has not turned for 30 s, or the Core API has not answered for 30 s;
    /// - `degraded`: the last indexed version is older than `health_max_tip_age_ms`, the node's tip has not moved for
    ///   that long, the Core API has not answered for 10 s, or the last cross-check found differences;
    /// - `starting`: still catching up to the configured start.
    pub fn health_json(&self) -> (String, Value) {
        let now = now_ms();
        let ix = self.store.index.read().unwrap();
        let comps = self.store.comps.read().unwrap();
        let check = self.stats.lock().unwrap().clone();
        let tip_age = now - ix.ledger.timestamp_ms;
        let loop_age = now - ix.last_loop_ms;
        let ok_age = now - if ix.last_ok_ms > 0 { ix.last_ok_ms } else { self.started_ms };
        let node_tip_age = if ix.node_tip_changed_ms > 0 { now - ix.node_tip_changed_ms } else { -1 };
        let max_age = self.cfg.health_max_tip_age_ms;
        // reason codes are stable (monitoring reads `status` and `reasons`), with
        // the details apart
        let mut reasons: Vec<&str> = vec![];
        let mut detail: Vec<String> = vec![];
        let alive = ix.last_loop_ms == 0 || loop_age <= 10_000;
        if !alive {
            reasons.push("indexer_not_alive");
            detail.push(format!("indexer has not turned for {loop_age} ms"));
        }
        if ok_age > 30_000 {
            reasons.push("core_api_unreachable");
            detail.push(format!("Core API has not answered for {ok_age} ms"));
        }
        // `down` (a watchdog may restart the process) only for a dead indexer or a node gone for 30 s; a catch-up after a
        // reindex is `degraded` / not_started, so that a long catch-up is not cut by restarts
        let down = !reasons.is_empty();
        if !ix.started {
            reasons.push("not_started");
            detail.push("catching up to the configured start".into());
        }
        if !down && ok_age > 10_000 {
            reasons.push("core_api_unreachable");
            detail.push(format!("Core API has not answered for {ok_age} ms"));
        }
        if tip_age > max_age {
            reasons.push("tip_too_old");
            detail.push(format!("last indexed version is {tip_age} ms old"));
        }
        if node_tip_age > max_age {
            reasons.push("node_tip_stalled");
            detail.push(format!("node tip has not moved for {node_tip_age} ms"));
        }
        if check["last_round_differences"].as_u64().unwrap_or(0) > 0 {
            reasons.push("cross_check_differences");
            detail.push("cross-check found differences in its last round".into());
        }
        let status = if down { "down" } else if reasons.is_empty() { "ok" } else { "degraded" };
        let comp_state: Map<String, Value> = comps.iter().map(|(a, c)| (a.clone(), match c.state {
            CompState::Ready => json!({"since": c.since, "state": "ready", "name": c.name}),
            CompState::Backfilling { from, to, at, .. } => json!({"since": c.since, "state": "backfilling", "from": from, "to": to, "at": at, "name": c.name}),
        })).collect();
        let (rss, anon) = crate::metrics::memory();
        let v = json!({"status": status, "reasons": reasons, "reasons_detail": detail, "core_api_ok": ok_age <= 10_000,
            "indexed_state_version": ix.ledger.state_version, "node_state_version": ix.node_tip,
            "lag": ix.node_tip.saturating_sub(ix.ledger.state_version),
            "ahead": ix.ledger.state_version.saturating_sub(ix.node_tip),
            "tip_age_ms": tip_age, "node_tip_age_ms": node_tip_age, "indexer_alive": loop_age <= 10_000,
            "indexer_loop_age_ms": loop_age, "core_ok_age_ms": ok_age, "last_error": ix.last_error,
            "items": ix.items.len(), "started": ix.started, "intents_remembered": ix.intents.len(),
            "waits": self.waits.load(Ordering::Relaxed), "sse_subscribers": self.sse.load(Ordering::Relaxed),
            "rss_bytes": rss, "rss_anon_bytes": anon, "raw_bytes": self.store.raw.len(),
            "components": comps.keys().collect::<Vec<_>>(), "component_state": comp_state, "check": check,
            "version": env!("CARGO_PKG_VERSION")});
        (status.to_string(), v)
    }

    fn health(&self) -> Reply {
        let (status, v) = self.health_json();
        Reply::json(if status == "ok" { 200 } else { 503 }, v)
    }

    fn metrics(&self) -> Reply {
        use std::fmt::Write;
        let (status, h) = self.health_json();
        let mut out = String::new();
        let g = |out: &mut String, name: &str, v: f64| {
            let _ = writeln!(out, "# TYPE {name} gauge\n{name} {v}");
        };
        g(&mut out, "gl_up", if status == "ok" { 1.0 } else { 0.0 });
        for (name, k) in [("gl_indexed_state_version", "indexed_state_version"), ("gl_node_state_version", "node_state_version"),
            ("gl_tip_age_ms", "tip_age_ms"), ("gl_node_tip_age_ms", "node_tip_age_ms"), ("gl_items", "items"),
            ("gl_indexer_loop_age_ms", "indexer_loop_age_ms"), ("gl_core_ok_age_ms", "core_ok_age_ms"),
            ("gl_rss_bytes", "rss_bytes"), ("gl_rss_anon_bytes", "rss_anon_bytes"), ("gl_raw_bytes", "raw_bytes"),
            ("gl_waits_active", "waits"), ("gl_sse_subscribers", "sse_subscribers"), ("gl_intents_remembered", "intents_remembered")] {
            g(&mut out, name, h[k].as_f64().unwrap_or(0.0));
        }
        let _ = writeln!(out, "# TYPE gl_component_backfilling gauge");
        for (a, c) in h["component_state"].as_object().into_iter().flatten() {
            let _ = writeln!(out, "gl_component_backfilling{{component=\"{a}\"}} {}", if c["state"] == "backfilling" { 1 } else { 0 });
        }
        for (name, k) in [("gl_check_items_lite_total", "items_compared_lite"), ("gl_check_items_public_total", "items_compared_public"),
            ("gl_check_differences_total", "differences"), ("gl_deep_check_compared_total", "deep_compared"),
            ("gl_deep_check_differences_total", "deep_differences")] {
            let _ = writeln!(out, "# TYPE {name} counter\n{name} {}", h["check"][k].as_u64().unwrap_or(0));
        }
        let _ = writeln!(out, "# TYPE gl_check_differences gauge\ngl_check_differences {}", h["check"]["last_round_differences"].as_u64().unwrap_or(0));
        let _ = writeln!(out, "# TYPE gl_core_errors_total counter\ngl_core_errors_total {}", NODE_ERRORS.load(Ordering::Relaxed));
        self.store.metrics.render(&mut out);
        Reply::bytes(200, out.into_bytes(), "text/plain; version=0.0.4")
    }
}

fn committed_sv(v: &Value) -> Option<u64> {
    match v["intent_status"].as_str() {
        Some("CommittedSuccess") | Some("CommittedFailure") => v["known_payloads"].as_array().into_iter().flatten().find_map(|p| p["state_version"].as_u64()),
        _ => None,
    }
}

/// Core API intent status -> Gateway (status, intent_status).
fn status_json(v: &Value, ledger: Value) -> Value {
    let (status, intent) = match v["intent_status"].as_str().unwrap_or("") {
        "CommittedSuccess" => ("CommittedSuccess", "CommittedSuccess"),
        "CommittedFailure" => ("CommittedFailure", "CommittedFailure"),
        "PermanentRejection" => ("Rejected", "PermanentlyRejected"),
        "InMempool" => ("Pending", "Pending"),
        "FateUncertain" => ("Pending", "CommitPendingOutcomeUnknown"),
        "FateUncertainButLikelyRejection" => ("Pending", "LikelyButNotCertainRejection"),
        _ => ("Unknown", "Unknown"),
    };
    let payloads: Vec<Value> = v["known_payloads"].as_array().into_iter().flatten().map(|p| json!({
        "payload_hash": p["payload_hash_bech32m"], "status": p["status"], "error_message": p["error_message"],
        "state_version": p["state_version"]})).collect();
    let committed = v["known_payloads"].as_array().into_iter().flatten().find_map(|p| p["state_version"].as_u64());
    let err = v["known_payloads"].as_array().into_iter().flatten().find_map(|p| p["error_message"].as_str().map(String::from));
    json!({"ledger_state": ledger, "status": status, "intent_status": intent,
        "intent_status_description": v["status_description"], "known_payloads": payloads,
        "committed_state_version": committed, "permanently_rejects_at_epoch": v["invalid_from_epoch"], "error_message": err})
}
