//! The Gateway API subset gateway-lite serves, with Gateway-compatible requests and responses. Anything outside it
//! (an unsupported filter, opt-in or component) is refused with 400 rather than answered with an empty list.
use crate::core::{Node, NETWORK};
use crate::decode::{base_item, status_of, Decoder};
use crate::index::{Item, Shared};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use std::sync::Arc;

pub struct Api {
    pub node: Node,
    pub decoder: Arc<Decoder>,
    pub index: Shared,
    pub components: BTreeSet<String>,
    pub stats: Arc<std::sync::Mutex<Value>>,
}

pub type Reply = (u16, Value);

fn bad(msg: impl Into<String>) -> Reply {
    (400, json!({"message": msg.into(), "code": 400, "details": {"type": "InvalidRequestError"}}))
}

fn internal(msg: impl Into<String>) -> Reply {
    (500, json!({"message": msg.into(), "code": 500, "details": {"type": "InternalServerError"}}))
}

const STREAM_KEYS: &[&str] = &["at_ledger_state", "from_ledger_state", "cursor", "limit_per_page", "kind_filter", "order", "opt_ins",
    "event_global_emitters_filter"];

impl Api {
    pub fn handle(&self, path: &str, body: &Value) -> Reply {
        match path {
            "/status/gateway-status" => self.gateway_status(),
            "/status/network-configuration" => self.network_configuration(),
            "/stream/transactions" => self.stream(body),
            "/transaction/submit" => self.submit(body),
            "/transaction/status" => self.status(body),
            "/transaction/committed-details" => self.committed_details(body),
            "/state/entity/details" => self.entity_details(body),
            "/lite/health" => self.health(),
            _ => (404, json!({"message": format!("{path} is not part of gateway-lite's Gateway API subset"), "code": 404})),
        }
    }

    fn ledger(&self) -> Value {
        self.index.read().unwrap().ledger.json()
    }

    fn gateway_status(&self) -> Reply {
        (200, json!({"ledger_state": self.ledger(), "release_info": {"release_version": concat!("gateway-lite ", env!("CARGO_PKG_VERSION")),
            "open_api_schema_version": "subset", "image_tag": "none"}}))
    }

    fn network_configuration(&self) -> Reply {
        match self.node.core("/status/network-configuration", json!({})) {
            Ok(v) => (200, json!({"network_id": v["network_id"], "network_name": v["network"], "well_known_addresses": v["well_known_addresses"]})),
            Err(e) => internal(e),
        }
    }

    fn stream(&self, b: &Value) -> Reply {
        if let Some(o) = b.as_object() {
            if let Some(k) = o.keys().find(|k| !STREAM_KEYS.contains(&k.as_str())) {
                return bad(format!("gateway-lite: filter {k} is not supported"));
            }
        }
        let Some(filter) = b["event_global_emitters_filter"].as_array() else {
            return bad("gateway-lite: event_global_emitters_filter is required (only the configured components are indexed)");
        };
        let filter: BTreeSet<String> = filter.iter().filter_map(|x| x.as_str().map(String::from)).collect();
        if filter.is_empty() {
            return bad("gateway-lite: empty event_global_emitters_filter");
        }
        if let Some(a) = filter.iter().find(|a| !self.components.contains(*a)) {
            return bad(format!("gateway-lite: {a} is not an indexed component"));
        }
        match b["kind_filter"].as_str() {
            None | Some("User") | Some("All") => {}
            Some(k) => return bad(format!("gateway-lite: kind_filter {k} is not supported")),
        }
        let asc = match b["order"].as_str() {
            Some("Asc") => true,
            None | Some("Desc") => false,
            Some(o) => return bad(format!("bad order {o}")),
        };
        let limit = b["limit_per_page"].as_u64().unwrap_or(100).clamp(1, 100) as usize;
        let events = b["opt_ins"]["receipt_events"].as_bool() == Some(true);
        if let Some(o) = b["opt_ins"].as_object() {
            if let Some((k, _)) = o.iter().find(|(k, v)| k.as_str() != "receipt_events" && v.as_bool() == Some(true)) {
                return bad(format!("gateway-lite: opt-in {k} is not supported"));
            }
        }
        let ix = self.index.read().unwrap();
        if !ix.started {
            return internal("gateway-lite: still catching up to the configured start state version");
        }
        let tip = ix.ledger.state_version;
        let at = b["at_ledger_state"]["state_version"].as_u64().unwrap_or(tip);
        if at > tip {
            return bad(format!("gateway-lite: at_ledger_state {at} is ahead of the indexed tip {tip}"));
        }
        let ledger = if at == tip { ix.ledger.json() } else { json!({"network": NETWORK, "state_version": at}) };
        // cursor = the next state version to return (inclusive), in the stream's direction
        let cursor = match b["cursor"].as_str() {
            Some(c) => match c.strip_prefix("gl1:").and_then(|x| x.parse::<u64>().ok()) {
                Some(v) => Some(v),
                None => return bad("bad cursor"),
            },
            None => None,
        };
        let from = cursor.or(b["from_ledger_state"]["state_version"].as_u64());
        // Gateway semantics: every listed emitter must have emitted an event in the transaction (AND).
        let ok = |i: &&Item| i.state_version <= at && filter.is_subset(&i.emitters);
        let mut sel: Vec<&Item> = if asc {
            let f = from.unwrap_or(0);
            ix.items.iter().filter(|i| i.state_version >= f).filter(ok).take(limit + 1).collect()
        } else {
            let f = from.unwrap_or(u64::MAX);
            ix.items.iter().rev().filter(|i| i.state_version <= f).filter(ok).take(limit + 1).collect()
        };
        let next = if sel.len() > limit { sel.pop().map(|i| format!("gl1:{}", i.state_version)) } else { None };
        let items: Vec<Value> = sel.iter().map(|i| {
            let mut it = i.item.clone();
            if !events {
                it["receipt"].as_object_mut().map(|r| r.remove("events"));
            }
            it
        }).collect();
        let mut out = json!({"ledger_state": ledger, "items": items});
        if let Some(n) = next {
            out["next_cursor"] = json!(n);
        }
        (200, out)
    }

    fn submit(&self, b: &Value) -> Reply {
        let Some(h) = b["notarized_transaction_hex"].as_str() else { return bad("notarized_transaction_hex is required") };
        match self.node.core_raw("/transaction/submit", json!({"network": NETWORK, "notarized_transaction_hex": h})) {
            Ok((200, v)) => (200, json!({"duplicate": v["duplicate"]})),
            Ok((c, v)) => (c, json!({"message": v["message"], "code": c, "details": v["details"]})),
            Err(e) => internal(e),
        }
    }

    fn status(&self, b: &Value) -> Reply {
        let Some(id) = b["intent_hash"].as_str() else { return bad("intent_hash is required") };
        let v = match self.node.core_raw("/transaction/status", json!({"network": NETWORK, "intent_hash": id})) {
            Ok((200, v)) => v,
            Ok((c, v)) => return (c, json!({"message": v["message"], "code": c})),
            Err(e) => return internal(e),
        };
        // Core API intent status -> Gateway (status, intent_status)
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
        (200, json!({"ledger_state": self.ledger(), "status": status, "intent_status": intent,
            "intent_status_description": v["status_description"], "known_payloads": payloads,
            "committed_state_version": committed, "permanently_rejects_at_epoch": v["invalid_from_epoch"], "error_message": err}))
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
                    .filter(|t| t["ledger_transaction"]["type"] == "RoundUpdate").last().cloned();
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
            Ok((404, _)) => return (404, json!({"message": format!("Transaction not found: {id}"), "code": 404,
                "details": {"type": "TransactionNotFoundError"}})),
            Ok((c, v)) => return (c, json!({"message": v["message"], "code": c})),
            Err(e) => return internal(e),
        };
        let tx = &v["committed"];
        let sv = tx["resultant_state_identifiers"]["state_version"].as_u64().unwrap_or(0);
        // epoch and round from the index if it has the transaction, otherwise from the stream
        let known = self.index.read().unwrap().items.iter().rev().find(|i| i.state_version == sv)
            .map(|i| (i.item["epoch"].as_u64().unwrap_or(0), i.item["round"].as_u64().unwrap_or(0)));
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
            // only new_global_entities (the Gateway also lists substate changes, which gateway-lite does not map)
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
        (200, json!({"ledger_state": self.ledger(), "transaction": m}))
    }

    fn entity_details(&self, b: &Value) -> Reply {
        let Some(addrs) = b["addresses"].as_array() else { return bad("addresses is required") };
        if let Some(a) = b["aggregation_level"].as_str() {
            if a != "Global" {
                return bad("gateway-lite: only aggregation_level Global");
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
        (200, json!({"ledger_state": self.ledger(), "items": items}))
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
            return Err("gateway-lite: package with more codes than one page".into());
        }
        let mut d = json!({"type": "Package", "codes": {"total_count": codes.len(), "items": codes.clone()}});
        if let Some(c) = codes.first() {
            for f in ["vm_type", "code_hash_hex", "code_hex"] {
                d[f] = c[f].clone();
            }
        }
        Ok(d)
    }

    fn health(&self) -> Reply {
        let ix = self.index.read().unwrap();
        (200, json!({"indexed_state_version": ix.ledger.state_version, "node_state_version": ix.node_tip,
            "lag": ix.node_tip.saturating_sub(ix.ledger.state_version), "items": ix.items.len(), "started": ix.started,
            "components": self.components, "check": *self.stats.lock().unwrap()}))
    }
}
