//! From the Core API to the Gateway API format: events annotated with their schema (programmatic JSON with
//! type and field names, as the Gateway gives them), global emitters, fees and timestamps.
use crate::core::Node;
use radix_common::prelude::*;
use radix_common::prelude::representations::{SerializationMode, SerializationParameters};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Mutex;

pub struct Decoder {
    node: Node,
    encoder: AddressBech32Encoder,
    /// (entity address, schema hash) -> schema
    schemas: Mutex<HashMap<(String, String), std::sync::Arc<VersionedScryptoSchema>>>,
    /// internal entity -> global root entity
    roots: Mutex<HashMap<String, String>>,
}

impl Decoder {
    pub fn new(node: Node) -> Self {
        Decoder {
            node,
            encoder: AddressBech32Encoder::new(&NetworkDefinition::stokenet()),
            schemas: Mutex::new(HashMap::new()),
            roots: Mutex::new(HashMap::new()),
        }
    }

    fn schema(&self, entity: &str, hash: &str) -> Result<std::sync::Arc<VersionedScryptoSchema>, String> {
        let key = (entity.to_string(), hash.to_string());
        if let Some(s) = self.schemas.lock().unwrap().get(&key) {
            return Ok(s.clone());
        }
        let v = self.node.engine("/entity/schema/entry", json!({"entity_address": entity, "schema_hash": hash,
            "sbor_format_options": {"raw_hex": true, "programmatic_json": false}}))?;
        let bytes = hex::decode(v["content"]["raw_hex"].as_str().ok_or("schema without hex")?).map_err(|e| e.to_string())?;
        let s: VersionedScryptoSchema = scrypto_decode(&bytes).map_err(|e| format!("schema decode: {e:?}"))?;
        let s = std::sync::Arc::new(s);
        self.schemas.lock().unwrap().insert(key, s.clone());
        Ok(s)
    }

    /// The global address an emitter belongs to: itself if global, its root entity if internal (as the Gateway's
    /// `event_global_emitters_filter` does), the package for function emitters.
    pub fn global_emitter(&self, emitter: &Value) -> Result<Option<String>, String> {
        if emitter["type"] == "Function" {
            return Ok(emitter["package_address"].as_str().map(String::from));
        }
        let e = &emitter["entity"];
        let addr = e["entity_address"].as_str().ok_or("emitter without address")?.to_string();
        if e["is_global"].as_bool() == Some(true) {
            return Ok(Some(addr));
        }
        if let Some(r) = self.roots.lock().unwrap().get(&addr) {
            return Ok(Some(r.clone()));
        }
        let v = self.node.engine("/entity/info", json!({"entity_address": addr}))?;
        let root = v["info"]["ancestry"]["root_entity_address"].as_str().map(String::from);
        if let Some(r) = &root {
            self.roots.lock().unwrap().insert(addr, r.clone());
        }
        Ok(root)
    }

    /// Event data as programmatic JSON with the schema the event was emitted with.
    pub fn event_data(&self, ev: &Value) -> Result<Value, String> {
        let bytes = hex::decode(ev["data"]["hex"].as_str().ok_or("event without hex (raw SBOR)")?).map_err(|e| e.to_string())?;
        let t = &ev["type"]["type_reference"]["full_type_id"];
        let lt = &t["local_type_id"];
        let id = lt["id"].as_u64().ok_or("no local type id")?;
        let payload = ScryptoRawPayload::new_from_valid_slice_with_checks(&bytes).ok_or("bad SBOR payload prefix")?;
        let ctx = ScryptoValueDisplayContext::with_optional_bech32(Some(&self.encoder));
        let out = |schema: &ScryptoSchema, type_id: LocalTypeId| -> Result<Value, String> {
            serde_json::to_value(payload.serializable(SerializationParameters::WithSchema {
                mode: SerializationMode::Programmatic,
                custom_context: ctx,
                schema,
                type_id,
                depth_limit: SCRYPTO_SBOR_V1_MAX_DEPTH,
            }))
            .map_err(|e| format!("event to JSON: {e}"))
        };
        match lt["kind"].as_str() {
            Some("WellKnown") => out(&ScryptoSchema::empty(), LocalTypeId::WellKnown(WellKnownTypeId::of(id as u8))),
            Some("SchemaLocal") => {
                let s = self.schema(t["entity_address"].as_str().ok_or("no schema entity")?, t["schema_hash"].as_str().ok_or("no schema hash")?)?;
                out(s.v1(), LocalTypeId::SchemaLocalIndex(id as usize))
            }
            k => Err(format!("unknown local type id kind {k:?}")),
        }
    }

    /// The Gateway event: {name, emitter, data}.
    pub fn event(&self, ev: &Value) -> Result<Value, String> {
        let mut data = self.event_data(ev)?;
        gateway_style(&mut data);
        Ok(json!({"name": ev["type"]["name"], "emitter": ev["type"]["emitter"], "data": data}))
    }
}

/// The public Gateway's programmatic JSON does not name array elements (`element_name`, which this version of
/// sbor adds for arrays of named types): removed, so that both give the same JSON.
pub fn gateway_style(v: &mut Value) {
    match v {
        Value::Object(m) => {
            m.remove("element_name");
            m.values_mut().for_each(gateway_style);
        }
        Value::Array(a) => a.iter_mut().for_each(gateway_style),
        _ => {}
    }
}

/// Gateway's timestamp format (ISO 8601, UTC, milliseconds without trailing zeros, as .NET writes them).
pub fn iso_ms(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let frac = ms.rem_euclid(1000);
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // civil from days (Howard Hinnant)
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    let mut f = String::new();
    if frac != 0 {
        f = format!(".{frac:03}");
        while f.ends_with('0') {
            f.pop();
        }
    }
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}{f}Z")
}

/// Total fee paid, as the Gateway's `fee_paid`: execution + finalization + storage + tipping + royalty.
pub fn fee_paid(fs: &Value) -> String {
    let mut t = Decimal::ZERO;
    for k in ["xrd_total_execution_cost", "xrd_total_finalization_cost", "xrd_total_storage_cost", "xrd_total_tipping_cost", "xrd_total_royalty_cost"] {
        if let Some(s) = fs[k].as_str() {
            t = t + Decimal::try_from(s).unwrap_or(Decimal::ZERO);
        }
    }
    t.to_string()
}

pub fn status_of(receipt: &Value) -> &'static str {
    match receipt["status"].as_str() {
        Some("Succeeded") => "CommittedSuccess",
        Some("Failed") => "CommittedFailure",
        _ => "Unknown",
    }
}

/// (intent hash, payload hash) of a user ledger transaction (V1 or V2).
pub fn hashes(lt: &Value) -> (Option<String>, Option<String>) {
    let n = &lt["notarized_transaction"];
    let intent = n["signed_intent"]["intent"]["hash_bech32m"].as_str()
        .or(n["signed_transaction_intent"]["transaction_intent"]["hash_bech32m"].as_str());
    (intent.map(String::from), n["hash_bech32m"].as_str().map(String::from))
}

/// The Gateway's committed transaction item, without the receipt's optional parts.
pub fn base_item(tx: &Value, epoch: u64, round: u64) -> Map<String, Value> {
    let lt = &tx["ledger_transaction"];
    let r = &tx["receipt"];
    let (intent, payload) = hashes(lt);
    let at = iso_ms(tx["proposer_timestamp_ms"].as_i64().unwrap_or(0));
    let mut m = Map::new();
    m.insert("state_version".into(), json!(tx["resultant_state_identifiers"]["state_version"]));
    m.insert("epoch".into(), json!(epoch));
    m.insert("round".into(), json!(round));
    m.insert("round_timestamp".into(), json!(at));
    m.insert("transaction_status".into(), json!(status_of(r)));
    m.insert("fee_paid".into(), json!(fee_paid(&r["fee_summary"])));
    m.insert("confirmed_at".into(), json!(at));
    if let Some(p) = payload {
        m.insert("payload_hash".into(), json!(p));
    }
    if let Some(i) = intent {
        m.insert("intent_hash".into(), json!(i));
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_ms_matches_the_gateway_format() {
        assert_eq!(iso_ms(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_ms(1_700_000_000_000), "2023-11-14T22:13:20Z");
        // milliseconds without trailing zeros
        assert_eq!(iso_ms(1_700_000_000_120), "2023-11-14T22:13:20.12Z");
        assert_eq!(iso_ms(1_700_000_000_007), "2023-11-14T22:13:20.007Z");
        // leap day
        assert_eq!(iso_ms(1_709_164_800_500), "2024-02-29T00:00:00.5Z");
    }

    #[test]
    fn gateway_style_removes_element_name_at_any_depth() {
        let mut v = json!({"kind": "Array", "element_name": "Foo", "elements": [{"kind": "Tuple", "fields": [
            {"kind": "Array", "element_name": "Bar", "elements": []}]}]});
        gateway_style(&mut v);
        assert_eq!(v, json!({"kind": "Array", "elements": [{"kind": "Tuple", "fields": [{"kind": "Array", "elements": []}]}]}));
    }

    #[test]
    fn fee_paid_adds_all_cost_components() {
        let fs = json!({"xrd_total_execution_cost": "0.1", "xrd_total_finalization_cost": "0.02", "xrd_total_storage_cost": "0.003",
            "xrd_total_tipping_cost": "0", "xrd_total_royalty_cost": "1"});
        assert_eq!(fee_paid(&fs), "1.123");
    }

    #[test]
    fn status_and_hashes() {
        assert_eq!(status_of(&json!({"status": "Succeeded"})), "CommittedSuccess");
        assert_eq!(status_of(&json!({"status": "Failed"})), "CommittedFailure");
        assert_eq!(status_of(&json!({})), "Unknown");
        let v1 = json!({"notarized_transaction": {"hash_bech32m": "p1", "signed_intent": {"intent": {"hash_bech32m": "i1"}}}});
        assert_eq!(hashes(&v1), (Some("i1".into()), Some("p1".into())));
        let v2 = json!({"notarized_transaction": {"hash_bech32m": "p2", "signed_transaction_intent": {"transaction_intent": {"hash_bech32m": "i2"}}}});
        assert_eq!(hashes(&v2), (Some("i2".into()), Some("p2".into())));
    }
}
