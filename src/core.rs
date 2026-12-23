//! Clients for the node's Core API (`/core`) and Engine State API (`/engine-state`), and for the public Gateway
//! (only for the cross-check). Every call is a JSON POST.
use serde_json::{json, Value};
use std::time::Duration;

/// Fixed network: gateway-lite has only been built and tested against Stokenet (see README, Limitations).
pub const NETWORK: &str = "stokenet";
const UA: &str = concat!("gateway-lite/", env!("CARGO_PKG_VERSION"));

/// A JSON POST. Ok((status, body)) for any HTTP answer, Err for transport failures.
pub fn post(url: &str, body: &Value, timeout: Duration) -> Result<(u16, Value), String> {
    let r = ureq::post(url).set("User-Agent", UA).timeout(timeout).send_json(body.clone());
    let (code, resp) = match r {
        Ok(r) => (r.status(), r),
        Err(ureq::Error::Status(code, r)) => (code, r),
        Err(e) => return Err(format!("{url}: {e}")),
    };
    // into_string() stops at 10 MB; genesis and large batches of the stream are bigger
    let mut text = String::new();
    std::io::Read::read_to_string(&mut resp.into_reader(), &mut text).map_err(|e| format!("{url}: {e}"))?;
    let v = serde_json::from_str(&text).unwrap_or_else(|_| json!({"message": text}));
    Ok((code, v))
}

#[derive(Clone)]
pub struct Node {
    pub core: String,
    pub engine: String,
}

impl Node {
    /// Core API call that must succeed (2xx).
    pub fn core(&self, path: &str, body: Value) -> Result<Value, String> {
        match post(&format!("{}{path}", self.core), &body, Duration::from_secs(30))? {
            (200..=299, v) => Ok(v),
            (c, v) => Err(format!("core {path} {c}: {}", short(&v))),
        }
    }

    /// Core API call, any status passed through (for the endpoints that forward to the node).
    pub fn core_raw(&self, path: &str, body: Value) -> Result<(u16, Value), String> {
        post(&format!("{}{path}", self.core), &body, Duration::from_secs(30))
    }

    pub fn engine(&self, path: &str, body: Value) -> Result<Value, String> {
        match post(&format!("{}{path}", self.engine), &body, Duration::from_secs(30))? {
            (200..=299, v) => Ok(v),
            (c, v) => Err(format!("engine-state {path} {c}: {}", short(&v))),
        }
    }

    /// The node's current committed state version.
    pub fn tip(&self) -> Result<u64, String> {
        let v = self.core("/status/network-status", json!({"network": NETWORK}))?;
        v["current_state_identifier"]["state_version"].as_u64().ok_or_else(|| "no state version".into())
    }
}

pub fn short(v: &Value) -> String {
    let s = v.to_string();
    s.chars().take(400).collect()
}
