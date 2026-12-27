//! Clients for the node's Core API (`/core`) and Engine State API (`/engine-state`), and for the public Gateway
//! (only for the cross-check). Every call is a JSON POST, through one shared `ureq::Agent` (kept-alive connections:
//! `ureq::post` builds a new agent, and so a new connection, on every call).
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

pub const NETWORK: &str = "stokenet";
const UA: &str = "radix-inferencia-research";

/// Transport failures and 5xx answers from the node (for `/lite/metrics`).
pub static NODE_ERRORS: AtomicU64 = AtomicU64::new(0);

fn agent() -> &'static ureq::Agent {
    static A: OnceLock<ureq::Agent> = OnceLock::new();
    A.get_or_init(|| ureq::AgentBuilder::new().max_idle_connections(64).max_idle_connections_per_host(32).build())
}

/// A JSON POST. Ok((status, body)) for any HTTP answer, Err for transport failures.
pub fn post(url: &str, body: &Value, timeout: Duration) -> Result<(u16, Value), String> {
    let r = agent().post(url).set("User-Agent", UA).timeout(timeout).send_json(body);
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

fn counted(r: Result<(u16, Value), String>) -> Result<(u16, Value), String> {
    match &r {
        Err(_) => {
            NODE_ERRORS.fetch_add(1, Ordering::Relaxed);
        }
        Ok((c, _)) if *c >= 500 => {
            NODE_ERRORS.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    }
    r
}

impl Node {
    /// Core API call that must succeed (2xx).
    pub fn core(&self, path: &str, body: Value) -> Result<Value, String> {
        match counted(post(&format!("{}{path}", self.core), &body, Duration::from_secs(30)))? {
            (200..=299, v) => Ok(v),
            (c, v) => Err(format!("core {path} {c}: {}", short(&v))),
        }
    }

    /// Core API call, any status passed through (for the endpoints that forward to the node).
    pub fn core_raw(&self, path: &str, body: Value) -> Result<(u16, Value), String> {
        counted(post(&format!("{}{path}", self.core), &body, Duration::from_secs(30)))
    }

    pub fn engine(&self, path: &str, body: Value) -> Result<Value, String> {
        match counted(post(&format!("{}{path}", self.engine), &body, Duration::from_secs(30)))? {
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
