//! config.json. Hot-reloadable part: the component list (address, `since_state_version` or `since_intent`, `probe`,
//! `name`). Everything else (ports, node URLs, data directory) needs a restart; a change to it is logged and ignored.
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq)]
pub struct CompSpec {
    /// First state version whose transactions are indexed for this component (its instantiation, or earlier).
    /// `None` until `since_intent` is resolved with the node.
    pub since: Option<u64>,
    pub since_intent: Option<String>,
    pub probe: bool,
    pub name: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub path: PathBuf,
    pub dir: PathBuf,
    pub core_api: String,
    pub engine_state_api: String,
    pub listen: String,
    pub admin_listen: Option<String>,
    pub admin_token_file: Option<PathBuf>,
    pub start: u64,
    pub public_gateway: Option<String>,
    pub check_interval_secs: u64,
    pub deep_check_interval_secs: u64,
    pub deep_check_sample: usize,
    pub components: BTreeMap<String, CompSpec>,
    /// Sleep between two polls of the stream at the tip (ms).
    pub poll_ms: u64,
    /// Versions read before a start (fresh index or backfill) to learn the epoch and round from a round update.
    pub lookback: u64,
    /// Backfill of a component added at runtime: Core API stream batches (1.000 versions) per second, at most.
    pub backfill_batches_per_sec: f64,
    pub workers: usize,
    pub max_waits: usize,
    pub max_wait_ms: u64,
    pub max_sse: usize,
    /// `/lite/health` turns `degraded` when the last indexed version is older than this (ms).
    pub health_max_tip_age_ms: i64,
    pub log_max_bytes: u64,
    pub log_keep: u32,
    /// Intents remembered for `lite_wait_ms` (s).
    pub intent_window_secs: i64,
    /// Stop the indexer at this state version (tests and fixture recording only).
    pub stop_at: Option<u64>,
}

fn comp_specs(v: &Value, start: u64) -> Result<BTreeMap<String, CompSpec>, String> {
    let list = v["components"].as_array().ok_or("config: components must be a list")?;
    let mut out = BTreeMap::new();
    for c in list {
        let addr = c.as_str().or(c["address"].as_str()).ok_or("config: component without address")?.to_string();
        // any global address of the network (checked when the index decodes it): components, and also accounts,
        // packages or the consensus manager (affected by every user transaction)
        if addr.is_empty() || !addr.contains("_tdx_2_1") {
            return Err(format!("config: {addr} is not a Stokenet address"));
        }
        let since_intent = c["since_intent"].as_str().map(String::from);
        let since = match c["since_state_version"].as_u64() {
            Some(s) => Some(s),
            None if since_intent.is_some() => None,
            None => Some(start),
        };
        let spec = CompSpec { since, since_intent, probe: c["probe"].as_bool().unwrap_or(true), name: c["name"].as_str().map(String::from) };
        if out.insert(addr.clone(), spec).is_some() {
            return Err(format!("config: component {addr} listed twice"));
        }
    }
    Ok(out)
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let v: Value = serde_json::from_str(&text).map_err(|e| format!("{}: not JSON: {e}", path.display()))?;
        let base = path.parent().map(Path::to_path_buf).unwrap_or_default();
        let start = v["start_state_version"].as_u64().ok_or("config: start_state_version is required")?;
        let u = |k: &str, d: u64| v[k].as_u64().unwrap_or(d);
        Ok(Config {
            path: path.to_path_buf(),
            dir: base.join(v["data_dir"].as_str().unwrap_or("data")),
            core_api: v["core_api"].as_str().unwrap_or("http://127.0.0.1:3333/core").into(),
            engine_state_api: v["engine_state_api"].as_str().unwrap_or("http://127.0.0.1:3336/engine-state").into(),
            listen: v["listen"].as_str().unwrap_or("127.0.0.1:5208").into(),
            admin_listen: v["admin_listen"].as_str().map(String::from),
            admin_token_file: v["admin_token_file"].as_str().map(|p| base.join(p)),
            start,
            public_gateway: v["public_gateway"].as_str().map(String::from),
            check_interval_secs: u("check_interval_secs", 60),
            deep_check_interval_secs: u("deep_check_interval_secs", 600),
            deep_check_sample: u("deep_check_sample", 5) as usize,
            components: comp_specs(&v, start)?,
            poll_ms: u("poll_ms", 50).max(10),
            lookback: u("lookback_versions", 2000),
            backfill_batches_per_sec: v["backfill_batches_per_sec"].as_f64().unwrap_or(2.0).max(0.01),
            workers: u("http_workers", 64).clamp(4, 256) as usize,
            max_waits: u("max_waits", 48) as usize,
            max_wait_ms: u("max_wait_ms", 10_000),
            max_sse: u("max_sse_subscribers", 64) as usize,
            health_max_tip_age_ms: u("health_max_tip_age_ms", 15_000) as i64,
            log_max_bytes: u("log_max_bytes", 10 * 1024 * 1024),
            log_keep: u("log_keep", 3) as u32,
            intent_window_secs: u("intent_window_secs", 900) as i64,
            stop_at: v["stop_at_state_version"].as_u64(),
        })
    }

    /// Components of a re-read config.json, and the names of the settings that changed but need a restart.
    pub fn reload(&self) -> Result<(BTreeMap<String, CompSpec>, Vec<&'static str>), String> {
        let n = Config::load(&self.path)?;
        let mut ignored = vec![];
        for (k, a, b) in [("core_api", &self.core_api, &n.core_api), ("engine_state_api", &self.engine_state_api, &n.engine_state_api),
            ("listen", &self.listen, &n.listen)] {
            if a != b {
                ignored.push(k);
            }
        }
        if self.dir != n.dir {
            ignored.push("data_dir");
        }
        if self.public_gateway != n.public_gateway {
            ignored.push("public_gateway");
        }
        Ok((n.components, ignored))
    }
}
