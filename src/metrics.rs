//! Counters and histograms for `/lite/metrics` (Prometheus text format). No external crate: a few mutexes.
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Latency buckets of the requests and of the index delay, in ms (`gl_request_ms`, `gl_index_delay_ms`).
const REQ_BUCKETS: &[f64] = &[0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 10000.0];
const LAG_BUCKETS: &[f64] = &[100.0, 250.0, 500.0, 1000.0, 1500.0, 2000.0, 3000.0, 5000.0, 10000.0, 30000.0, 60000.0];

#[derive(Default, Clone)]
struct Hist {
    counts: Vec<u64>,
    sum: f64,
    n: u64,
}

impl Hist {
    fn observe(&mut self, buckets: &[f64], v: f64) {
        if self.counts.is_empty() {
            self.counts = vec![0; buckets.len()];
        }
        for (i, b) in buckets.iter().enumerate() {
            if v <= *b {
                self.counts[i] += 1;
            }
        }
        self.sum += v;
        self.n += 1;
    }

    fn write(&self, out: &mut String, name: &str, labels: &str, buckets: &[f64]) {
        let sep = if labels.is_empty() { "" } else { "," };
        for (i, b) in buckets.iter().enumerate() {
            let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"{b}\"}} {}", self.counts.get(i).copied().unwrap_or(0));
        }
        let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {}", self.n);
        let lb = if labels.is_empty() { String::new() } else { format!("{{{labels}}}") };
        let _ = writeln!(out, "{name}_sum{lb} {}", self.sum);
        let _ = writeln!(out, "{name}_count{lb} {}", self.n);
    }
}

#[derive(Default)]
pub struct Metrics {
    requests: Mutex<BTreeMap<(String, u16), u64>>,
    latency: Mutex<BTreeMap<String, Hist>>,
    index_lag: Mutex<Hist>,
    pub core_errors: AtomicU64,
    pub waits_skipped: AtomicU64,
    pub waits_total: AtomicU64,
    pub sse_rejected: AtomicU64,
}

/// Routes with their own label; anything else is "other" (bounded label cardinality).
const ROUTES: &[&str] = &["/status/gateway-status", "/status/network-configuration", "/stream/transactions", "/transaction/submit",
    "/transaction/status", "/transaction/preview", "/transaction/committed-details", "/state/entity/details", "/lite/health",
    "/lite/metrics", "/lite/stream/subscribe"];

impl Metrics {
    pub fn request(&self, path: &str, code: u16, secs: f64) {
        let p = if ROUTES.contains(&path) { path } else { "other" };
        *self.requests.lock().unwrap().entry((p.to_string(), code)).or_default() += 1;
        self.latency.lock().unwrap().entry(p.to_string()).or_default().observe(REQ_BUCKETS, secs * 1000.0);
    }

    /// Indexed − confirmed (proposer timestamp) of a freshly indexed transaction, in ms.
    pub fn index_lag(&self, ms: f64) {
        self.index_lag.lock().unwrap().observe(LAG_BUCKETS, ms);
    }

    pub fn render(&self, out: &mut String) {
        let _ = writeln!(out, "# TYPE gl_requests_total counter");
        for ((p, c), n) in self.requests.lock().unwrap().iter() {
            let _ = writeln!(out, "gl_requests_total{{path=\"{p}\",code=\"{c}\"}} {n}");
        }
        let _ = writeln!(out, "# TYPE gl_request_ms histogram");
        for (p, h) in self.latency.lock().unwrap().iter() {
            h.write(out, "gl_request_ms", &format!("path=\"{p}\""), REQ_BUCKETS);
        }
        let _ = writeln!(out, "# TYPE gl_index_delay_ms histogram");
        self.index_lag.lock().unwrap().write(out, "gl_index_delay_ms", "", LAG_BUCKETS);
        for (name, v) in [("gl_core_errors_total", &self.core_errors), ("gl_waits_total", &self.waits_total),
            ("gl_waits_skipped_total", &self.waits_skipped), ("gl_sse_rejected_total", &self.sse_rejected)] {
            let _ = writeln!(out, "# TYPE {name} counter\n{name} {}", v.load(Ordering::Relaxed));
        }
    }
}

/// Resident and anonymous memory of this process (Linux `/proc/self/status`), in bytes; zeros elsewhere.
pub fn memory() -> (u64, u64) {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb = |k: &str| s.lines().find(|l| l.starts_with(k)).and_then(|l| l.split_whitespace().nth(1)).and_then(|x| x.parse::<u64>().ok())
        .unwrap_or(0) * 1024;
    (kb("VmRSS:"), kb("RssAnon:"))
}
