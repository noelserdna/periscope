//! periscope: a light Radix Gateway over the Core API of your own full node (babylon-node, e.g. in Docker).
//!
//! It reads every committed transaction from the node's Core API stream, keeps only those of the configured
//! components (events emitted by them or by entities they own, substates changed, manifest references), with the
//! events annotated by their schema in the Gateway's programmatic JSON, and serves a subset of
//! the Gateway API that covers what a bot, a watcher or a dApp backend needs, so that pointing
//! `GATEWAY=http://127.0.0.1:<port>` at it is enough. It also compares its data with the public Gateway, continuously.
//!
//!   periscope [config.json]        (default: ./config.json; see config.example.json)
//!   periscope --version
//!   periscope --healthcheck [http://127.0.0.1:5208/lite/health]   (exit 0 if it answers and is not `down`)
//!
//! Endpoints: POST /status/gateway-status, /status/network-configuration, /stream/transactions (filtered by the
//! configured components, by event emitter or by affected entity; `lite_wait_ms` long-poll), /transaction/submit,
//! /transaction/status (`lite_wait_ms`: wait until committed and indexed), /transaction/preview (forwarded to the
//! node), /transaction/committed-details, /state/entity/details. GET or POST /lite/health (503 when not ok), GET
//! /lite/metrics (Prometheus), GET /lite/stream/subscribe (SSE). Admin port (optional, 127.0.0.1, bearer token): POST
//! /lite/admin/reload. config.json is also re-read on SIGHUP and when its mtime changes: components can be added,
//! removed or have their `since_state_version` changed without a restart. See README.md and docs/design.md.
//! Every `/lite/…` path is also served as `/periscope/…`.
mod api;
mod check;
mod config;
mod core;
mod decode;
mod index;
mod logf;
mod metrics;
mod sse;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use serde_json::{json, Value};
use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Largest request body read (a notarized transaction is ≤ 1 MiB in hex ≈ 2 MiB).
const MAX_BODY: u64 = 4 * 1024 * 1024;

static SIGHUP: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sighup(_: libc::c_int) {
    SIGHUP.store(true, Ordering::SeqCst);
}

pub fn respond(rq: tiny_http::Request, r: api::Reply) {
    let mut resp = tiny_http::Response::from_data(r.body).with_status_code(r.code)
        .with_header(tiny_http::Header::from_bytes(&b"Content-Type"[..], r.ctype.as_bytes()).unwrap());
    for (k, v) in r.headers {
        if let Ok(h) = tiny_http::Header::from_bytes(k.as_bytes(), v.as_bytes()) {
            resp = resp.with_header(h);
        }
    }
    let _ = rq.respond(resp);
}

fn main() {
    let arg = std::env::args().nth(1);
    if arg.as_deref() == Some("--version") {
        println!("periscope {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    // for a Docker HEALTHCHECK in an image without a shell or curl: exit 0 only if /lite/health answers 200
    if arg.as_deref() == Some("--healthcheck") {
        let url = std::env::args().nth(2).unwrap_or_else(|| "http://127.0.0.1:5208/lite/health".into());
        // healthy = answers and is not `down`: `degraded` (node behind, cross-check
        // differences) answers 503 but restarting periscope would not fix it
        let r = match ureq::AgentBuilder::new().timeout(Duration::from_secs(5)).build().get(&url).call() {
            Ok(r) | Err(ureq::Error::Status(_, r)) => r.into_string().ok(),
            Err(_) => None,
        };
        let status = r.and_then(|b| serde_json::from_str::<serde_json::Value>(&b).ok()).and_then(|v| v["status"].as_str().map(String::from));
        let ok = matches!(status.as_deref(), Some("ok") | Some("degraded"));
        std::process::exit(if ok { 0 } else { 1 });
    }
    let cfg_path = PathBuf::from(arg.unwrap_or_else(|| "config.json".into()));
    let cfg = match config::Config::load(&cfg_path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("periscope: {e}\n\nUsage: periscope [path/to/config.json]   (default: ./config.json)\n\n\
                Start from the template: cp config.example.json config.json, then list your components in it.");
            std::process::exit(2);
        }
    };
    if let Err(e) = std::fs::create_dir_all(&cfg.dir) {
        eprintln!("periscope: data dir {}: {e}", cfg.dir.display());
        std::process::exit(2);
    }
    // one instance per data directory
    let lock_path = cfg.dir.join("lock");
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path).unwrap_or_else(|e| {
        eprintln!("periscope: {}: {e}", lock_path.display());
        std::process::exit(2);
    });
    {
        use std::os::fd::AsRawFd;
        // SAFETY: valid fd owned by `lock`, which lives until the process exits
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            eprintln!("periscope: another instance holds {}", lock_path.display());
            std::process::exit(2);
        }
    }
    let node = core::Node { core: cfg.core_api.clone(), engine: cfg.engine_state_api.clone() };
    let logs = Arc::new(logf::Logs::new(&cfg.dir, cfg.log_max_bytes, cfg.log_keep));
    let metrics = Arc::new(metrics::Metrics::default());
    let store = index::Store::new(cfg.dir.clone(), logs.clone(), metrics.clone()).unwrap_or_else(|e| {
        eprintln!("periscope: raw.bin: {e}");
        std::process::exit(2);
    });
    let decoder = Arc::new(decode::Decoder::new(node.clone()));
    let stats = Arc::new(Mutex::new(json!({})));

    let listener = std::net::TcpListener::bind(&cfg.listen).unwrap_or_else(|e| {
        eprintln!("periscope: listen {}: {e}", cfg.listen);
        std::process::exit(2);
    });
    // TCP_NODELAY on the listening socket (Linux copies it to every accepted socket): tiny_http writes a response in
    // 1 KB pieces, and with Nagle on, a response > 1 KB waited for the client's delayed ACK (~40 ms per preview,
    // measured: 48-60 ms through periscope against 4.6 ms straight to the Core API).
    set_nodelay(&listener);

    let ix = index::Indexer { node: node.clone(), decoder: decoder.clone(), store: store.clone(), cfg: cfg.clone() };
    std::thread::Builder::new().name("indexer".into()).spawn(move || ix.run()).expect("indexer thread");
    let api = Arc::new(api::Api { node, decoder, store: store.clone(), cfg: cfg.clone(), stats: stats.clone(),
        waits: Default::default(), sse: Default::default(), started_ms: index::now_ms() });
    if let Some(p) = cfg.public_gateway.clone() {
        let ck = check::Checker { public: p, store: store.clone(), api: api.clone(), logs: logs.clone(),
            interval: Duration::from_secs(cfg.check_interval_secs), deep_interval: Duration::from_secs(cfg.deep_check_interval_secs),
            deep_sample: cfg.deep_check_sample, stats: stats.clone() };
        std::thread::Builder::new().name("checker".into()).spawn(move || ck.run()).expect("checker thread");
    }
    // config reload: SIGHUP, mtime, or the admin port
    // SAFETY: installs a handler that only stores to an atomic
    unsafe {
        libc::signal(libc::SIGHUP, on_sighup as *const () as libc::sighandler_t);
    }
    {
        let (cfg, store) = (cfg.clone(), store.clone());
        std::thread::Builder::new().name("reload".into()).spawn(move || reload_loop(cfg, store)).expect("reload thread");
    }
    if let Some(a) = cfg.admin_listen.clone() {
        let (cfg, store) = (cfg.clone(), store.clone());
        std::thread::Builder::new().name("admin".into()).spawn(move || admin(a, cfg, store)).expect("admin thread");
    }

    let server = Arc::new(tiny_http::Server::from_listener(listener, None).unwrap_or_else(|e| {
        eprintln!("periscope: listen {}: {e}", cfg.listen);
        std::process::exit(2);
    }));
    eprintln!("periscope {} on http://{}, {} components, data in {}", env!("CARGO_PKG_VERSION"), cfg.listen, cfg.components.len(), cfg.dir.display());
    let workers: Vec<_> = (0..cfg.workers).map(|k| {
        let (server, api, logs) = (server.clone(), api.clone(), logs.clone());
        std::thread::Builder::new().name(format!("http-{k}")).spawn(move || loop {
            let Ok(mut rq) = server.recv() else { continue };
            let t0 = Instant::now();
            let path = canonical(rq.url().split('?').next().unwrap_or(""));
            let get = rq.method() == &tiny_http::Method::Get;
            if get && path == "/lite/stream/subscribe" {
                api.store.metrics.request(&path, 200, 0.0);
                sse::subscribe(api.clone(), rq);
                continue;
            }
            let r = if get && (path == "/lite/health" || path == "/lite/metrics") {
                api.handle(&path, &json!({}))
            } else if rq.method() != &tiny_http::Method::Post {
                api::Reply::json(405, json!({"message": "POST only (GET for /lite/health, /lite/metrics and /lite/stream/subscribe)"}))
            } else {
                let mut s = String::new();
                match rq.as_reader().take(MAX_BODY + 1).read_to_string(&mut s) {
                    Err(_) => api::bad("bad body"),
                    Ok(n) if n as u64 > MAX_BODY => api::Reply::json(413, json!({"message": "body too large", "code": 413})),
                    Ok(_) => {
                        let body: Value = if s.trim().is_empty() { json!({}) } else { serde_json::from_str(&s).unwrap_or(Value::Null) };
                        if body.is_null() { api::bad("body is not JSON") } else { api.handle(&path, &body) }
                    }
                }
            };
            let secs = t0.elapsed().as_secs_f64();
            api.store.metrics.request(&path, r.code, secs);
            if (r.code >= 400 && r.code != 503) || secs > 2.0 && !path.starts_with("/stream") && !path.starts_with("/transaction/status") {
                logs.append("requests.jsonl", &json!({"t": index::now_ms(), "path": path, "code": r.code, "ms": (secs * 1000.0) as u64, "message": r.message}));
            }
            respond(rq, r);
        }).expect("http thread")
    }).collect();
    for w in workers {
        w.join().ok();
    }
}

/// Re-reads config.json on SIGHUP, when its mtime changes (checked every 2 s) or when the admin port asks for it, and
/// hands the component list to the indexer.
fn reload_loop(cfg: config::Config, store: Arc<index::Store>) {
    let mtime = || std::fs::metadata(&cfg.path).and_then(|m| m.modified()).ok();
    let mut seen = mtime();
    loop {
        std::thread::sleep(Duration::from_millis(500));
        let m = mtime();
        let hup = SIGHUP.swap(false, Ordering::SeqCst);
        let admin = store.reload_requested.swap(false, Ordering::SeqCst);
        if !hup && !admin && m == seen {
            continue;
        }
        seen = m;
        match cfg.reload() {
            Ok((specs, ignored)) => {
                store.log(json!({"event": "config_reload", "why": if hup { "SIGHUP" } else if admin { "admin" } else { "mtime" },
                    "components": specs.len(), "ignored_until_restart": ignored}));
                *store.pending.lock().unwrap() = Some(specs);
            }
            Err(e) => store.log(json!({"event": "config_reload_failed", "error": e})),
        }
    }
}

/// Admin port (127.0.0.1 only, bearer token from a 600 file): POST /lite/admin/reload.
fn admin(listen: String, cfg: config::Config, store: Arc<index::Store>) {
    if !(listen.starts_with("127.0.0.1:") || listen.starts_with("[::1]:") || listen.starts_with("localhost:")) {
        eprintln!("periscope: admin_listen must be a loopback address; admin port off");
        return;
    }
    let token = cfg.admin_token_file.as_ref().and_then(|p| std::fs::read_to_string(p).ok()).map(|t| t.trim().to_string()).filter(|t| t.len() >= 16);
    let Some(token) = token else {
        eprintln!("periscope: admin_token_file missing or shorter than 16 characters; admin port off");
        return;
    };
    let Ok(server) = tiny_http::Server::http(&listen) else {
        eprintln!("periscope: admin listen {listen} failed");
        return;
    };
    let want = format!("Bearer {token}");
    for rq in server.incoming_requests() {
        let authorized = rq.headers().iter().any(|h| h.field.equiv("Authorization") && ct_eq(h.value.as_str().as_bytes(), want.as_bytes()));
        let r = if !authorized {
            api::Reply::json(401, json!({"message": "unauthorized"}))
        } else if rq.method() == &tiny_http::Method::Post && canonical(rq.url()) == "/lite/admin/reload" {
            store.reload_requested.store(true, Ordering::SeqCst);
            api::Reply::json(202, json!({"message": "reload requested"}))
        } else {
            api::Reply::json(404, json!({"message": "not found"}))
        };
        respond(rq, r);
    }
}

/// Periscope's own endpoints answer under `/periscope/…` and under `/lite/…` (the project's first name).
fn canonical(path: &str) -> String {
    match path.strip_prefix("/periscope/") {
        Some(rest) => format!("/lite/{rest}"),
        None => path.to_string(),
    }
}

/// Constant-time comparison (the token is short, but there is no reason to leak its prefix by timing).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// TCP_NODELAY on a listening socket (inherited by the accepted sockets on Linux).
fn set_nodelay(l: &std::net::TcpListener) {
    use std::os::fd::AsRawFd;
    let one: libc::c_int = 1;
    // SAFETY: valid fd owned by `l`; the option value is a c_int that lives for the call
    let r = unsafe {
        libc::setsockopt(l.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_NODELAY, &one as *const libc::c_int as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t)
    };
    if r != 0 {
        eprintln!("periscope: TCP_NODELAY not set on the listener: {}", std::io::Error::last_os_error());
    }
}
