//! periscope: a light Radix Gateway over the Core API of your own full node (babylon-node, e.g. in Docker).
//!
//! It reads every committed transaction from the node's Core API stream, keeps only those whose events come from the
//! configured components (or from entities they own), with the events annotated by their schema in the Gateway's
//! programmatic JSON, and serves a subset of the Gateway API, so that a client that already talks to the public
//! Gateway only needs its base URL changed to `http://127.0.0.1:<port>`. It also compares its data with the public
//! Gateway.
//!
//!   periscope [config.json]        (default: ./config.json; see config.example.json)
//!
//! Endpoints: POST /status/gateway-status, /status/network-configuration, /stream/transactions (filtered by the
//! configured components), /transaction/submit, /transaction/status, /transaction/committed-details,
//! /state/entity/details (fungible balances of accounts, explicit metadata, component and package details),
//! GET/POST /periscope/health (alias: /lite/health). See README.md and docs/design.md.
mod api;
mod check;
mod core;
mod decode;
mod index;

use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

fn main() {
    let cfg_path = std::env::args().nth(1).unwrap_or_else(|| "config.json".into());
    let text = match std::fs::read_to_string(&cfg_path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("periscope: cannot read the configuration file {cfg_path}: {e}\n\n\
                Usage: periscope [path/to/config.json]   (default: ./config.json)\n\n\
                Create it from the template and list the components you want indexed:\n\n\
                \x20   cp config.example.json config.json\n\n\
                Required keys: start_state_version and components. The template explains every key, and so does\n\
                the Configuration section of README.md.");
            std::process::exit(2);
        }
    };
    let cfg: Value = serde_json::from_str(&text).unwrap_or_else(|e| {
        eprintln!("periscope: {cfg_path} is not valid JSON: {e}");
        std::process::exit(2);
    });
    let base = PathBuf::from(&cfg_path).parent().unwrap().to_path_buf();
    let dir = base.join(cfg["data_dir"].as_str().unwrap_or("data"));
    std::fs::create_dir_all(&dir).unwrap();
    let node = core::Node {
        core: cfg["core_api"].as_str().unwrap_or("http://127.0.0.1:3333/core").into(),
        engine: cfg["engine_state_api"].as_str().unwrap_or("http://127.0.0.1:3336/engine-state").into(),
    };
    let list = cfg["components"].as_array().expect("components");
    let components: BTreeSet<String> = list.iter().map(|c| c.as_str().or(c["address"].as_str()).expect("component address").to_string()).collect();
    // latency probe per component: {"address", "probe": false} turns it off for that component (default on)
    let probe: BTreeSet<String> = list.iter().filter(|c| c["probe"].as_bool().unwrap_or(true))
        .map(|c| c.as_str().or(c["address"].as_str()).unwrap().to_string()).collect();
    let start = cfg["start_state_version"].as_u64().expect("start_state_version");
    let listen = cfg["listen"].as_str().unwrap_or("127.0.0.1:5208").to_string();
    let index = Arc::new(RwLock::new(index::Index::default()));
    let decoder = Arc::new(decode::Decoder::new(node.clone()));
    let stats = Arc::new(Mutex::new(json!({})));

    let ix = index::Indexer { node: node.clone(), decoder: decoder.clone(), components: components.clone(), start, dir: dir.clone(), index: index.clone() };
    std::thread::spawn(move || ix.run());
    if let Some(p) = cfg["public_gateway"].as_str() {
        let ck = check::Checker { public: p.into(), components: components.clone(), probe, index: index.clone(), dir: dir.clone(),
            interval: Duration::from_secs(cfg["check_interval_secs"].as_u64().unwrap_or(60)), stats: stats.clone() };
        std::thread::spawn(move || ck.run());
    }
    let api = Arc::new(api::Api { node, decoder, index, components: components.clone(), stats });
    let server = Arc::new(tiny_http::Server::http(&listen).unwrap_or_else(|e| panic!("listen {listen}: {e}")));
    eprintln!("periscope on http://{listen}, {} components, from state version {start}, data in {}", components.len(), dir.display());
    let workers: Vec<_> = (0..8).map(|_| {
        let (server, api, dir) = (server.clone(), api.clone(), dir.clone());
        std::thread::spawn(move || loop {
            let Ok(mut rq) = server.recv() else { continue };
            let t0 = Instant::now();
            let path = rq.url().split('?').next().unwrap_or("").to_string();
            let mut s = String::new();
            let (code, out) = if rq.method() != &tiny_http::Method::Post && path != "/lite/health" && path != "/periscope/health" {
                (405, json!({"message": "POST only"}))
            } else if rq.as_reader().read_to_string(&mut s).is_err() {
                (400, json!({"message": "bad body"}))
            } else {
                let body: Value = if s.trim().is_empty() { json!({}) } else { serde_json::from_str(&s).unwrap_or(Value::Null) };
                if body.is_null() {
                    (400, json!({"message": "body is not JSON"}))
                } else {
                    api.handle(&path, &body)
                }
            };
            let ms = t0.elapsed().as_millis();
            if code >= 400 || ms > 2000 {
                let mut f = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("requests.jsonl")).unwrap();
                use std::io::Write;
                writeln!(f, "{}", json!({"t": index::now_ms(), "path": path, "code": code, "ms": ms, "message": out["message"]})).ok();
            }
            let resp = tiny_http::Response::from_string(out.to_string()).with_status_code(code)
                .with_header("Content-Type: application/json".parse::<tiny_http::Header>().unwrap());
            rq.respond(resp).ok();
        })
    }).collect();
    for w in workers {
        w.join().ok();
    }
}
