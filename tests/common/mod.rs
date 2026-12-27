//! Test harness: a fake Core API / Engine State API that serves a recorded slice of Stokenet (or a synthetic
//! ledger) and lets the test move the node's tip, and helpers to run the real periscope binary against it.
#![allow(dead_code)]
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const RL: &str = "component_tdx_2_1cpykszrpj4q6u4f4sx69xhxg7mv0zhvhvrepa20p5dp745jsfxkgc6";
pub const DEB: &str = "component_tdx_2_1cqprcva0lc0lznuafrs9yy7r3n5emw92n0ma8yxfz4676a0lqmguwr";
pub const XL: &str = "component_tdx_2_1cqme2v726u54l0kufqr5n7m7uaf8uldkd0d5w0hku6wq8r3lensc29";
pub const VCRL: &str = "component_tdx_2_1cp3e9n3a8wlv3u9xnqzqplv0evupc4n3ehcenwh0eenad0n3g6rp05";
pub const VCXL: &str = "component_tdx_2_1cz9sue8nfn6v5y6cw6uhhn4ytces9d9hrvhgc7lqagau55k7fhzpul";
pub const DE03: &str = "component_tdx_2_1cqmgkxw6sj7z4pgpxhegq5yth6j8n6nuqpygs57n7jaykvsa3q787r";

pub fn fixture(name: &str) -> Value {
    let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(format!("{name}.json.gz"));
    let f = std::fs::File::open(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
    let mut s = String::new();
    flate2::read::GzDecoder::new(f).read_to_string(&mut s).unwrap();
    serde_json::from_str(&s).unwrap()
}

/// Keys sorted at every level, compact: the recorder's `json.dumps(sort_keys=True, separators=(",", ":"))`.
pub fn canon(v: &Value) -> String {
    fn sort(v: &Value) -> Value {
        match v {
            Value::Object(m) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                let mut o = Map::new();
                for k in keys {
                    o.insert(k.clone(), sort(&m[k]));
                }
                Value::Object(o)
            }
            Value::Array(a) => Value::Array(a.iter().map(sort).collect()),
            x => x.clone(),
        }
    }
    sort(v).to_string()
}

pub fn sv_of(t: &Value) -> u64 {
    t["resultant_state_identifiers"]["state_version"].as_u64().unwrap()
}

pub fn intent_of(t: &Value) -> Option<String> {
    let n = &t["ledger_transaction"]["notarized_transaction"];
    n["signed_intent"]["intent"]["hash_bech32m"].as_str().or(n["signed_transaction_intent"]["transaction_intent"]["hash_bech32m"].as_str())
        .map(String::from)
}

pub struct Ledger {
    pub txs: Vec<Value>,
    pub engine: HashMap<String, (u16, Value)>,
}

impl Ledger {
    pub fn from_fixture(fx: &Value) -> Ledger {
        let txs = fx["stream"].as_array().unwrap().clone();
        let engine = fx["engine"].as_object().unwrap().iter().map(|(k, v)| (k.clone(), (v[0].as_u64().unwrap() as u16, v[1].clone()))).collect();
        Ledger { txs, engine }
    }

    pub fn first(&self) -> u64 {
        sv_of(&self.txs[0])
    }

    pub fn last(&self) -> u64 {
        sv_of(self.txs.last().unwrap())
    }

    pub fn sv_of_intent(&self, h: &str) -> Option<u64> {
        self.txs.iter().find(|t| intent_of(t).as_deref() == Some(h)).map(sv_of)
    }
}

pub struct Fake {
    pub port: u16,
    pub tip: Arc<AtomicU64>,
    pub down: Arc<AtomicBool>,
    pub status_calls: Arc<AtomicU64>,
    pub stream_calls: Arc<AtomicU64>,
    pub rejected: Arc<Mutex<HashSet<String>>>,
    server: Arc<tiny_http::Server>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.server.unblock();
    }
}

fn reply(rq: tiny_http::Request, code: u16, v: &Value) {
    let r = tiny_http::Response::from_string(v.to_string()).with_status_code(code)
        .with_header("Content-Type: application/json".parse::<tiny_http::Header>().unwrap());
    let _ = rq.respond(r);
}

impl Fake {
    pub fn start(ledger: Ledger, tip: u64) -> Fake {
        // TCP_NODELAY on the fake too, or its own > 1 KB answers stall 40 ms on the indexer's delayed ACK and the
        // timings measure the fake
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        {
            use std::os::fd::AsRawFd;
            let one: libc::c_int = 1;
            // SAFETY: valid fd, c_int option value living for the call
            unsafe {
                libc::setsockopt(l.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_NODELAY, &one as *const libc::c_int as *const libc::c_void,
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t);
            }
        }
        let server = Arc::new(tiny_http::Server::from_listener(l, None).unwrap());
        let port = server.server_addr().to_ip().unwrap().port();
        let f = Fake { port, tip: Arc::new(AtomicU64::new(tip)), down: Arc::default(), status_calls: Arc::default(),
            stream_calls: Arc::default(), rejected: Arc::default(), server: server.clone() };
        let ledger = Arc::new(ledger);
        for _ in 0..8 {
            let (server, ledger, tip, down, sc, st, rej) = (server.clone(), ledger.clone(), f.tip.clone(), f.down.clone(), f.status_calls.clone(),
                f.stream_calls.clone(), f.rejected.clone());
            std::thread::spawn(move || {
                while let Ok(mut rq) = server.recv() {
                    let mut s = String::new();
                    let _ = rq.as_reader().read_to_string(&mut s);
                    if down.load(Ordering::SeqCst) {
                        reply(rq, 503, &json!({"message": "fake node down"}));
                        continue;
                    }
                    let body: Value = serde_json::from_str(&s).unwrap_or(json!({}));
                    let path = rq.url().to_string();
                    let t = tip.load(Ordering::SeqCst);
                    match path.as_str() {
                        "/core/stream/transactions" => {
                            st.fetch_add(1, Ordering::SeqCst);
                            let from = body["from_state_version"].as_u64().unwrap_or(1);
                            let limit = body["limit"].as_u64().unwrap_or(1000);
                            let k = ledger.txs.partition_point(|x| sv_of(x) < from);
                            let txs: Vec<&Value> = ledger.txs[k..].iter().take_while(|x| sv_of(x) <= t && sv_of(x) < from + limit).collect();
                            reply(rq, 200, &json!({"transactions": txs, "count": txs.len()}));
                        }
                        "/core/status/network-status" => reply(rq, 200, &json!({"current_state_identifier": {"state_version": t}})),
                        "/core/status/network-configuration" => reply(rq, 200, &json!({"network_id": 2, "network": "stokenet", "well_known_addresses": {}})),
                        "/core/transaction/status" => {
                            sc.fetch_add(1, Ordering::SeqCst);
                            let h = body["intent_hash"].as_str().unwrap_or("");
                            let tx = ledger.txs.iter().find(|x| intent_of(x).as_deref() == Some(h) && sv_of(x) <= t);
                            let v = match tx {
                                Some(x) => {
                                    let st = if x["receipt"]["status"] == "Succeeded" { "CommittedSuccess" } else { "CommittedFailure" };
                                    json!({"intent_status": st, "status_description": "committed", "known_payloads": [{"payload_hash_bech32m":
                                        x["ledger_transaction"]["notarized_transaction"]["hash_bech32m"], "status": st, "state_version": sv_of(x)}]})
                                }
                                None if rej.lock().unwrap().contains(h) => json!({"intent_status": "PermanentRejection", "status_description": "rejected",
                                    "known_payloads": [{"payload_hash_bech32m": "x", "status": "PermanentlyRejected", "error_message": "rejected"}],
                                    "invalid_from_epoch": 1}),
                                None => json!({"intent_status": "NotSeen", "status_description": "not seen", "known_payloads": []}),
                            };
                            reply(rq, 200, &v);
                        }
                        "/core/transaction/receipt" => {
                            let h = body["intent_hash"].as_str().unwrap_or("");
                            match ledger.txs.iter().find(|x| intent_of(x).as_deref() == Some(h) && sv_of(x) <= t) {
                                Some(x) => reply(rq, 200, &json!({"committed": x})),
                                None => reply(rq, 404, &json!({"message": "not found"})),
                            }
                        }
                        p if p.starts_with("/engine-state") => {
                            let key = format!("{p} {}", canon(&body));
                            match ledger.engine.get(&key) {
                                Some((c, v)) => reply(rq, *c, v),
                                None => reply(rq, 404, &json!({"message": format!("fake: no recorded answer for {key}")})),
                            }
                        }
                        _ => reply(rq, 404, &json!({"message": "fake: unknown path"})),
                    }
                }
            });
        }
        f
    }

    pub fn core(&self) -> String {
        format!("http://127.0.0.1:{}/core", self.port)
    }

    pub fn engine(&self) -> String {
        format!("http://127.0.0.1:{}/engine-state", self.port)
    }
}

pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

pub fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("gl-test-{name}-{}-{}", std::process::id(), Instant::now().elapsed().as_nanos()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

pub struct Gl {
    pub dir: PathBuf,
    pub port: u16,
    pub child: Option<Child>,
    agent: ureq::Agent,
}

impl Drop for Gl {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

pub struct Resp {
    pub code: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Resp {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    pub fn header(&self, k: &str) -> Option<&str> {
        self.headers.iter().find(|(a, _)| a.eq_ignore_ascii_case(k)).map(|(_, v)| v.as_str())
    }
}

/// A periscope config for the fake node.
pub fn config(fake: &Fake, port: u16, comps: Value, start: u64, extra: Value) -> Value {
    let mut c = json!({"core_api": fake.core(), "engine_state_api": fake.engine(), "listen": format!("127.0.0.1:{port}"),
        "data_dir": "data", "start_state_version": start, "lookback_versions": 300, "poll_ms": 10, "components": comps,
        "health_max_tip_age_ms": 1_000_000_000_000u64});
    for (k, v) in extra.as_object().unwrap() {
        c[k] = v.clone();
    }
    c
}

impl Gl {
    pub fn start(dir: &Path, cfg: &Value) -> Gl {
        std::fs::write(dir.join("config.json"), serde_json::to_string_pretty(cfg).unwrap()).unwrap();
        let port: u16 = cfg["listen"].as_str().unwrap().rsplit(':').next().unwrap().parse().unwrap();
        let log = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("stderr.log")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_periscope")).arg(dir.join("config.json")).stdout(Stdio::null()).stderr(log).spawn().unwrap();
        let g = Gl { dir: dir.to_path_buf(), port, child: Some(child), agent: ureq::AgentBuilder::new().timeout(Duration::from_secs(30)).build() };
        let t0 = Instant::now();
        while g.try_get("/lite/health").is_none() {
            assert!(t0.elapsed() < Duration::from_secs(20), "periscope did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        g
    }

    fn try_get(&self, path: &str) -> Option<Resp> {
        let r = self.agent.get(&format!("http://127.0.0.1:{}{path}", self.port)).call();
        Self::resp(r).ok()
    }

    fn resp(r: Result<ureq::Response, ureq::Error>) -> Result<Resp, String> {
        let r = match r {
            Ok(r) => r,
            Err(ureq::Error::Status(_, r)) => r,
            Err(e) => return Err(e.to_string()),
        };
        let code = r.status();
        let headers = r.headers_names().iter().map(|k| (k.clone(), r.header(k).unwrap_or("").to_string())).collect();
        let mut body = vec![];
        r.into_reader().read_to_end(&mut body).map_err(|e| e.to_string())?;
        Ok(Resp { code, headers, body })
    }

    pub fn get(&self, path: &str) -> Resp {
        self.try_get(path).unwrap()
    }

    pub fn post(&self, path: &str, body: &Value) -> Resp {
        Self::resp(self.agent.post(&format!("http://127.0.0.1:{}{path}", self.port)).send_json(body)).unwrap()
    }

    pub fn health(&self) -> Value {
        self.get("/lite/health").json()
    }

    pub fn wait_until(&self, what: &str, timeout: Duration, f: impl Fn(&Value) -> bool) -> Value {
        let t0 = Instant::now();
        loop {
            let h = self.health();
            if f(&h) {
                return h;
            }
            assert!(t0.elapsed() < timeout, "timeout waiting for {what}: {h}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn wait_indexed(&self, sv: u64) -> Value {
        self.wait_until(&format!("indexed {sv}"), Duration::from_secs(60), |h| h["indexed_state_version"].as_u64().unwrap_or(0) >= sv)
    }

    pub fn kill9(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// Every page of a stream query (Asc), concatenated raw bytes of each page and the items.
    pub fn pages(&self, mut q: Value) -> (Vec<Vec<u8>>, Vec<Value>) {
        let mut pages = vec![];
        let mut items = vec![];
        q["order"] = json!("Asc");
        loop {
            let r = self.post("/stream/transactions", &q);
            assert_eq!(r.code, 200, "{}", String::from_utf8_lossy(&r.body));
            let v = r.json();
            items.extend(v["items"].as_array().unwrap().iter().cloned());
            pages.push(r.body);
            match v["next_cursor"].as_str() {
                Some(c) => q["cursor"] = json!(c),
                None => return (pages, items),
            }
        }
    }
}

/// The pages of every component × filter kind, as the cross-check reads them (events; `raw_hex` with the affected filter),
/// pinned at `at`.
pub fn all_pages(g: &Gl, comps: &[&str], at: u64) -> Vec<(String, Vec<Vec<u8>>)> {
    let mut out = vec![];
    for c in comps {
        for (kind, q) in [("emitter", json!({"event_global_emitters_filter": [c], "opt_ins": {"receipt_events": true}})),
            ("affected", json!({"affected_global_entities_filter": [c], "opt_ins": {"receipt_events": true, "raw_hex": true, "receipt_fee_summary": true}}))] {
            let mut q = q;
            q["at_ledger_state"] = json!({"state_version": at});
            q["limit_per_page"] = json!(7);
            out.push((format!("{kind}:{c}"), g.pages(q).0));
        }
    }
    out
}

/// index.jsonl without the fields that legitimately differ between two runs (indexing time, raw.bin offsets), with
/// the payload bytes resolved.
pub fn canonical_index(dir: &Path) -> Vec<String> {
    let raw = std::fs::read(dir.join("data/raw.bin")).unwrap_or_default();
    std::fs::read_to_string(dir.join("data/index.jsonl")).unwrap().lines().map(|l| {
        let mut v: Value = serde_json::from_str(l).unwrap();
        let payload = v["raw"].as_array().map(|a| {
            let (o, n) = (a[0].as_u64().unwrap() as usize, a[1].as_u64().unwrap() as usize);
            hex_of(&raw[o..o + n])
        });
        let o = v.as_object_mut().unwrap();
        o.remove("indexed_ms");
        o.insert("raw".into(), json!(payload));
        v.to_string()
    }).collect()
}

pub fn hex_of(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
