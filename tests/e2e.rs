//! End-to-end tests of the periscope binary against a fake node. Fixtures are recorded slices of Stokenet
//! (`tools/record_fixtures.py`, public data) plus synthetic ledgers for the epoch rules.
mod common;
use common::*;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const OATH: &[&str] = &[RL, DEB, XL, VCRL, VCXL];

fn oath_fake(tip: Option<u64>) -> (Fake, Value) {
    let fx = fixture("oath");
    let l = Ledger::from_fixture(&fx);
    let t = tip.unwrap_or(l.last());
    (Fake::start(l, t), fx)
}

fn range(fx: &Value) -> (u64, u64) {
    (fx["range"][0].as_u64().unwrap(), fx["range"][1].as_u64().unwrap())
}

/// Fields compared by the cross-check, plus raw_hex and the receipt (status, events).
fn diffs(ours: &[Value], theirs: &[Value]) -> Vec<String> {
    let mut d = vec![];
    let key = |v: &Value| v["state_version"].as_u64().unwrap();
    let a: std::collections::BTreeMap<u64, &Value> = ours.iter().map(|v| (key(v), v)).collect();
    let b: std::collections::BTreeMap<u64, &Value> = theirs.iter().map(|v| (key(v), v)).collect();
    for (sv, x) in &a {
        let Some(y) = b.get(sv) else {
            d.push(format!("{sv}: only in periscope"));
            continue;
        };
        for f in ["state_version", "epoch", "round", "round_timestamp", "transaction_status", "fee_paid", "confirmed_at", "payload_hash", "intent_hash"] {
            if x[f] != y[f] {
                d.push(format!("{sv}: {f} {} vs {}", x[f], y[f]));
            }
        }
        if y.get("raw_hex").is_some() && x["raw_hex"] != y["raw_hex"] {
            d.push(format!("{sv}: raw_hex"));
        }
        if x["receipt"]["status"] != y["receipt"]["status"] {
            d.push(format!("{sv}: receipt.status"));
        }
        if x["receipt"]["events"] != y["receipt"]["events"] {
            d.push(format!("{sv}: receipt.events"));
        }
    }
    for sv in b.keys().filter(|s| !a.contains_key(s)) {
        d.push(format!("{sv}: only in public"));
    }
    d
}

fn stream_items(g: &Gl, filter: Value, at: u64) -> Vec<Value> {
    let mut q = filter;
    q["at_ledger_state"] = json!({"state_version": at});
    q["opt_ins"] = json!({"receipt_events": true, "raw_hex": true});
    g.pages(q).1
}

/// The index of a recorded slice equals the public Gateway's stream for every component and both filters: fields,
/// events (programmatic JSON with the schema; regression: `element_name`), raw payloads.
#[test]
fn fixture_stream_equals_public_gateway() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let d = tmpdir("public");
    let g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(to);
    let mut total = 0;
    for c in OATH {
        for kind in ["emitter", "affected"] {
            let f = if kind == "emitter" { json!({"event_global_emitters_filter": [c]}) } else { json!({"affected_global_entities_filter": [c]}) };
            let ours = stream_items(&g, f, to);
            let theirs = fx["public"][c][kind].as_array().unwrap();
            let dd = diffs(&ours, theirs);
            assert!(dd.is_empty(), "{kind} {c}: {dd:?}");
            total += ours.len();
        }
    }
    assert!(total > 100, "{total}");
}

/// Events whose data holds lists of a named type (DecisionEngine 0.4 `ResponseSubmitted`): sbor 1.4.0 adds
/// `element_name` to them and the public Gateway does not.
#[test]
fn named_type_lists_equal_public_gateway() {
    let fx = fixture("named");
    let l = Ledger::from_fixture(&fx);
    let last = l.last();
    let fake = Fake::start(l, last);
    let (from, to) = range(&fx);
    let c = fx["components"][0].as_str().unwrap().to_string();
    let d = tmpdir("named");
    let g = Gl::start(&d, &config(&fake, free_port(), json!([c]), from, json!({})));
    g.wait_indexed(to);
    let ours = stream_items(&g, json!({"event_global_emitters_filter": [c]}), to);
    let theirs = fx["public"][&c]["emitter"].as_array().unwrap();
    assert!(ours.len() > 10);
    let dd = diffs(&ours, theirs);
    assert!(dd.is_empty(), "{dd:?}");
    assert!(!String::from_utf8(g.post("/stream/transactions", &json!({"event_global_emitters_filter": [c], "opt_ins": {"receipt_events": true}})).body)
        .unwrap().contains("element_name"));
}

/// AND semantics of the Gateway's filters (regression: an OR filter). Two components in the same filter return only
/// the transactions that both match, which the public Gateway's per-component lists give as an intersection.
#[test]
fn filters_are_and() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let d = tmpdir("and");
    let g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(to);
    let svs = |c: &str, k: &str| -> std::collections::BTreeSet<u64> {
        fx["public"][c][k].as_array().unwrap().iter().map(|i| i["state_version"].as_u64().unwrap()).collect()
    };
    let mut checked_nonempty = false;
    let mut checked_strict = false;
    for (a, b) in [(RL, VCRL), (XL, VCXL), (RL, DEB), (DEB, XL)] {
        for (k, fk) in [("emitter", "event_global_emitters_filter"), ("affected", "affected_global_entities_filter")] {
            let want: Vec<u64> = svs(a, k).intersection(&svs(b, k)).copied().collect();
            let got: Vec<u64> = stream_items(&g, json!({fk: [a, b]}), to).iter().map(|i| i["state_version"].as_u64().unwrap()).collect();
            assert_eq!(got, want, "{k} {a} AND {b}");
            checked_nonempty |= !want.is_empty();
            checked_strict |= want.len() < svs(a, k).union(&svs(b, k)).count();
        }
    }
    assert!(checked_strict, "the fixture must have pairs where AND differs from OR");
    let _ = checked_nonempty;
}

/// A failed transaction that only references a component (manifest) is indexed but neither "affected" nor "emitted"
/// by it, as in the Gateway.
#[test]
fn failed_transaction_is_not_affected() {
    let fx = fixture("failed");
    let l = Ledger::from_fixture(&fx);
    let last = l.last();
    let fake = Fake::start(l, last);
    let (from, to) = range(&fx);
    let d = tmpdir("failed");
    let g = Gl::start(&d, &config(&fake, free_port(), json!([DE03]), from, json!({})));
    let h = g.wait_indexed(to);
    for kind in ["emitter", "affected"] {
        let f = if kind == "emitter" { json!({"event_global_emitters_filter": [DE03]}) } else { json!({"affected_global_entities_filter": [DE03]}) };
        let ours = stream_items(&g, f, to);
        let dd = diffs(&ours, fx["public"][DE03][kind].as_array().unwrap());
        assert!(dd.is_empty(), "{kind}: {dd:?}");
        assert!(ours.iter().all(|i| i["transaction_status"] == "CommittedSuccess"));
    }
    // the failed transactions are in the index (manifest reference), only not served for these filters
    let idx = std::fs::read_to_string(d.join("data/index.jsonl")).unwrap();
    assert!(idx.contains("CommittedFailure"), "items: {}", h["items"]);
}

/// Restart after kill -9 in the middle of the slice: the final index serves the same pages as a run without the kill.
#[test]
fn resumes_after_kill_9() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let clean = tmpdir("clean");
    let g = Gl::start(&clean, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(to);
    let want = all_pages(&g, OATH, to);
    drop(g);
    let (fake2, _) = oath_fake(Some(from + 1500));
    let d = tmpdir("kill9");
    let port = free_port();
    let cfg = config(&fake2, port, json!(OATH), from, json!({}));
    let mut g = Gl::start(&d, &cfg);
    g.wait_indexed(from + 1500);
    // kill while it is reading the rest
    fake2.tip.store(to, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(30));
    g.kill9();
    let g = Gl::start(&d, &cfg);
    g.wait_indexed(to);
    assert!(all_pages(&g, OATH, to) == want, "pages differ after kill -9");
    assert_eq!(canonical_index(&d), canonical_index(&clean));
}

/// A corrupt line in the middle of index.jsonl, a truncated last line, and raw.bin shorter than the cursor: the index
/// loads without a panic, rolls back to the last good item and ends up equal to a clean one.
#[test]
fn recovers_from_corrupt_files() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let clean = tmpdir("clean2");
    let port = free_port();
    let cfg = config(&fake, port, json!(OATH), from, json!({}));
    let mut g = Gl::start(&clean, &cfg);
    g.wait_indexed(to);
    let want = all_pages(&g, OATH, to);
    g.kill9();
    let idx = std::fs::read_to_string(clean.join("data/index.jsonl")).unwrap();
    let lines: Vec<&str> = idx.lines().collect();
    assert!(lines.len() > 20);
    // (1) a line in the middle cut in half
    let mut bad = String::new();
    for (k, l) in lines.iter().enumerate() {
        bad.push_str(if k == lines.len() / 2 { &l[..l.len() / 2] } else { l });
        bad.push('\n');
    }
    // (2) and a truncated tail
    bad.push_str("{\"state_version\": 1");
    std::fs::write(clean.join("data/index.jsonl"), &bad).unwrap();
    let mut g = Gl::start(&clean, &cfg);
    g.wait_indexed(to);
    assert!(all_pages(&g, OATH, to) == want, "pages differ after a corrupt line");
    let log = std::fs::read_to_string(clean.join("data/indexer.jsonl")).unwrap();
    assert!(log.contains("corrupt_index") && log.contains("roll back"), "{log}");
    g.kill9();
    // (3) raw.bin cut short
    let raw = std::fs::metadata(clean.join("data/raw.bin")).unwrap().len();
    let f = std::fs::OpenOptions::new().write(true).open(clean.join("data/raw.bin")).unwrap();
    f.set_len(raw * 2 / 3).unwrap();
    drop(f);
    let g = Gl::start(&clean, &cfg);
    g.wait_indexed(to);
    assert!(all_pages(&g, OATH, to) == want, "pages differ after raw.bin was cut");
}

/// A component added at runtime (config.json rewritten, no restart) is backfilled; meanwhile its stream answers 503
/// with Retry-After; at the end the index is the one a full rebuild gives, byte for byte (but indexing times).
#[test]
fn hot_added_component_equals_full_rebuild() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    // full rebuild with every component
    let full = tmpdir("full");
    let g = Gl::start(&full, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(to);
    let want = all_pages(&g, OATH, to);
    drop(g);
    // start with RL only, then add the rest
    let d = tmpdir("hot");
    let port = free_port();
    let mut cfg = config(&fake, port, json!([RL]), from, json!({"backfill_batches_per_sec": 1.0}));
    let g = Gl::start(&d, &cfg);
    g.wait_indexed(to);
    std::thread::sleep(Duration::from_millis(1100)); // a different mtime
    cfg["components"] = json!(OATH);
    std::fs::write(d.join("config.json"), serde_json::to_string_pretty(&cfg).unwrap()).unwrap();
    g.wait_until("backfill starts", Duration::from_secs(10), |h| h["component_state"][DEB]["state"] == "backfilling");
    let r = g.post("/stream/transactions", &json!({"event_global_emitters_filter": [DEB]}));
    assert_eq!(r.code, 503);
    assert!(r.header("Retry-After").is_some());
    // the component already indexed keeps answering during the backfill
    assert_eq!(g.post("/stream/transactions", &json!({"event_global_emitters_filter": [RL]})).code, 200);
    g.wait_until("backfill done", Duration::from_secs(60), |h| OATH.iter().all(|c| h["component_state"][c]["state"] == "ready"));
    assert!(all_pages(&g, OATH, to) == want, "hot-added pages differ from a full rebuild");
    assert_eq!(canonical_index(&d), canonical_index(&full));
    // and it survives a restart as is
    drop(g);
    let g = Gl::start(&d, &cfg);
    g.wait_indexed(to);
    assert!(all_pages(&g, OATH, to) == want);
}

/// A format 2 index (raw_hex inside each line, one start for every component) is converted at start, without reading
/// the chain again, and serves the same pages.
#[test]
fn converts_format_2() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let d = tmpdir("v3");
    let port = free_port();
    let cfg = config(&fake, port, json!(OATH), from, json!({}));
    let mut g = Gl::start(&d, &cfg);
    g.wait_indexed(to);
    let want = all_pages(&g, OATH, to);
    g.kill9();
    // build the format 2 files from the format 3 ones
    let raw = std::fs::read(d.join("data/raw.bin")).unwrap();
    let mut v2 = String::new();
    for l in std::fs::read_to_string(d.join("data/index.jsonl")).unwrap().lines() {
        let v: Value = serde_json::from_str(l).unwrap();
        let mut item = v["item"].clone();
        if let Some(a) = v["raw"].as_array() {
            let (o, n) = (a[0].as_u64().unwrap() as usize, a[1].as_u64().unwrap() as usize);
            item["raw_hex"] = json!(hex_of(&raw[o..o + n]));
        }
        v2.push_str(&json!({"state_version": v["state_version"], "emitters": v["emitters"], "affected": v["affected"],
            "confirmed_ms": v["confirmed_ms"], "indexed_ms": v["indexed_ms"], "item": item}).to_string());
        v2.push('\n');
    }
    let c3: Value = serde_json::from_str(&std::fs::read_to_string(d.join("data/cursor.json")).unwrap()).unwrap();
    let c2 = json!({"state_version": c3["state_version"], "epoch": c3["epoch"], "round": c3["round"], "timestamp_ms": c3["timestamp_ms"],
        "components": OATH, "start": from, "format": 2});
    std::fs::write(d.join("data/index.jsonl"), v2).unwrap();
    std::fs::write(d.join("data/cursor.json"), c2.to_string()).unwrap();
    std::fs::remove_file(d.join("data/raw.bin")).unwrap();
    let calls = fake.stream_calls.load(Ordering::SeqCst);
    let g = Gl::start(&d, &cfg);
    g.wait_indexed(to);
    assert!(all_pages(&g, OATH, to) == want, "pages differ after the conversion");
    // no stream re-read beyond the tip polls (each poll is one empty call)
    std::thread::sleep(Duration::from_millis(100));
    let log = std::fs::read_to_string(d.join("data/indexer.jsonl")).unwrap();
    assert!(log.contains("converted_format2"), "{log}");
    assert!(!log.contains("fresh_index\",\"reason\":\"format"), "{log}");
    let _ = calls;
}

/// `lite_wait_ms` on /transaction/status: returns ≤ 60 ms after the transaction is in the index; a rejection does not
/// cost a loop of node queries; over `max_waits` the answer is immediate.
#[test]
fn status_waits_for_commit_and_index() {
    let (fake, fx) = oath_fake(None);
    let (from, _) = range(&fx);
    let l = Ledger::from_fixture(&fx);
    // a user transaction of RL in the second half of the slice
    let tx = l.txs.iter().filter(|t| sv_of(t) > from + 1500).find(|t| intent_of(t).is_some() && t.to_string().contains(RL)).unwrap();
    let (h, sv) = (intent_of(tx).unwrap(), sv_of(tx));
    fake.tip.store(sv - 1, Ordering::SeqCst);
    let d = tmpdir("wait");
    let g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({"max_waits": 2})));
    g.wait_indexed(sv - 1);
    // without lite_wait_ms: answers at once, as the Gateway
    let r = g.post("/transaction/status", &json!({"intent_hash": h}));
    assert_eq!(r.json()["status"], "Unknown");
    let gp = g.port;
    let h2 = h.clone();
    let waiter = std::thread::spawn(move || {
        let a = ureq::AgentBuilder::new().build();
        let r = a.post(&format!("http://127.0.0.1:{gp}/transaction/status")).send_json(json!({"intent_hash": h2, "lite_wait_ms": 5000})).unwrap();
        let v: Value = r.into_json().unwrap();
        (Instant::now(), v)
    });
    std::thread::sleep(Duration::from_millis(300));
    let t_commit = Instant::now();
    fake.tip.store(sv, Ordering::SeqCst);
    // when the index has it (health polled tightly)
    let t_indexed = loop {
        if g.health()["indexed_state_version"].as_u64().unwrap() >= sv {
            break Instant::now();
        }
    };
    let (t_answer, v) = waiter.join().unwrap();
    assert_eq!(v["status"], "CommittedSuccess");
    assert_eq!(v["lite_index_caught_up"], true);
    assert!(v["ledger_state"]["state_version"].as_u64().unwrap() >= sv);
    let after_index = t_answer.saturating_duration_since(t_indexed);
    let after_commit = t_answer.duration_since(t_commit);
    eprintln!("MEASURED wait: answer {} ms after the node committed, {} ms after the index had it",
        after_commit.as_millis(), after_index.as_millis());
    assert!(after_index <= Duration::from_millis(60), "{after_index:?}");
    // the stream right after Committed finds the transaction (read-your-writes)
    let s = g.post("/stream/transactions", &json!({"affected_global_entities_filter": [RL], "order": "Asc",
        "from_ledger_state": {"state_version": sv}})).json();
    assert_eq!(s["items"][0]["state_version"].as_u64(), Some(sv));

    // a rejected intent: one wait, two node queries, not a loop
    fake.rejected.lock().unwrap().insert("txid_tdx_2_1rejected".into());
    let n0 = fake.status_calls.load(Ordering::SeqCst);
    let t0 = Instant::now();
    let v = g.post("/transaction/status", &json!({"intent_hash": "txid_tdx_2_1rejected", "lite_wait_ms": 3000})).json();
    assert_eq!(v["status"], "Rejected");
    assert!(t0.elapsed() < Duration::from_millis(200), "a permanent rejection answers at once");
    assert_eq!(fake.status_calls.load(Ordering::SeqCst) - n0, 1);
    let n0 = fake.status_calls.load(Ordering::SeqCst);
    let t0 = Instant::now();
    let v = g.post("/transaction/status", &json!({"intent_hash": "txid_tdx_2_1neverseen", "lite_wait_ms": 400})).json();
    assert_eq!(v["status"], "Unknown");
    assert!(t0.elapsed() >= Duration::from_millis(400) && t0.elapsed() < Duration::from_millis(1500));
    assert_eq!(fake.status_calls.load(Ordering::SeqCst) - n0, 2, "one query before and one after the wait");

    // max_waits = 2: the third concurrent wait answers at once with X-Lite-Wait: busy
    let mut hs = vec![];
    for k in 0..2 {
        let gp = g.port;
        hs.push(std::thread::spawn(move || {
            let a = ureq::AgentBuilder::new().build();
            let _ = a.post(&format!("http://127.0.0.1:{gp}/transaction/status")).send_json(json!({"intent_hash": format!("txid_tdx_2_1w{k}"), "lite_wait_ms": 1500}));
        }));
    }
    std::thread::sleep(Duration::from_millis(200));
    let t0 = Instant::now();
    let r = g.post("/transaction/status", &json!({"intent_hash": "txid_tdx_2_1third", "lite_wait_ms": 1500}));
    assert!(t0.elapsed() < Duration::from_millis(300), "{:?}", t0.elapsed());
    assert_eq!(r.header("X-Lite-Wait"), Some("busy"));
    // and plain reads still answer while the waits hold their threads
    assert_eq!(g.post("/status/gateway-status", &json!({})).code, 200);
    for h in hs {
        h.join().unwrap();
    }
}

/// Long-poll of the stream (Asc, `lite_wait_ms`) and SSE: both return the next transaction soon after it is indexed.
#[test]
fn long_poll_and_sse_push() {
    let (fake, fx) = oath_fake(None);
    let (from, _) = range(&fx);
    let l = Ledger::from_fixture(&fx);
    let tx = l.txs.iter().filter(|t| sv_of(t) > from + 1500).find(|t| intent_of(t).is_some() && t.to_string().contains(RL)).unwrap();
    let sv = sv_of(tx);
    fake.tip.store(sv - 1, Ordering::SeqCst);
    let d = tmpdir("push");
    let g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(sv - 1);
    // SSE subscriber from the tip
    let mut sock = std::net::TcpStream::connect(("127.0.0.1", g.port)).unwrap();
    write!(sock, "GET /lite/stream/subscribe?affected={RL}&opt_ins=receipt_events,raw_hex HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut rd = BufReader::new(sock.try_clone().unwrap());
    let mut line = String::new();
    rd.read_line(&mut line).unwrap();
    assert!(line.starts_with("HTTP/1.1 200"), "{line}");
    let (gp, f2) = (g.port, json!({"affected_global_entities_filter": [RL], "order": "Asc", "from_ledger_state": {"state_version": sv - 1},
        "lite_wait_ms": 5000, "opt_ins": {"receipt_events": true, "raw_hex": true}}));
    let poller = std::thread::spawn(move || {
        let a = ureq::AgentBuilder::new().build();
        let v: Value = a.post(&format!("http://127.0.0.1:{gp}/stream/transactions")).send_json(f2).unwrap().into_json().unwrap();
        (Instant::now(), v)
    });
    std::thread::sleep(Duration::from_millis(300));
    let t_commit = Instant::now();
    fake.tip.store(sv, Ordering::SeqCst);
    // read SSE until the transaction event
    let data;
    let mut id = 0;
    loop {
        line.clear();
        rd.read_line(&mut line).unwrap();
        if let Some(x) = line.strip_prefix("id: ") {
            id = x.trim().parse().unwrap();
        }
        if let Some(x) = line.strip_prefix("data: ") {
            data = x.trim_end().to_string();
            break;
        }
    }
    let t_sse = Instant::now();
    let (t_poll, page) = poller.join().unwrap();
    assert_eq!(id, sv);
    assert_eq!(page["items"][0]["state_version"].as_u64(), Some(sv));
    // the SSE data is the stream item, byte for byte
    let item = serde_json::to_string(&page["items"][0]).unwrap();
    assert_eq!(data, item);
    eprintln!("MEASURED push: SSE {} ms, long-poll {} ms after the node committed (fake node, poll_ms 10)",
        t_sse.duration_since(t_commit).as_millis(), t_poll.duration_since(t_commit).as_millis());
    assert!(t_sse.duration_since(t_commit) < Duration::from_millis(500));
    assert!(t_poll.duration_since(t_commit) < Duration::from_millis(500));
    // resume with Last-Event-ID: the next item after it, nothing repeated
    let mut s2 = std::net::TcpStream::connect(("127.0.0.1", g.port)).unwrap();
    write!(s2, "GET /lite/stream/subscribe?affected={RL}&from={from} HTTP/1.1\r\nHost: x\r\nLast-Event-ID: {}\r\n\r\n", sv - 1).unwrap();
    s2.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut r2 = BufReader::new(s2);
    loop {
        line.clear();
        r2.read_line(&mut line).unwrap();
        if let Some(x) = line.strip_prefix("id: ") {
            assert_eq!(x.trim().parse::<u64>().unwrap(), sv);
            break;
        }
    }
}

/// Health that does not lie: with the node stopped, `degraded` (503) within 15 s, `ok` again when it is back.
#[test]
fn health_degrades_when_the_node_stops() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let d = tmpdir("health");
    let g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(to);
    let r = g.get("/lite/health");
    assert_eq!(r.code, 200, "{}", String::from_utf8_lossy(&r.body));
    fake.down.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    let h = g.wait_until("degraded", Duration::from_secs(16), |h| h["status"] != "ok");
    eprintln!("MEASURED health: {} after {} ms with the node down", h["status"], t0.elapsed().as_millis());
    assert!(t0.elapsed() <= Duration::from_secs(15));
    assert_eq!(g.get("/lite/health").code, 503);
    fake.down.store(false, Ordering::SeqCst);
    g.wait_until("ok again", Duration::from_secs(15), |h| h["status"] == "ok");
    // metrics in Prometheus format
    let m = String::from_utf8(g.get("/lite/metrics").body).unwrap();
    assert!(m.contains("gl_indexed_state_version") && m.contains("gl_request_ms_bucket") && m.contains("gl_up 1"));
    // every /lite/ path also answers under /periscope/
    assert_eq!(g.get("/periscope/health").code, 200);
    assert_eq!(g.get("/periscope/health").json()["version"], env!("CARGO_PKG_VERSION"));
    assert!(String::from_utf8(g.get("/periscope/metrics").body).unwrap().contains("gl_up 1"));
    assert_eq!(g.get("/periscope/nothing").code, 405);
}

/// While the indexer is still loading (here: one component has `since_intent` and the node is down from the start, so
/// the indexer waits to resolve it and no component is loaded yet), a configured component answers 503 with
/// Retry-After, not 400; an unknown one is still 400. Regression of 0.2.0: during
/// the ~1 s that loading the converted index took, each client got one 400 "not an indexed component".
#[test]
fn configured_component_is_503_while_loading() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let intent = fx["stream"].as_array().unwrap().iter().find_map(intent_of).expect("a user transaction in the fixture");
    let comps = json!([{"address": RL, "since_intent": intent}, DEB, XL, VCRL, VCXL]);
    fake.down.store(true, Ordering::SeqCst);
    let d = tmpdir("loading503");
    let g = Gl::start(&d, &config(&fake, free_port(), comps, from, json!({})));
    let q = json!({"affected_global_entities_filter": [DEB], "order": "Asc", "limit_per_page": 10});
    let r = g.post("/stream/transactions", &q);
    assert_eq!(r.code, 503, "{}", String::from_utf8_lossy(&r.body));
    assert!(r.header("Retry-After").is_some());
    let unknown = json!({"affected_global_entities_filter": [DE03], "order": "Asc"});
    assert_eq!(g.post("/stream/transactions", &unknown).code, 400);
    fake.down.store(false, Ordering::SeqCst);
    g.wait_indexed(to);
    assert_eq!(g.post("/stream/transactions", &q).code, 200);
}

/// A failure to persist the index kills the process (exit ≠ 0) instead of serving a frozen index.
#[test]
fn persist_failure_exits_nonzero() {
    let (fake, fx) = oath_fake(None);
    let (from, _) = range(&fx);
    let l = Ledger::from_fixture(&fx);
    let first_item = l.txs.iter().find(|t| sv_of(t) >= from && t.to_string().contains(RL) && intent_of(t).is_some()).map(sv_of).unwrap();
    fake.tip.store(first_item - 1, Ordering::SeqCst);
    let d = tmpdir("persist");
    let mut g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(first_item - 1);
    let p = d.join("data/index.jsonl");
    let _ = std::fs::remove_file(&p);
    std::fs::create_dir(&p).unwrap(); // index.jsonl can no longer be opened for appending
    fake.tip.store(first_item + 10, Ordering::SeqCst);
    let mut c = g.child.take().unwrap();
    let t0 = Instant::now();
    let st = loop {
        if let Some(s) = c.try_wait().unwrap() {
            break s;
        }
        assert!(t0.elapsed() < Duration::from_secs(10), "still running");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(!st.success(), "{st:?}");
    let _ = std::fs::remove_dir(&p);
    g.kill9();
}

/// Latency contract (regression of the 40 ms Nagle/delayed-ACK stall): a > 1 KB response on a kept-alive connection
/// takes < 20 ms on localhost.
#[test]
fn latency_contract_large_responses() {
    let (fake, fx) = oath_fake(None);
    let (from, to) = range(&fx);
    let d = tmpdir("nagle");
    let g = Gl::start(&d, &config(&fake, free_port(), json!(OATH), from, json!({})));
    g.wait_indexed(to);
    let q = json!({"affected_global_entities_filter": [RL], "order": "Desc", "limit_per_page": 10, "opt_ins": {"receipt_events": true}});
    let mut sock = std::net::TcpStream::connect(("127.0.0.1", g.port)).unwrap();
    // the client sends each request in one write, without Nagle: only the server's way of writing is under test
    sock.set_nodelay(true).unwrap();
    let body = q.to_string();
    let mut worst = Duration::ZERO;
    let mut sizes = 0;
    let mut rd = BufReader::new(sock.try_clone().unwrap());
    for _ in 0..30 {
        let t0 = Instant::now();
        let rq = format!("POST /stream/transactions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        sock.write_all(rq.as_bytes()).unwrap();
        let mut len = 0usize;
        let mut line = String::new();
        loop {
            line.clear();
            rd.read_line(&mut line).unwrap();
            if line == "\r\n" {
                break;
            }
            if let Some(x) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                len = x.trim().parse().unwrap();
            }
        }
        let mut buf = vec![0u8; len];
        std::io::Read::read_exact(&mut rd, &mut buf).unwrap();
        worst = worst.max(t0.elapsed());
        sizes = len;
    }
    eprintln!("MEASURED latency contract: worst {} us for {sizes} B", worst.as_micros());
    assert!(sizes > 1024);
    assert!(worst < Duration::from_millis(20), "{worst:?}");
}

// ---------------------------------------------------------------------------------------------------------------
// Synthetic ledgers: the epoch rules of the Gateway

fn user_tx(sv: u64, comp: &str, n: u64) -> Value {
    json!({"resultant_state_identifiers": {"state_version": sv}, "proposer_timestamp_ms": 1_798_000_000_000i64 + sv as i64 * 1000,
        "ledger_transaction": {"type": "User", "notarized_transaction": {"hash_bech32m": format!("notarizedtransaction_tdx_2_1s{n}"),
            "payload_hex": "00", "signed_intent": {"intent": {"hash_bech32m": format!("txid_tdx_2_1s{n}")}}}},
        "receipt": {"status": "Succeeded", "fee_summary": {"xrd_total_execution_cost": "0.1"},
            "state_updates": {"created_substates": [], "updated_substates": [{"substate_id": {"entity_type": "GlobalGenericComponent", "entity_address": comp}}],
                "deleted_substates": [], "new_global_entities": []},
            // a well-known type (String "abc"): no schema needed
            "events": [{"type": {"name": "E", "emitter": {"type": "Method", "entity": {"is_global": true, "entity_address": comp, "entity_type": "GlobalGenericComponent"}, "object_module_id": "Main"},
                "type_reference": {"full_type_id": {"local_type_id": {"kind": "WellKnown", "id": 12}}}}, "data": {"hex": "5c0c03616263"}}]}})
}

fn round_tx(sv: u64, epoch: u64, round: u64, next_epoch: Option<u64>) -> Value {
    let mut r = json!({"status": "Succeeded"});
    if let Some(e) = next_epoch {
        r["next_epoch"] = json!({"epoch": e});
    }
    json!({"resultant_state_identifiers": {"state_version": sv}, "proposer_timestamp_ms": 1_798_000_000_000i64 + sv as i64 * 1000,
        "ledger_transaction": {"type": "RoundUpdate", "round_update_transaction": {"epoch": epoch, "round_in_epoch": round}}, "receipt": r})
}

/// Before the first round update the Gateway reports epoch 1, round 0 (genesis); after the round update that ends an
/// epoch it keeps the old epoch and round until the next round update.
#[test]
fn epoch_rules_of_the_gateway() {
    let c = RL;
    let txs = vec![user_tx(1, c, 1), round_tx(2, 5, 1, None), user_tx(3, c, 3), round_tx(4, 5, 2, Some(6)), user_tx(5, c, 5),
        round_tx(6, 6, 1, None), user_tx(7, c, 7)];
    let fake = Fake::start(Ledger { txs, engine: Default::default() }, 7);
    let d = tmpdir("epoch");
    let g = Gl::start(&d, &config(&fake, free_port(), json!([c]), 1, json!({})));
    g.wait_indexed(7);
    let items = g.pages(json!({"affected_global_entities_filter": [c]})).1;
    let er: Vec<(u64, u64, u64)> = items.iter().map(|i| (i["state_version"].as_u64().unwrap(), i["epoch"].as_u64().unwrap(), i["round"].as_u64().unwrap())).collect();
    assert_eq!(er, vec![(1, 1, 0), (3, 5, 1), (5, 5, 2), (7, 6, 1)]);
}
