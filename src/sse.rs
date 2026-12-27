//! `GET /lite/stream/subscribe`: the filtered stream pushed as Server-Sent Events.
//!
//! Query: `affected=<c>[,<c>…]` and/or `emitters=<c>[,<c>…]` (the same AND semantics as the stream's filters), `from=<sv>`
//! (first state version to send; default: the next one indexed), `opt_ins=receipt_events,raw_hex,receipt_fee_summary`
//! and `ledger=1` (also an `event: ledger` each time the index moves). `Last-Event-ID` resumes after that state version.
//!
//! Each transaction is `id: <state_version>` / `event: transaction` / `data: <the stream item, byte for byte>`. A
//! comment line every 15 s keeps proxies and dead clients in check. One thread per subscriber, `max_sse_subscribers`
//! at most (503 beyond). The response is written straight on the socket (tiny_http's chunked encoder buffers 8 KB),
//! with `Connection: close`.
use crate::api::{Api, Filter, STREAM_OPT_INS};
use crate::index::now_ms;
use serde_json::json;
use std::collections::BTreeSet;
use std::io::Write;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn query(url: &str) -> Vec<(String, String)> {
    let q = url.split_once('?').map(|x| x.1).unwrap_or("");
    q.split('&').filter(|s| !s.is_empty()).map(|kv| {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        (k.to_string(), v.replace("%2C", ",").replace("%2c", ","))
    }).collect()
}

struct Sub {
    filter: Filter,
    next: u64,
    events: bool,
    fees: bool,
    raw: bool,
    ledger: bool,
}

fn parse(api: &Api, rq: &tiny_http::Request) -> Result<Sub, crate::api::Reply> {
    let q = query(rq.url());
    let get = |k: &str| q.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone());
    let list = |k: &str| get(k).map(|v| v.split(',').filter(|s| !s.is_empty()).map(String::from).collect::<BTreeSet<String>>()).filter(|s| !s.is_empty());
    for (k, _) in &q {
        if !["affected", "emitters", "from", "opt_ins", "ledger"].contains(&k.as_str()) {
            return Err(crate::api::bad(format!("periscope: subscribe parameter {k} is not supported")));
        }
    }
    let filter = api.filter(list("emitters"), list("affected"))?;
    let opts = list("opt_ins").unwrap_or_default();
    if let Some(o) = opts.iter().find(|o| !STREAM_OPT_INS.contains(&o.as_str())) {
        return Err(crate::api::bad(format!("periscope: opt-in {o} is not supported")));
    }
    let last_id = rq.headers().iter().find(|h| h.field.equiv("Last-Event-ID")).and_then(|h| h.value.as_str().trim().parse::<u64>().ok());
    let from = match (last_id, get("from")) {
        (Some(id), _) => Some(id + 1),
        (None, Some(f)) => Some(f.parse::<u64>().map_err(|_| crate::api::bad("bad from"))?),
        (None, None) => None,
    };
    let tip = api.store.index.read().unwrap().ledger.state_version;
    Ok(Sub { filter, next: from.unwrap_or(tip + 1), events: opts.contains("receipt_events"), fees: opts.contains("receipt_fee_summary"),
        raw: opts.contains("raw_hex"), ledger: get("ledger").is_some_and(|v| v == "1" || v == "true") })
}

/// Takes the request off the worker: on success the subscription runs on its own thread.
pub fn subscribe(api: Arc<Api>, rq: tiny_http::Request) -> Option<crate::api::Reply> {
    let sub = match parse(&api, &rq) {
        Ok(s) => s,
        Err(r) => {
            crate::respond(rq, r);
            return None;
        }
    };
    if api.sse.fetch_add(1, Ordering::SeqCst) >= api.cfg.max_sse {
        api.sse.fetch_sub(1, Ordering::SeqCst);
        api.store.metrics.sse_rejected.fetch_add(1, Ordering::Relaxed);
        crate::respond(rq, crate::api::Reply::json(503, json!({"message": "periscope: too many subscribers", "code": 503})));
        return None;
    }
    std::thread::spawn(move || {
        let w = rq.into_writer();
        let _ = run(&api, sub, w);
        api.sse.fetch_sub(1, Ordering::SeqCst);
    });
    None
}

fn run(api: &Api, mut s: Sub, mut w: Box<dyn Write + Send>) -> std::io::Result<()> {
    w.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\nX-Accel-Buffering: no\r\n\r\n")?;
    w.write_all(format!(": periscope {} from {}\n\n", env!("CARGO_PKG_VERSION"), s.next).as_bytes())?;
    w.flush()?;
    let mut last_tip = 0u64;
    let mut last_write = Instant::now();
    loop {
        let seq = api.store.notify.seq();
        let (sel, tip, ledger) = {
            let ix = api.store.index.read().unwrap();
            let k = ix.lower_bound(s.next);
            let sel: Vec<_> = ix.items[k..].iter().filter(|i| s.filter.ok(i)).take(100).cloned().collect();
            (sel, ix.ledger.state_version, ix.ledger.json())
        };
        let mut buf = Vec::new();
        for i in &sel {
            buf.extend_from_slice(format!("id: {}\nevent: transaction\ndata: ", i.state_version).as_bytes());
            let raw = if s.raw { api.store.raw_hex(i) } else { None };
            i.write_json(&mut buf, s.events, s.fees, raw.as_deref());
            buf.extend_from_slice(b"\n\n");
        }
        let full = sel.len() == 100;
        s.next = match sel.last() {
            Some(i) if full => i.state_version + 1,
            _ => s.next.max(tip + 1),
        };
        if s.ledger && tip != last_tip {
            buf.extend_from_slice(format!("event: ledger\ndata: {ledger}\n\n").as_bytes());
        }
        last_tip = tip;
        if !buf.is_empty() {
            w.write_all(&buf)?;
            w.flush()?;
            last_write = Instant::now();
        }
        if full {
            continue;
        }
        api.store.notify.wait(seq, Instant::now() + Duration::from_secs(15).saturating_sub(last_write.elapsed()));
        if last_write.elapsed() >= Duration::from_secs(15) {
            w.write_all(format!(": keepalive {} {}\n\n", now_ms(), tip).as_bytes())?;
            w.flush()?;
            last_write = Instant::now();
        }
    }
}
