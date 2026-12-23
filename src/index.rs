//! The index: committed user transactions that emitted events from the configured components (directly or from an
//! entity they own), in the Gateway's format, plus the ledger state up to which the stream has been read.
//! Persistence: `index.jsonl` (one indexed transaction per line, appended) and `cursor.json` (written after each
//! batch, with the component set and start it was built with). On restart, lines past the cursor are dropped and read
//! again; if config.json adds a component or lowers the start, the whole stream is read again (old files kept).
use crate::core::{Node, NETWORK};
use crate::decode::{base_item, iso_ms, Decoder};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct Item {
    pub state_version: u64,
    /// Global emitters of the transaction's events.
    pub emitters: BTreeSet<String>,
    /// The Gateway item with `receipt.status` and `receipt.events`.
    pub item: Value,
    pub confirmed_ms: i64,
    pub indexed_ms: i64,
}

#[derive(Clone, Default)]
pub struct Ledger {
    /// Last state version read from the Core API stream (all transactions up to it are indexed).
    pub state_version: u64,
    pub epoch: u64,
    pub round: u64,
    pub timestamp_ms: i64,
}

impl Ledger {
    pub fn json(&self) -> Value {
        json!({"network": NETWORK, "state_version": self.state_version, "proposer_round_timestamp": iso_ms(self.timestamp_ms),
            "epoch": self.epoch, "round": self.round})
    }
}

#[derive(Default)]
pub struct Index {
    pub items: Vec<Item>,
    pub ledger: Ledger,
    pub node_tip: u64,
    pub started: bool,
}

pub type Shared = Arc<RwLock<Index>>;

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64
}

pub struct Indexer {
    pub node: Node,
    pub decoder: Arc<Decoder>,
    pub components: BTreeSet<String>,
    pub start: u64,
    pub dir: PathBuf,
    pub index: Shared,
}

impl Indexer {
    fn log(&self, v: Value) {
        let mut f = OpenOptions::new().create(true).append(true).open(self.dir.join("indexer.jsonl")).unwrap();
        writeln!(f, "{}", json!({"t": now_ms(), "e": v})).unwrap();
    }

    /// Loads the persisted index; returns the next state version to read.
    pub fn load(&self) -> u64 {
        let mut cur: Value = fs::read_to_string(self.dir.join("cursor.json")).ok().and_then(|s| serde_json::from_str(&s).ok()).unwrap_or(json!({}));
        if cur["state_version"].as_u64().is_some() {
            // The index only holds the transactions of the components it was built with: a component added to
            // config.json (or an earlier start) needs the stream read again from the start, or the new component's
            // history would be served as an empty list that looks correct. Cursors written before the set was
            // recorded count as stale. The old files are kept, renamed.
            let built: Option<BTreeSet<String>> = cur["components"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect());
            let built_start = cur["start"].as_u64();
            let stale = match (&built, built_start) {
                (Some(b), Some(s0)) => !self.components.is_subset(b) || self.start < s0,
                _ => true,
            };
            if stale {
                let tag = now_ms();
                for f in ["index.jsonl", "cursor.json"] {
                    let p = self.dir.join(f);
                    if p.exists() {
                        fs::rename(&p, self.dir.join(format!("{f}.before-{tag}"))).unwrap();
                    }
                }
                self.log(json!({"event": "reindex", "reason": "component set or start changed", "built": built, "built_start": built_start,
                    "now": self.components, "start": self.start, "kept_as": format!("*.before-{tag}")}));
                cur = json!({});
            }
        }
        let mut ix = self.index.write().unwrap();
        let Some(sv) = cur["state_version"].as_u64() else {
            // before the first round update: the genesis epoch (1), round 0, as the Gateway reports it
            ix.ledger.epoch = 1;
            return self.start.saturating_sub(2000).max(1);
        };
        ix.ledger = Ledger { state_version: sv, epoch: cur["epoch"].as_u64().unwrap_or(0), round: cur["round"].as_u64().unwrap_or(0),
            timestamp_ms: cur["timestamp_ms"].as_i64().unwrap_or(0) };
        if let Ok(f) = fs::File::open(self.dir.join("index.jsonl")) {
            for l in BufReader::new(f).lines().map_while(Result::ok) {
                let Ok(v) = serde_json::from_str::<Value>(&l) else { continue };
                let s = v["state_version"].as_u64().unwrap_or(u64::MAX);
                if s > sv || ix.items.last().is_some_and(|i| i.state_version >= s) {
                    continue;
                }
                ix.items.push(Item {
                    state_version: s,
                    emitters: v["emitters"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect(),
                    item: v["item"].clone(),
                    confirmed_ms: v["confirmed_ms"].as_i64().unwrap_or(0),
                    indexed_ms: v["indexed_ms"].as_i64().unwrap_or(0),
                });
            }
        }
        ix.started = true;
        sv + 1
    }

    fn persist(&self, new: &[Item], ledger: &Ledger) {
        if !new.is_empty() {
            let mut f = OpenOptions::new().create(true).append(true).open(self.dir.join("index.jsonl")).unwrap();
            for i in new {
                writeln!(f, "{}", json!({"state_version": i.state_version, "emitters": i.emitters, "confirmed_ms": i.confirmed_ms,
                    "indexed_ms": i.indexed_ms, "item": i.item})).unwrap();
            }
            f.sync_data().ok();
        }
        let tmp = self.dir.join("cursor.json.tmp");
        fs::write(&tmp, json!({"state_version": ledger.state_version, "epoch": ledger.epoch, "round": ledger.round,
            "timestamp_ms": ledger.timestamp_ms, "components": self.components, "start": self.start}).to_string()).unwrap();
        fs::rename(tmp, self.dir.join("cursor.json")).unwrap();
    }

    /// One committed transaction from the Core API stream: updates the ledger state, and returns the Gateway item
    /// if it must be indexed.
    fn process(&self, tx: &Value, ledger: &mut Ledger) -> Result<Option<Item>, String> {
        let sv = tx["resultant_state_identifiers"]["state_version"].as_u64().ok_or("no state version")?;
        let lt = &tx["ledger_transaction"];
        let ts = tx["proposer_timestamp_ms"].as_i64().unwrap_or(0);
        ledger.state_version = sv;
        ledger.timestamp_ms = ts;
        if lt["type"] == "RoundUpdate" {
            let r = &lt["round_update_transaction"];
            ledger.epoch = r["epoch"].as_u64().unwrap_or(ledger.epoch);
            ledger.round = r["round_in_epoch"].as_u64().unwrap_or(ledger.round);
        }
        // (an epoch change does not count until the next round update: the Gateway keeps the old epoch and round
        // for the transactions committed after the round update that ends the epoch)
        match lt["type"].as_str() {
            Some("RoundUpdate") => return Ok(None),
            Some("User") | Some("UserV2") => {}
            _ => return Ok(None),
        }
        if sv < self.start {
            return Ok(None);
        }
        let r = &tx["receipt"];
        let evs = r["events"].as_array().cloned().unwrap_or_default();
        // cheap test first: a global emitter in the set, or any internal emitter (resolved below)
        let maybe = evs.iter().any(|e| {
            let em = &e["type"]["emitter"];
            em["entity"]["is_global"] == false || em["entity"]["entity_address"].as_str().is_some_and(|a| self.components.contains(a))
        });
        if !maybe {
            return Ok(None);
        }
        let mut emitters = BTreeSet::new();
        for e in &evs {
            if let Some(g) = self.decoder.global_emitter(&e["type"]["emitter"])? {
                emitters.insert(g);
            }
        }
        if emitters.is_disjoint(&self.components) {
            return Ok(None);
        }
        let events = evs.iter().map(|e| self.decoder.event(e)).collect::<Result<Vec<_>, _>>()?;
        let mut m = base_item(tx, ledger.epoch, ledger.round);
        m.insert("receipt".into(), json!({"status": m["transaction_status"].clone(), "events": events}));
        Ok(Some(Item { state_version: sv, emitters, item: Value::Object(m), confirmed_ms: ts, indexed_ms: now_ms() }))
    }

    pub fn run(self) {
        let mut next = self.load();
        {
            let ix = self.index.read().unwrap();
            self.log(json!({"event": "start", "next": next, "items": ix.items.len(), "start": self.start}));
        }
        let mut last_tip_check = Instant::now() - Duration::from_secs(60);
        let mut last_err: Option<String> = None;
        loop {
            if last_tip_check.elapsed() > Duration::from_secs(5) {
                if let Ok(t) = self.node.tip() {
                    self.index.write().unwrap().node_tip = t;
                }
                last_tip_check = Instant::now();
            }
            let body = json!({"network": NETWORK, "from_state_version": next, "limit": 1000,
                "sbor_format_options": {"raw": true, "programmatic_json": false},
                "transaction_format_options": {"manifest": false, "blobs": false, "message": false, "balance_changes": false,
                    "raw_system_transaction": false, "raw_notarized_transaction": false, "raw_ledger_transaction": false},
                "substate_format_options": {"raw": false, "hash": false, "typed": false, "previous": false}});
            let r = match self.node.core("/stream/transactions", body) {
                Ok(r) => r,
                Err(e) => {
                    // the same error once (the node may be behind the start for hours)
                    let kind: String = e.chars().filter(|c| !c.is_ascii_digit()).collect();
                    if last_err.as_deref() != Some(kind.as_str()) {
                        self.log(json!({"event": "stream_error", "next": next, "error": e}));
                        last_err = Some(kind);
                    }
                    std::thread::sleep(Duration::from_secs(2));
                    continue;
                }
            };
            last_err = None;
            let txs = r["transactions"].as_array().cloned().unwrap_or_default();
            if txs.is_empty() {
                std::thread::sleep(Duration::from_millis(150));
                continue;
            }
            let mut ledger = self.index.read().unwrap().ledger.clone();
            let mut new = vec![];
            let mut failed = None;
            for tx in &txs {
                let mut l2 = ledger.clone();
                match self.process(tx, &mut l2) {
                    Ok(i) => {
                        ledger = l2;
                        new.extend(i);
                    }
                    Err(e) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            if ledger.state_version >= next {
                self.persist(&new, &ledger);
                let mut ix = self.index.write().unwrap();
                ix.items.extend(new);
                ix.ledger = ledger.clone();
                ix.started = ledger.state_version + 1 >= self.start;
                next = ledger.state_version + 1;
            }
            if let Some(e) = failed {
                // decoding needs the Engine State API: retry the same transaction
                self.log(json!({"event": "process_error", "next": next, "error": e}));
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    }
}
