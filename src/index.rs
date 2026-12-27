//! The index: committed user transactions that emitted events from the configured components (directly or from an
//! entity they own), or changed one of their substates, in the Gateway's format, plus the ledger state up to which the
//! stream has been read.
//!
//! **Format 3** (this version):
//! - `index.jsonl`: one indexed transaction per line, appended, sorted by state version. The Gateway item is kept
//!   without `raw_hex`, which goes to `raw.bin` (append-only, binary) and is referenced by `"raw": [offset, len]`.
//! - `cursor.json`: ledger state read up to, the length of `raw.bin` at that point, and the components with their
//!   `since` and backfill state. Written (tmp + rename) after `raw.bin` and `index.jsonl` are synced.
//! - In memory each item is kept **already serialized** (`Arc<[u8]>` pieces), so a page of the stream is built by
//!   concatenating bytes, byte for byte the page that format 2 produced, without cloning a `Value`; `raw_hex` is read
//!   from `raw.bin` only when asked for.
//!
//! On start: lines past the cursor are dropped, `raw.bin` is cut to the cursor's length, and a corrupt line or a raw
//! reference past the end rolls the index back to the last good item, which is read again (its epoch and round are
//! the ledger state just before it). A format 2 index is converted in place, without reading the chain again.
//!
//! **Components** carry a `since_state_version`. An item is a pure function of the ledger and the map
//! component → since: it is kept if, among the components with `since ≤ state_version`, one is affected, one emitted an
//! event or one is referenced by the manifest. A component added (or with its `since` lowered) while running is
//! indexed live from then on, and its history is filled in by a backfill thread at a bounded rate; until it ends, its
//! stream answers 503 with `Retry-After`. The result is the index a full rebuild would give.
use crate::config::CompSpec;
use crate::core::{Node, NETWORK};
use crate::decode::{base_item, hashes, iso_ms, Decoder};
use crate::logf::Logs;
use crate::metrics::Metrics;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Index format: 2 = items with `affected`, `raw_hex` and `receipt.fee_summary`; 3 = `raw_hex` in `raw.bin`,
/// components with `since`.
pub const FORMAT: u64 = 3;

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

// ---------------------------------------------------------------------------------------------------------------
// Items

/// An indexed transaction. The Gateway item is kept as serialized pieces:
/// `head` = `{"state_version":…,…,"intent_hash":"…","receipt":{"status":"…"`, then optionally `,"fee_summary":` +
/// `fee` and `,"events":` + `events`, then `}`, optionally `,"raw_hex":"…"`, and `}`.
#[derive(Clone, Debug)]
pub struct Item {
    pub state_version: u64,
    pub epoch: u64,
    pub round: u64,
    pub intent_hash: Option<Arc<str>>,
    /// Global emitters of the transaction's events.
    pub emitters: BTreeSet<String>,
    /// Configured components (with `since ≤ state_version`) that are the global root of an entity with a substate
    /// changed by the transaction.
    pub affected: BTreeSet<String>,
    /// Configured components referenced by the manifest (served with no opt-in today; kept for the record).
    pub touched: BTreeSet<String>,
    pub head: Arc<[u8]>,
    pub fee: Option<Arc<[u8]>>,
    pub events: Option<Arc<[u8]>>,
    /// `(offset, len)` of the notarized payload (binary) in `raw.bin`.
    pub raw: Option<(u64, u32)>,
    pub confirmed_ms: i64,
    pub indexed_ms: i64,
}

impl Item {
    /// The Gateway item as bytes, with the asked-for optional parts. `raw_hex` is the hex payload, if asked for.
    pub fn write_json(&self, out: &mut Vec<u8>, events: bool, fees: bool, raw_hex: Option<&[u8]>) {
        out.extend_from_slice(&self.head);
        if fees {
            if let Some(f) = &self.fee {
                out.extend_from_slice(b",\"fee_summary\":");
                out.extend_from_slice(f);
            }
        }
        if events {
            if let Some(e) = &self.events {
                out.extend_from_slice(b",\"events\":");
                out.extend_from_slice(e);
            }
        }
        out.push(b'}');
        if let Some(r) = raw_hex {
            out.extend_from_slice(b",\"raw_hex\":\"");
            out.extend_from_slice(r);
            out.push(b'"');
        }
        out.push(b'}');
    }

    /// The full Gateway item as a `Value` (for the cross-check).
    pub fn value(&self, raw_hex: Option<&[u8]>) -> Value {
        let mut b = Vec::with_capacity(self.head.len() + 256);
        self.write_json(&mut b, true, true, raw_hex);
        serde_json::from_slice(&b).unwrap_or(Value::Null)
    }

    /// The `index.jsonl` line (format 3).
    fn line(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(self.head.len() + 512);
        let meta = json!({"state_version": self.state_version, "epoch": self.epoch, "round": self.round,
            "intent_hash": self.intent_hash.as_deref(), "emitters": self.emitters, "affected": self.affected, "touched": self.touched,
            "confirmed_ms": self.confirmed_ms, "indexed_ms": self.indexed_ms, "raw": self.raw.map(|(o, l)| json!([o, l]))});
        let m = meta.to_string();
        b.extend_from_slice(&m.as_bytes()[..m.len() - 1]);
        b.extend_from_slice(b",\"item\":");
        self.write_json(&mut b, true, true, None);
        b.push(b'}');
        b
    }

    /// Merge of the same transaction indexed for another set of components (backfill).
    fn merged(&self, o: &Item) -> Item {
        let mut m = self.clone();
        m.emitters.extend(o.emitters.iter().cloned());
        m.affected.extend(o.affected.iter().cloned());
        m.touched.extend(o.touched.iter().cloned());
        if m.raw.is_none() {
            m.raw = o.raw;
        }
        m
    }
}

/// Splits a Gateway item (`Value`, with `receipt` {status, fee_summary?, events?}, maybe `raw_hex` and `lite_touched`)
/// into the serialized pieces of `Item`, and returns the hex payload if it had one.
/// Serialized pieces of an item: head, fee summary, events, and the hex payload if the item had one.
pub type Pieces = (Arc<[u8]>, Option<Arc<[u8]>>, Option<Arc<[u8]>>, Option<String>);

/// What `process` returns: the item to index with its binary payload, and the intent hash of a user transaction.
pub type Processed = (Option<(Item, Option<Vec<u8>>)>, Option<Arc<str>>);

pub fn split_item(item: &Value) -> Result<Pieces, String> {
    let o = item.as_object().ok_or("item is not an object")?;
    let mut base = Map::new();
    for (k, v) in o {
        if !matches!(k.as_str(), "receipt" | "raw_hex" | "lite_touched") {
            base.insert(k.clone(), v.clone());
        }
    }
    let r = &o.get("receipt").ok_or("item without receipt")?;
    let ro = r.as_object().ok_or("receipt is not an object")?;
    // the order the pieces are written back in: status, fee_summary, events (as the indexer builds it)
    let keys: Vec<&str> = ro.keys().map(|k| k.as_str()).collect();
    let expect: Vec<&str> = ["status", "fee_summary", "events"].into_iter().filter(|k| ro.contains_key(*k)).collect();
    if keys != expect || !ro.contains_key("status") {
        return Err(format!("receipt keys {keys:?} not in the expected order"));
    }
    let mut head = Value::Object(base).to_string().into_bytes();
    head.pop(); // '}'
    if head.len() > 1 {
        head.push(b',');
    }
    head.extend_from_slice(b"\"receipt\":{\"status\":");
    head.extend_from_slice(ro["status"].to_string().as_bytes());
    let fee = ro.get("fee_summary").map(|v| Arc::from(v.to_string().into_bytes()));
    let events = ro.get("events").map(|v| Arc::from(v.to_string().into_bytes()));
    Ok((Arc::from(head), fee, events, o.get("raw_hex").and_then(|v| v.as_str()).map(String::from)))
}

// ---------------------------------------------------------------------------------------------------------------
// Shared state

#[derive(Clone, Default, Debug)]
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

#[derive(Clone, Debug, PartialEq)]
pub enum CompState {
    Ready,
    /// History in `[from, to)` still being filled in.
    Backfilling { from: u64, to: u64, at: u64, jobs: u32 },
}

#[derive(Clone, Debug)]
pub struct Comp {
    pub since: u64,
    pub probe: bool,
    pub name: Option<String>,
    pub idhex: String,
    pub state: CompState,
}

pub type Comps = BTreeMap<String, Comp>;
pub type SharedComps = Arc<RwLock<Comps>>;

/// Intents of the user transactions read in the last minutes (any component), for `lite_wait_ms`.
#[derive(Default)]
pub struct Intents {
    map: HashMap<Arc<str>, u64>,
    order: VecDeque<(i64, Arc<str>)>,
}

impl Intents {
    pub fn get(&self, h: &str) -> Option<u64> {
        self.map.get(h).copied()
    }

    fn add(&mut self, h: Arc<str>, sv: u64, t: i64) {
        self.map.insert(h.clone(), sv);
        self.order.push_back((t, h));
    }

    fn prune(&mut self, older_than: i64) {
        while self.order.front().is_some_and(|(t, _)| *t < older_than) {
            let (_, h) = self.order.pop_front().unwrap();
            self.map.remove(&h);
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }
}

#[derive(Default)]
pub struct Index {
    pub items: Vec<Arc<Item>>,
    pub ledger: Ledger,
    pub node_tip: u64,
    /// When `node_tip` last changed (ms): a node that stops receiving blocks shows here.
    pub node_tip_changed_ms: i64,
    pub started: bool,
    /// Last turn of the indexer loop, and last successful read of the Core API stream (ms).
    pub last_loop_ms: i64,
    pub last_ok_ms: i64,
    pub last_error: Option<String>,
    pub intents: Intents,
}

impl Index {
    /// Position of the first item with `state_version >= sv`.
    pub fn lower_bound(&self, sv: u64) -> usize {
        self.items.partition_point(|i| i.state_version < sv)
    }
}

pub type Shared = Arc<RwLock<Index>>;

/// Wakes the threads waiting for the index to move (long-poll, `lite_wait_ms`, SSE).
#[derive(Default)]
pub struct Notify {
    seq: Mutex<u64>,
    cv: Condvar,
}

impl Notify {
    pub fn seq(&self) -> u64 {
        *self.seq.lock().unwrap()
    }

    pub fn bump(&self) {
        *self.seq.lock().unwrap() += 1;
        self.cv.notify_all();
    }

    /// Waits until the sequence number differs from `seen` or the deadline passes; returns the current one.
    pub fn wait(&self, seen: u64, deadline: Instant) -> u64 {
        let mut g = self.seq.lock().unwrap();
        while *g == seen {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            g = self.cv.wait_timeout(g, deadline - now).unwrap().0;
        }
        *g
    }
}

/// `raw.bin`: the notarized payloads, append-only.
pub struct Raw {
    file: Mutex<(File, u64)>,
}

impl Raw {
    fn open(path: &PathBuf) -> std::io::Result<Raw> {
        let f = OpenOptions::new().create(true).read(true).append(true).open(path)?;
        let len = f.metadata()?.len();
        Ok(Raw { file: Mutex::new((f, len)) })
    }

    fn append(&self, b: &[u8]) -> std::io::Result<(u64, u32)> {
        let mut g = self.file.lock().unwrap();
        let off = g.1;
        g.0.write_all(b)?;
        g.1 += b.len() as u64;
        Ok((off, b.len() as u32))
    }

    fn sync(&self) {
        let g = self.file.lock().unwrap();
        let _ = g.0.sync_data();
    }

    pub fn len(&self) -> u64 {
        self.file.lock().unwrap().1
    }

    fn truncate(&self, len: u64) -> std::io::Result<()> {
        let mut g = self.file.lock().unwrap();
        g.0.set_len(len)?;
        g.1 = len;
        Ok(())
    }

    /// The payload as lower-case hex.
    pub fn read_hex(&self, (off, len): (u64, u32)) -> Option<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let g = self.file.lock().unwrap();
        let f = g.0.try_clone().ok()?;
        drop(g);
        let mut b = vec![0u8; len as usize];
        f.read_exact_at(&mut b, off).ok()?;
        Some(hex::encode(b).into_bytes())
    }
}

/// Everything the indexer, the backfill thread and the API share.
pub struct Store {
    pub dir: PathBuf,
    pub raw: Raw,
    pub index: Shared,
    pub comps: SharedComps,
    pub notify: Notify,
    pub logs: Arc<Logs>,
    pub metrics: Arc<Metrics>,
    /// Serializes writes to `index.jsonl` and `cursor.json` (live appends, backfill merges).
    persist: Mutex<()>,
    /// Component list from a reloaded config.json, applied by the indexer at the next batch.
    pub pending: Mutex<Option<BTreeMap<String, CompSpec>>>,
    pub reload_requested: AtomicBool,
}

impl Store {
    pub fn new(dir: PathBuf, logs: Arc<Logs>, metrics: Arc<Metrics>) -> std::io::Result<Arc<Store>> {
        fs::create_dir_all(&dir)?;
        let raw = Raw::open(&dir.join("raw.bin"))?;
        Ok(Arc::new(Store { dir, raw, index: Arc::default(), comps: Arc::default(), notify: Notify::default(), logs, metrics,
            persist: Mutex::new(()), pending: Mutex::new(None), reload_requested: AtomicBool::new(false) }))
    }

    pub fn log(&self, v: Value) {
        self.logs.append("indexer.jsonl", &json!({"t": now_ms(), "e": v}));
    }

    /// The hex payload of an item, if it has one.
    pub fn raw_hex(&self, i: &Item) -> Option<Vec<u8>> {
        i.raw.and_then(|r| self.raw.read_hex(r))
    }

    fn cursor_json(&self, ledger: &Ledger, comps: &Comps) -> Value {
        let cs: Map<String, Value> = comps.iter().map(|(a, c)| {
            let mut v = json!({"since": c.since, "ready": c.state == CompState::Ready});
            if let CompState::Backfilling { from, to, .. } = c.state {
                v["backfill"] = json!([from, to]);
            }
            (a.clone(), v)
        }).collect();
        json!({"format": FORMAT, "state_version": ledger.state_version, "epoch": ledger.epoch, "round": ledger.round,
            "timestamp_ms": ledger.timestamp_ms, "raw_len": self.raw.len(), "components": cs})
    }

    /// Writes cursor.json (atomic). Any failure is fatal: a server that cannot persist must restart, not go on.
    fn write_cursor(&self, ledger: &Ledger, comps: &Comps) {
        let tmp = self.dir.join("cursor.json.tmp");
        let r = fs::write(&tmp, self.cursor_json(ledger, comps).to_string()).and_then(|_| fs::rename(&tmp, self.dir.join("cursor.json")));
        if let Err(e) = r {
            fatal(&format!("cursor.json: {e}"));
        }
    }

    fn write_items(&self, new: &mut [Item]) {
        if new.is_empty() {
            return;
        }
        self.raw.sync();
        let r = (|| -> std::io::Result<()> {
            let mut f = OpenOptions::new().create(true).append(true).open(self.dir.join("index.jsonl"))?;
            let mut buf = Vec::new();
            for i in new.iter() {
                buf.extend_from_slice(&i.line());
                buf.push(b'\n');
            }
            f.write_all(&buf)?;
            f.sync_data()
        })();
        if let Err(e) = r {
            fatal(&format!("index.jsonl: {e}"));
        }
    }

    /// Rewrites index.jsonl from memory (after a backfill merge) and the cursor. Called with `persist` held.
    fn rewrite_index(&self, items: &[Arc<Item>]) {
        let tmp = self.dir.join("index.jsonl.tmp");
        let r = (|| -> std::io::Result<()> {
            let mut f = std::io::BufWriter::new(File::create(&tmp)?);
            for i in items {
                f.write_all(&i.line())?;
                f.write_all(b"\n")?;
            }
            let f = f.into_inner().map_err(|e| e.into_error())?;
            f.sync_data()?;
            fs::rename(&tmp, self.dir.join("index.jsonl"))
        })();
        if let Err(e) = r {
            fatal(&format!("index.jsonl rewrite: {e}"));
        }
    }

    /// Stores the payload of a new item in raw.bin.
    fn store_raw(&self, i: &mut Item, raw: Option<Vec<u8>>) {
        if let Some(b) = raw {
            match self.raw.append(&b) {
                Ok(r) => i.raw = Some(r),
                Err(e) => fatal(&format!("raw.bin: {e}")),
            }
        }
    }
}

pub fn fatal(msg: &str) -> ! {
    eprintln!("periscope: fatal: {msg}");
    std::process::exit(1);
}

// ---------------------------------------------------------------------------------------------------------------
// Components: reconciling config.json with what the index holds

/// Lower-case hex of the node id of an address (to find it in the notarized payload).
pub fn node_id_hex(addr: &str) -> Result<String, String> {
    use radix_common::prelude::*;
    let dec = AddressBech32Decoder::new(&NetworkDefinition::stokenet());
    let (_, bytes) = dec.validate_and_decode(addr).map_err(|e| format!("component address {addr}: {e:?}"))?;
    Ok(hex::encode(bytes))
}

/// A history range of one component to fill in.
#[derive(Clone, Debug)]
pub struct Job {
    pub comp: String,
    pub from: u64,
    pub to: u64,
}

/// What the index holds for a component (from the cursor, or the running state).
#[derive(Clone, Debug)]
pub struct Held {
    pub since: u64,
    /// History still missing, `[from, to)`.
    pub missing: Option<(u64, u64)>,
}

/// New component map and backfill jobs for `specs` (resolved `since`), given what is held and the next live version.
pub fn reconcile(held: &BTreeMap<String, Held>, specs: &BTreeMap<String, (u64, bool, Option<String>)>, next_live: u64)
    -> Result<(Comps, Vec<Job>), String> {
    let mut out = Comps::new();
    let mut jobs = vec![];
    for (a, (since, probe, name)) in specs {
        let idhex = node_id_hex(a)?;
        // the range of history that must be read for this component: [since, covered_from)
        let (covered_from, mut missing) = match held.get(a) {
            Some(h) => (h.missing.map(|m| m.1.max(h.since)).unwrap_or(h.since), h.missing),
            None => (next_live, None),
        };
        if *since < covered_from {
            let lo = missing.map(|m| m.0.min(*since)).unwrap_or(*since);
            missing = Some((lo, covered_from));
        }
        let missing = missing.map(|(f, t)| (f.max(*since), t)).filter(|(f, t)| f < t);
        let state = match missing {
            Some((f, t)) => {
                jobs.push(Job { comp: a.clone(), from: f, to: t });
                CompState::Backfilling { from: f, to: t, at: f, jobs: 1 }
            }
            None => CompState::Ready,
        };
        out.insert(a.clone(), Comp { since: *since, probe: *probe, name: name.clone(), idhex, state });
    }
    Ok((out, jobs))
}

// ---------------------------------------------------------------------------------------------------------------
// The indexer

pub struct Indexer {
    pub node: Node,
    pub decoder: Arc<Decoder>,
    pub store: Arc<Store>,
    pub cfg: crate::config::Config,
}

/// What `load` found.
struct Loaded {
    next: u64,
    held: BTreeMap<String, Held>,
    fresh: bool,
}

impl Indexer {
    fn log(&self, v: Value) {
        self.store.log(v);
    }

    /// Resolves `since_intent` with the node (the state version of the instantiation transaction).
    fn resolve_specs(&self, specs: &BTreeMap<String, CompSpec>) -> BTreeMap<String, (u64, bool, Option<String>)> {
        let mut out = BTreeMap::new();
        for (a, s) in specs {
            let since = match (s.since, &s.since_intent) {
                (Some(x), _) => x,
                (None, Some(h)) => loop {
                    match self.node.core("/transaction/receipt", json!({"network": NETWORK, "intent_hash": h,
                        "transaction_format_options": {"manifest": false, "blobs": false, "message": false, "raw_system_transaction": false,
                            "raw_notarized_transaction": false, "raw_ledger_transaction": false}})) {
                        Ok(v) => match v["committed"]["resultant_state_identifiers"]["state_version"].as_u64() {
                            Some(x) => break x,
                            None => fatal(&format!("since_intent {h} of {a}: no state version")),
                        },
                        Err(e) if e.contains(" 404") => fatal(&format!("since_intent {h} of {a}: not committed")),
                        Err(e) => {
                            self.log(json!({"event": "since_intent_retry", "component": a, "error": e}));
                            std::thread::sleep(Duration::from_secs(2));
                        }
                    }
                },
                (None, None) => self.cfg.start,
            };
            out.insert(a.clone(), (since, s.probe, s.name.clone()));
        }
        out
    }

    /// Renames the index files to `*.before-<tag>`, keeping only the newest earlier copy.
    fn set_aside(&self, tag: &str) {
        let dir = &self.store.dir;
        for f in ["index.jsonl", "cursor.json", "raw.bin"] {
            // older copies of this file: only the newest is kept
            if let Ok(rd) = fs::read_dir(dir) {
                let prefix = format!("{f}.before-");
                for e in rd.flatten() {
                    let n = e.file_name().to_string_lossy().to_string();
                    if n.starts_with(&prefix) && e.path().is_file() {
                        let _ = fs::remove_file(e.path());
                    }
                }
            }
            let p = dir.join(f);
            if p.exists() {
                if f == "raw.bin" {
                    // raw.bin is open: copy its bytes aside, then cut it
                    let _ = fs::copy(&p, dir.join(format!("{f}.before-{tag}")));
                    if let Err(e) = self.store.raw.truncate(0) {
                        fatal(&format!("raw.bin: {e}"));
                    }
                } else if let Err(e) = fs::rename(&p, dir.join(format!("{f}.before-{tag}"))) {
                    fatal(&format!("{f}: {e}"));
                }
            }
        }
    }

    fn fresh(&self, specs: &BTreeMap<String, (u64, bool, Option<String>)>, reason: &str) -> Loaded {
        if self.store.dir.join("index.jsonl").exists() || self.store.raw.len() > 0 {
            self.set_aside(&now_ms().to_string());
        }
        let min_since = specs.values().map(|s| s.0).min().unwrap_or(self.cfg.start);
        self.log(json!({"event": "fresh_index", "reason": reason, "from": min_since}));
        let mut ix = self.store.index.write().unwrap();
        ix.items.clear();
        // before the first round update: the genesis epoch (1), round 0, as the Gateway reports it
        ix.ledger = Ledger { epoch: 1, ..Default::default() };
        ix.started = false;
        let held = specs.iter().map(|(a, s)| (a.clone(), Held { since: s.0, missing: None })).collect();
        Loaded { next: min_since.saturating_sub(self.cfg.lookback).max(1), held, fresh: true }
    }

    /// Converts a format 2 index (raw_hex inside each line) to format 3, without reading the chain again.
    fn convert_v2(&self, cur: &Value) -> Result<(), String> {
        let dir = &self.store.dir;
        let t0 = Instant::now();
        let tag = format!("format2-{}", now_ms());
        let src = dir.join(format!("index.jsonl.before-{tag}"));
        let csrc = dir.join(format!("cursor.json.before-{tag}"));
        fs::rename(dir.join("index.jsonl"), &src).map_err(|e| format!("index.jsonl: {e}"))?;
        fs::copy(dir.join("cursor.json"), &csrc).map_err(|e| format!("cursor.json: {e}"))?;
        self.store.raw.truncate(0).map_err(|e| e.to_string())?;
        let sv_max = cur["state_version"].as_u64().unwrap_or(0);
        let mut out = std::io::BufWriter::new(File::create(dir.join("index.jsonl")).map_err(|e| e.to_string())?);
        let mut n = 0u64;
        let mut last = 0u64;
        for l in BufReader::new(File::open(&src).map_err(|e| e.to_string())?).lines() {
            let Ok(l) = l else { break };
            let Ok(v) = serde_json::from_str::<Value>(&l) else { continue };
            let s = v["state_version"].as_u64().unwrap_or(u64::MAX);
            if s > sv_max || (n > 0 && s <= last) {
                continue;
            }
            let (mut item, raw) = item_from_v2(&v)?;
            if let Some(h) = raw {
                let b = hex::decode(h).map_err(|e| format!("raw_hex at {s}: {e}"))?;
                item.raw = Some(self.store.raw.append(&b).map_err(|e| e.to_string())?);
            }
            out.write_all(&item.line()).map_err(|e| e.to_string())?;
            out.write_all(b"\n").map_err(|e| e.to_string())?;
            n += 1;
            last = s;
        }
        let f = out.into_inner().map_err(|e| e.into_error().to_string())?;
        f.sync_data().map_err(|e| e.to_string())?;
        self.store.raw.sync();
        let start = cur["start"].as_u64().unwrap_or(self.cfg.start);
        let comps: Map<String, Value> = cur["components"].as_array().into_iter().flatten().filter_map(|x| x.as_str())
            .map(|a| (a.to_string(), json!({"since": start, "ready": true}))).collect();
        let c3 = json!({"format": FORMAT, "state_version": sv_max, "epoch": cur["epoch"], "round": cur["round"],
            "timestamp_ms": cur["timestamp_ms"], "raw_len": self.store.raw.len(), "components": comps});
        fs::write(dir.join("cursor.json.tmp"), c3.to_string()).and_then(|_| fs::rename(dir.join("cursor.json.tmp"), dir.join("cursor.json")))
            .map_err(|e| e.to_string())?;
        self.log(json!({"event": "converted_format2", "items": n, "raw_bytes": self.store.raw.len(), "ms": t0.elapsed().as_millis() as u64,
            "kept_as": src.file_name().map(|f| f.to_string_lossy().to_string())}));
        Ok(())
    }

    /// Loads the persisted index; returns the next state version to read and what it holds per component.
    fn load(&self, specs: &BTreeMap<String, (u64, bool, Option<String>)>) -> Loaded {
        let dir = self.store.dir.clone();
        let read_cur = || -> Value { fs::read_to_string(dir.join("cursor.json")).ok().and_then(|s| serde_json::from_str(&s).ok()).unwrap_or(json!({})) };
        let mut cur = read_cur();
        if cur["state_version"].as_u64().is_none() {
            return self.fresh(specs, "no cursor");
        }
        let format = cur["format"].as_u64().unwrap_or(1);
        if format == 2 {
            // format 2 held one start for every component; a component it was not built with is backfilled below
            if cur["components"].as_array().is_none() || cur["start"].as_u64().is_none() {
                self.set_aside(&now_ms().to_string());
                return self.fresh(specs, "format 2 cursor without components");
            }
            if let Err(e) = self.convert_v2(&cur) {
                self.log(json!({"event": "convert_failed", "error": e}));
                self.set_aside(&now_ms().to_string());
                return self.fresh(specs, "format 2 conversion failed");
            }
            cur = read_cur();
        } else if format != FORMAT {
            self.set_aside(&now_ms().to_string());
            return self.fresh(specs, "index format older than 2");
        }
        let sv = cur["state_version"].as_u64().unwrap_or(0);
        let raw_len = cur["raw_len"].as_u64().unwrap_or(0);
        let mut held: BTreeMap<String, Held> = BTreeMap::new();
        for (a, c) in cur["components"].as_object().into_iter().flatten() {
            let since = c["since"].as_u64().unwrap_or(self.cfg.start);
            let missing = if c["ready"] == true { None } else {
                c["backfill"].as_array().and_then(|b| Some((b.first()?.as_u64()?, b.get(1)?.as_u64()?)))
            };
            held.insert(a.clone(), Held { since, missing });
        }
        if raw_len > self.store.raw.len() {
            // raw.bin shorter than the cursor says: the items whose payload is missing are rolled back below
            self.log(json!({"event": "raw_short", "cursor_raw_len": raw_len, "file": self.store.raw.len()}));
        }
        let file_raw = self.store.raw.len().min(raw_len);
        // read the lines: stop at the first past the cursor; a bad line followed by more lines, or a payload past the
        // end of raw.bin, rolls back to the last good item
        let mut items: Vec<Arc<Item>> = vec![];
        let mut ends: Vec<u64> = vec![]; // byte offset in index.jsonl after each kept line
        let mut pos = 0u64;
        let mut corrupt: Option<String> = None;
        let mut pending_bad: Option<u64> = None; // a bad line: only corrupt if another line follows
        if let Ok(f) = File::open(dir.join("index.jsonl")) {
            let mut r = BufReader::new(f);
            let mut buf = Vec::new();
            loop {
                buf.clear();
                let n = match r.read_until(b'\n', &mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                if let Some(at) = pending_bad {
                    corrupt = Some(format!("bad line at byte {at}"));
                    break;
                }
                let complete = buf.last() == Some(&b'\n');
                let parsed = if complete { serde_json::from_slice::<Value>(&buf[..n - 1]).ok() } else { None };
                let Some(v) = parsed else {
                    pending_bad = Some(pos);
                    pos += n as u64;
                    continue;
                };
                let s = v["state_version"].as_u64().unwrap_or(u64::MAX);
                if s > sv {
                    break;
                }
                if items.last().is_some_and(|i| i.state_version >= s) {
                    corrupt = Some(format!("state version {s} out of order at byte {pos}"));
                    break;
                }
                let item = match item_from_v3(&v) {
                    Ok(i) => i,
                    Err(e) => {
                        corrupt = Some(format!("item at {s}: {e}"));
                        break;
                    }
                };
                if item.raw.is_some_and(|(o, l)| o + l as u64 > file_raw) {
                    corrupt = Some(format!("payload of {s} past the end of raw.bin"));
                    break;
                }
                pos += n as u64;
                items.push(Arc::new(item));
                ends.push(pos);
            }
        }
        let (next, ledger) = match &corrupt {
            None => (sv + 1, Ledger { state_version: sv, epoch: cur["epoch"].as_u64().unwrap_or(0), round: cur["round"].as_u64().unwrap_or(0),
                timestamp_ms: cur["timestamp_ms"].as_i64().unwrap_or(0) }),
            Some(why) => {
                // roll back to the last good item, which is read again: the ledger state just before it is its own
                // epoch and round (the last round update before it)
                let Some(last) = items.pop() else {
                    self.log(json!({"event": "corrupt_index", "error": why, "action": "reindex"}));
                    self.set_aside(&now_ms().to_string());
                    return self.fresh(specs, "corrupt index without a good item");
                };
                ends.pop();
                self.log(json!({"event": "corrupt_index", "error": why, "action": "roll back", "to": last.state_version}));
                (last.state_version, Ledger { state_version: last.state_version - 1, epoch: last.epoch, round: last.round, timestamp_ms: last.confirmed_ms })
            }
        };
        // cut index.jsonl after the last kept line and raw.bin after the last kept payload
        let keep_idx = ends.last().copied().unwrap_or(0);
        if let Ok(f) = OpenOptions::new().write(true).open(dir.join("index.jsonl")) {
            if f.metadata().map(|m| m.len() != keep_idx).unwrap_or(false) {
                if let Err(e) = f.set_len(keep_idx).and_then(|_| f.sync_data()) {
                    fatal(&format!("index.jsonl: {e}"));
                }
            }
        }
        let keep_raw = if corrupt.is_some() { items.iter().filter_map(|i| i.raw.map(|(o, l)| o + l as u64)).max().unwrap_or(0) } else { file_raw };
        if self.store.raw.len() != keep_raw {
            if let Err(e) = self.store.raw.truncate(keep_raw) {
                fatal(&format!("raw.bin: {e}"));
            }
        }
        let mut ix = self.store.index.write().unwrap();
        ix.items = items;
        ix.ledger = ledger;
        ix.started = true;
        Loaded { next, held, fresh: false }
    }

    /// One committed transaction from the Core API stream: updates the ledger state, and returns the item (and its
    /// binary payload) if it must be indexed for `comps` (only those with `since ≤ state_version` count), plus the
    /// intent hash of any user transaction.
    pub fn process(&self, tx: &Value, ledger: &mut Ledger, comps: &[(String, u64, String)])
        -> Result<Processed, String> {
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
            Some("User") | Some("UserV2") => {}
            _ => return Ok((None, None)),
        }
        let (intent, _) = hashes(lt);
        let intent: Option<Arc<str>> = intent.map(Arc::from);
        let rel: Vec<&(String, u64, String)> = comps.iter().filter(|c| c.1 <= sv).collect();
        if rel.is_empty() {
            return Ok((None, intent));
        }
        let is_rel = |a: &str| rel.iter().any(|c| c.0 == a);
        let r = &tx["receipt"];
        let evs = r["events"].as_array().map(Vec::as_slice).unwrap_or(&[]);
        let raw = lt["notarized_transaction"]["payload_hex"].as_str().unwrap_or("");
        // affected (the Gateway's affected_global_entities, as measured against it): the configured components that
        // are the global root of an entity with a substate created, updated or deleted. A failed transaction only
        // changes the fee payer's vault, and a call that changes nothing (a read) does not count, as in the Gateway.
        let mut affected: BTreeSet<String> = BTreeSet::new();
        let su = &r["state_updates"];
        for k in ["created_substates", "updated_substates", "deleted_substates"] {
            for x in su[k].as_array().into_iter().flatten() {
                if let Some(g) = self.decoder.changed_root(&x["substate_id"])?.filter(|g| is_rel(g)) {
                    affected.insert(g);
                }
            }
        }
        // cheap test first: a global emitter in the set, or any internal emitter (resolved below)
        let maybe = evs.iter().any(|e| {
            let em = &e["type"]["emitter"];
            em["entity"]["is_global"] == false || em["entity"]["entity_address"].as_str().is_some_and(is_rel)
        });
        if !maybe && affected.is_empty() {
            return Ok((None, intent));
        }
        // referenced by the manifest (the node id in the payload)
        let touched: BTreeSet<String> = rel.iter().filter(|c| hex_contains(raw, &c.2)).map(|c| c.0.clone()).collect();
        // every global emitter (not only the configured ones): an item is then the same whichever components it
        // was indexed for, and a component added later finds its events in it
        let mut emitters = BTreeSet::new();
        for e in evs {
            if let Some(g) = self.decoder.global_emitter(&e["type"]["emitter"])? {
                emitters.insert(g);
            }
        }
        if affected.is_empty() && !emitters.iter().any(|e| is_rel(e)) && touched.is_empty() {
            return Ok((None, intent));
        }
        let events = evs.iter().map(|e| self.decoder.event(e)).collect::<Result<Vec<_>, _>>()?;
        let mut m = base_item(tx, ledger.epoch, ledger.round);
        m.insert("receipt".into(), json!({"status": m["transaction_status"].clone(), "fee_summary": r["fee_summary"].clone(), "events": events}));
        let (head, fee, events, _) = split_item(&Value::Object(m))?;
        let payload = if raw.is_empty() { None } else { Some(hex::decode(raw).map_err(|e| format!("payload hex at {sv}: {e}"))?) };
        let item = Item { state_version: sv, epoch: ledger.epoch, round: ledger.round, intent_hash: intent.clone(), emitters, affected, touched,
            head, fee, events, raw: None, confirmed_ms: ts, indexed_ms: now_ms() };
        Ok((Some((item, payload)), intent))
    }

    fn comp_list(comps: &Comps) -> Vec<(String, u64, String)> {
        comps.iter().map(|(a, c)| (a.clone(), c.since, c.idhex.clone())).collect()
    }

    /// Applies a reloaded component list at a batch boundary.
    fn apply_reload(&self, specs: BTreeMap<String, CompSpec>, next: u64, jobs_tx: &Sender<Job>) {
        let resolved = self.resolve_specs(&specs);
        let cur = self.store.comps.read().unwrap().clone();
        let held: BTreeMap<String, Held> = cur.iter().map(|(a, c)| (a.clone(), Held { since: c.since, missing: match c.state {
            CompState::Ready => None,
            CompState::Backfilling { from, to, .. } => Some((from, to)),
        } })).collect();
        let (mut comps, jobs) = match reconcile(&held, &resolved, next) {
            Ok(x) => x,
            Err(e) => {
                self.log(json!({"event": "reload_rejected", "error": e}));
                return;
            }
        };
        // a component already backfilling keeps its running job; only a new or lowered range adds one
        let mut new_jobs = vec![];
        for j in jobs {
            match cur.get(&j.comp).map(|c| &c.state) {
                Some(CompState::Backfilling { from, to, jobs: n, .. }) => {
                    let (from, to, n) = (*from, *to, *n);
                    if j.from < from {
                        new_jobs.push(Job { comp: j.comp.clone(), from: j.from, to: from });
                        comps.get_mut(&j.comp).unwrap().state = CompState::Backfilling { from: j.from, to, at: j.from, jobs: n + 1 };
                    } else {
                        comps.get_mut(&j.comp).unwrap().state = CompState::Backfilling { from, to, at: from, jobs: n };
                    }
                }
                _ => new_jobs.push(j),
            }
        }
        let added: Vec<&String> = comps.keys().filter(|a| !cur.contains_key(*a)).collect();
        let removed: Vec<&String> = cur.keys().filter(|a| !comps.contains_key(*a)).collect();
        self.log(json!({"event": "reload", "added": added, "removed": removed, "jobs": new_jobs.iter().map(|j| json!([j.comp, j.from, j.to])).collect::<Vec<_>>()}));
        {
            let _g = self.store.persist.lock().unwrap();
            *self.store.comps.write().unwrap() = comps.clone();
            let ledger = self.store.index.read().unwrap().ledger.clone();
            self.store.write_cursor(&ledger, &comps);
        }
        for j in new_jobs {
            let _ = jobs_tx.send(j);
        }
    }

    pub fn run(self) {
        let specs = self.resolve_specs(&self.cfg.components);
        let loaded = self.load(&specs);
        let mut next = loaded.next;
        let (comps, jobs) = match reconcile(&loaded.held, &specs, next) {
            Ok(x) => x,
            Err(e) => fatal(&e),
        };
        let catchup_to = if loaded.fresh { specs.values().map(|s| s.0).min().unwrap_or(self.cfg.start) } else { 0 };
        {
            let _g = self.store.persist.lock().unwrap();
            *self.store.comps.write().unwrap() = comps.clone();
            let ledger = self.store.index.read().unwrap().ledger.clone();
            if !loaded.fresh {
                self.store.write_cursor(&ledger, &comps);
            }
        }
        let (jobs_tx, jobs_rx) = std::sync::mpsc::channel::<Job>();
        {
            let bf = Backfiller { node: self.node.clone(), decoder: self.decoder.clone(), store: self.store.clone(), cfg: self.cfg.clone() };
            std::thread::spawn(move || bf.run(jobs_rx));
        }
        for j in jobs {
            let _ = jobs_tx.send(j);
        }
        {
            let ix = self.store.index.read().unwrap();
            self.log(json!({"event": "start", "next": next, "items": ix.items.len(), "fresh": loaded.fresh, "format": FORMAT}));
        }
        let mut last_tip_check = Instant::now() - Duration::from_secs(60);
        let mut last_err: Option<String> = None;
        let poll = Duration::from_millis(self.cfg.poll_ms);
        loop {
            let now = now_ms();
            self.store.index.write().unwrap().last_loop_ms = now;
            if let Some(specs) = self.store.pending.lock().unwrap().take() {
                self.apply_reload(specs, next, &jobs_tx);
            }
            if last_tip_check.elapsed() > Duration::from_secs(5) {
                if let Ok(t) = self.node.tip() {
                    let mut ix = self.store.index.write().unwrap();
                    if t != ix.node_tip {
                        ix.node_tip = t;
                        ix.node_tip_changed_ms = now_ms();
                    }
                }
                last_tip_check = Instant::now();
            }
            let limit = match self.cfg.stop_at {
                Some(s) if next > s => {
                    std::thread::sleep(poll);
                    continue;
                }
                Some(s) => (s - next + 1).min(1000),
                None => 1000,
            };
            let r = match self.node.core("/stream/transactions", stream_body(next, limit)) {
                Ok(r) => r,
                Err(e) => {
                    // the same error once (the node may be behind the start for hours)
                    let kind: String = e.chars().filter(|c| !c.is_ascii_digit()).collect();
                    if last_err.as_deref() != Some(kind.as_str()) {
                        self.log(json!({"event": "stream_error", "next": next, "error": e}));
                        last_err = Some(kind);
                    }
                    self.store.index.write().unwrap().last_error = Some(e);
                    std::thread::sleep(Duration::from_secs(1));
                    continue;
                }
            };
            last_err = None;
            {
                let mut ix = self.store.index.write().unwrap();
                ix.last_ok_ms = now_ms();
                ix.last_error = None;
            }
            let txs = r["transactions"].as_array().map(Vec::as_slice).unwrap_or(&[]);
            if txs.is_empty() {
                std::thread::sleep(poll);
                continue;
            }
            let comp_list = Self::comp_list(&self.store.comps.read().unwrap());
            let mut ledger = self.store.index.read().unwrap().ledger.clone();
            let mut new: Vec<Item> = vec![];
            let mut intents: Vec<(Arc<str>, u64)> = vec![];
            let mut failed = None;
            for tx in txs {
                let mut l2 = ledger.clone();
                match self.process(tx, &mut l2, &comp_list) {
                    Ok((i, h)) => {
                        ledger = l2;
                        if let Some(h) = h {
                            intents.push((h, ledger.state_version));
                        }
                        if let Some((mut item, raw)) = i {
                            self.store.store_raw(&mut item, raw);
                            new.push(item);
                        }
                    }
                    Err(e) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            if ledger.state_version >= next {
                // lines, cursor and memory under the same lock: a backfill merge rewrites index.jsonl from memory and
                // must never see a batch that is on disk but not yet in memory
                let _g = self.store.persist.lock().unwrap();
                self.store.write_items(&mut new);
                let comps_now = self.store.comps.read().unwrap().clone();
                self.store.write_cursor(&ledger, &comps_now);
                let t = now_ms();
                for i in &new {
                    if i.indexed_ms - i.confirmed_ms < 60_000 {
                        self.store.metrics.index_lag((i.indexed_ms - i.confirmed_ms) as f64);
                    }
                }
                {
                    let mut ix = self.store.index.write().unwrap();
                    ix.items.extend(new.into_iter().map(Arc::new));
                    ix.ledger = ledger.clone();
                    if !ix.started && ledger.state_version + 1 >= catchup_to {
                        ix.started = true;
                    }
                    for (h, sv) in intents {
                        ix.intents.add(h, sv, t);
                    }
                    ix.intents.prune(t - self.cfg.intent_window_secs * 1000);
                }
                next = ledger.state_version + 1;
                drop(_g);
                self.store.notify.bump();
            }
            if let Some(e) = failed {
                // decoding needs the Engine State API: retry the same transaction
                self.log(json!({"event": "process_error", "next": next, "error": e}));
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    }
}

pub fn stream_body(from: u64, limit: u64) -> Value {
    json!({"network": NETWORK, "from_state_version": from, "limit": limit,
        "sbor_format_options": {"raw": true, "programmatic_json": false},
        "transaction_format_options": {"manifest": false, "blobs": false, "message": false, "balance_changes": false,
            "raw_system_transaction": false, "raw_notarized_transaction": true, "raw_ledger_transaction": false},
        "substate_format_options": {"raw": false, "hash": false, "typed": false, "previous": false}})
}

fn sets(v: &Value, k: &str) -> BTreeSet<String> {
    v[k].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect()
}

/// A format 3 line.
fn item_from_v3(v: &Value) -> Result<Item, String> {
    let (head, fee, events, _) = split_item(&v["item"])?;
    Ok(Item {
        state_version: v["state_version"].as_u64().ok_or("no state version")?,
        epoch: v["epoch"].as_u64().unwrap_or(0),
        round: v["round"].as_u64().unwrap_or(0),
        intent_hash: v["intent_hash"].as_str().map(Arc::from),
        emitters: sets(v, "emitters"),
        affected: sets(v, "affected"),
        touched: sets(v, "touched"),
        head,
        fee,
        events,
        raw: v["raw"].as_array().and_then(|a| Some((a.first()?.as_u64()?, a.get(1)?.as_u64()? as u32))),
        confirmed_ms: v["confirmed_ms"].as_i64().unwrap_or(0),
        indexed_ms: v["indexed_ms"].as_i64().unwrap_or(0),
    })
}

/// A format 2 line, and its hex payload.
fn item_from_v2(v: &Value) -> Result<(Item, Option<String>), String> {
    let it = &v["item"];
    let (head, fee, events, raw) = split_item(it)?;
    let emitters = sets(v, "emitters");
    let affected = match v["affected"].as_array() {
        Some(_) => sets(v, "affected"),
        None => BTreeSet::new(),
    };
    Ok((Item {
        state_version: v["state_version"].as_u64().ok_or("no state version")?,
        epoch: it["epoch"].as_u64().unwrap_or(0),
        round: it["round"].as_u64().unwrap_or(0),
        intent_hash: it["intent_hash"].as_str().map(Arc::from),
        emitters,
        affected,
        touched: sets(it, "lite_touched"),
        head,
        fee,
        events,
        raw: None,
        confirmed_ms: v["confirmed_ms"].as_i64().unwrap_or(0),
        indexed_ms: v["indexed_ms"].as_i64().unwrap_or(0),
    }, raw))
}

/// `needle` (hex of whole bytes) in `hay` (hex) at a byte boundary.
pub fn hex_contains(hay: &str, needle: &str) -> bool {
    let mut from = 0;
    while let Some(i) = hay[from..].find(needle) {
        if (from + i) % 2 == 0 {
            return true;
        }
        from += i + 1;
    }
    false
}

// ---------------------------------------------------------------------------------------------------------------
// Backfill of components added while running

struct Backfiller {
    node: Node,
    decoder: Arc<Decoder>,
    store: Arc<Store>,
    cfg: crate::config::Config,
}

impl Backfiller {
    fn run(self, rx: Receiver<Job>) {
        while let Ok(job) = rx.recv() {
            let t0 = Instant::now();
            self.store.log(json!({"event": "backfill_start", "component": job.comp, "from": job.from, "to": job.to}));
            let items = self.read(&job);
            let n = items.len();
            self.merge(&job, items);
            self.store.log(json!({"event": "backfill_done", "component": job.comp, "from": job.from, "to": job.to, "items": n,
                "ms": t0.elapsed().as_millis() as u64}));
        }
    }

    /// Reads `[from − lookback, to)` from the Core API at a bounded rate and returns the items in `[from, to)`,
    /// indexed for every configured component (so that a merge gives what a full rebuild gives).
    fn read(&self, job: &Job) -> Vec<(Item, Option<Vec<u8>>)> {
        let ix = Indexer { node: self.node.clone(), decoder: self.decoder.clone(), store: self.store.clone(), cfg: self.cfg.clone() };
        let mut ledger = Ledger { epoch: 1, ..Default::default() };
        let mut next = job.from.saturating_sub(self.cfg.lookback).max(1);
        let gap = Duration::from_secs_f64(1.0 / self.cfg.backfill_batches_per_sec);
        let mut out = vec![];
        while next < job.to {
            let t = Instant::now();
            let comp_list = Indexer::comp_list(&self.store.comps.read().unwrap());
            let limit = (job.to - next).min(1000);
            let txs = match self.node.core("/stream/transactions", stream_body(next, limit)) {
                Ok(r) => r["transactions"].as_array().cloned().unwrap_or_default(),
                Err(e) => {
                    self.store.log(json!({"event": "backfill_error", "component": job.comp, "next": next, "error": e}));
                    std::thread::sleep(Duration::from_secs(2));
                    continue;
                }
            };
            if txs.is_empty() {
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
            let mut ok = true;
            for tx in &txs {
                let mut l2 = ledger.clone();
                match ix.process(tx, &mut l2, &comp_list) {
                    Ok((i, _)) => {
                        ledger = l2;
                        if let Some(i) = i.filter(|(i, _)| i.state_version >= job.from && i.state_version < job.to) {
                            out.push(i);
                        }
                    }
                    Err(e) => {
                        self.store.log(json!({"event": "backfill_process_error", "component": job.comp, "error": e}));
                        ok = false;
                        break;
                    }
                }
            }
            next = ledger.state_version + 1;
            if let Some(c) = self.store.comps.write().unwrap().get_mut(&job.comp) {
                if let CompState::Backfilling { at, .. } = &mut c.state {
                    *at = next;
                }
            }
            if !ok {
                std::thread::sleep(Duration::from_secs(2));
            }
            if let Some(rest) = gap.checked_sub(t.elapsed()) {
                std::thread::sleep(rest);
            }
        }
        out
    }

    fn merge(&self, job: &Job, new: Vec<(Item, Option<Vec<u8>>)>) {
        let _g = self.store.persist.lock().unwrap();
        let mut ix = self.store.index.write().unwrap();
        let mut merged: Vec<Arc<Item>> = Vec::with_capacity(ix.items.len() + new.len());
        let mut a = std::mem::take(&mut ix.items).into_iter().peekable();
        let mut b = new.into_iter().peekable();
        loop {
            let take_a = match (a.peek(), b.peek()) {
                (None, None) => break,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (Some(x), Some((y, _))) => {
                    if x.state_version == y.state_version {
                        let x = a.next().unwrap();
                        let (y, _) = b.next().unwrap();
                        merged.push(Arc::new(x.merged(&y)));
                        continue;
                    }
                    x.state_version < y.state_version
                }
            };
            if take_a {
                merged.push(a.next().unwrap());
            } else {
                let (mut y, raw) = b.next().unwrap();
                self.store.store_raw(&mut y, raw);
                merged.push(Arc::new(y));
            }
        }
        self.store.raw.sync();
        self.store.rewrite_index(&merged);
        ix.items = merged;
        let ledger = ix.ledger.clone();
        drop(ix);
        let comps = {
            let mut cs = self.store.comps.write().unwrap();
            if let Some(c) = cs.get_mut(&job.comp) {
                if let CompState::Backfilling { from, to, jobs, .. } = c.state.clone() {
                    c.state = if jobs <= 1 { CompState::Ready } else { CompState::Backfilling { from, to, at: from, jobs: jobs - 1 } };
                }
            }
            cs.clone()
        };
        self.store.write_cursor(&ledger, &comps);
        self.store.notify.bump();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_contains_only_at_byte_boundaries() {
        assert!(hex_contains("00abcd11", "abcd"));
        assert!(!hex_contains("0abcd111", "abcd"));
        assert!(hex_contains("0abcd1abcd", "abcd"));
        assert!(!hex_contains("", "ab"));
    }

    #[test]
    fn node_ids_of_components() {
        let h = node_id_hex("component_tdx_2_1cpykszrpj4q6u4f4sx69xhxg7mv0zhvhvrepa20p5dp745jsfxkgc6").unwrap();
        assert_eq!(h.len(), 60);
        // a component's node id starts with its entity type byte (global components: 0xc0-0xc7, bech32 "c")
        assert!(h.starts_with('c'), "{h}");
    }

    /// The serialized pieces give back exactly the bytes serde_json writes for the item, with every combination of
    /// opt-ins (the stream pages of format 2 were the item `Value` with keys removed).
    #[test]
    fn split_item_round_trip_is_byte_exact() {
        let item = json!({"state_version": 47000001u64, "epoch": 3, "round": 9, "round_timestamp": "2026-12-26T10:00:00.5Z",
            "transaction_status": "CommittedSuccess", "fee_paid": "0.25", "confirmed_at": "2026-12-26T10:00:00.5Z",
            "payload_hash": "notarizedtransaction_tdx_2_1x", "intent_hash": "txid_tdx_2_1y",
            "receipt": {"status": "CommittedSuccess", "fee_summary": {"a": "1", "b": [1, 2]}, "events": [{"name": "E", "data": {"k": "é\u{1}"}}]},
            "raw_hex": "00ff", "lite_touched": ["c"]});
        let (head, fee, events, raw) = split_item(&item).unwrap();
        assert_eq!(raw.as_deref(), Some("00ff"));
        let it = Item { state_version: 47000001, epoch: 3, round: 9, intent_hash: None, emitters: BTreeSet::new(), affected: BTreeSet::new(),
            touched: BTreeSet::new(), head, fee, events, raw: None, confirmed_ms: 0, indexed_ms: 0 };
        for (ev, fe, rh) in [(true, true, true), (true, false, false), (false, true, true), (false, false, false), (false, false, true)] {
            // format 2 way: clone, remove what was not asked for
            let mut v = item.clone();
            if let Some(r) = v["receipt"].as_object_mut() {
                if !ev {
                    r.remove("events");
                }
                if !fe {
                    r.remove("fee_summary");
                }
            }
            if !rh {
                v.as_object_mut().unwrap().remove("raw_hex");
            }
            v.as_object_mut().unwrap().remove("lite_touched");
            let mut b = vec![];
            it.write_json(&mut b, ev, fe, if rh { Some(b"00ff") } else { None });
            assert_eq!(String::from_utf8(b).unwrap(), v.to_string(), "{ev} {fe} {rh}");
        }
    }

    #[test]
    fn reconcile_adds_lowers_and_keeps() {
        let a = "component_tdx_2_1cpykszrpj4q6u4f4sx69xhxg7mv0zhvhvrepa20p5dp745jsfxkgc6".to_string();
        let b = "component_tdx_2_1cqprcva0lc0lznuafrs9yy7r3n5emw92n0ma8yxfz4676a0lqmguwr".to_string();
        let held: BTreeMap<String, Held> = [(a.clone(), Held { since: 100, missing: None })].into();
        // same since: ready; new component b with since 50 and next live 1000: backfill [50, 1000)
        let specs = [(a.clone(), (100, true, None)), (b.clone(), (50, true, None))].into();
        let (c, j) = reconcile(&held, &specs, 1000).unwrap();
        assert_eq!(c[&a].state, CompState::Ready);
        assert!(matches!(c[&b].state, CompState::Backfilling { from: 50, to: 1000, .. }));
        assert_eq!(j.len(), 1);
        // lowered since of a: backfill [20, 100)
        let specs = [(a.clone(), (20, true, None))].into();
        let (c, j) = reconcile(&held, &specs, 1000).unwrap();
        assert!(matches!(c[&a].state, CompState::Backfilling { from: 20, to: 100, .. }));
        assert_eq!((j[0].from, j[0].to), (20, 100));
        // raised since: ready, no job
        let specs = [(a.clone(), (300, true, None))].into();
        let (c, j) = reconcile(&held, &specs, 1000).unwrap();
        assert_eq!(c[&a].state, CompState::Ready);
        assert!(j.is_empty());
        // new component whose since is in the future: ready
        let specs = [(b.clone(), (5000, true, None))].into();
        let (c, _) = reconcile(&held, &specs, 1000).unwrap();
        assert_eq!(c[&b].state, CompState::Ready);
    }
}
