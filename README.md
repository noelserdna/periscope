<p align="center">
  <img src="assets/banner.jpg" alt="A brass periscope rising above a sea-green ocean, looking over a chain of glowing blocks" width="100%">
  <br><img src="assets/banner.svg" alt="Periscope — See the ledger through your own node." width="100%">
</p>

<p align="center">
  <img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-0F4C45">
  <img alt="Rust 1.92" src="https://img.shields.io/badge/rust-1.92-D4A537">
  <img alt="Network: Stokenet" src="https://img.shields.io/badge/network-Stokenet-3FA48F">
</p>

<p align="center">
  <b>See the ledger through your own node.</b><br>
  <a href="README.es.md">Español</a> · <a href="docs/design.md">Design notes</a> · <a href="#name">Why “Periscope”</a>
</p>

---

Almost every Radix bot, watcher and dApp backend looks at the ledger through the same window: one public Gateway. When
that window fogs up, slows down or closes, they all go blind together, and a watcher that checks somebody else's work
ends up reading the truth from a source it does not control. **Periscope** gives you your own line of sight. It is a
light Radix Gateway that runs next to your own full node, serves a subset of the
[Radix Gateway API](https://github.com/radixdlt/babylon-gateway) from the node's Core API, and indexes only the
components you care about. Your client changes one base URL; nothing else.

## What it is

A single Rust binary, with no database, that sits on top of a Radix full node (`babylon-node`):

- it reads every committed transaction from the node's **Core API** stream;
- it keeps only the transactions that touch **your components**: events emitted by them (or by entities they own, such
  as their vaults) or changes to their state, and stores them already in the Gateway's JSON format, with events decoded through their on-ledger
  schema;
- it answers the Gateway API endpoints a typical bot or dApp backend needs, with the same request and response
  shapes, so that an existing client only has to change its base URL.

Since 0.2 it can also **push**: a client may subscribe to its components and receive each transaction as soon as it is
indexed, instead of asking again and again.

It is not a replacement for the full Gateway. It covers a deliberate subset and refuses everything else, out loud.

## What is new in 0.2

| | |
|---|---|
| **Push instead of polling** | Server-Sent Events (`/periscope/stream/subscribe`) and long-polling (`lite_wait_ms`) |
| **Read your own writes** | `/transaction/status` can wait until a transaction is committed *and* indexed |
| **Much less memory** | 357 MB → 20 MB on our own instance, with 18 components |
| **Faster pages** | 100 transactions with events: 6.9 ms → 0.9 ms (median, on localhost) |
| **Add components while running** | Edit `config.json`; the history is filled in the background |
| **Preview and one more filter** | `/transaction/preview` and `affected_global_entities_filter` |
| **Honest health** | `ok`, `degraded` or `down` with reasons, HTTP 503 when not `ok`, and Prometheus metrics |
| **Survives damage** | A corrupt or cut index is rolled back to the last good entry and read again |
| **Regression tests** | 20 tests, 15 of them end to end against recorded answers of a real node and of the public Gateway |

The "before" figures are from our own instance just before 0.2, not from the published 0.1.0. Upgrading? See
[Upgrading from 0.1](#upgrading-from-01).

## Why

- **No single point of failure.** Most Radix clients depend on one public Gateway. Its funding and continuity are not
  guaranteed, and when it is slow or down, every client that depends on it stops too.
- **Independent sources.** A watcher, an arbiter or a bot that checks somebody else's behaviour needs a source of
  truth that is not the one it is watching. Your own node plus Periscope gives you that.
- **Latency and control.** Your index lives next to your node; you choose what is indexed, how long it is kept and
  when it is upgraded.

We have not found any published light Gateway for Radix. The official Gateway is a full indexer of the whole ledger
(PostgreSQL plus several services): a lot to keep afloat if all you follow is a handful of components.

## What it is for

Bots, watchers, oracles, keepers and dApp backends that follow **a few components** and need to read their events,
submit transactions and check their status, without depending on a third-party service.

Periscope was born as the data source of an off-chain inference node and its watcher in a research project on
Stokenet, and was then made generic.

## How it works

```mermaid
flowchart LR
    subgraph node["Your full node (babylon-node, Docker)"]
        core["Core API :3333<br/>/stream/transactions<br/>/transaction/*, /lts/*"]
        engine["Engine State API :3336<br/>schemas, entity info,<br/>metadata, package code"]
    end
    subgraph psc["Periscope"]
        idx["Indexer<br/>your components only,<br/>SBOR → Gateway JSON"]
        store[("index.jsonl<br/>raw.bin<br/>cursor.json")]
        api["HTTP API :5208<br/>Gateway API subset<br/>+ push (SSE)"]
        chk["Cross-checker<br/>and latency probe"]
    end
    pub["Public Gateway"]
    client["Your bot / watcher / dApp<br/>GATEWAY=http://127.0.0.1:5208"]

    core -- "committed transactions" --> idx
    engine -- "schemas, root entities" --> idx
    idx --> store
    store --> api
    core -- "submit, preview, status, receipt, balances" --> api
    engine -- "metadata, details" --> api
    api <--> client
    store --> chk
    pub -- "same queries" --> chk
```

1. The **indexer** walks `/core/stream/transactions` in batches of 1,000, tracks epoch and round from the round-update
   transactions, and resolves each event's **global emitter** (an internal entity such as a vault maps to its root
   component, through the Engine State API), which reproduces the Gateway's `event_global_emitters_filter`.
   State changes give the affected entities (`affected_global_entities_filter`).
2. The Core API returns events as schemaless SBOR. The indexer fetches the package schema by hash (cached) and
   serialises each event as **programmatic JSON with type and field names**, which is what the Gateway returns.
3. Indexed transactions are appended to `data/index.jsonl`, their raw payloads to `data/raw.bin`, and the read position
   is kept in `data/cursor.json`. On restart the index is reloaded and checked. A component added later is filled in from
   its own start, in the background, without stopping the rest.
4. The **HTTP API** serves streams from the index, pushes new transactions to subscribers, and forwards submit, preview,
   status, receipts, balances and metadata to the node, translated into Gateway format.
5. The optional **cross-checker** compares, every minute and component by component, its stream with the public
   Gateway's (transaction fields, full events and raw payload), every ten minutes it checks a sample in more depth, and a **latency probe** records when each source first had each
   transaction. It is how Periscope keeps itself honest: a second bearing on the same target.

More detail in [docs/design.md](docs/design.md).

## Results

Measured on Stokenet with `babylon-node` v1.4.0.0. Unless noted, under the project's earlier name, `gateway-lite`.

### Version 0.2

Our own instance: 18 components, about 2,200 transactions, on a desktop PC next to its node (WSL2 and Docker),
December 2026.

| Test | Result |
|---|---|
| Comparison with the public Gateway | 1,776 transactions and 1,714 events, plus 73 `committed-details` and `status` answers: **0 differences** |
| This repository's code, 7 components, checked again before publishing | 1,136 stream items and 189 deeper checks against the public Gateway: **0 differences** |
| Same answers as the version before | 6,390 stream pages (866 MB): **identical byte for byte** |
| RAM in use | **20 MB**, down from 357 MB; 26 MB after 20 hours running. Short peak of 214 MB when loading an old index |
| Page of 100 transactions with events (median, localhost) | **0.94 ms**, down from 6.91 ms |
| The same page with raw payloads | 3.45 ms, down from 7.74 ms |
| Push against polling every 300 ms (22 transactions) | a client learns of a transaction about **0.2 s** earlier (median) |
| Restart to healthy | 0.86 s |

Push does not make the ledger faster: from the proposer's timestamp to the client the median was still about 1.3 s, nearly
all of it the node's own commit (and, in that test, a tunnel to the node). Stokenet has little traffic, so that sample is
small.

### Version 0.1

On a laptop (i7-7700HQ, 8 threads, 23 GB RAM, WSL2 and Docker):

| Test | Result |
|---|---|
| Continuous cross-check with the public Gateway (12 third-party components plus the faucet, state versions 1 to 3,488,438) | **2,657 transactions compared, 0 differences** (transaction fields, receipt status and full events) |
| `committed-details` plus `transaction/status`, 48 random transactions | **48/48 identical** |
| Time to read the stream of 13 components | **1.9 s** with Periscope vs **16.2 s** with the public Gateway |
| Indexer catch-up | ~4,000 tx/s on an idle machine; always far ahead of the node |
| End to end | Only data source of an off-chain inference node and its watcher: 3 live requests submitted, answered and verified through Periscope |

Read the 1.9 s vs 16.2 s comparison for what it is: **localhost against a remote service**. It mostly measures network
latency, not a faster implementation. At the tip of the ledger the measured advantage was about 0.5 s (9 samples).

Differences found by the cross-check during development, all fixed: the epoch of genesis transactions, the epoch and
round kept by the Gateway after an epoch-closing round, and an `element_name` field that `sbor` 1.4.0 adds to arrays of
named types and the Gateway does not (see [docs/design.md](docs/design.md#differences-found-and-fixed)).

## Endpoints

All Gateway endpoints take a JSON `POST`, as in the Gateway API.

| Endpoint | Source | Notes |
|---|---|---|
| `POST /status/gateway-status` | index | `ledger_state` is the last **indexed** state version (not the node's), so that "tip, then stream" never misses a transaction |
| `POST /status/network-configuration` | Core API | `network_id`, `network_name`, `well_known_addresses` |
| `POST /stream/transactions` | index | `event_global_emitters_filter` or `affected_global_entities_filter` is **required** and may only list configured components (AND semantics, as the Gateway); supports `from_ledger_state`, `at_ledger_state`, `cursor`, `order`, `limit_per_page` (≤ 100), `kind_filter` `User`/`All`, and the opt-ins `receipt_events`, `raw_hex` and `receipt_fee_summary`. Optional `lite_wait_ms` |
| `POST /transaction/submit` | Core API | returns `{duplicate}`; node errors are passed through with their code |
| `POST /transaction/preview` | Core API | dry run of a manifest, forwarded to the node; same fields as the Gateway |
| `POST /transaction/status` | Core API | the Core API intent status translated into the Gateway's `status` and `intent_status` (`PermanentRejection` → `PermanentlyRejected`, `InMempool` → `Pending`, `NotSeen` → `Unknown`…). Optional `lite_wait_ms` |
| `POST /transaction/committed-details` | Core API receipt | any committed transaction, not only indexed ones; opt-ins `receipt_fee_summary`, `receipt_output`, `receipt_events` (decoded with schema) and `receipt_state_changes`, which returns **only** `new_global_entities` |
| `POST /state/entity/details` | Core LTS and Engine State API | fungible balances of accounts (`aggregation_level` `Global`), explicit metadata (`typed` value), and `details` of components (package, blueprint) and packages (code hash, VM type and code) |

Periscope's own endpoints (each one also answers under `/lite/…`, the project's first name):

| Endpoint | What it gives |
|---|---|
| `GET /periscope/stream/subscribe` | new transactions of your components, pushed (Server-Sent Events) |
| `GET`/`POST /periscope/health` | `status` (`ok`, `degraded`, `down`) with `reasons`, indexed tip, node tip, lag, memory, components and cross-check counters. **503 when not `ok`** |
| `GET /periscope/metrics` | the same and request timings, in Prometheus format (names start with `gl_`) |
| `POST /periscope/admin/reload` | re-reads the component list. Only on the optional admin port, with a token |

**Anything outside this subset returns 400 on purpose**: an unsupported filter or opt-in, or a component that is not
indexed, is refused with an explicit message instead of being answered with an empty list that looks correct. Unknown
paths return 404. While the index is loading, catching up or filling in a new component, the answer is **503** with
`Retry-After`.

## Push: stop polling

Subscribe to one or more components and receive each transaction as the same JSON item the stream returns:

```bash
curl -N 'localhost:5208/periscope/stream/subscribe?affected=<component_address>&opt_ins=receipt_events'
# id: 47562160
# event: transaction
# data: {"transaction_status":"CommittedSuccess",…}
```

| Parameter | Meaning |
|---|---|
| `affected`, `emitters` | components, separated by commas; at least one of the two. Same meaning as the stream filters |
| `from` | first state version to send (default: the next one indexed) |
| `opt_ins` | `receipt_events`, `raw_hex`, `receipt_fee_summary`, separated by commas |
| `ledger=1` | also sends an event each time the ledger advances |

After a cut, reconnect with the `Last-Event-ID` header (standard `EventSource` clients do it on their own) and nothing is lost.

If you prefer plain requests, add `lite_wait_ms` (10,000 at most):

- in `/stream/transactions` with `order: "Asc"`, the answer waits until there is something after your cursor;
- in `/transaction/status`, it waits until the transaction is committed **and indexed**, so the next read already sees it.

A client can tell whether these extensions are there by looking at `release_info.lite_extensions` in
`/status/gateway-status`.

## Quick start

Requirements: Docker, a Rust toolchain (1.92 or newer), `openssl` and `sha256sum`, and room for a full node (see
[Full node requirements](#full-node-requirements)).

**1. Prepare the node directory** (key, keystore password and genesis):

```bash
./deploy/prepare-node-dir.sh          # creates ~/.periscope/stokenet-node (override with NODE_DIR)
```

This creates `key/` (700), where the node generates its own key on first start, and `node.env` (600) with a random
`RADIX_NODE_KEYSTORE_PASSWORD`, which is never printed. Then download the Stokenet `genesis.bin` (669 bytes) as
described in the Stokenet operator instructions published after the 2026-08-29 network reset, put it in
`~/.periscope/stokenet-node/genesis/`, and run the script again: it checks the SHA-256
(`0006347310c9d155fe4d625f1317e86e43bd3a550d2be2b656a2968163f95108`).

**2. Start the full node** and wait for it to sync (hours, see below):

```bash
./deploy/run-node.sh
curl -s -X POST localhost:3333/core/status/network-status \
  -H 'content-type: application/json' -d '{"network":"stokenet"}' | grep -o '"state_version":[0-9]*' | head -1
```

> **Never print `docker logs` of the node unfiltered**: the image's entrypoint writes its environment, keystore
> password included. Use for example `docker logs --tail 200 periscope-stokenet-node 2>&1 | grep -v -i password`.

**3. Build:**

```bash
cargo build --release --locked
```

**4. Configure:** copy the template and list your components; set `start_state_version` just before the oldest of
them was deployed.

```bash
cp config.example.json config.json
$EDITOR config.json
```

**5. Run** it directly or in a container:

```bash
./target/release/periscope config.json      # foreground
./deploy/run-periscope.sh                   # or detached, in Docker (host network)
```

Or build the small static image instead (no Rust toolchain needed; the image holds the binary and nothing else):

```bash
docker build -t periscope .
mkdir -p data
docker run -d --name periscope --restart unless-stopped --network host --user "$(id -u):$(id -g)" \
  -v "$PWD/config.json:/config/config.json:ro" -v "$PWD/data:/config/data" periscope
```

**6. Check it:**

```bash
curl -s localhost:5208/periscope/health
# {"status":"ok","reasons":[],…,"indexed_state_version":…,"node_state_version":…,"lag":0,…}
```

**7. Point your client at it.** Any client that takes the Gateway base URL from configuration only needs:

```bash
GATEWAY=http://127.0.0.1:5208
```

To compare a component's stream and a sample of transactions with the public Gateway yourself:

```bash
python3 tools/compare_stream.py http://127.0.0.1:5208 <component_address> --from <state_version> --sample 5
```

## Configuration

`config.json` (path given as the first argument, `./config.json` by default). `config.example.json` is a commented
template. Data paths are relative to the configuration file.

| Key | Default | Meaning |
|---|---|---|
| `start_state_version` | required | First state version indexed, and the default start of every component. Set it just before your oldest component was deployed |
| `components` | required | Addresses to index: strings, or objects `{"address", "name", "since_state_version", "since_intent", "probe"}`. `name` is a note; `since_state_version` (or `since_intent`, the transaction that created it) is where its history starts; `probe` (default `true`) includes it in the latency probe. **Re-read while running** |
| `core_api` | `http://127.0.0.1:3333/core` | Core API of your node |
| `engine_state_api` | `http://127.0.0.1:3336/engine-state` | Engine State API of your node |
| `listen` | `127.0.0.1:5208` | Address of the HTTP API (keep it on localhost) |
| `data_dir` | `data` | Index, cursor and logs |
| `public_gateway` | none | Public Gateway for the cross-check and the latency probe; omit it to disable both. Stokenet: `https://stokenet.radixdlt.com` |
| `check_interval_secs` | `60` | Seconds between cross-check rounds |
| `deep_check_interval_secs`, `deep_check_sample` | `600`, `5` | How often, and on how many recent transactions, the deeper check runs |
| `poll_ms` | `50` | Pause between two questions to the node when up to date |
| `backfill_batches_per_sec` | `2` | Speed limit when filling in an added component (batches of 1,000 versions), to spare the node |
| `max_wait_ms`, `max_waits` | `10000`, `48` | Longest `lite_wait_ms`, and how many requests may wait at once |
| `max_sse_subscribers` | `64` | Subscribers at once |
| `health_max_tip_age_ms` | `15000` | Health turns `degraded` when the last indexed version is older than this |
| `admin_listen`, `admin_token_file` | none | Optional admin port (loopback only) and the file with its token (16 characters or more) |
| `log_max_bytes`, `log_keep` | 10 MiB, `3` | Size at which each log is rotated, and copies kept |

**Adding or removing a component** needs no restart: save `config.json` and Periscope notices within a second (`SIGHUP`
and the admin port work too). Until the history of a new component is complete, queries that name it get a 503. The other
settings need a restart.

Files in `data_dir`: `index.jsonl` (indexed transactions), `raw.bin` (their raw payloads), `cursor.json` (read position
and components), `lock` (one instance per directory),
`check.jsonl` (cross-check rounds and differences), `latency.jsonl` (latency probe), `indexer.jsonl` (indexer events
and errors) and `requests.jsonl` (requests that failed or took more than 2 s). When the index is rebuilt, the old
`index.jsonl` and `cursor.json` are kept as `*.before-<ms>`.

Deployment scripts read these environment variables: `NODE_DIR`, `NODE_CONTAINER`, `LEDGER_VOLUME`, `NODE_MEMORY`,
`NODE_HEAP` (`run-node.sh`), `GW_CONTAINER` and `CONFIG` (`run-periscope.sh`).

### Upgrading from 0.1

- The index has a new format. On its first start, 0.2 sets the old files aside as `*.before-<ms>` and reads the stream
  again from `start_state_version`. Once it is healthy you can delete them. Version 0.1 cannot read the new format.
- **Health now answers 503 when it is not `ok`** (it was always 200). Check any monitoring that only looks at the code.
- "Still catching up" is now a 503 with `Retry-After` (it was a 500).
- Your `config.json` works as it is.

**Coming from `gateway-lite`?** The defaults now use the `periscope` prefix: node directory `~/.periscope/stokenet-node`,
containers `periscope-stokenet-node` and `periscope`, ledger volume `periscope-stokenet-ledger`. To keep an existing,
already synced node, point the scripts at the old names with `NODE_DIR`, `NODE_CONTAINER`, `LEDGER_VOLUME` and
`GW_CONTAINER`. The configuration file is the same, and an index made by `gateway-lite` with format 2 is
converted on start.

## Full node requirements

Periscope itself is tiny; the full node is the expensive part. Measured on Stokenet (`babylon-node` v1.4.0.0,
December 2026):

| | Measured |
|---|---|
| Ledger to sync | ~44.7 M state versions since the 2026-08-29 reset (mostly empty rounds) |
| Sync speed | 450-700 tx/s on an idle laptop (i7-7700HQ); 310-410 tx/s with the machine loaded. A cloud VPS (Xeon Skylake 2.0 GHz) did ~430 tx/s |
| Sync time | **~29 h of active syncing** on a shared laptop (about 18 h estimated on an idle one) |
| Disk | **37-54 GB** at the tip depending on compactions; peak of 63 GB during sync |
| RAM | 1.2 GB at start, 4.6-4.8 GB after 3 M versions (container limit 12 GB, Java heap 6 GB) |
| Snapshots | none for Stokenet: the operator instructions say there is no snapshot to restore |

Sync runs on **a single thread** (`SyncRunner` at 92-100 % of one core): more cores do not help, only a faster core
does. The node profile used by `run-node.sh` enables the local transaction execution index (required by the Core API
stream) and disables the account change index and historical substate values, which Periscope does not need.

## Limitations

- **You trust your own node.** There are no inclusion proofs: Periscope serves what your node says. This is a
  self-hosted Gateway, not a light client.
- **Only the configured components.** Streams for anything else are refused. A component added later has to be filled
  in from its start, which takes a while if that was long ago.
- **Subset of the API.** No `manifest_classes`, `affected_global_entities` or other stream opt-ins (filtering by affected entity does work);
  `receipt_state_changes` only returns `new_global_entities`; metadata only as `typed` (no `raw_hex` or
  `last_updated_at_state_version`).
- **No TLS and no authentication.** It is meant to listen on `127.0.0.1` only, next to the client.
- **Stokenet only.** The network is fixed to Stokenet in the code and it has only been tested there.
- The index is held in memory, except the raw payloads. It suits a few components, not busy ones with millions of
  transactions, and we have not measured it with thousands of components.
- The low memory figures are for the static image (musl). A plain `cargo build` on most Linux systems uses the glibc
  allocator, which keeps more memory after a burst.
- Without an inbound P2P port the node syncs and forwards transactions, but does not serve other peers.

## Roadmap

- **A real light client:** verify events and state against Merkle proofs served by the node, so that the node does
  not have to be trusted. This needs the node to serve those proofs, which it does not do today.
- **Mainnet** support, after enough time on Stokenet.
- **More endpoints and opt-ins**, driven by what clients actually need (substate changes, more entity details).

## Name

A periscope lets you see the surface without leaving your own hull. That is the whole idea here: you look at the
ledger through your own node, not through somebody else's window. It is also a narrow instrument on purpose. It shows
what you point it at (your components) and nothing else, and it does not pretend to see more than it does. The
project was first called `gateway-lite`; `/lite/health` stays as an alias so that existing checks keep working.

## License

Apache License 2.0. See [LICENSE](LICENSE).

## Acknowledgements

- [Radix](https://www.radixdlt.com/) and the [babylon-node](https://github.com/radixdlt/babylon-node) team: the full
  node, its Core and Engine State APIs, and the `radix-common` crate that decodes SBOR exactly as the network does.
- The [Radix Gateway](https://github.com/radixdlt/babylon-gateway), whose API and behaviour this project reproduces.
