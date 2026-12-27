# Periscope design notes

This document explains how Periscope builds a Gateway-compatible view of a few components from a single full
node, and why it makes the choices it makes. For usage, see the [README](../README.md).

Source layout:

| File | Role |
|---|---|
| `src/main.rs` | start-up, threads (indexer, cross-checker, configuration reload, admin port) and the HTTP server (64 workers on `tiny_http` by default) |
| `src/config.rs` | `config.json`; the component list can be re-read while running |
| `src/core.rs` | JSON `POST` clients for the node's Core API and Engine State API and for the public Gateway |
| `src/index.rs` | the indexer, the in-memory index and its persistence |
| `src/decode.rs` | Core API → Gateway format: events with schema, global emitters, fees, timestamps, hashes |
| `src/api.rs` | the Gateway API subset |
| `src/sse.rs` | `GET /periscope/stream/subscribe`: the stream pushed as Server-Sent Events |
| `src/check.rs` | cross-check against the public Gateway and latency probe |
| `src/metrics.rs`, `src/logf.rs` | Prometheus metrics; rotated JSON-lines logs |
| `tools/compare_stream.py` | one-off compatibility check of streams, `committed-details` and `transaction/status` |
| `tools/compare_versions.py`, `push_delay.py`, `mem_blast.py` | comparisons between two versions: answers, delay, memory |
| `tests/` | end-to-end tests against a fake node that replays recorded answers (`tools/record_fixtures.py` records them) |

## Goals and non-goals

- **Goal:** a client written for the public Gateway works unchanged against Periscope for the endpoints it
  covers, with byte-for-byte equal data where it matters (transaction fields, receipt status, events).
- **Goal:** no answer that is silently wrong. A request Periscope cannot answer exactly is refused with 400.
- **Non-goal:** indexing the whole ledger, historical state queries, or replacing the full Gateway.

## Data source: a full node

The node is the official `radixdlt/babylon-node:v1.4.0.0` image, unchanged, in Docker. Its Core API (3333), System API
(3334), Prometheus (3335) and Engine State API (3336) are published on `127.0.0.1` only. P2P is outbound only: the node
syncs and forwards transactions without an open inbound port.

Database profile (`deploy/run-node.sh`):

- local transaction execution index **on**: the Core API's `/stream/transactions` requires it;
- account change index **off**, previous substate values **off**, historical substate values **off**: Periscope
  never reads historical state.

Stokenet was reset on 2026-08-29 with a new genesis that v1.4.0.0 already carries. The seed nodes in older
documentation no longer answer; the script uses the three seeds from the operator instructions published after the
reset, and checks the SHA-256 of `genesis.bin` before starting.

## Indexer

The indexer (`index.rs`) runs in its own thread:

1. It reads `/core/stream/transactions` in batches of 1,000 from the next state version, asking for raw SBOR events,
   state changes and the notarized payload (no decompiled manifests, blobs, messages or balance changes). When the
   batch is empty it sleeps `poll_ms` (50 ms): the Core API has no push; on errors it retries every 2 s and logs each kind of error once (the node may be behind the configured
   start for hours while it syncs).
2. For every transaction it updates the ledger state (state version, proposer timestamp) and, from `RoundUpdate`
   transactions, the epoch and round.
3. Only user transactions (`User`, `UserV2`) are candidates, each component from its own `since_state_version`
   (`start_state_version` by default).
4. A transaction is indexed when a configured component is among its events' **global emitters** or its **affected**
   entities (state changes), or is referenced by the manifest. The
   indexed item is the Gateway's committed transaction item (`state_version`, `epoch`, `round`, `round_timestamp`,
   `transaction_status`, `fee_paid`, `confirmed_at`, `payload_hash`, `intent_hash`) plus `receipt.status` and
   `receipt.events`, plus the fee summary and the raw payload; it also stores the sets of emitters and affected entities, the confirmation time and the indexing time.
5. If a transaction cannot be processed (typically because the Engine State API is briefly unavailable), the batch is
   committed up to the previous transaction and the same transaction is retried.

`started` becomes true once the indexer has passed the configured start; until then `/stream/transactions` answers
503 with `Retry-After` ("still catching up") rather than an incomplete list.

### Global emitters

The Gateway's `event_global_emitters_filter` matches the **global** entity behind each event. Events emitted by an
internal entity (a vault or a key-value store owned by a component) belong to its root global entity. Periscope
resolves it with `/engine-state/entity/info` (`info.ancestry.root_entity_address`) and caches the answer, since
ancestry never changes. Function events (emitted by a blueprint function, not by an object) belong to the package.

The Gateway applies the filter as an **AND**: every listed emitter must appear in the transaction. Periscope does
the same (`filter.is_subset(&item.emitters)`).

### Events and SBOR schemas

The Core API returns events as SBOR without schema: no type or field names. The Gateway returns them as programmatic
JSON annotated by their schema. Periscope reproduces that:

- for a `SchemaLocal` type, it fetches the schema from `/engine-state/entity/schema/entry` by entity and schema hash
  (cached), decodes it as `VersionedScryptoSchema`, and serialises the event payload with
  `SerializationParameters::WithSchema` in `Programmatic` mode, with Bech32 addresses for Stokenet;
- for a `WellKnown` type, it uses the empty schema and the well-known type id;
- it then removes `element_name` (see below).

Decoding uses `radix-common` 1.4.0, the same SBOR implementation as the node, so values are rendered exactly as the
network encodes them.

## Persistence and reindexing

There is no database. Everything is in `data_dir` (index format 3):

- `index.jsonl`: one indexed transaction per line, appended and `fsync`ed after each batch, without its raw payload;
- `raw.bin`: the raw payloads, in binary; each line of the index holds the offset and length of its own;
- `cursor.json`: last state version read, epoch, round and timestamp, the length of `raw.bin`, and for each component its
  start and whether its history is complete. It is written to a temporary file and renamed, so it is never half-written.

In memory, each transaction is kept **already serialised**, in pieces. A page of the stream is those pieces put one after
another, so nothing is serialised again on each request; raw payloads are read from `raw.bin` only when asked for.

On start:

- lines past the cursor (written before a crash) are dropped and read again, and `raw.bin` is cut to the length in the
  cursor;
- a broken line, or a payload outside the file, takes the index back to the last good transaction, and the stream is read
  again from there;
- an index of format 2 is converted in place; an older one (0.1) is set aside as `*.before-<ms>` and rebuilt.

If the index cannot be written (a full disk, for example), the process **exits with an error** instead of going on with an
index that is no longer saved. A lock file prevents two instances from sharing a directory.

The first read starts 2,000 versions before the start so that the epoch and round are known when the first candidate
transaction arrives.

### Changing the components while running

`config.json` is re-read when it changes, on `SIGHUP`, or through the admin port (loopback only, with a bearer token). A
new component is indexed live from that moment, and a separate thread reads its history from its own start, at most
`backfill_batches_per_sec` batches per second so as not to load the node. Until it ends, any query that names it gets a
503: a partial list would look complete. A test checks that the result is the index a full rebuild would give. Removing a
component takes effect at once.

## HTTP API

Only `POST` is accepted, except for `GET` on Periscope's own endpoints; empty bodies count as `{}`, and bodies over 4 MiB
get a 413. Every path under `/periscope/` also answers under `/lite/`. Requests that fail or take more than 2 s are logged
to `requests.jsonl`.

- `/stream/transactions` is served from the in-memory index. Unknown top-level keys, unsupported `kind_filter` or opt-ins,
  a query without either filter (`event_global_emitters_filter`, `affected_global_entities_filter`) or with an empty one,
  or a component outside the configured set all return 400. Cursors are opaque strings (`gl1:<state version>`, the next
  version to return in the stream's direction). `at_ledger_state` above the indexed tip returns 400.
- `/status/gateway-status` reports the last **indexed** state version, not the node's: a client that reads the tip and
  then streams up to it will never skip a transaction that is committed but not yet indexed.
- `/transaction/preview` is forwarded to the Core API, with the Gateway's names in the answer.
- `/transaction/committed-details` reads the receipt from the Core API, so it works for any committed transaction.
  Epoch and round come from the index when the transaction is indexed, otherwise from the last `RoundUpdate` before it
  in the stream.
- `/transaction/status` translates the Core API intent status into the Gateway's `status` and `intent_status`.
- `/state/entity/details` combines Core LTS (fungible balances of accounts; an account never used has none), the Engine
  State API metadata module (`typed` values of the requested keys) and, for components and packages, `details` built
  from `/entity/info` and from the package's `code_original_code` and `code_vm_type` collections (as the Gateway
  shapes them, so that a client can check the hash of the deployed code).

`TCP_NODELAY` is set on the listening socket. Without it, any answer over 1 KB waited about 40 ms for the client's delayed
acknowledgement, on Linux.

### Waiting and pushing

These are extensions of ours, listed in `release_info.lite_extensions` of `/status/gateway-status`. A client that does not
use them sees the ordinary Gateway API.

- `lite_wait_ms` in `/stream/transactions` (order `Asc`, no `at_ledger_state`): answers as soon as there is a transaction
  after the cursor, or when the time is up.
- `lite_wait_ms` in `/transaction/status`: answers when the transaction is committed and indexed
  (`lite_index_caught_up: true`), at once if it is permanently rejected, or when the time is up.
- At most `max_waits` requests wait at once, so that waiting never starves plain reads. Beyond that, the answer is
  immediate, and the stream marks it with `X-Lite-Wait: busy`.
- `GET /periscope/stream/subscribe`: one `event: transaction` per transaction, with its state version as `id`, so a client
  resumes with `Last-Event-ID`. A comment every 15 s keeps the connection alive. Beyond `max_sse_subscribers`, 503.

### Health

`/periscope/health` gives a `status` and a list of `reasons`:

| Status | Reasons | HTTP |
|---|---|---|
| `ok` | none | 200 |
| `degraded` | `not_started`, `tip_too_old`, `node_tip_stalled`, `core_api_unreachable` (over 10 s), `cross_check_differences` | 503 |
| `down` | `indexer_not_alive`, `core_api_unreachable` (over 30 s) | 503 |

`periscope --healthcheck` exits with 0 unless the process does not answer or is `down`: restarting does not cure a
`degraded` one. The image uses it as its `HEALTHCHECK`.

## Cross-check

When `public_gateway` is set, a second thread (`check.rs`) compares Periscope with the public Gateway every
`check_interval_secs`:

1. It takes the common tip (the lower of the public Gateway's and the indexed tip).
2. For each component, it reads the public Gateway's stream between the last checked version and the common tip
   (same filter, Asc, events opted in), and the same range from the index; then again by affected entity, with the raw
   payload.
3. It compares item by item: presence on both sides, the nine transaction fields listed above, `receipt.status`, and
   the full `receipt.events` array (reporting the first differing event).
4. Each round goes to `check.jsonl`; differences are also printed to stderr, and the totals are exposed in
   `/periscope/health` under `check` (`items_compared_lite`, `items_compared_public`, `differences`, `checked_up_to`).
5. Every `deep_check_interval_secs`, it also compares `committed-details` and `transaction/status` of the latest
   `deep_check_sample` indexed transactions, and `entity/details` of the components. Outputs are compared by their `hex`:
   the Core API also decodes them (`programmatic_json`), and the public Gateway returns `null` there.
6. If the last round found differences, health turns `degraded`.

## Latency probe

Every 0.5 s, transactions indexed in the last two minutes that the public Gateway has not shown yet are looked up
there, and each result goes to `latency.jsonl`: confirmation time (proposer round timestamp), `lite_ms` (indexed here
minus confirmed) and `public_ms_upper` (first seen there minus confirmed; an upper bound because of the polling
interval). After 3 minutes a transaction is recorded as "not seen". Field names such as `lite_ms`, `items_compared_lite`
and the `lite` side of a difference come from the project's earlier name, `gateway-lite`, and are kept so that existing
logs and scripts still parse.

- Because the Gateway's emitter filter is an AND, the probe sends **one query per component**. A single query with
  several components would only return transactions that touch all of them, and the others would wrongly count as
  "not seen".
- Transactions indexed more than 60 s after confirmation (catching up or reindexing) are ignored: they say nothing
  about latency at the tip.
- `"probe": false` on a component excludes it from the probe (the cross-check still covers it).

## Differences found and fixed

The cross-check found these differences with the public Gateway during development; all are fixed and covered by the
2,657-transaction comparison with 0 differences:

1. **Epoch of genesis transactions.** The Gateway reports epoch 1, round 0 before the first round update.
2. **Epoch after an epoch change.** After the round update that closes an epoch, the Gateway keeps the old epoch and
   round for the following transactions until the next `RoundUpdate`; `next_epoch` is not applied early.
3. **`element_name`.** `sbor` 1.4.0 adds `element_name` to arrays of named types in programmatic JSON; the Gateway
   does not. Periscope removes it at any depth (`decode::gateway_style`).

The end-to-end tests cover these three, the AND filters and `TCP_NODELAY`; `tests/mutants.sh` puts each bug back and checks
that a test fails.

Another bug, in the latency probe, was found later in review: it used to send one query with all pending components,
which, with AND semantics, made most transactions look unseen. It now queries per component (see above).

## Measurements

See the [README](../README.md#results) for the compatibility, speed and memory figures, and
[Full node requirements](../README.md#full-node-requirements) for the node.

In addition, measured with version 0.1 while the node was still syncing (it commits batches of about 1,000 transactions), the delay
between the node's commit and indexing was a median of 1.3 s, p95 2.5 s, maximum 3.5 s (1,533 samples). At the tip,
with about 1 tx/s, the measured median from the proposer's round timestamp to indexing was 2.8 s (1.7-3.7 s) against
at most 3.3 s (2.1-4.3 s) for the public Gateway, on only 9 samples: the time is dominated by the node's own commit,
not by the polling interval (150 ms then, 50 ms now).

## Trust model

Periscope serves whatever the node says. There are no inclusion proofs of events or state, and Radix has no light
client today: that would need the node to serve Merkle proofs. A watcher that checks another party's node should
therefore run against a different full node (its own Periscope instance, or a third party), not the one it
watches.
