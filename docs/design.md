# Periscope design notes

This document explains how Periscope builds a Gateway-compatible view of a few components from a single full
node, and why it makes the choices it makes. For usage, see the [README](../README.md).

Source layout:

| File | Role |
|---|---|
| `src/main.rs` | configuration, threads (indexer, cross-checker) and the HTTP server (8 workers on `tiny_http`) |
| `src/core.rs` | JSON `POST` clients for the node's Core API and Engine State API and for the public Gateway |
| `src/index.rs` | the indexer, the in-memory index and its persistence |
| `src/decode.rs` | Core API → Gateway format: events with schema, global emitters, fees, timestamps, hashes |
| `src/api.rs` | the Gateway API subset |
| `src/check.rs` | cross-check against the public Gateway and latency probe |
| `tools/compare_stream.py` | one-off compatibility check of streams, `committed-details` and `transaction/status` |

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

1. It reads `/core/stream/transactions` in batches of 1,000 from the next state version, asking for raw SBOR events
   only (no manifests, blobs, messages, balance changes or raw transactions). When the batch is empty it sleeps
   150 ms; on errors it retries every 2 s and logs each kind of error once (the node may be behind the configured
   start for hours while it syncs).
2. For every transaction it updates the ledger state (state version, proposer timestamp) and, from `RoundUpdate`
   transactions, the epoch and round.
3. Only user transactions (`User`, `UserV2`) at or after `start_state_version` are candidates. A cheap test runs first:
   does any event come from a configured global entity, or from an internal entity? Only then are emitters resolved.
4. A transaction is indexed when the set of its events' **global emitters** intersects the configured components. The
   indexed item is the Gateway's committed transaction item (`state_version`, `epoch`, `round`, `round_timestamp`,
   `transaction_status`, `fee_paid`, `confirmed_at`, `payload_hash`, `intent_hash`) plus `receipt.status` and
   `receipt.events`, and it also stores the set of emitters, the confirmation time and the indexing time.
5. If a transaction cannot be processed (typically because the Engine State API is briefly unavailable), the batch is
   committed up to the previous transaction and the same transaction is retried.

`started` becomes true once the indexer has passed the configured start; until then `/stream/transactions` answers
500 ("still catching up") rather than an incomplete list.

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

There is no database. Everything is in `data_dir`:

- `index.jsonl`: one indexed transaction per line, appended and `fsync`ed after each batch;
- `cursor.json`: last state version read, epoch, round and timestamp, plus the **component set and start** the index
  was built with. It is written to a temporary file and renamed, so it is never half-written.

On start the index is loaded into memory; lines past the cursor (written before a crash, after the last cursor) are
dropped and read again from the node, and duplicates are skipped.

If `config.json` now lists a component that the index was not built with, or a lower `start_state_version`, the
stored index cannot be complete for it: serving it would return an empty list that looks correct. In that case
Periscope renames `index.jsonl` and `cursor.json` to `*.before-<ms>` and reads the stream again from the start.
Removing a component does not trigger a rebuild (the index is a superset).

The first read starts 2,000 versions before `start_state_version` so that the epoch and round are known when the first
candidate transaction arrives.

## HTTP API

`main.rs` runs 8 worker threads over one `tiny_http` server. Only `POST` is accepted (plus `GET /periscope/health` and its
alias `GET /lite/health`); empty bodies count as `{}`. Requests that fail or take more than 2 s are logged to `requests.jsonl`.

- `/stream/transactions` is served from the in-memory index. Unknown top-level keys, unsupported `kind_filter`,
  opt-ins other than `receipt_events`, an empty or missing `event_global_emitters_filter`, or a component outside the
  configured set all return 400. Cursors are opaque strings (`gl1:<state version>`, the next version to return in the
  stream's direction). `at_ledger_state` above the indexed tip returns 400.
- `/status/gateway-status` reports the last **indexed** state version, not the node's: a client that reads the tip and
  then streams up to it will never skip a transaction that is committed but not yet indexed.
- `/transaction/committed-details` reads the receipt from the Core API, so it works for any committed transaction.
  Epoch and round come from the index when the transaction is indexed, otherwise from the last `RoundUpdate` before it
  in the stream.
- `/transaction/status` translates the Core API intent status into the Gateway's `status` and `intent_status`.
- `/state/entity/details` combines Core LTS (fungible balances of accounts; an account never used has none), the Engine
  State API metadata module (`typed` values of the requested keys) and, for components and packages, `details` built
  from `/entity/info` and from the package's `code_original_code` and `code_vm_type` collections (as the Gateway
  shapes them, so that a client can check the hash of the deployed code).

## Cross-check

When `public_gateway` is set, a second thread (`check.rs`) compares Periscope with the public Gateway every
`check_interval_secs`:

1. It takes the common tip (the lower of the public Gateway's and the indexed tip).
2. For each component, it reads the public Gateway's stream between the last checked version and the common tip
   (same filter, Asc, events opted in), and the same range from the index.
3. It compares item by item: presence on both sides, the nine transaction fields listed above, `receipt.status`, and
   the full `receipt.events` array (reporting the first differing event).
4. Each round goes to `check.jsonl`; differences are also printed to stderr, and the totals are exposed in
   `/periscope/health` under `check` (`items_compared_lite`, `items_compared_public`, `differences`, `checked_up_to`).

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

Another bug, in the latency probe, was found later in review: it used to send one query with all pending components,
which, with AND semantics, made most transactions look unseen. It now queries per component (see above).

## Measurements

See the [README](../README.md#results) for the compatibility, speed and memory figures, and
[Full node requirements](../README.md#full-node-requirements) for the node.

In addition, measured while the node was still syncing (it commits batches of about 1,000 transactions), the delay
between the node's commit and indexing was a median of 1.3 s, p95 2.5 s, maximum 3.5 s (1,533 samples). At the tip,
with about 1 tx/s, the measured median from the proposer's round timestamp to indexing was 2.8 s (1.7-3.7 s) against
at most 3.3 s (2.1-4.3 s) for the public Gateway, on only 9 samples: the time is dominated by the node's own commit,
not by the 150 ms polling interval.

## Trust model

Periscope serves whatever the node says. There are no inclusion proofs of events or state, and Radix has no light
client today: that would need the node to serve Merkle proofs. A watcher that checks another party's node should
therefore run against a different full node (its own Periscope instance, or a third party), not the one it
watches.
