#!/bin/bash
# Full Stokenet node (official image radixdlt/babylon-node:v1.4.0.0, unchanged) for gateway-lite.
# Core API (3333), System API (3334), Prometheus (3335) and Engine State API (3336) are bound to localhost only.
# P2P is outbound only (no inbound port published): enough to sync and to forward transactions to the mempool.
#
# Environment (all optional):
#   NODE_DIR        node directory with key/, genesis/genesis.bin and node.env  (default ~/.gateway-lite/stokenet-node;
#                   create it with deploy/prepare-node-dir.sh)
#   NODE_CONTAINER  container name   (default gateway-lite-stokenet-node)
#   LEDGER_VOLUME   Docker volume for the ledger database   (default gateway-lite-stokenet-ledger)
#   NODE_MEMORY     container memory limit   (default 12g)
#   NODE_HEAP       Java max heap option   (default -Xmx6g)
#
# WARNING: the keystore password lives in $NODE_DIR/node.env (600). Never print `docker logs` unfiltered: the image's
# entrypoint prints its environment, password included. Filter it, e.g.
#   docker logs --tail 200 gateway-lite-stokenet-node 2>&1 | grep -v -i password
set -euo pipefail
D=${NODE_DIR:-$HOME/.gateway-lite/stokenet-node}
NAME=${NODE_CONTAINER:-gateway-lite-stokenet-node}
VOLUME=${LEDGER_VOLUME:-gateway-lite-stokenet-ledger}
# Seed nodes from the Stokenet operator instructions published after the 2026-08-29 network reset (the seeds in older
# documentation no longer answer).
SEEDS="radix://node_tdx_2_1q2237aq4h3h9xxghx4x4l5h3sg0awl058t247z7jhq5geahe00hax75wcds@193.200.238.146,radix://node_tdx_2_1qfhupcz3wlexlk3ghe7rq2dfe8ayyl8zzrdrzg8a7z0swckmwxzav4vklmd@193.200.238.147,radix://node_tdx_2_1qfaxgqj0nq355827uchzu8fszg24ttktw7khew4hhcsqgd03d7lauzk59jm@193.200.238.148"
for f in "$D/node.env" "$D/genesis/genesis.bin"; do
  [ -f "$f" ] || { echo "missing $f (run deploy/prepare-node-dir.sh and see README: Quick start)" >&2; exit 1; }
done
echo "0006347310c9d155fe4d625f1317e86e43bd3a550d2be2b656a2968163f95108  $D/genesis/genesis.bin" | sha256sum -c --quiet
docker volume create "$VOLUME" >/dev/null
docker run -d --name "$NAME" --restart unless-stopped --init \
  --ulimit nofile=65536:65536 --memory "${NODE_MEMORY:-12g}" \
  -p 127.0.0.1:3333:3333 -p 127.0.0.1:3334:3334 -p 127.0.0.1:3335:3335 -p 127.0.0.1:3336:3336 \
  -v "$VOLUME":/home/radixdlt/RADIXDB \
  -v "$D/key":/home/radixdlt/key \
  -v "$D/genesis":/genesis:ro \
  --env-file "$D/node.env" \
  -e LOCAL_USER_ID="${LOCAL_USER_ID:-$(id -u)}" \
  -e JAVA_OPTS="--enable-preview -server -Xms2g ${NODE_HEAP:--Xmx6g} -XX:MaxDirectMemorySize=2048m -XX:+HeapDumpOnOutOfMemoryError -XX:+UseCompressedOops -Djavax.net.ssl.trustStore=/etc/ssl/certs/java/cacerts -Djavax.net.ssl.trustStoreType=jks -Djava.security.egd=file:/dev/urandom -DLog4jContextSelector=org.apache.logging.log4j.core.async.AsyncLoggerContextSelector" \
  -e RADIXDLT_LOG_LEVEL=info \
  -e RADIXDLT_NETWORK_ID=2 \
  -e RADIXDLT_GENESIS_DATA_FILE=/genesis/genesis.bin \
  -e RADIXDLT_NETWORK_SEEDS_REMOTE="$SEEDS" \
  -e RADIXDLT_VALIDATOR_KEY_LOCATION=/home/radixdlt/key/node.ks \
  -e RADIXDLT_NODE_KEY_CREATE_IF_MISSING=true \
  -e RADIXDLT_DB_LOCATION=/home/radixdlt/RADIXDB \
  -e RADIXDLT_DB_LOCAL_TRANSACTION_EXECUTION_INDEX_ENABLE=true \
  -e RADIXDLT_DB_ACCOUNT_CHANGE_INDEX_ENABLE=false \
  -e RADIXDLT_DB_KEEP_PREVIOUS_SUBSTATE_VALUES=false \
  -e RADIXDLT_DB_HISTORICAL_SUBSTATE_VALUES_ENABLE=false \
  radixdlt/babylon-node:v1.4.0.0
echo "started $NAME (ledger volume $VOLUME). Follow the sync with:"
echo "  curl -s -X POST localhost:3333/core/status/network-status -H 'content-type: application/json' -d '{\"network\":\"stokenet\"}'"
