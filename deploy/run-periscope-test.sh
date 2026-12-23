#!/bin/bash
# Compatibility test instance (port 5299): third-party Stokenet components with events early in the ledger, plus the
# faucet (deploy/config-test.json), cross-checked against the public Gateway. Useful while the node is still syncing.
# Data in data-test/. Environment (optional): GW_TEST_CONTAINER (default periscope-test).
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=${GW_TEST_CONTAINER:-periscope-test}
[ -x target/release/periscope ] || { echo "build first: cargo build --release --locked" >&2; exit 1; }
mkdir -p data-test
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" --restart unless-stopped --network host -u "$(id -u):$(id -g)" \
  -v "$PWD:/gw" -w /gw ubuntu:24.04 /gw/target/release/periscope /gw/deploy/config-test.json
