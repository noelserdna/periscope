#!/bin/bash
# gateway-lite in a detached container (host network: it reaches the node's Core API on 127.0.0.1:3333/3336 and
# listens where config.json says, 127.0.0.1:5208 by default). Build first: cargo build --release --locked.
#
# Environment (optional): GW_CONTAINER  container name (default gateway-lite); CONFIG  config file relative to the
# repository root (default config.json). Data goes to the config's data_dir, relative to the config file.
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=${GW_CONTAINER:-gateway-lite}
CONFIG=${CONFIG:-config.json}
[ -x target/release/gateway-lite ] || { echo "build first: cargo build --release --locked" >&2; exit 1; }
[ -f "$CONFIG" ] || { echo "missing $CONFIG: cp config.example.json config.json and edit it" >&2; exit 1; }
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" --restart unless-stopped --network host -u "$(id -u):$(id -g)" \
  -v "$PWD:/gw" -w /gw ubuntu:24.04 /gw/target/release/gateway-lite "/gw/$CONFIG"
