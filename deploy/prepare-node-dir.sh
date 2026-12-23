#!/bin/bash
# Prepares the node directory used by run-node.sh (default ~/.gateway-lite/stokenet-node, override with NODE_DIR):
#
#   $NODE_DIR/            700
#   $NODE_DIR/key/        700  the node creates its key here (node.ks) on first start
#   $NODE_DIR/node.env    600  RADIX_NODE_KEYSTORE_PASSWORD=<random>, generated here and never printed
#   $NODE_DIR/genesis/    genesis.bin goes here (download it yourself, see README: Quick start)
#
# Safe to run again: it never overwrites an existing node.env or key.
set -euo pipefail
D=${NODE_DIR:-$HOME/.gateway-lite/stokenet-node}
mkdir -p "$D/key" "$D/genesis"
chmod 700 "$D" "$D/key"
if [ ! -f "$D/node.env" ]; then
  umask 077
  printf 'RADIX_NODE_KEYSTORE_PASSWORD=%s\n' "$(openssl rand -hex 24)" > "$D/node.env"
  chmod 600 "$D/node.env"
  echo "created $D/node.env (keystore password, not shown)"
else
  echo "keeping existing $D/node.env"
fi
if [ -f "$D/genesis/genesis.bin" ]; then
  echo "0006347310c9d155fe4d625f1317e86e43bd3a550d2be2b656a2968163f95108  $D/genesis/genesis.bin" | sha256sum -c --quiet \
    && echo "genesis.bin: SHA-256 OK"
else
  echo "missing $D/genesis/genesis.bin: download the Stokenet genesis (see README) and put it there"
fi
