#!/usr/bin/env bash
# Start a local cluster: scripts/cluster.sh [3|5] [extra node flags...]
# Peers on 127.0.0.1:700N, clients on 127.0.0.1:800N, data in data/nN.
# Stop with: scripts/cluster.sh stop
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" = "stop" ]; then
  for f in data/n*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null; rm -f "$f"; done
  exit 0
fi
N=${1:-3}; shift || true
cargo build --release --quiet --bin mbooloo-node --bin mbooloo-cli
PEERS=$(seq -s, 1 "$N" | sed -E 's/([0-9]+)/\1=127.0.0.1:700\1/g')
mkdir -p data
for i in $(seq 1 "$N"); do
  ./target/release/mbooloo-node --id "$i" --peers "$PEERS" --client "127.0.0.1:800$i" --data "data/n$i" "$@" \
    > "data/n$i.log" 2>&1 &
  echo $! > "data/n$i.pid"
done
CLIENTS=$(seq -s, 1 "$N" | sed -E 's/([0-9]+)/127.0.0.1:800\1/g')
echo "started $N nodes; try: MBOOLOO_NODES=$CLIENTS ./target/release/mbooloo-cli status"
