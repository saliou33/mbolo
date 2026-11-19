#!/usr/bin/env bash
# Clean-code sweeps and mutation sweeps; writes bench/results/sim-*.json and mutation-*.json.
set -uo pipefail
cd "$(dirname "$0")/.."
cargo build --release --quiet --bin mbooloo-sim
S=./target/release/mbooloo-sim
L="flock /tmp/zaleo-heavy.lock"
$L $S --seeds 0..10000 --threads 4 --read-mode readindex --json bench/results/sim-readindex.json | tail -2
$L $S --seeds 0..5000  --threads 4 --read-mode lease     --json bench/results/sim-lease.json | tail -2
$L $S --seeds 0..3000  --threads 4 --read-mode log       --json bench/results/sim-log.json | tail -2
for b in truncate-on-append skip-log-check read-without-quorum fsync-lies; do
  $L $S --seeds 0..2000 --threads 4 --bug $b --json bench/results/mutation-$b.json | grep -E "^seeds"
done
$L $S --seeds 0..2000 --threads 4 --read-mode lease --bug long-lease --json bench/results/mutation-long-lease.json | grep -E "^seeds"
