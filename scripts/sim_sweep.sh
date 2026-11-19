#!/usr/bin/env bash
# Clean-code sweeps and mutation sweeps; writes bench/results/sim-*.json and mutation-*.json.
set -uo pipefail
cd "$(dirname "$0")/.."
cargo build --release --quiet --bin mbooloo-sim
S=./target/release/mbooloo-sim
L=""
$L $S --seeds 0..10000 --threads 4 --read-mode readindex --json bench/results/sim-readindex.json | tail -2
$L $S --seeds 0..5000  --threads 4 --read-mode lease     --json bench/results/sim-lease.json | tail -2
$L $S --seeds 0..3000  --threads 4 --read-mode log       --json bench/results/sim-log.json | tail -2
for d in 0.3 0.5; do
  for m in readindex lease; do
    $L $S --seeds 0..2000 --threads 4 --read-mode $m --drift $d --json bench/results/sim-$m-drift-$d.json | grep -E "^seeds"
  done
done
$L $S --seeds 0..3000 --threads 4 --membership --json bench/results/sim-membership.json | grep -E "^seeds"
$L $S --seeds 0..1000 --threads 4 --membership --read-mode lease --drift 0.3 --json bench/results/sim-membership-lease-drift-0.3.json | grep -E "^seeds"
$L $S --seeds 0..5000 --threads 4 --membership --bug unsafe-conf-change --stop-on-failure --json bench/results/mutation-unsafe-conf-change.json | grep -E "^FAIL|^seeds"
for b in truncate-on-append skip-log-check read-without-quorum fsync-lies; do
  $L $S --seeds 0..2000 --threads 4 --bug $b --json bench/results/mutation-$b.json | grep -E "^seeds"
done
$L $S --seeds 0..2000 --threads 4 --read-mode lease --bug long-lease --json bench/results/mutation-long-lease.json | grep -E "^seeds"
$L $S --seeds 0..20000 --threads 4 --bug forget-vote --stop-on-failure --json bench/results/mutation-forget-vote.json | grep -E "^FAIL|^seeds"
$L $S --seeds 0..20000 --threads 4 --bug commit-old-term --stop-on-failure --json bench/results/mutation-commit-old-term.json | grep -E "^FAIL|^seeds"
