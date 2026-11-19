#!/usr/bin/env bash
# Benchmarks on a local cluster. Writes bench/results/throughput.jsonl and failover.jsonl.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release --quiet
B="flock /tmp/zaleo-heavy.lock ./target/release/mbooloo-bench"
T=bench/results/throughput.jsonl; F=bench/results/failover.jsonl
rm -f "$T" "$F"
for n in 3 5; do
  for batch in on off; do
    for pipe in on off; do
      $B throughput --nodes $n --batch $batch --pipeline $pipe --clients 64 --seconds 8 --out $T
    done
  done
done
# Latency at low and high concurrency, and the cost of fsync.
for c in 1 8 256; do $B throughput --nodes 3 --clients $c --seconds 8 --out $T; done
$B throughput --nodes 3 --clients 1 --seconds 8 --fsync off --out $T
$B throughput --nodes 3 --clients 64 --seconds 8 --fsync off --out $T
# Read paths.
for m in log readindex lease; do
  $B throughput --nodes 3 --workload get --read-mode $m --clients 64 --seconds 8 --out $T
done
# Leader failover.
$B failover --nodes 3 --trials 40 --out $F
$B failover --nodes 5 --trials 40 --out $F
