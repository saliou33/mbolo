#!/usr/bin/env bash
# Benchmarks on a local cluster; every throughput config runs 3 times (the
# machine is shared, so tables report the median and the load average).
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release --quiet
B="./target/release/mbooloo-bench"
T=bench/results/throughput.jsonl; F=bench/results/failover.jsonl
rm -f "$T" "$F"
for rep in 1 2 3; do
  for n in 3 5; do
    for batch in on off; do
      for pipe in on off; do
        for c in 4 64; do
          $B throughput --nodes $n --batch $batch --pipeline $pipe --clients $c --seconds 6 --out $T
        done
      done
    done
  done
  for c in 1 256; do $B throughput --nodes 3 --clients $c --seconds 6 --out $T; done
  for c in 1 64; do $B throughput --nodes 3 --clients $c --seconds 6 --fsync off --out $T; done
  for m in log readindex lease; do
    $B throughput --nodes 3 --workload get --read-mode $m --clients 64 --seconds 6 --out $T
  done
done
$B failover --nodes 3 --trials 40 --out $F
$B failover --nodes 5 --trials 40 --out $F
