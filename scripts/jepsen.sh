#!/usr/bin/env bash
# Jepsen-style runs on real processes with kill -9 and proxy partitions.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release --quiet
J="./target/release/mbooloo-jepsen"
$J --nodes 3 --runs 3 --duration-s 60 --seed 1 --out bench/results/jepsen-3-readindex.json
$J --nodes 5 --runs 3 --duration-s 60 --seed 2 --out bench/results/jepsen-5-readindex.json
$J --nodes 5 --runs 2 --duration-s 60 --seed 3 --read-mode lease --out bench/results/jepsen-5-lease.json
$J --nodes 3 --runs 2 --duration-s 60 --seed 4 --read-mode log --out bench/results/jepsen-3-log.json
$J --nodes 5 --runs 2 --duration-s 60 --seed 5 --membership --out bench/results/jepsen-5-membership.json
