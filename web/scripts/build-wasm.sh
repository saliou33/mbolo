#!/usr/bin/env bash
# Compile the simulator (web/viz, which depends on the mbolo crate without its
# network layer) to WebAssembly and copy it where the page imports it.
# The .wasm is committed, so the site's Docker build needs no Rust.
set -euo pipefail
cd "$(dirname "$0")/../viz"
cargo build --release --target wasm32-unknown-unknown
cp target/wasm32-unknown-unknown/release/mbolo_viz.wasm ../src/wasm/mbolo_viz.wasm
ls -la ../src/wasm/mbolo_viz.wasm
