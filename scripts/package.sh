#!/usr/bin/env bash
# scripts/package.sh <rust target> <platform name>
# Packs the three binaries into dist/mbolo-<version>-<platform>.tar.gz.
set -euo pipefail
cd "$(dirname "$0")/.."
target=$1 name=$2
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
dir="mbolo-$version-$name"
rm -rf "dist/$dir" && mkdir -p "dist/$dir"
for b in mbolo-node mbolo-cli mbolo-sim; do cp "target/$target/release/$b" "dist/$dir/"; done
cp LICENSE "dist/$dir/"
printf 'Mbolo %s (%s)\nhttps://mbolo.zaleo.dev\n\nmbolo-node  a cluster node\nmbolo-cli   client: get, put, cas, status, transfer, add, remove\nmbolo-sim   the deterministic simulator\n' "$version" "$name" > "dist/$dir/README.txt"
tar -C dist -czf "dist/$dir.tar.gz" "$dir"
rm -rf "dist/$dir"
ls -la dist
