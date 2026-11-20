#!/usr/bin/env bash
# Runs the home page's quick start for real with the installed binaries and
# records every command and its output to src/quickstart.json, which
# gen-pages.mjs prints. Usage: scripts/quickstart.sh [bin dir]
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${1:-$HOME/.local/bin}"
export PATH="$BIN:$PATH"
work=$(mktemp -d)
cd "$work"
P=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
start() { mbolo-node --id "$1" --peers $P --client "127.0.0.1:800$1" --data "mbolo/n$1" 2>/dev/null & }
cleanup() { pkill -f "mbolo-node --id [123] --peers $P" 2>/dev/null || true; rm -rf "$work"; }
trap cleanup EXIT
json='{'
for lang in fr en; do
  rm -rf mbolo
  for i in 1 2 3; do start $i; done
  sleep 1.5
  if [ $lang = fr ]; then k=ville; else k=city; fi
  rec() { # rec STEP CMD...: run CMD in a shell, record "cmd\toutput"
    local step=$1; shift
    local out; out=$(bash -c "export P=$P; $*" 2>&1 || true)
    printf '%s\x1f%s\x1e' "$*" "$out" >> "s$step"
  }
  rm -f s2 s3 s4
  rec 2 "mbolo-cli put $k Dakar"
  rec 2 "mbolo-cli get $k"
  rec 2 "mbolo-cli status | cut -c1-52"
  L=$(mbolo-cli status | sed -n 's/.*Leader *term [0-9]* *leader \([0-9]\).*/\1/p' | head -1)
  # run here, not via rec: a `bash -c` holding the pattern would match itself
  pkill -9 -f "mbolo-node --id $L" || true
  printf '%s\x1f%s\x1e' "pkill -9 -f 'mbolo-node --id $L'" "" >> s3
  rec 3 "mbolo-cli put $k Thiès"
  rec 3 "mbolo-cli get $k"
  rec 3 "mbolo-cli status | cut -c1-52"
  start "$L"; sleep 1
  printf '%s\x1f%s\x1e' "mbolo-node --id $L --peers \$P --client 127.0.0.1:800$L --data mbolo/n$L 2>/dev/null &" "" >> s4
  rec 4 "mbolo-cli status | cut -c1-52"
  rec 4 "mbolo-cli get $k"
  json+="\"$lang\":{\"leader\":$L"
  for s in 2 3 4; do
    json+=",\"$s\":$(python3 -c 'import sys,json; d=open(sys.argv[1]).read().split("\x1e"); print(json.dumps([x.split("\x1f") for x in d if x]))' s$s)"
  done
  json+='},'
  pkill -f "mbolo-node --id [123] --peers $P" 2>/dev/null || true
  sleep 0.5
done
json="${json%,}}"
echo "$json" | python3 -m json.tool > "$here/src/quickstart.json"
cat "$here/src/quickstart.json"
