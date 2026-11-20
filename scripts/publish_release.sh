#!/usr/bin/env bash
# Copy a release built by .github/workflows/release.yml to the public bucket
# behind assets.zaleo.dev (the repo is private, so the install script can't
# fetch from GitHub), then record it in web/src/release.json for the site.
#   scripts/publish_release.sh v0.1.0
# Needs: gh (authenticated), curl, ~/.config/infra/cloudflare.env with
# CLOUDFLARE_API_TOKEN (R2 write) and CLOUDFLARE_ACCOUNT_ID. Uploads go through
# the Cloudflare R2 object API (aws s3 cp hung on this connection).
# DIR (optional env): an already-downloaded copy of the run's "all" artifact.
set -euo pipefail
cd "$(dirname "$0")/.."
tag=${1:?usage: publish_release.sh vX.Y.Z}
ver=${tag#v}
if [ -n "${DIR:-}" ]; then dir=$DIR; else
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
run=$(gh run list --repo saliou33/mbolo --workflow release.yml --branch "$tag" --status success --limit 1 --json databaseId -q '.[0].databaseId')
[ -n "$run" ] || { echo "no successful release run for $tag" >&2; exit 1; }
gh run download "$run" --repo saliou33/mbolo -n all -D "$dir"
fi
(cd "$dir" && sha256sum -c SHA256SUMS)

set -a; . ~/.config/infra/cloudflare.env; set +a
for f in "$dir"/*.tar.gz "$dir"/SHA256SUMS; do
  b=$(basename "$f")
  ct=application/gzip; [ "$b" = SHA256SUMS ] && ct="text/plain; charset=utf-8"
  curl -fsS --http1.1 --retry 5 --retry-all-errors -m 900 -X PUT -H "Authorization: Bearer $CLOUDFLARE_API_TOKEN" -H "Content-Type: $ct" \
    --data-binary @"$f" -o /dev/null \
    "https://api.cloudflare.com/client/v4/accounts/$CLOUDFLARE_ACCOUNT_ID/r2/buckets/zaleo-assets/objects/mbolo/$ver/$b"
  echo "uploaded mbolo/$ver/$b"
done

python3 - "$dir" "$ver" <<'PY'
import json, os, sys
d, ver = sys.argv[1], sys.argv[2]
sums = dict(reversed(l.split()) for l in open(os.path.join(d, "SHA256SUMS")))
order = ["linux-x86_64", "linux-aarch64", "macos-arm64", "macos-x86_64"]
files = []
for p in order:
    name = f"mbolo-{ver}-{p}.tar.gz"
    if name in sums:
        files.append({"platform": p, "name": name, "sha256": sums[name], "bytes": os.path.getsize(os.path.join(d, name))})
path = "web/src/release.json"
old = json.load(open(path)) if os.path.exists(path) else {}
out = {"version": ver, "base": f"https://assets.zaleo.dev/mbolo/{ver}", "crates_io": old.get("crates_io", False), "files": files}
json.dump(out, open(path, "w"), indent=2)
print(json.dumps(out, indent=2))
PY
for f in SHA256SUMS "mbolo-$ver-linux-x86_64.tar.gz"; do
  curl -fsSI "https://assets.zaleo.dev/mbolo/$ver/$f" | head -1
done
