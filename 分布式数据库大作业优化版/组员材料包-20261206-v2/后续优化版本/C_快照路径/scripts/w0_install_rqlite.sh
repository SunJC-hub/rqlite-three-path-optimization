#!/usr/bin/env bash
set -euo pipefail

# W0: fetch, build and stage rqlite binaries.
# rqlite's go.mod contains replace directives, so `go install pkg@version` is not
# allowed; we download the module source zip from goproxy.cn and build in-tree.
RQLITE_VERSION="${RQLITE_VERSION:-v10.8.1}"
PROJ=/root/rqlite-course

# shellcheck disable=SC1091
source /etc/profile.d/go.sh

mkdir -p "$PROJ"/{bin,src,data,results,scripts,configs,logs,bench}
export CGO_ENABLED=1

ZIP_URL="https://goproxy.cn/github.com/rqlite/rqlite/v10/@v/${RQLITE_VERSION}.zip"
echo "=== downloading module zip: ${ZIP_URL} ==="
rm -rf /tmp/rqlite-zip /tmp/rqlite-unzip
mkdir -p /tmp/rqlite-zip
curl -fsSL --retry 3 --max-time 180 "$ZIP_URL" -o /tmp/rqlite-zip/rqlite.zip
ls -lh /tmp/rqlite-zip/rqlite.zip

unzip -q /tmp/rqlite-zip/rqlite.zip -d /tmp/rqlite-unzip
SRC_IN_ZIP=$(find /tmp/rqlite-unzip -maxdepth 6 -type f -name go.mod | head -1)
if [ -z "$SRC_IN_ZIP" ]; then
  echo "ERROR: go.mod not found in module zip" >&2
  exit 1
fi
SRC_DIR=$(dirname "$SRC_IN_ZIP")
echo "=== extracted source: ${SRC_DIR} ==="
head -10 "$SRC_DIR/go.mod"

rm -rf "$PROJ/src/rqlite"
mkdir -p "$PROJ/src/rqlite"
cp -a "$SRC_DIR"/. "$PROJ/src/rqlite"/
chmod -R u+w "$PROJ/src/rqlite"

cd "$PROJ/src/rqlite"
echo "=== building rqlite binaries ==="
go build -o "$PROJ/bin/rqlited" ./cmd/rqlited
go build -o "$PROJ/bin/rqlite" ./cmd/rqlite
go build -o "$PROJ/bin/rqbench" ./cmd/rqbench

ls -lh "$PROJ/bin"
echo "=== rqlited version ==="
"$PROJ/bin/rqlited" -version 2>&1 || true
