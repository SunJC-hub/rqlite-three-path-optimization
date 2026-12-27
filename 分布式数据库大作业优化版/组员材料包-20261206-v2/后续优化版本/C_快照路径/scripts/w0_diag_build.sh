#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

RC=/root/rqlite-course/src/rqlite
cd "$RC" || { echo "source dir missing"; exit 1; }

echo "=== go env ==="
go env CGO_ENABLED GOOS GOARCH
command -v gcc || true

echo "=== go.mod sqlite lines ==="
grep -n 'go-sqlite3' go.mod

echo "=== replace block ==="
grep -n '^replace' -A15 go.mod || true

echo "=== search sqlite_trace in rqlite ==="
grep -rn 'sqlite_trace' . 2>/dev/null | head -10 || true

echo "=== dependency dir ==="
MODCACHE=$(go env GOMODCACHE)
DEP="$MODCACHE/github.com/rqlite/go-sqlite3@v1.56.0"
ls -la "$DEP" 2>/dev/null | head -40 || echo "dep dir not found: $DEP"

echo "=== TraceInfo in dependency ==="
grep -rn 'TraceInfo' "$DEP" 2>/dev/null | head -10 || true

echo "=== files with build tags in dependency ==="
head -3 "$DEP"/*.go 2>/dev/null | grep -B2 -A2 'go:build' | head -40 || true

echo "=== try build with cgo enabled ==="
CGO_ENABLED=1 go build -o /tmp/rqlited-test ./cmd/rqlited 2>&1 | head -30
echo "build exit: $?"
ls -lh /tmp/rqlited-test 2>/dev/null || true
