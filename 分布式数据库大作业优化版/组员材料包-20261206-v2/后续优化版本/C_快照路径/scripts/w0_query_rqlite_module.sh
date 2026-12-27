#!/usr/bin/env bash
set -uo pipefail

# Query the Go module proxy (goproxy.cn) for the rqlite module path/versions.
for p in v10 v9 v8; do
  echo "=== module suffix: ${p} ==="
  curl -fsSL --max-time 20 "https://goproxy.cn/github.com/rqlite/rqlite/${p}/@latest" || echo "(no @latest)"
  echo
  curl -fsSL --max-time 20 "https://goproxy.cn/github.com/rqlite/rqlite/${p}/@v/list" 2>/dev/null | sort -V | tail -8 || true
  echo
done
