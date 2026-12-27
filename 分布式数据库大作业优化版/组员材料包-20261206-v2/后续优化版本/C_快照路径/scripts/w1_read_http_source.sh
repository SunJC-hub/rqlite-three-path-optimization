#!/usr/bin/env bash
set -uo pipefail
cd /root/rqlite-course/src/rqlite || exit 1
echo "=== handleExecute / queuedExecute / execute (1444-1620) ==="
sed -n '1444,1620p' http/service.go
echo "=== stmtQueue usage ==="
grep -n 'stmtQueue' http/service.go
echo "=== WAL sizes ==="
ls -lh /data/rqlite-course/node.1/db.sqlite*
echo "=== rqlite db settings grep ==="
grep -rn 'wal_autocheckpoint\|synchronous\|journal_mode' db/*.go | head -20
