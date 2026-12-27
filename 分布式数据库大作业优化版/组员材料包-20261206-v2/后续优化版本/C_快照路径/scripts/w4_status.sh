#!/usr/bin/env bash
# 交接后状态检查（只读）
set -u
echo "=== findmnt /data ==="
findmnt /data || echo "NO /data MOUNT"
echo "=== /data/rqlite-course ==="
ls -la /data/rqlite-course 2>/dev/null | head -20
echo "=== cluster ==="
for p in 4001 4003 4005 4007 4009; do
  st=$(curl -s --max-time 2 "http://127.0.0.1:${p}/status" 2>/dev/null | jq -r '.store.raft.state // "NA"' 2>/dev/null)
  echo "$p: ${st:-DOWN}"
done
echo "=== leader ==="
curl -s --max-time 2 http://127.0.0.1:4001/status 2>/dev/null | jq -r '.store.raft.leader // empty' 2>/dev/null || echo "n/a"
echo "=== processes ==="
pgrep -a rqlited | head -10 || echo none
echo "=== bin ==="
ls -la /root/rqlite-course/bin 2>/dev/null
echo "=== results dirs ==="
ls /root/rqlite-course/results 2>/dev/null
du -sh /root/rqlite-course/results/* 2>/dev/null
echo "=== disk ==="
df -h /data 2>/dev/null
echo "=== go ==="
/usr/local/go/bin/go version 2>/dev/null || echo "no go"
