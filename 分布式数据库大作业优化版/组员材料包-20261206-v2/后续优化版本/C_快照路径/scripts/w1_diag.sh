#!/usr/bin/env bash
set -uo pipefail
echo "=== processes ==="
pgrep -af '/root/rqlite-course/bin/rqlited' | head -10
echo "=== node states ==="
for p in 4001 4003 4005 4007 4009; do
  printf "%s: " "$p"
  curl -s --max-time 2 "http://127.0.0.1:$p/status" | jq -r '.store.raft.state // "down"' 2>/dev/null || echo down
done
echo "=== node logs tails ==="
for n in 1 2 3 4 5; do
  echo "----- node.$n -----"
  tail -8 "/root/rqlite-course/logs/node.$n.log"
done
echo "=== errors across logs ==="
grep -hE 'ERROR|panic|OOM|fatal' /root/rqlite-course/logs/node.*.log | tail -20 || true
echo "=== memory ==="
free -h
echo "=== dmesg oom ==="
dmesg 2>/dev/null | grep -iE 'oom|killed process' | tail -5 || true
