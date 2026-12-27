#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh
PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/A-adaptive"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-course
mkdir -p "$RES/adaptive"
snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}
snapshot_all >/dev/null 2>&1
echo "=== adaptive rerun ==="
"$BIN/rqadapt" -addr "$LEADER" -concurrency 8 -duration 40s -warmup 2s \
  -target-p99 50ms -min-batch 1 -max-batch 128 -initial-batch 8 \
  -summary "$RES/adaptive/summary.json" -label adaptive >/dev/null 2>&1 &
a=$!
sleep 10
"$BIN/rqload" -mode read -addr "$LEADER" -concurrency 8 -level weak \
  -rows 500000 -duration 15s -warmup 1s -summary "$RES/adaptive/interference.json" \
  -label interference >/dev/null 2>&1 &
r=$!
wait "$a" 2>/dev/null || true
wait "$r" 2>/dev/null || true
echo "adaptive WAL after: $(( $(stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0) / 1024 / 1024 ))MB"
snapshot_all >/dev/null 2>&1
ls -l "$RES/adaptive/summary.json"
python3 '/mnt/d/大作业/分布式数据库大作业/scripts/w3_a_analyze.py'
