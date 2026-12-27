#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh
PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/C-dynamic-v2"
mkdir -p "$RES"
ROOT=/data/rqlite-course
REPS="${REPS:-2}"

snap_list() { ls "$ROOT/node.1/wsnapshots" 2>/dev/null | sort; }
snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}
wal_sampler() {
  local out="$1" stop="$2"; : >"$out"
  while [ ! -f "$stop" ]; do
    stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null >>"$out" || echo 0 >>"$out"
    sleep 0.2
  done
}
bursty_load() {
  local dir="$1"; mkdir -p "$dir"
  for c in 1 2 3 4; do
    "$BIN/rqload" -mode write -addr 127.0.0.1:4001 -batch 8 -concurrency 4 \
      -duration 10s -warmup 0 -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
      -csv "$dir/part-c${c}.csv" -summary "$dir/part-c${c}.json" >/dev/null 2>&1
    if [ "$c" -lt 4 ]; then sleep 5; fi
  done
}

for rep in $(seq 1 "$REPS"); do
  dir="$RES/r${rep}"; mkdir -p "$dir"
  echo "=== dynamic-v2 rep=$rep ==="
  bash '/mnt/d/大作业/分布式数据库大作业/scripts/w0_cluster_down.sh' >/dev/null 2>&1 || true
  DISABLE_AUTOSNAP=1 RQLITE_DATA_ROOT=/data/rqlite-course bash '/mnt/d/大作业/分布式数据库大作业/scripts/w1_cluster_up_ssd.sh' >/dev/null 2>&1
  for i in $(seq 1 60); do curl -sf --max-time 1 http://127.0.0.1:4001/readyz >/dev/null 2>&1 && break; sleep 0.3; done
  curl -sf -XPOST 'http://127.0.0.1:4001/db/execute' -H 'Content-Type: application/json' \
    -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null
  snap_list >"$dir/snaps-before.txt"
  stop="$dir/.stop"; rm -f "$stop"
  wal_sampler "$dir/wal_bytes.txt" "$stop" &
  sampler=$!
  "$BIN/rqsnap" -duration 60s -leader 127.0.0.1:4001 -wal-path "$ROOT/node.1/db.sqlite-wal" \
    -soft-entries 500 -hard-entries 10000000 -hard-wal-mb 128 -low-rate 20 \
    -min-interval 3s -max-interval 30s -trailing-logs 1000 \
    -summary "$dir/controller.json" >"$dir/controller.log" 2>&1 &
  ctrl=$!
  bursty_load "$dir"
  touch "$stop"
  wait "$sampler" 2>/dev/null || true
  wait "$ctrl" 2>/dev/null || true
  snap_list >"$dir/snaps-after.txt"
  comm -13 "$dir/snaps-before.txt" "$dir/snaps-after.txt" | wc -l >"$dir/snapshots.txt"
  awk 'BEGIN{m=0}{if($1>m)m=$1}END{print int(m/1024/1024)}' "$dir/wal_bytes.txt" >"$dir/wal_peak_mb.txt"
  echo "events:"; jq -c '.events' "$dir/controller.json"
  echo "snapshots=$(cat "$dir/snapshots.txt") wal_peak=$(cat "$dir/wal_peak_mb.txt")MB"
  snapshot_all >/dev/null 2>&1
done

echo "=== aggregate ==="
python3 - <<'PY'
import csv, glob, json, os, statistics
res='/root/rqlite-course/results/w3/C-dynamic-v2'
for d in sorted(glob.glob(res+'/r*')):
    lats=[]
    for f in glob.glob(d+'/part-c*.csv'):
        with open(f) as fh:
            for row in csv.DictReader(fh): lats.append(int(row['latency_us']))
    if not lats: continue
    walpeak=int(open(d+'/wal_peak_mb.txt').read().strip() or 0)
    snaps=int(open(d+'/snapshots.txt').read().strip() or 0)
    print(f"{os.path.basename(d)}: req={len(lats)} p50={statistics.median(lats):.0f}us p99={sorted(lats)[int(len(lats)*.99)]:.0f}us max={max(lats)}us wal_peak={walpeak}MB snaps={snaps}")
PY
echo "=== done ==="
