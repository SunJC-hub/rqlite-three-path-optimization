#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/A-adaptive"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-course

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}
wal_mb() { echo $(( $(stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0) / 1024 / 1024 )); }

curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null

run_static() {
  local b="$1"
  local dir="$RES/static-b${b}"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  echo "=== static batch=$b c=8 with 15s read interference ===" | tee -a "$RES/_runs.txt"
  "$BIN/rqload" -mode write -addr "$LEADER" -batch "$b" -concurrency 8 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration 40s -warmup 2s -csv "$dir/lat.csv" -summary "$dir/summary.json" \
    -label "static-b${b}" >/dev/null 2>&1 &
  local w=$!
  sleep 10
  "$BIN/rqload" -mode read -addr "$LEADER" -concurrency 8 -level weak \
    -rows 500000 -duration 15s -warmup 1s -summary "$dir/interference.json" \
    -label "interference" >/dev/null 2>&1 &
  local r=$!
  wait "$w" 2>/dev/null || true
  wait "$r" 2>/dev/null || true
  echo "static-b${b}: wal_after=$(wal_mb)MB" | tee -a "$RES/_runs.txt"
  snapshot_all >/dev/null 2>&1
}

run_adaptive() {
  local dir="$RES/adaptive"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  echo "=== adaptive c=8 target-p99=50ms with 15s read interference ===" | tee -a "$RES/_runs.txt"
  "$BIN/rqadapt" -addr "$LEADER" -concurrency 8 -duration 40s -warmup 2s \
    -target-p99 50ms -min-batch 1 -max-batch 128 -initial-batch 8 \
    -summary "$dir/summary.json" -label "adaptive" >/dev/null 2>&1 &
  local a=$!
  sleep 10
  "$BIN/rqload" -mode read -addr "$LEADER" -concurrency 8 -level weak \
    -rows 500000 -duration 15s -warmup 1s -summary "$dir/interference.json" \
    -label "interference" >/dev/null 2>&1 &
  local r=$!
  wait "$a" 2>/dev/null || true
  wait "$r" 2>/dev/null || true
  echo "adaptive: wal_after=$(wal_mb)MB" | tee -a "$RES/_runs.txt"
  snapshot_all >/dev/null 2>&1
}

run_static 8
run_static 32
run_static 64
run_adaptive

echo "=== analysis ===" | tee "$RES/analysis.txt"
python3 - <<'PY' | tee -a "$RES/analysis.txt"
import json,csv,glob,os,statistics
res='/root/rqlite-course/results/w3/A-adaptive'
TARGET=50000
print('config\tstmt_s\tp50_us\tp99_us\tmax_us\tviol_rate(>50ms)\tfinal_batch')
for d in sorted(glob.glob(res+'/static-b*')):
    s=json.load(open(d+'/summary.json'))
    lat=[]
    with open(d+'/lat.csv') as f:
        for row in csv.DictReader(f): lat.append(int(row['latency_us']))
    viol=sum(1 for x in lat if x>TARGET)
    print(f\"{os.path.basename(d)}\t{s['statements_per_sec']:.1f}\t{statistics.median(lat):.0f}\t{sorted(lat)[int(len(lat)*.99)]:.0f}\t{max(lat)}\t{viol/len(lat)*100:.2f}%\t-\")
a=json.load(open(res+'/adaptive/summary.json'))
lat=[]
# adaptive summary already has p50/p99; compute violation rate as count/requests
print(f\"adaptive\t{a['statements_per_sec']:.1f}\t{a['p50_us']:.0f}\t{a['p99_us']:.0f}\t{a['max_us']:.0f}\t{a['slo_violations']/max(a['requests'],1)*100:.2f}%\t{a['final_batch']}\")
print('timeline points:', len(a.get('timeline',[])))
for p in a.get('timeline',[])[::max(1,len(a.get('timeline',[]))//10)]:
    print('  t=%dms batch=%d p99=%.0fus avg=%.0fus' % (p['t_ms'],p['batch'],p['p99_us'],p['avg_us']))
PY
echo "=== done ==="
