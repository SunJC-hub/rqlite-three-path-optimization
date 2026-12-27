#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/A-adaptive-v2"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-course
TARGET_MS="${TARGET_MS:-80}"

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}
wal_mb() { echo $(( $(stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0) / 1024 / 1024 )); }

case "$TARGET_MS" in
  80) TARGET=80ms ;;
  150) TARGET=150ms ;;
  *) TARGET="${TARGET_MS}ms" ;;
esac

echo "=== restart fresh cluster (autosnap off) ===" | tee "$RES/_runs.txt"
bash '/mnt/d/大作业/分布式数据库大作业/scripts/w0_cluster_down.sh' >/dev/null 2>&1 || true
DISABLE_AUTOSNAP=1 RQLITE_DATA_ROOT=/data/rqlite-course bash '/mnt/d/大作业/分布式数据库大作业/scripts/w1_cluster_up_ssd.sh' >/dev/null 2>&1
sleep 1

curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
 "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
 "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
]' >/dev/null

echo "=== preload 20k orders for read interference ===" | tee -a "$RES/_runs.txt"
"$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 -summary "$RES/preload.json" >/dev/null 2>&1
snapshot_all >/dev/null 2>&1

run_static() {
  local b="$1"
  local dir="$RES/static-b${b}"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  echo "=== static b=$b c=8 target=${TARGET} ===" | tee -a "$RES/_runs.txt"
  "$BIN/rqload" -mode write -addr "$LEADER" -batch "$b" -concurrency 8 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration 30s -warmup 2s -csv "$dir/lat.csv" -summary "$dir/summary.json" \
    -label "static-b${b}" >/dev/null 2>&1 &
  local w=$!
  sleep 10
  "$BIN/rqload" -mode read -addr "$LEADER" -concurrency 8 -level weak -rows 20000 \
    -duration 12s -warmup 1s -summary "$dir/interference.json" >/dev/null 2>&1 &
  local r=$!
  wait "$w" 2>/dev/null || true
  wait "$r" 2>/dev/null || true
  echo "static-b${b}: wal_after=$(wal_mb)MB" | tee -a "$RES/_runs.txt"
  snapshot_all >/dev/null 2>&1
}

run_adaptive() {
  local dir="$RES/adaptive"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  echo "=== adaptive c=8 target=${TARGET} ===" | tee -a "$RES/_runs.txt"
  "$BIN/rqadapt" -addr "$LEADER" -concurrency 8 -duration 30s -warmup 2s \
    -target-p99 "$TARGET" -min-batch 1 -max-batch 128 -initial-batch 8 \
    -summary "$dir/summary.json" -label adaptive >/dev/null 2>&1 &
  local a=$!
  sleep 10
  "$BIN/rqload" -mode read -addr "$LEADER" -concurrency 8 -level weak -rows 20000 \
    -duration 12s -warmup 1s -summary "$dir/interference.json" >/dev/null 2>&1 &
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

echo "=== analysis (target=${TARGET_MS}ms) ===" | tee "$RES/analysis.txt"
python3 - "$TARGET_MS" <<'PY' | tee -a "$RES/analysis.txt"
import csv, glob, json, os, statistics, sys
res='/root/rqlite-course/results/w3/A-adaptive-v2'
target=int(sys.argv[1])*1000
rows=[]
for d in sorted(glob.glob(res+'/static-b*')):
    s=json.load(open(d+'/summary.json'))
    lat=[]
    with open(d+'/lat.csv') as fh:
        for row in csv.DictReader(fh): lat.append(int(row['latency_us']))
    viol=sum(1 for x in lat if x>target)
    rows.append(dict(config=os.path.basename(d), stmt_s=s['statements_per_sec'],
        p50=statistics.median(lat), p99=sorted(lat)[int(len(lat)*0.99)], max=max(lat),
        viol=viol/len(lat)*100, final='-'))
a=json.load(open(res+'/adaptive/summary.json'))
rows.append(dict(config='adaptive', stmt_s=a['statements_per_sec'], p50=a['p50_us'],
    p99=a['p99_us'], max=a['max_us'], viol=a['slo_violations']/max(a['requests'],1)*100,
    final=a['final_batch']))
print('config\tstmt_s\tp50_us\tp99_us\tmax_us\tviol_rate\tfinal_batch')
for r in rows:
    print(f"{r['config']}\t{r['stmt_s']:.1f}\t{r['p50']:.0f}\t{r['p99']:.0f}\t{r['max']:.0f}\t{r['viol']:.2f}%\t{r['final']}")
print('\nadaptive timeline (sampled):')
tl=a.get('timeline',[]); step=max(1,len(tl)//12)
for p in tl[::step]:
    print('  t={:>5}ms batch={:>3} p99={:>7.0f}us avg={:>6.0f}us'.format(p['t_ms'],p['batch'],p['p99_us'],p['avg_us']))
PY
echo "=== done ==="
