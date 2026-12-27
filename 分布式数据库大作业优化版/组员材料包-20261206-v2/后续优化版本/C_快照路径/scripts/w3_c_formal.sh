#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/C-formal"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-course
REPS="${REPS:-3}"

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}

start_cluster() {
  local mode="$1"
  bash '/mnt/d/大作业/分布式数据库大作业/scripts/w0_cluster_down.sh' >/dev/null 2>&1 || true
  if [ "$mode" = "default" ]; then
    RQLITE_DATA_ROOT=/data/rqlite-course bash '/mnt/d/大作业/分布式数据库大作业/scripts/w1_cluster_up_ssd.sh' >/dev/null 2>&1
  else
    DISABLE_AUTOSNAP=1 RQLITE_DATA_ROOT=/data/rqlite-course bash '/mnt/d/大作业/分布式数据库大作业/scripts/w1_cluster_up_ssd.sh' >/dev/null 2>&1
  fi
  for i in $(seq 1 60); do
    curl -sf --max-time 1 "$LEADER/readyz" >/dev/null 2>&1 && break
    sleep 0.3
  done
  curl -sf -XPOST "$LEADER/db/execute" -H 'Content-Type: application/json' \
    -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null
}

snap_list() { ls "$ROOT/node.1/wsnapshots" 2>/dev/null | sort; }
snap_log_count() {
  local n
  n=$(grep -c 'full snapshot created' "$PROJ/logs/node.1.log" 2>/dev/null || true)
  echo "${n:-0}"
}

wal_sampler() {
  local out="$1" stop="$2"
  : >"$out"
  while [ ! -f "$stop" ]; do
    stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null >>"$out" || echo 0 >>"$out"
    sleep 0.2
  done
}

bursty_load() {
  local dir="$1"
  mkdir -p "$dir"
  for c in 1 2 3 4; do
    "$BIN/rqload" -mode write -addr 127.0.0.1:4001 -batch 8 -concurrency 4 \
      -duration 10s -warmup 0 -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
      -csv "$dir/part-c${c}.csv" -summary "$dir/part-c${c}.json" >/dev/null 2>&1
    if [ "$c" -lt 4 ]; then sleep 5; fi
  done
}

restart_node4_rto() {
  local dir="$1"
  local pid; pid=$(pgrep -f 'rqlited -node-id 4 ' | head -1)
  kill -9 "$pid" 2>/dev/null || true
  sleep 1
  local t0; t0=$(date +%s%N)
  setsid nohup "$BIN/rqlited" -node-id 4 -http-addr 127.0.0.1:4007 -raft-addr 127.0.0.1:4008 \
    -http-pprof -raft-non-voter \
    $( [ -n "${DISABLE_AUTOSNAP:-}" ] && echo "-raft-snap 1000000000 -raft-snap-wal-size 0" ) \
    /data/rqlite-course/node.4 >>"$PROJ/logs/node.4.log" 2>&1 </dev/null &
  local t1
  for i in $(seq 1 600); do
    if curl -sf --max-time 1 'http://127.0.0.1:4007/readyz' >/dev/null 2>&1; then
      t1=$(date +%s%N); echo $(( (t1-t0)/1000000 )) >"$dir/rto_ms.txt"; break
    fi
    sleep 0.1
  done
}

run_strategy() {
  local strategy="$1" rep="$2"
  local dir="$RES/${strategy}-r${rep}"; mkdir -p "$dir"
  echo "=== strategy=$strategy rep=$rep ==="
  if [ "$strategy" = "default" ]; then
    unset DISABLE_AUTOSNAP
    start_cluster default
  else
    export DISABLE_AUTOSNAP=1
    start_cluster high
  fi
  local seq0; seq0=$(snap_log_count)
  snap_list >"$dir/snaps-before.txt"
  local stopfile="$dir/.stop"; rm -f "$stopfile"
  wal_sampler "$dir/wal_bytes.txt" "$stopfile" &
  local sampler=$!
  local ctrl_pid=""
  if [ "$strategy" = "dynamic" ]; then
    "$BIN/rqsnap" -duration 60s -leader 127.0.0.1:4001 \
      -wal-path "$ROOT/node.1/db.sqlite-wal" \
      -soft-entries 500 -hard-entries 10000000 -hard-wal-mb 128 -low-rate 20 \
      -min-interval 3s -max-interval 20s -trailing-logs 1000 \
      -summary "$dir/controller.json" >"$dir/controller.log" 2>&1 &
    ctrl_pid=$!
  fi
  bursty_load "$dir"
  touch "$stopfile"
  wait "$sampler" 2>/dev/null || true
  if [ -n "$ctrl_pid" ]; then wait "$ctrl_pid" 2>/dev/null || true; fi
  local seq1; seq1=$(snap_log_count)
  snap_list >"$dir/snaps-after.txt"
  local new_snaps
  new_snaps=$(comm -13 "$dir/snaps-before.txt" "$dir/snaps-after.txt" | wc -l)
  local log_snaps=$((seq1-seq0))
  echo "snapshots_during_run: dirs=$new_snaps log_lines=$log_snaps"
  echo "$new_snaps" >"$dir/snapshots.txt"
  echo "$log_snaps" >"$dir/snapshots-log.txt"
  # WAL peak
  awk 'BEGIN{m=0}{if($1>m)m=$1}END{print int(m/1024/1024)}' "$dir/wal_bytes.txt" >"$dir/wal_peak_mb.txt"
  restart_node4_rto "$dir"
  snapshot_all >/dev/null 2>&1
  rm -f "$stopfile"
}

for rep in $(seq 1 "$REPS"); do
  for strategy in default high dynamic; do
    run_strategy "$strategy" "$rep"
  done
done

echo "=== analysis ===" | tee "$RES/analysis.txt"
python3 - <<'PY' | tee -a "$RES/analysis.txt"
import csv, glob, json, os, statistics
res='/root/rqlite-course/results/w3/C-formal'
groups={}
for d in glob.glob(res+'/*-r*/'):
    name=os.path.basename(d.rstrip('/')).rsplit('-r',1)[0]
    lats=[]
    for f in glob.glob(d+'/part-c*.csv'):
        with open(f) as fh:
            for row in csv.DictReader(fh):
                lats.append(int(row['latency_us']))
    if not lats:
        continue
    walpeak=0
    try: walpeak=int(open(d+'/wal_peak_mb.txt').read().strip())
    except Exception: pass
    snaps=0
    try: snaps=int(open(d+'/snapshots.txt').read().strip())
    except Exception: pass
    rto=0
    try: rto=int(open(d+'/rto_ms.txt').read().strip())
    except Exception: pass
    groups.setdefault(name,[]).append(dict(lats=lats, wal=walpeak, snaps=snaps, rto=rto))
print('strategy\tn\treq_s\tstmt_s\tp50_us\tp99_us\tp999_us\tmax_us\twal_peak_mb\tsnapshots\trto_ms')
for k,v in sorted(groups.items()):
    all_lat=[]
    for x in v: all_lat+=x['lats']
    def med(f): return statistics.median([f(x) for x in v])
    print(f"{k}\t{len(v)}\t{len(all_lat)/40/len(v):.0f}\t{len(all_lat)*8/40/len(v):.0f}\t"
          f"{statistics.median(all_lat):.0f}\t{sorted(all_lat)[int(len(all_lat)*.99)]:.0f}\t"
          f"{sorted(all_lat)[int(len(all_lat)*.999)]:.0f}\t{max(all_lat)}\t"
          f"{med(lambda x:x['wal']):.0f}\t{med(lambda x:x['snaps']):.0f}\t{med(lambda x:x['rto']):.0f}")
PY
echo "=== done ==="
