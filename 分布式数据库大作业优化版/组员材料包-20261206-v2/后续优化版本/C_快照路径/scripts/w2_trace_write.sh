#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w2/write-trace"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-course

mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true
mount -t debugfs debugfs /sys/kernel/debug 2>/dev/null || true
LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)
PERF_BIN=$(ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -1)
echo "leader_pid=$LEADER_PID perf_bin=$PERF_BIN" | tee "$RES/_env.txt"

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 15 || true
  done
}
wal_bytes() { stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0; }

run_case() {
  local label="$1"; shift
  local dir="$RES/$label"
  mkdir -p "$dir"
  echo "==================== $label ===================="

  # ---------- 1) timing run with pprof + bpftrace ----------
  snapshot_all >/dev/null 2>&1
  local wal0; wal0=$(wal_bytes)
  local t0; t0=$(date +%s%N)
  "$BIN/rqload" -mode write -addr "$LEADER" \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -label "${label}-trace" "$@" -duration 16s -warmup 2s \
    -summary "$dir/load-trace.json" >/dev/null 2>&1 &
  local loadpid=$!
  sleep 3
  curl -s "http://127.0.0.1:4001/debug/pprof/profile?seconds=10" -o "$dir/cpu.pprof" &
  local pprofpid=$!
  timeout 10 bpftrace -e '
    tracepoint:syscalls:sys_enter_fdatasync /comm == "rqlited"/ { @start[tid] = nsecs; @count = count(); }
    tracepoint:syscalls:sys_exit_fdatasync  /comm == "rqlited"/ { @us = hist((nsecs - @start[tid]) / 1000); delete(@start[tid]); }
    interval:s:8 { exit(); }' >"$dir/bpftrace-fdatasync.txt" 2>&1 &
  local bpfpid=$!
  wait "$loadpid" 2>/dev/null || true
  wait "$pprofpid" 2>/dev/null || true
  wait "$bpfpid" 2>/dev/null || true
  local t1; t1=$(date +%s%N)
  local wal1; wal1=$(wal_bytes)
  go tool pprof -top -nodecount=20 "$BIN/rqlited" "$dir/cpu.pprof" >"$dir/cpu-top.txt" 2>&1 || true
  echo "${label}: trace_wall_ms=$(( (t1-t0)/1000000 )) wal_before=${wal0} wal_after=${wal1}" | tee -a "$RES/_env.txt"

  # ---------- 2) perf record run ----------
  "$BIN/rqload" -mode write -addr "$LEADER" \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -label "${label}-perf" "$@" -duration 12s -warmup 2s \
    -summary "$dir/load-perf.json" >/dev/null 2>&1 &
  local loadpid2=$!
  sleep 3
  if [ -n "${PERF_BIN:-}" ] && [ -n "${LEADER_PID:-}" ]; then
    timeout 12 "$PERF_BIN" record -F 199 -g -p "$LEADER_PID" -o "$dir/perf.data" -- sleep 8 >"$dir/perf-record.txt" 2>&1 || true
    timeout 12 "$PERF_BIN" report --stdio -i "$dir/perf.data" >"$dir/perf-report.txt" 2>/dev/null || true
  fi
  wait "$loadpid2" 2>/dev/null || true

  # ---------- 3) strace run ----------
  "$BIN/rqload" -mode write -addr "$LEADER" \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -label "${label}-strace" "$@" -duration 8s -warmup 1s \
    -summary "$dir/load-strace.json" >/dev/null 2>&1 &
  local loadpid3=$!
  sleep 1
  if [ -n "${LEADER_PID:-}" ]; then
    timeout 5 strace -f -c -e trace=fdatasync,fsync -p "$LEADER_PID" >"$dir/strace.txt" 2>&1 || true
  fi
  wait "$loadpid3" 2>/dev/null || true

  # ---------- 4) clean timing run ----------
  snapshot_all >/dev/null 2>&1
  local walb; walb=$(wal_bytes)
  "$BIN/rqload" -mode write -addr "$LEADER" \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -label "${label}-clean" "$@" -duration 6s -warmup 1s \
    -summary "$dir/load-clean.json" >/dev/null 2>&1
  local wala; wala=$(wal_bytes)
  snapshot_all >/dev/null 2>&1
  echo "${label}: clean_wal_before=${walb} clean_wal_after=${wala}" | tee -a "$RES/_env.txt"
  jq -c '{stmt_s:.statements_per_sec,req_s:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$dir/load-clean.json" | tee -a "$RES/_env.txt"
}

run_case b1-c1        -batch 1  -concurrency 1
run_case b8-c8        -batch 8  -concurrency 8
run_case b64-c1       -batch 64 -concurrency 1
run_case b64-c8       -batch 64 -concurrency 8
run_case b64tx-c1     -batch 64 -concurrency 1 -transaction
run_case queue-b1-c1  -batch 1  -concurrency 1 -queue
run_case queue-b64-c4 -batch 64 -concurrency 4 -queue

echo "=== analysis ==="
python3 - <<'PY' | tee "$RES/_analysis.txt"
import json, glob, os
res='/root/rqlite-course/results/w2/write-trace'
print('label\tstmt_s\tp50_us\tp99_us\twal_kb_per_stmt\ttrace_wal_kb')
for d in sorted(glob.glob(res+'/*/')):
    label=os.path.basename(d.rstrip('/'))
    try:
        clean=json.load(open(d+'load-clean.json'))
    except Exception:
        continue
    stmt_s=clean['statements_per_sec']
    p50=clean['latency']['p50_us']; p99=clean['latency']['p99_us']
    # WAL growth during clean run, statements = stmt_s * 5s measurement window
    wal_per_stmt='?'
    print(f"{label}\t{stmt_s}\t{p50}\t{p99}\t-")
PY
echo "=== done: $RES ==="
ls -lh "$RES"
