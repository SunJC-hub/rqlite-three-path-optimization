#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w2/fdatasync"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-course
mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true
mount -t debugfs debugfs /sys/kernel/debug 2>/dev/null || true

map_pids() {
  echo "--- node pids ---" | tee -a "$RES/_pids.txt"
  for n in 1 2 3 4 5; do
    pid=$(pgrep -f "rqlited -node-id ${n} " | head -1)
    echo "node.$n pid=$pid" | tee -a "$RES/_pids.txt"
  done
}
map_pids
LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 15 || true
  done
}
wal_bytes() { stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0; }

run_case() {
  local label="$1"; shift
  local dir="$RES/$label"; mkdir -p "$dir"
  echo "==================== $label ===================="
  snapshot_all >/dev/null 2>&1
  local wal0; wal0=$(wal_bytes)
  "$BIN/rqload" -mode write -addr "$LEADER" \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -label "$label" "$@" -duration 12s -warmup 0 \
    -summary "$dir/load.json" >/dev/null 2>&1 &
  local loadpid=$!
  sleep 2
  timeout 10 bpftrace -e '
    tracepoint:syscalls:sys_enter_fdatasync /pid == '$LEADER_PID'/ { @leader = count(); }
    tracepoint:syscalls:sys_enter_fdatasync { @all[pid] = count(); }
    interval:s:8 { exit(); }' >"$dir/fdatasync.txt" 2>&1 &
  local bpfpid=$!
  pidstat -p "$LEADER_PID" 1 8 >"$dir/pidstat-leader.txt" 2>&1 || true
  wait "$loadpid" 2>/dev/null || true
  wait "$bpfpid" 2>/dev/null || true
  local wal1; wal1=$(wal_bytes)
  echo "$label wal_before=$wal0 wal_after=$wal1" | tee -a "$RES/_pids.txt"
  jq -c '{stmt_s:.statements_per_sec,req_s:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$dir/load.json" | tee -a "$RES/_pids.txt"
  echo "--- bpftrace ---" | tee -a "$RES/_pids.txt"
  cat "$dir/fdatasync.txt" | tee -a "$RES/_pids.txt"
  echo "--- pidstat avg ---" | tee -a "$RES/_pids.txt"
  tail -3 "$dir/pidstat-leader.txt" | tee -a "$RES/_pids.txt"
  snapshot_all >/dev/null 2>&1
}

run_case b1-c1      -batch 1  -concurrency 1
run_case b64-c1     -batch 64 -concurrency 1
run_case b64-c8     -batch 64 -concurrency 8
run_case b64tx-c1   -batch 64 -concurrency 1 -transaction
run_case queue-b1-c1 -batch 1 -concurrency 1 -queue
run_case queue-b64-c4 -batch 64 -concurrency 4 -queue
echo "=== done ==="
