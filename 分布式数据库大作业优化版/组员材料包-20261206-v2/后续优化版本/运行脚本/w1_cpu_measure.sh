#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w1/cpu"
mkdir -p "$RES"
LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)
echo "leader pid: $LEADER_PID" | tee "$RES/cpu-summary.txt"

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 10 || true
  done
}

echo "=== CPU during read load (c=16, 8s) ===" | tee -a "$RES/cpu-summary.txt"
snapshot_all >/dev/null 2>&1
"$BIN/rqload" -mode read -concurrency 16 -duration 10s -warmup 1s -rows 100000 -level weak \
  -label cpu-read -summary "$RES/read.json" >/dev/null 2>&1 &
LOAD=$!
sleep 1
pidstat -p "$LEADER_PID" 1 8 >"$RES/pidstat-leader-read.txt" 2>&1 || true
mpstat 1 8 >"$RES/mpstat-read.txt" 2>&1 || true
wait "$LOAD" 2>/dev/null || true
jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us}' "$RES/read.json" | tee -a "$RES/cpu-summary.txt"
echo "--- pidstat leader (read) ---" | tee -a "$RES/cpu-summary.txt"
tail -12 "$RES/pidstat-leader-read.txt" | tee -a "$RES/cpu-summary.txt"
echo "--- mpstat (read) ---" | tee -a "$RES/cpu-summary.txt"
tail -12 "$RES/mpstat-read.txt" | tee -a "$RES/cpu-summary.txt"

echo "=== CPU during write load (b=8, c=4, 8s) ===" | tee -a "$RES/cpu-summary.txt"
snapshot_all >/dev/null 2>&1
"$BIN/rqload" -mode write -batch 8 -concurrency 4 -duration 10s -warmup 1s \
  -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label cpu-write -summary "$RES/write.json" >/dev/null 2>&1 &
LOAD=$!
sleep 1
pidstat -p "$LEADER_PID" 1 8 >"$RES/pidstat-leader-write.txt" 2>&1 || true
mpstat 1 8 >"$RES/mpstat-write.txt" 2>&1 || true
wait "$LOAD" 2>/dev/null || true
jq -c '{stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us}' "$RES/write.json" | tee -a "$RES/cpu-summary.txt"
echo "--- pidstat leader (write) ---" | tee -a "$RES/cpu-summary.txt"
tail -12 "$RES/pidstat-leader-write.txt" | tee -a "$RES/cpu-summary.txt"
echo "--- mpstat (write) ---" | tee -a "$RES/cpu-summary.txt"
tail -12 "$RES/mpstat-write.txt" | tee -a "$RES/cpu-summary.txt"
snapshot_all >/dev/null 2>&1
echo "=== done ==="
