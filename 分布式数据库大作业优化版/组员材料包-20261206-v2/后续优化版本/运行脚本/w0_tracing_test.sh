#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w0/tracing"
mkdir -p "$RES"

# tracefs must be mounted before bpftrace can use tracepoints/kprobes
mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true
mount -t debugfs debugfs /sys/kernel/debug 2>/dev/null || true

echo "=== tracefs status ===" | tee "$RES/tracefs-status.txt"
mount | grep -E 'tracefs|debugfs' | tee -a "$RES/tracefs-status.txt"
ls /sys/kernel/tracing/events/syscalls 2>/dev/null | grep -E 'fsync|fdatasync' | tee -a "$RES/tracefs-status.txt"

echo "=== start write load ==="
timeout 20 "$BIN/rqbench" -a 127.0.0.1:4001 -n 3000 'INSERT INTO smoke(v) VALUES("trace")' >/dev/null 2>&1 &
LOAD_PID=$!
sleep 2

echo "=== bpftrace tracepoint: fsync count + latency ==="
timeout 20 bpftrace -e '
tracepoint:syscalls:sys_enter_fsync /comm == "rqlited"/ { @start[tid] = nsecs; @count = count(); }
tracepoint:syscalls:sys_exit_fsync  /comm == "rqlited" && @start[tid]/ {
  @us = hist((nsecs - @start[tid]) / 1000);
  delete(@start[tid]);
}
interval:s:8 { exit(); }' >"$RES/bpftrace-fsync.txt" 2>&1 || true
cat "$RES/bpftrace-fsync.txt"
wait "$LOAD_PID" 2>/dev/null || true

echo "=== bpftrace kprobe test ==="
timeout 10 bpftrace -e 'kprobe:vfs_fsync /comm == "rqlited"/ { @ = count(); } interval:s:5 { exit(); }' >"$RES/bpftrace-kprobe.txt" 2>&1 || true
cat "$RES/bpftrace-kprobe.txt"

echo "=== perf record 10s under load ==="
timeout 25 "$BIN/rqbench" -a 127.0.0.1:4001 -n 5000 'INSERT INTO smoke(v) VALUES("perf")' >/dev/null 2>&1 &
LOAD_PID=$!
PERF_BIN=$(ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -1)
LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)
if [ -n "${PERF_BIN:-}" ] && [ -n "${LEADER_PID:-}" ]; then
  timeout 30 "$PERF_BIN" record -F 199 -g -p "$LEADER_PID" -o "$RES/perf.data" -- sleep 10 >"$RES/perf-record.txt" 2>&1 || true
  timeout 30 "$PERF_BIN" report --stdio -i "$RES/perf.data" >"$RES/perf-report.txt" 2>/dev/null || true
  head -40 "$RES/perf-report.txt"
fi
wait "$LOAD_PID" 2>/dev/null || true

echo "=== done ==="
ls -lh "$RES"
