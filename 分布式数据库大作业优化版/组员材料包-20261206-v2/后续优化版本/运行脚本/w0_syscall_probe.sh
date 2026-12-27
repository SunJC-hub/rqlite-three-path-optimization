#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w0/tracing"
mkdir -p "$RES"
mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true
mount -t debugfs debugfs /sys/kernel/debug 2>/dev/null || true

LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)
echo "leader pid: ${LEADER_PID:-NOT-FOUND}"

echo "=== single write latency (leader) ==="
for i in 1 2 3; do
  curl -s -o /dev/null -w "write %{time_total}s\n" -XPOST 'http://127.0.0.1:4001/db/execute' \
    -H 'Content-Type: application/json' -d "[\"INSERT INTO smoke(v) VALUES('t$i')\"]"
done | tee "$RES/single-write-latency.txt"

# write load for ~15s
timeout 18 "$BIN/rqbench" -a 127.0.0.1:4001 -n 200 'INSERT INTO smoke(v) VALUES("diag")' >/dev/null 2>&1 &
LOAD_PID=$!
sleep 1

echo "=== all-process fsync tracepoint ==="
timeout 6 bpftrace -e 'tracepoint:syscalls:sys_enter_fsync { @[comm] = count(); } interval:s:4 { exit(); }' >"$RES/tp-fsync-allcomm.txt" 2>&1 || true
cat "$RES/tp-fsync-allcomm.txt"

echo "=== all-process fdatasync tracepoint ==="
timeout 6 bpftrace -e 'tracepoint:syscalls:sys_enter_fdatasync { @[comm] = count(); } interval:s:4 { exit(); }' >"$RES/tp-fdatasync-allcomm.txt" 2>&1 || true
cat "$RES/tp-fdatasync-allcomm.txt"

echo "=== rqlited fdatasync histogram ==="
timeout 8 bpftrace -e '
tracepoint:syscalls:sys_enter_fdatasync /comm == "rqlited"/ { @start[tid] = nsecs; @count = count(); }
tracepoint:syscalls:sys_exit_fdatasync  /comm == "rqlited" && @start[tid]/ { @us = hist((nsecs - @start[tid]) / 1000); delete(@start[tid]); }
interval:s:6 { exit(); }' >"$RES/tp-fdatasync-hist.txt" 2>&1 || true
cat "$RES/tp-fdatasync-hist.txt"

echo "=== kprobe vfs_fsync_range ==="
timeout 8 bpftrace -e 'kprobe:vfs_fsync_range /comm == "rqlited"/ { @ = count(); } interval:s:5 { exit(); }' >"$RES/kprobe-vfs_fsync_range.txt" 2>&1 || true
cat "$RES/kprobe-vfs_fsync_range.txt"

wait "$LOAD_PID" 2>/dev/null || true

echo "=== strace summary (if available) ==="
if command -v strace >/dev/null 2>&1 && [ -n "${LEADER_PID:-}" ]; then
  timeout 12 "$BIN/rqbench" -a 127.0.0.1:4001 -n 50 'INSERT INTO smoke(v) VALUES("st")' >/dev/null 2>&1 &
  LOAD_PID=$!
  timeout 6 strace -f -c -e trace=fsync,fdatasync -p "$LEADER_PID" >"$RES/strace-summary.txt" 2>&1 || true
  wait "$LOAD_PID" 2>/dev/null || true
  cat "$RES/strace-summary.txt"
else
  echo "strace not installed" | tee "$RES/strace-summary.txt"
fi

echo "=== files ==="
ls -lh "$RES"
