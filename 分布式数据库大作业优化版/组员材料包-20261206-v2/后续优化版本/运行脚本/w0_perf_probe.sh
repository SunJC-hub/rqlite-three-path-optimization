#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w0/perf-probe"
mkdir -p "$RES"
DATA_TMP=/root/rqlite-replay-20261215/data/probe
mkdir -p "$DATA_TMP"

echo "=== 1) tracefs / debugfs mount test ==="
{
  mount -t tracefs tracefs /sys/kernel/tracing 2>&1 || true
  mount -t debugfs debugfs /sys/kernel/debug 2>&1 || true
  echo "tracefs mounted:"; mount | grep -E 'tracefs|debugfs' || true
  echo "syscalls tracepoints:"; ls /sys/kernel/tracing/events/syscalls 2>/dev/null | head -5 || echo NONE
  echo "available tracepoints (head):"; ls /sys/kernel/tracing/events 2>/dev/null | head -10 || echo NONE
  echo "kallsyms vfs_fsync:"; grep -m1 ' vfs_fsync$' /proc/kallsyms 2>/dev/null || echo NOT-FOUND
  echo "btf:"; ls -l /sys/kernel/btf/vmlinux 2>/dev/null || echo NO-BTF
} | tee "$RES/tracing-capability.txt"

echo "=== 2) fsync microbenchmark (python3, ext4 in WSL) ==="
python3 - <<'PY' | tee "$RES/fsync-microbench.txt"
import os, time, statistics
path = "/root/rqlite-replay-20261215/data/probe/fsync-probe.dat"
lat = []
for i in range(100):
    fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
    t0 = time.perf_counter()
    os.write(fd, b"x" * 4096)
    os.fsync(fd)
    lat.append((time.perf_counter() - t0) * 1000)
    os.close(fd)
print(f"fsync latency ms: n={len(lat)} median={statistics.median(lat):.3f} p95={sorted(lat)[int(len(lat)*0.95)]:.3f} max={max(lat):.3f}")
os.remove(path)
PY

echo "=== 3) fio fsync test ==="
fio --name=fsync-probe --filename="$DATA_TMP/fio.dat" --size=16m --rw=write --bs=4k \
  --fsync=1 --numjobs=1 --runtime=10 --time_based --group_reporting \
  --output-format=normal >"$RES/fio-fsync.txt" 2>&1 || true
grep -E 'iops|lat \(msec\)|fsync' "$RES/fio-fsync.txt" | head -5
rm -f "$DATA_TMP/fio.dat"

echo "=== 4) single write latency against leader ==="
{
  for i in $(seq 1 5); do
    curl -s -o /dev/null -w "write %{time_total}s\n" -XPOST 'http://127.0.0.1:4001/db/execute' \
      -H 'Content-Type: application/json' -d "[\"INSERT INTO smoke(v) VALUES('lat-$i')\"]"
  done
} | tee "$RES/curl-write-latency.txt"

echo "=== 5) single-node rqlite write latency (isolate quorum effect) ==="
pkill -f 'rqlited.*probe/single' 2>/dev/null || true
rm -rf "$DATA_TMP/single"; mkdir -p "$DATA_TMP/single"
setsid nohup "$BIN/rqlited" -node-id 9 -http-addr 127.0.0.1:4011 -raft-addr 127.0.0.1:4012 \
  "$DATA_TMP/single" >"$RES/single-node.log" 2>&1 </dev/null &
SINGLE_PID=$!
for i in $(seq 1 60); do curl -sf --max-time 1 http://127.0.0.1:4011/readyz >/dev/null 2>&1 && break; sleep 0.3; done
curl -s -XPOST 'http://127.0.0.1:4011/db/execute' -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null
{
  for i in $(seq 1 10); do
    curl -s -o /dev/null -w "single write %{time_total}s\n" -XPOST 'http://127.0.0.1:4011/db/execute' \
      -H 'Content-Type: application/json' -d "[\"INSERT INTO t(v) VALUES('x$i')\"]"
  done
} | tee "$RES/single-node-write-latency.txt"
kill "$SINGLE_PID" 2>/dev/null || true
sleep 1
pkill -f 'rqlited.*probe/single' 2>/dev/null || true

echo "=== 6) rqlite leader log during writes ==="
tail -5 "$PROJ/logs/node.1.log" >"$RES/leader-log-tail.txt"
cat "$RES/leader-log-tail.txt"

echo "=== 7) perf record smoke (direct binary, 5s) ==="
PERF_BIN=$(ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -1)
LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)
if [ -n "${PERF_BIN:-}" ] && [ -n "${LEADER_PID:-}" ]; then
  timeout 20 "$PERF_BIN" record -F 99 -g -p "$LEADER_PID" -o "$RES/perf.data" -- sleep 5 >"$RES/perf-record.txt" 2>&1 || true
  cat "$RES/perf-record.txt" | head -10
  timeout 20 "$PERF_BIN" report --stdio -i "$RES/perf.data" 2>/dev/null | head -30 >"$RES/perf-report.txt" || true
  head -20 "$RES/perf-report.txt"
else
  echo "perf binary or leader pid missing" | tee "$RES/perf-record.txt"
fi

echo "=== perf-probe done ==="
ls -lh "$RES"
