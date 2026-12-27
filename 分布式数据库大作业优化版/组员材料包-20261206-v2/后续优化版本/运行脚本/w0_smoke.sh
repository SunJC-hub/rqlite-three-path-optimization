#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w0"
mkdir -p "$RES"
export PATH="$BIN:$PATH"

echo "=== environment capture ==="
{
  echo "# W0 environment"
  echo "date: $(date -Is)"
  echo "uname: $(uname -a)"
  echo "nproc: $(nproc)"
  echo "mem: $(free -h | awk '/Mem:/{print $2" total, "$7" available"}')"
  echo "disk: $(df -h / | awk 'NR==2{print $2" total, "$4" available"}')"
  echo "go: $(go version)"
  echo "rqlited: $("$BIN/rqlited" -version 2>&1)"
  echo "bpftrace: $(bpftrace --version 2>&1)"
  echo "sqlite3: $(sqlite3 --version 2>&1 | cut -d' ' -f1)"
  echo "kernel.perf_event_paranoid: $(cat /proc/sys/kernel/perf_event_paranoid 2>/dev/null)"
} | tee "$RES/environment.txt"

echo "=== cluster states ==="
{
  for p in 4001 4003 4005 4007 4009; do
    state=$(curl -s --max-time 3 "http://127.0.0.1:$p/status" | jq -r '.store.raft.state // "unknown"' 2>/dev/null)
    applied=$(curl -s --max-time 3 "http://127.0.0.1:$p/status" | jq -r '.store.raft.applied_index // -1' 2>/dev/null)
    echo "port $p  state=$state  applied_index=$applied"
  done
} | tee "$RES/cluster-states.txt"

echo "=== rqbench smoke (2000 single-statement writes) ==="
"$BIN/rqbench" -a 127.0.0.1:4001 -n 2000 'INSERT INTO smoke(v) VALUES("bench")' >"$RES/rqbench-smoke.txt" 2>&1 || true
tail -8 "$RES/rqbench-smoke.txt"

echo "=== pprof CPU profile (15s under load) ==="
timeout 25 "$BIN/rqbench" -a 127.0.0.1:4001 -n 200000 'INSERT INTO smoke(v) VALUES("pprof-load")' >/dev/null 2>&1 &
LOAD_PID=$!
curl -s --max-time 40 "http://127.0.0.1:4001/debug/pprof/profile?seconds=15" -o "$RES/leader-cpu.pprof"
wait "$LOAD_PID" 2>/dev/null || true
ls -lh "$RES/leader-cpu.pprof"
if [ -s "$RES/leader-cpu.pprof" ]; then
  go tool pprof -top -nodecount=15 "$BIN/rqlited" "$RES/leader-cpu.pprof" >"$RES/leader-cpu-top.txt" 2>&1 || true
  head -25 "$RES/leader-cpu-top.txt"
else
  echo "WARN: cpu profile empty" | tee -a "$RES/leader-cpu-top.txt"
fi

echo "=== heap / goroutine ==="
curl -s --max-time 10 "http://127.0.0.1:4001/debug/pprof/heap" -o "$RES/leader-heap.pprof" || true
curl -s --max-time 10 "http://127.0.0.1:4001/debug/pprof/goroutine?debug=1" -o "$RES/leader-goroutine.txt" || true
ls -lh "$RES/leader-heap.pprof" "$RES/leader-goroutine.txt" 2>/dev/null

echo "=== bpftrace tracepoint: fsync counts under write load ==="
timeout 15 "$BIN/rqbench" -a 127.0.0.1:4001 -n 30000 'INSERT INTO smoke(v) VALUES("fsync-load")' >/dev/null 2>&1 &
LOAD_PID=$!
timeout 12 bpftrace -e 'tracepoint:syscalls:sys_enter_fsync /comm == "rqlited"/ { @fsync = count(); } interval:s:10 { exit(); }' >"$RES/bpftrace-fsync-tracepoint.txt" 2>&1 || true
wait "$LOAD_PID" 2>/dev/null || true
cat "$RES/bpftrace-fsync-tracepoint.txt"

echo "=== bpftrace kprobe test (may fail on WSL2) ==="
timeout 8 bpftrace -e 'kprobe:vfs_fsync /comm == "rqlited"/ { @ = count(); } interval:s:5 { exit(); }' >"$RES/bpftrace-kprobe-test.txt" 2>&1 || true
cat "$RES/bpftrace-kprobe-test.txt"

echo "=== perf availability ==="
{
  echo "which perf: $(command -v perf 2>/dev/null || echo none)"
  echo "perf wrapper:"; perf --version 2>&1 || true
  echo "perf binaries:"; ls /usr/lib/linux-tools/*/perf 2>/dev/null || true
  PERF_BIN=$(ls /usr/lib/linux-tools/*/perf 2>/dev/null | head -1)
  if [ -n "${PERF_BIN:-}" ]; then
    echo "trying $PERF_BIN"; timeout 10 "$PERF_BIN" stat -e cycles,instructions -- sleep 1 2>&1 || true
  fi
} | tee "$RES/perf-info.txt"

echo "=== timings check ==="
curl -s --max-time 10 -G 'http://127.0.0.1:4001/db/query?timings&level=none' --data-urlencode 'q=SELECT 1' | tee "$RES/timings-check.json" | head -c 400; echo

echo "=== smoke results ==="
ls -lh "$RES"
echo "=== SMOKE DONE ==="
