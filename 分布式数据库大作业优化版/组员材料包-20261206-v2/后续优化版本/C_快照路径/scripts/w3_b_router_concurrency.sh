#!/usr/bin/env bash
set -uo pipefail
source /etc/profile.d/go.sh
PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/B-router-concurrency"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
R4=127.0.0.1:4007
R5=127.0.0.1:4009

pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
sleep 0.5
setsid nohup "$BIN/rqrouter" -listen 127.0.0.1:5001 -leader "$LEADER" \
  -replicas "$R4,$R5" -lag-threshold 200 -poll-interval 300ms >"$RES/router.log" 2>&1 </dev/null &
sleep 1

run() {
  local label="$1" addr="$2" c="$3"
  local dir="$RES/${label}-c${c}"; mkdir -p "$dir"
  "$BIN/rqload" -mode read -addr "$addr" -concurrency "$c" -level none -freshness 1s \
    -rows 20000 -duration 15s -warmup 2s -summary "$dir/summary.json" -label "$label" >/dev/null 2>&1 &
  local load=$!
  sleep 3
  pidstat -p "$(pgrep -f 'rqlited -node-id 1 ' | head -1)" 1 9 >"$dir/pidstat-leader.txt" 2>&1 || true
  wait "$load" 2>/dev/null || true
  printf "%-12s c=%-3s " "$label" "$c"
  jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$dir/summary.json"
  tail -1 "$dir/pidstat-leader.txt" | awk '{print "  leader_cpu=" $8 "%"}'
}
for c in 8 16 32 64; do
  run native-rr "127.0.0.1:4007,127.0.0.1:4009" "$c"
  run router "127.0.0.1:5001" "$c"
done
pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
echo "=== done ==="
