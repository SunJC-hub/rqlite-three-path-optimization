#!/usr/bin/env bash
# 20_b_inproc_partition.sh — real stale-read fallback check for rqroute
#
# Keeps node4's HTTP API reachable while dropping its Raft traffic on lo. A
# relaxed read with freshness=1s then returns HTTP 200 plus a top-level
# "stale read" error. The in-process RoundTripper must retry on the leader,
# cool down node4, and finish the whole load with zero client-visible errors.
set -euo pipefail
[ "$(id -u)" = "0" ] || { echo "FATAL: run as root" >&2; exit 1; }
export PATH=/usr/local/go/bin:$PATH

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEST="${DEST:-$(cd "$SCRIPT_DIR/.." && pwd)}"
B="$DEST/B_读取路径"
RUNTIME="${RUNTIME:-/root/rqlite-replay-20261215}"
BIN="$RUNTIME/bin"
export ROOT="${ROOT:-/dev/shm/rqlite-b-inproc}"
export RQLITE_DATA_ROOT="$ROOT"
export WS="$RUNTIME"
source "$SCRIPT_DIR/w4_lib.sh"

RES="${OUTBASE:-$B/优化版本/结果/进程内路由原型}/partition"
DUR="${DUR:-12s}"
WARM="${WARM:-2s}"
CONC="${CONC:-8}"
LEADER=127.0.0.1:4001
REPLICAS=127.0.0.1:4007,127.0.0.1:4009
mkdir -p "$RES"
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/_runs.txt"; }
cleanup() {
  tc qdisc del dev lo root 2>/dev/null || true
  cluster_down
}
trap cleanup EXIT

if [ "${SKIP_BUILD:-0}" != "1" ]; then
  bash "$SCRIPT_DIR/00_prepare.sh" >/dev/null
fi
[ -x "$BIN/rqloadrt" ] || { echo "missing $BIN/rqloadrt" >&2; exit 1; }
cluster_down
cluster_up_fresh 1 || { echo "cluster start failed" >&2; exit 1; }
curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
  "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
]' >/dev/null
"$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 \
  -summary "$RES/preload.json" >/dev/null 2>&1
snapshot_all >/dev/null 2>&1
sleep 1

runlog "start rqloadrt c=$CONC duration=$DUR"
"$BIN/rqloadrt" -leader "$LEADER" -replicas "$REPLICAS" -lag-threshold 200 \
  -poll-interval 300ms -poll-timeout 800ms -cooldown 3s -replica-timeout 250ms \
  -concurrency "$CONC" -level none -freshness 1s -rows 20000 \
  -duration "$DUR" -warmup "$WARM" -summary "$RES/read.json" -label "inproc-partition" \
  >"$RES/client.stdout" 2>"$RES/client.stderr" &
load_pid=$!
sleep 2

# Drop both directions of node4 Raft (4008); its HTTP port 4007 stays up.
tc qdisc add dev lo root handle 1: prio bands 3
tc qdisc add dev lo parent 1:3 handle 30: netem loss 100%
tc filter add dev lo parent 1:0 protocol ip prio 1 u32 match ip dport 4008 0xffff flowid 1:3
tc filter add dev lo parent 1:0 protocol ip prio 2 u32 match ip sport 4008 0xffff flowid 1:3
injected=$(date -Is)
runlog "node4 Raft 4008 blocked at $injected"
sleep 1
{
  echo "timestamp=$(date -Is)"
  for port in 4007 4009; do
    echo "--- port $port HTTP /status ---"
    curl -s --max-time 2 -o /dev/null -w 'HTTP %{http_code}\n' "http://127.0.0.1:$port/status" || true
    echo "--- port $port level=none freshness=1s ---"
    curl -s --max-time 3 -G -w '\nHTTP %{http_code}\n' "http://127.0.0.1:$port/db/query?level=none&freshness=1s" --data-urlencode 'q=SELECT COUNT(*) FROM orders' || true
    echo "--- port $port level=none freshness=1s freshness_strict ---"
    curl -s --max-time 3 -G -w '\nHTTP %{http_code}\n' "http://127.0.0.1:$port/db/query?level=none&freshness=1s&freshness_strict" --data-urlencode 'q=SELECT COUNT(*) FROM orders' || true
  done
} >"$RES/direct-probe.txt" 2>&1

wait "$load_pid" 2>/dev/null || true
jq '.routing' "$RES/read.json" >"$RES/router-stats.json"
jq -n --arg injected "$injected" --argjson concurrency "$CONC" --argjson duration "${DUR%s}" \
  '{scenario:"partition",transport:"in-process-roundtripper",injected_at:$injected,concurrency:$concurrency,duration_s:$duration,injection:"tc drop node4 Raft 4008; HTTP 4007 stays up"}' >"$RES/env.json"

jq -e '.errors == 0 and .routing.client_errors == 0 and .routing.replica_semantic_errors > 0 and .routing.successful_fallbacks == .routing.replica_semantic_errors and .routing.replica_status_errors == 0 and .routing.replica_timeouts == 0' "$RES/read.json" >/dev/null || {
  runlog "PARTITION_CHECK_FAILED"
  exit 1
}
runlog "PARTITION_CHECK_OK $(jq -c '{requests:.requests,qps:.requests_per_sec,errors:.errors,semantic:.routing.replica_semantic_errors,ok_fallbacks:.routing.successful_fallbacks,client_errors:.routing.client_errors,max_us:.latency.max_us}' "$RES/read.json")"
