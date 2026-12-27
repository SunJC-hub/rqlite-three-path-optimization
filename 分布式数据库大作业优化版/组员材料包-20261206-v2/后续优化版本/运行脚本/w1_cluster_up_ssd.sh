#!/usr/bin/env bash
set -euo pipefail

# W0/W1: start a 3-voter + 2-read-replica rqlite cluster.
# Data root is configurable: RQLITE_DATA_ROOT=/data/rqlite-replay-20261215 uses the SSD VHD.
PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
DATA="$PROJ/data"
DATA_ROOT="${RQLITE_DATA_ROOT:-$DATA}"
LOGS="$PROJ/logs"
RES="$PROJ/results/w0"
mkdir -p "$DATA_ROOT" "$LOGS" "$RES"

# For write/read baselines we disable automatic snapshots so that snapshot
# blocking does not pollute the measurements. Snapshot behaviour is studied
# separately by member C.
declare -a SNAP_ARGS=()
if [ "${DISABLE_AUTOSNAP:-0}" = "1" ]; then
  SNAP_ARGS=(-raft-snap 1000000000 -raft-snap-wal-size 0)
  echo "auto-snapshot disabled for this cluster: ${SNAP_ARGS[*]}"
fi

echo "=== stopping old rqlited processes (if any) ==="
pkill -f '/root/rqlite-replay-20261215/bin/rqlited' 2>/dev/null || true
sleep 1

echo "=== resetting data dirs under $DATA_ROOT ==="
rm -rf "$DATA_ROOT"/node.1 "$DATA_ROOT"/node.2 "$DATA_ROOT"/node.3 "$DATA_ROOT"/node.4 "$DATA_ROOT"/node.5
mkdir -p "$DATA_ROOT"/node.{1,2,3,4,5}

start_node() {
  local node="$1" http="$2" raft="$3"
  shift 3
  setsid nohup "$BIN/rqlited" \
    -node-id "$node" \
    -http-addr "127.0.0.1:$http" \
    -raft-addr "127.0.0.1:$raft" \
    -http-pprof \
    "${SNAP_ARGS[@]}" \
    "$@" \
    "$DATA_ROOT/node.$node" >"$LOGS/node.$node.log" 2>&1 </dev/null &
  echo $! >"$DATA/node.$node.pid"
  echo "started node $node (http=$http, raft=$raft) pid=$(cat "$DATA/node.$node.pid")"
}

echo "=== starting node 1 (bootstrap) ==="
start_node 1 4001 4002

echo "=== waiting for leader on node 1 ==="
for i in $(seq 1 120); do
  if curl -sf --max-time 1 http://127.0.0.1:4001/readyz >/dev/null 2>&1; then
    echo "node1 ready after ${i} checks"
    break
  fi
  sleep 0.5
done

echo "=== starting nodes 2 and 3 (voters) ==="
start_node 2 4003 4004 -join 127.0.0.1:4002
start_node 3 4005 4006 -join 127.0.0.1:4002

echo "=== starting nodes 4 and 5 (read replicas) ==="
start_node 4 4007 4008 -raft-non-voter -join 127.0.0.1:4002
start_node 5 4009 4010 -raft-non-voter -join 127.0.0.1:4002

echo "=== waiting for all HTTP endpoints ==="
for port in 4003 4005 4007 4009; do
  for i in $(seq 1 120); do
    if curl -sf --max-time 1 "http://127.0.0.1:$port/status" >/dev/null 2>&1; then
      echo "port $port up"
      break
    fi
    sleep 0.5
  done
done

sleep 2
echo "=== node states ==="
for port in 4001 4003 4005 4007 4009; do
  printf "port %s: " "$port"
  curl -s "http://127.0.0.1:$port/status" | jq -r '.store.raft.state // "unknown"' 2>/dev/null || echo "no-status"
done
echo "=== leader ==="
curl -s http://127.0.0.1:4001/leader | jq -c '{id,addr,voter,leader}' || true
echo "=== data root: $DATA_ROOT ==="
du -sh "$DATA_ROOT" 2>/dev/null || true
echo "=== cluster up ==="
