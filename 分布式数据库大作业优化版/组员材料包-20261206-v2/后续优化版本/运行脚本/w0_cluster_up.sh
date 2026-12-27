#!/usr/bin/env bash
set -euo pipefail

# W0: start a 3-voter + 2-read-replica rqlite cluster (all on 127.0.0.1, ports 4001-4010)
PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
DATA="$PROJ/data"
LOGS="$PROJ/logs"
RES="$PROJ/results/w0"
mkdir -p "$DATA" "$LOGS" "$RES"

echo "=== stopping old rqlited processes (if any) ==="
pkill -f '/root/rqlite-replay-20261215/bin/rqlited' 2>/dev/null || true
sleep 1

echo "=== resetting data dirs ==="
rm -rf "$DATA"/node.1 "$DATA"/node.2 "$DATA"/node.3 "$DATA"/node.4 "$DATA"/node.5
mkdir -p "$DATA"/node.{1,2,3,4,5}

start_node() {
  local node="$1" http="$2" raft="$3"
  shift 3
  setsid nohup "$BIN/rqlited" \
    -node-id "$node" \
    -http-addr "127.0.0.1:$http" \
    -raft-addr "127.0.0.1:$raft" \
    -http-pprof \
    "$@" \
    "$DATA/node.$node" >"$LOGS/node.$node.log" 2>&1 </dev/null &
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
curl -sf http://127.0.0.1:4001/status?pretty >"$RES/node1-status-initial.json" || true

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

echo "=== write / read smoke test ==="
curl -sf -XPOST 'http://127.0.0.1:4001/db/execute' -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' | jq -c '.results' || true
for i in 1 2 3; do
  curl -sf -XPOST 'http://127.0.0.1:4001/db/execute' -H 'Content-Type: application/json' \
    -d "[\"INSERT INTO smoke(v) VALUES('hello-$i')\"]" >/dev/null
done
echo "leader read:"
curl -sf -G 'http://127.0.0.1:4001/db/query' --data-urlencode 'q=SELECT COUNT(*) AS n FROM smoke' | jq -c '.results'
echo "read replica (node4, level=none&freshness):"
curl -sf -G 'http://127.0.0.1:4007/db/query?level=none&freshness=1s' --data-urlencode 'q=SELECT COUNT(*) AS n FROM smoke' | jq -c '.results' || true
echo "node2 read (weak):"
curl -sf -G 'http://127.0.0.1:4003/db/query?level=weak' --data-urlencode 'q=SELECT COUNT(*) AS n FROM smoke' | jq -c '.results' || true

echo "=== save status snapshots ==="
for port in 4001 4003 4005 4007 4009; do
  curl -s "http://127.0.0.1:$port/status?pretty" >"$RES/status-$port.json" || true
done
echo "=== done; pids ==="
cat "$DATA"/node.*.pid
