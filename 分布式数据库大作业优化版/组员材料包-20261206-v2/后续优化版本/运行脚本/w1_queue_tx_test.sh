#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w1/queue-tx"
mkdir -p "$RES"
LEADER=http://127.0.0.1:4001

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 10 || true
  done
}

echo "=== queue writes: direct curl tests ==="
echo "--- ?queue ---"
curl -sS -XPOST "$LEADER/db/execute?queue" -H 'Content-Type: application/json' \
  -d '[["INSERT INTO smoke(v) VALUES(?)","q-direct-1"]]' -w '\nHTTP %{http_code}\n' | tee "$RES/queue-direct.txt"
echo "--- ?queue&wait&timeout=5s ---"
curl -sS -XPOST "$LEADER/db/execute?queue&wait&timeout=5s" -H 'Content-Type: application/json' \
  -d '[["INSERT INTO smoke(v) VALUES(?)","q-direct-2"]]' -w '\nHTTP %{http_code}\n' | tee -a "$RES/queue-direct.txt"

echo "=== rqload queued writes ==="
snapshot_all >/dev/null 2>&1
"$BIN/rqload" -mode write -queue -batch 1 -concurrency 1 -duration 4s -warmup 0 \
  -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label queue-b1 -summary "$RES/rqload-queue-b1.json" >/dev/null 2>&1
jq -c '{req_s:.requests_per_sec,stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$RES/rqload-queue-b1.json" | tee -a "$RES/queue-rqload.txt"

snapshot_all >/dev/null 2>&1
"$BIN/rqload" -mode write -queue -batch 64 -concurrency 4 -duration 4s -warmup 0 \
  -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label queue-b64 -summary "$RES/rqload-queue-b64.json" >/dev/null 2>&1
jq -c '{req_s:.requests_per_sec,stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$RES/rqload-queue-b64.json" | tee -a "$RES/queue-rqload.txt"

echo "=== transaction mode (b=64, c=1 and c=8) ==="
snapshot_all >/dev/null 2>&1
"$BIN/rqload" -mode write -transaction -batch 64 -concurrency 1 -duration 4s -warmup 0 \
  -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label tx-b64-c1 -summary "$RES/rqload-tx-b64-c1.json" >/dev/null 2>&1
jq -c '{req_s:.requests_per_sec,stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$RES/rqload-tx-b64-c1.json" | tee -a "$RES/tx-results.txt"

snapshot_all >/dev/null 2>&1
"$BIN/rqload" -mode write -transaction -batch 64 -concurrency 8 -duration 4s -warmup 0 \
  -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label tx-b64-c8 -summary "$RES/rqload-tx-b64-c8.json" >/dev/null 2>&1
jq -c '{req_s:.requests_per_sec,stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$RES/rqload-tx-b64-c8.json" | tee -a "$RES/tx-results.txt"

echo "=== WAL size after tx runs ==="
ls -lh /data/rqlite-replay-20261215/node.1/db.sqlite-wal
snapshot_all >/dev/null 2>&1
echo "=== done ==="
