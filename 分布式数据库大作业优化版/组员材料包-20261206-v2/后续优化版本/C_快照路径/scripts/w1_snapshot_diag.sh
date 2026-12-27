#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w1/wal-snapshot"
mkdir -p "$RES"
LEADER=http://127.0.0.1:4001

echo "=== create smoke table ==="
curl -sf -XPOST "$LEADER/db/execute" -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null

wal_size() { stat -c%s /data/rqlite-course/node.1/db.sqlite-wal 2>/dev/null || echo 0; }
snap_index() { curl -s "$LEADER/status" | jq -r '.store.raft.last_snapshot_index // 0'; }

echo "=== before: wal=$(wal_size) bytes snap=$(snap_index) ===" | tee "$RES/snapshot-diag.txt"

echo "=== insert 5000 rows with b=8 c=4 ==="
"$BIN/rqload" -mode write -addr 127.0.0.1:4001 -batch 8 -concurrency 4 \
  -duration 6s -warmup 0 -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label diag-smoke -summary "$RES/diag-write.json" >/dev/null 2>&1
echo "after writes: wal=$(wal_size) bytes" | tee -a "$RES/snapshot-diag.txt"
jq -c '{stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us}' "$RES/diag-write.json" | tee -a "$RES/snapshot-diag.txt"

echo "=== force snapshot on leader, timing ==="
t0=$(date +%s%N)
curl -s -XPOST "$LEADER/snapshot?trailing_logs=1000" -o "$RES/snapshot-response.txt" -w "http=%{http_code}\n" | tee -a "$RES/snapshot-diag.txt"
t1=$(date +%s%N)
echo "snapshot wall=$(( (t1-t0)/1000000 ))ms" | tee -a "$RES/snapshot-diag.txt"
sleep 1
echo "after snapshot: wal=$(wal_size) bytes snap=$(snap_index)" | tee -a "$RES/snapshot-diag.txt"
cat "$RES/snapshot-response.txt" | head -c 300; echo

echo "=== repeat small write + snapshot to see steady state ==="
"$BIN/rqload" -mode write -addr 127.0.0.1:4001 -batch 8 -concurrency 4 \
  -duration 3s -warmup 0 -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -label diag-smoke2 -summary "$RES/diag-write2.json" >/dev/null 2>&1
echo "after writes2: wal=$(wal_size) bytes" | tee -a "$RES/snapshot-diag.txt"
t0=$(date +%s%N)
curl -s -XPOST "$LEADER/snapshot?trailing_logs=1000" -o /dev/null
t1=$(date +%s%N)
echo "snapshot2 wall=$(( (t1-t0)/1000000 ))ms" | tee -a "$RES/snapshot-diag.txt"
sleep 1
echo "after snapshot2: wal=$(wal_size) bytes snap=$(snap_index)" | tee -a "$RES/snapshot-diag.txt"
ls -lh /data/rqlite-course/node.1/db.sqlite* | tee -a "$RES/snapshot-diag.txt"
