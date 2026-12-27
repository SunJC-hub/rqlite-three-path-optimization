#!/usr/bin/env bash
set -uo pipefail
source /etc/profile.d/go.sh
PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/C-snap-smoke"
mkdir -p "$RES"
for p in 4001 4003 4005 4007 4009; do
  curl -s -o /dev/null -XPOST "http://127.0.0.1:${p}/snapshot?trailing_logs=1000" || true
done
"$BIN/rqsnap" -duration 20s -hard-wal-mb 16 -hard-entries 2000 -soft-entries 200 \
  -low-rate 100 -min-interval 3s -max-interval 15s \
  -summary "$RES/controller.json" >"$RES/controller.log" 2>&1 &
CPID=$!
sleep 1
"$BIN/rqload" -mode write -batch 8 -concurrency 4 -duration 18s -warmup 0 \
  -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
  -summary "$RES/write.json" >/dev/null 2>&1
wait "$CPID" 2>/dev/null || true
echo "--- controller log ---"
cat "$RES/controller.log"
echo "--- summary ---"
jq -c '{duration_sec,events:(.events|length),final_wal_mb,final_entries_since_snapshot}' "$RES/controller.json"
jq -c '.events' "$RES/controller.json"
echo "--- write ---"
jq -c '{stmt_s:.statements_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$RES/write.json"
ls -lh "$RES"
