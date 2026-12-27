#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w1/snapshot"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-replay-20261215

echo "=== ensure orders(100k) + smoke tables ==="
curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
 "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)",
 "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"
]' >/dev/null
count=$(curl -sf -G "http://$LEADER/db/query" --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -r '.results[0].values[0][0]')
echo "orders rows: $count" | tee "$RES/snapshot-baseline.txt"
ls -lh "$ROOT/node.1/db.sqlite" "$ROOT/node.1/db.sqlite-wal" | tee -a "$RES/snapshot-baseline.txt"

echo "=== idle snapshot duration x3 (DB=$(du -h "$ROOT/node.1/db.sqlite" | cut -f1)) ==="
for i in 1 2 3; do
  # generate a little WAL first
  "$BIN/rqload" -mode write -batch 8 -concurrency 2 -duration 1s -warmup 0 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false -summary /dev/null >/dev/null 2>&1
  t0=$(date +%s%N)
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "http://$LEADER/snapshot?trailing_logs=1000" --max-time 60)
  t1=$(date +%s%N)
  echo "run$i: http=$code snapshot_ms=$(( (t1-t0)/1000000 )) wal_after=$(stat -c%s "$ROOT/node.1/db.sqlite-wal")B" | tee -a "$RES/snapshot-baseline.txt"
  sleep 1
done

echo "=== write latency during snapshot (2 trials) ==="
for trial in 1 2; do
  "$BIN/rqload" -mode write -batch 8 -concurrency 4 -duration 20s -warmup 2s \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -csv "$RES/write-during-snapshot-t${trial}.csv" \
    -summary "$RES/write-during-snapshot-t${trial}.json" >/dev/null 2>&1 &
  loadpid=$!
  sleep 6
  s0=$(date +%s%N)
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "http://$LEADER/snapshot?trailing_logs=1000" --max-time 60)
  s1=$(date +%s%N)
  echo "trial$trial snapshot http=$code start_ns=$s0 end_ns=$s1 duration_ms=$(( (s1-s0)/1000000 ))" | tee -a "$RES/snapshot-baseline.txt"
  wait "$loadpid" 2>/dev/null || true
done

echo "=== analyse snapshot window ==="
python3 - <<'PY' | tee -a "$RES/snapshot-baseline.txt"
import csv, glob, statistics, json
res='/root/rqlite-replay-20261215/results/w1/snapshot'
for f in sorted(glob.glob(res+'/write-during-snapshot-t*.csv')):
    rows=list(csv.DictReader(open(f)))
    lat=[int(r['latency_us']) for r in rows]
    print(f.split('/')[-1], 'n=',len(lat),'p50=',statistics.median(lat),'p99=',sorted(lat)[int(len(lat)*.99)],'max=',max(lat))
PY

echo "=== done ==="
