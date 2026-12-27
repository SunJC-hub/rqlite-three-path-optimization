#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w2/c-large"
mkdir -p "$RES"
LEADER=http://127.0.0.1:4001
ROOT=/data/rqlite-replay-20261215
mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}
db_size() { ls -l "$ROOT/node.1/db.sqlite" 2>/dev/null | awk '{print $5}'; }
count_leader() { curl -sf -G "$LEADER/db/query" --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -r '.results[0].values[0][0]'; }

echo "=== reset orders dataset ===" | tee "$RES/c-large.txt"
curl -sf -XPOST "$LEADER/db/execute" -H 'Content-Type: application/json' -d '["DELETE FROM orders"]' >/dev/null
snapshot_all >/dev/null 2>&1

echo "=== preload 500k rows (b=256, c=4) ===" | tee -a "$RES/c-large.txt"
start=$(date +%s)
"$BIN/rqload" -mode preload -addr 127.0.0.1:4001 -rows 500000 -batch 256 -concurrency 4 \
  -summary "$RES/preload-500k.json" 2>&1 | tail -6 | tee -a "$RES/c-large.txt"
end=$(date +%s)
echo "preload wall=$((end-start))s" | tee -a "$RES/c-large.txt"
snapshot_all >/dev/null 2>&1
sleep 1
rows=$(count_leader)
echo "rows=$rows db_bytes=$(db_size)" | tee -a "$RES/c-large.txt"
ls -lh "$ROOT/node.1/db.sqlite" | tee -a "$RES/c-large.txt"

echo "=== idle snapshot duration x3 (500k rows) ===" | tee -a "$RES/c-large.txt"
for i in 1 2 3; do
  "$BIN/rqload" -mode write -batch 8 -concurrency 2 -duration 1s -warmup 0 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false -summary /dev/null >/dev/null 2>&1
  t0=$(date +%s%N)
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "$LEADER/snapshot?trailing_logs=1000" --max-time 120)
  t1=$(date +%s%N)
  echo "idle_snapshot_$i: http=$code duration_ms=$(( (t1-t0)/1000000 ))" | tee -a "$RES/c-large.txt"
  sleep 1
done

echo "=== write latency during 500k-scale snapshot (2 trials) ===" | tee -a "$RES/c-large.txt"
for trial in 1 2; do
  "$BIN/rqload" -mode write -batch 8 -concurrency 4 -duration 20s -warmup 2s \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -csv "$RES/write-snapshot-t${trial}.csv" \
    -summary "$RES/write-snapshot-t${trial}.json" >/dev/null 2>&1 &
  loadpid=$!
  sleep 6
  s0=$(date +%s%N)
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "$LEADER/snapshot?trailing_logs=1000" --max-time 120)
  s1=$(date +%s%N)
  echo "trial$trial: http=$code snapshot_start_ns=$s0 snapshot_end_ns=$s1 duration_ms=$(( (s1-s0)/1000000 ))" | tee -a "$RES/c-large.txt"
  wait "$loadpid" 2>/dev/null || true
  snapshot_all >/dev/null 2>&1
done

echo "=== RTO: restart node4 (read replica) ===" | tee -a "$RES/c-large.txt"
snapshot_all >/dev/null 2>&1
N4PID=$(pgrep -f 'rqlited -node-id 4 ' | head -1)
echo "node4 pid=$N4PID" | tee -a "$RES/c-large.txt"
kill -9 "$N4PID" 2>/dev/null || true
sleep 1
t0=$(date +%s%N)
setsid nohup "$BIN/rqlited" -node-id 4 -http-addr 127.0.0.1:4007 -raft-addr 127.0.0.1:4008 \
  -http-pprof -raft-snap 1000000000 -raft-snap-wal-size 0 -raft-non-voter \
  /data/rqlite-replay-20261215/node.4 >>"$PROJ/logs/node.4.log" 2>&1 </dev/null &
for i in $(seq 1 600); do
  if curl -sf --max-time 1 http://127.0.0.1:4007/readyz >/dev/null 2>&1; then
    t1=$(date +%s%N); echo "node4 readyz rto_ms=$(( (t1-t0)/1000000 ))" | tee -a "$RES/c-large.txt"; break
  fi
  sleep 0.1
done
target=$(count_leader)
for i in $(seq 1 600); do
  n=$(curl -sf --max-time 2 -G 'http://127.0.0.1:4007/db/query?level=none&freshness=5s' --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -r '.results[0].values[0][0]' 2>/dev/null || echo -1)
  if [ "$n" = "$target" ]; then
    t2=$(date +%s%N); echo "node4 caught up rows=$n rto_ms=$(( (t2-t0)/1000000 ))" | tee -a "$RES/c-large.txt"; break
  fi
  sleep 0.2
done

echo "=== RTO: restart node2 (voter) ===" | tee -a "$RES/c-large.txt"
N2PID=$(pgrep -f 'rqlited -node-id 2 ' | head -1)
echo "node2 pid=$N2PID" | tee -a "$RES/c-large.txt"
kill -9 "$N2PID" 2>/dev/null || true
sleep 1
t0=$(date +%s%N)
setsid nohup "$BIN/rqlited" -node-id 2 -http-addr 127.0.0.1:4003 -raft-addr 127.0.0.1:4004 \
  -http-pprof -raft-snap 1000000000 -raft-snap-wal-size 0 \
  /data/rqlite-replay-20261215/node.2 >>"$PROJ/logs/node.2.log" 2>&1 </dev/null &
for i in $(seq 1 600); do
  if curl -sf --max-time 1 http://127.0.0.1:4003/readyz >/dev/null 2>&1; then
    t1=$(date +%s%N); echo "node2 readyz rto_ms=$(( (t1-t0)/1000000 ))" | tee -a "$RES/c-large.txt"; break
  fi
  sleep 0.1
done
for i in $(seq 1 600); do
  n=$(curl -sf --max-time 2 -G 'http://127.0.0.1:4003/db/query?level=weak' --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -r '.results[0].values[0][0]' 2>/dev/null || echo -1)
  if [ "$n" = "$target" ]; then
    t2=$(date +%s%N); echo "node2 caught up rows=$n rto_ms=$(( (t2-t0)/1000000 ))" | tee -a "$RES/c-large.txt"; break
  fi
  sleep 0.2
done

echo "=== analyse snapshot-window write latency ===" | tee -a "$RES/c-large.txt"
python3 - <<'PY' | tee -a "$RES/c-large.txt"
import csv, glob, re, statistics, os
res='/root/rqlite-replay-20261215/results/w2/c-large'
txt=open(res+'/c-large.txt').read()
windows={}
for m in re.finditer(r'trial(\d+): http=\d+ snapshot_start_ns=(\d+) snapshot_end_ns=(\d+)', txt):
    windows[int(m.group(1))]=(int(m.group(2)), int(m.group(3)))
for f in sorted(glob.glob(res+'/write-snapshot-t*.csv')):
    t=int(re.search(r't(\d+)\.csv', f).group(1))
    rows=list(csv.DictReader(open(f)))
    inside=[]; outside=[]
    if t in windows:
        s,e=windows[t]
        for r in rows:
            ns=int(r['start_ns']); lat=int(r['latency_us'])
            (inside if s <= ns <= e else outside).append(lat)
    def stats(v):
        if not v: return 'n=0'
        return f'n={len(v)} p50={statistics.median(v):.0f}us p99={sorted(v)[int(len(v)*0.99)]:.0f}us max={max(v)}us'
    print(f'trial{t}: outside[{stats(outside)}] during_snapshot[{stats(inside)}]')
PY

snapshot_all >/dev/null 2>&1
echo "=== done ==="
