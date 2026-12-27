#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w2/mixed-read"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
REPLICA=127.0.0.1:4007
ROOT=/data/rqlite-replay-20261215

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 15 || true
  done
}
wal_bytes() { stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0; }

LEADER_PID=$(pgrep -f 'rqlited -node-id 1 ' | head -1)
REPLICA_PID=$(pgrep -f 'rqlited -node-id 4 ' | head -1)
echo "leader_pid=$LEADER_PID replica_pid=$REPLICA_PID" | tee "$RES/_env.txt"

# ensure orders data exists
count=$(curl -sf -G "http://$LEADER/db/query" --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -r '.results[0].values[0][0]')
echo "orders rows: $count" | tee -a "$RES/_env.txt"
curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null

run_scenario() {
  local label="$1" read_addr="$2" read_level="$3" rep="$4"
  local dir="$RES/${label}-r${rep}"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  local wal0; wal0=$(wal_bytes)

  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 1 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration 20s -warmup 2s -label "${label}-write-r${rep}" \
    -summary "$dir/write.json" >/dev/null 2>&1 &
  local wpid=$!
  "$BIN/rqload" -mode read -addr "$read_addr" -concurrency 8 \
    -level "$read_level" -freshness 1s -rows 100000 \
    -duration 20s -warmup 2s -label "${label}-read-r${rep}" \
    -summary "$dir/read.json" >/dev/null 2>&1 &
  local rpid=$!
  sleep 3
  pidstat -p "$LEADER_PID" 1 15 >"$dir/pidstat-leader.txt" 2>&1 || true
  if [ -n "${REPLICA_PID:-}" ]; then
    pidstat -p "$REPLICA_PID" 1 15 >"$dir/pidstat-replica.txt" 2>&1 || true
  fi
  wait "$rpid" 2>/dev/null || true
  wait "$wpid" 2>/dev/null || true
  local wal1; wal1=$(wal_bytes)
  echo "--- ${label} rep${rep} wal_before=$wal0 wal_after=$wal1 ---"
  jq -c '{read_qps:.requests_per_sec,read_p50:.latency.p50_us,read_p99:.latency.p99_us,read_errs:.errors}' "$dir/read.json"
  jq -c '{write_stmt_s:.statements_per_sec,write_p50:.latency.p50_us,write_p99:.latency.p99_us,write_errs:.errors}' "$dir/write.json"
  echo "leader CPU avg:"; tail -1 "$dir/pidstat-leader.txt"
  echo "replica CPU avg:"; tail -1 "$dir/pidstat-replica.txt" 2>/dev/null || true
  snapshot_all >/dev/null 2>&1
}

echo "=== scenario A: mixed workload, reads -> Leader (weak) ==="
for rep in 1 2 3; do run_scenario A-leader-read 127.0.0.1:4001 weak "$rep"; done

echo "=== scenario B: mixed workload, reads -> read replica (none) ==="
for rep in 1 2 3; do run_scenario B-replica-read 127.0.0.1:4007 none "$rep"; done

echo "=== aggregate ==="
python3 - <<'PY' | tee "$RES/aggregate.txt"
import json, glob, os, statistics, re
res='/root/rqlite-replay-20261215/results/w2/mixed-read'
groups={}
for d in glob.glob(res+'/*-r*/'):
    name=os.path.basename(d.rstrip('/')).rsplit('-r',1)[0]
    try:
        rd=json.load(open(d+'read.json')); wr=json.load(open(d+'write.json'))
    except Exception:
        continue
    cpu_leader=None
    try:
        lines=[l for l in open(d+'pidstat-leader.txt').read().splitlines() if l.startswith('Average')]
        if lines:
            cpu_leader=float(lines[0].split()[7])
    except Exception: pass
    groups.setdefault(name,[]).append(dict(rd=rd,wr=wr,cpu=cpu_leader))
for k,v in sorted(groups.items()):
    def med(f): return statistics.median([f(x) for x in v])
    print(f"{k}: n={len(v)} read_qps={med(lambda x:x['rd']['requests_per_sec']):.0f} "
          f"read_p99={med(lambda x:x['rd']['latency']['p99_us']):.0f}us "
          f"write_stmt_s={med(lambda x:x['wr']['statements_per_sec']):.1f} "
          f"write_p99={med(lambda x:x['wr']['latency']['p99_us']):.0f}us "
          f"leader_cpu={med(lambda x:x['cpu']):.0f}%")
PY
echo "=== done ==="
