#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/B-router"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
R4=127.0.0.1:4007
R5=127.0.0.1:4009
ROUTER=127.0.0.1:5001
ROOT=/data/rqlite-course

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 30 || true
  done
}
leader_pid() { pgrep -f 'rqlited -node-id 1 ' | head -1; }

echo "=== ensure 20k orders present ==="
count=$(curl -sf -G "http://$LEADER/db/query" --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -r '.results[0].values[0][0]')
echo "orders rows: $count" | tee "$RES/_runs.txt"
if [ "$count" -lt 20000 ]; then
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 -summary "$RES/preload.json" >/dev/null 2>&1
  snapshot_all >/dev/null 2>&1
fi

start_router() {
  pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
  sleep 0.5
  setsid nohup "$BIN/rqrouter" -listen "$ROUTER" -leader "$LEADER" \
    -replicas "$R4,$R5" -lag-threshold 200 -poll-interval 300ms \
    >"$RES/router.log" 2>&1 </dev/null &
  sleep 1
  echo "--- router stats after start ---" | tee -a "$RES/_runs.txt"
  curl -s "http://$ROUTER/__router_stats" | jq -c '{leader_commit,total,replicas}' | tee -a "$RES/_runs.txt"
}

stop_router() { pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true; }

run_read() {
  local label="$1" addr="$2" level="$3" rep="$4"
  local dir="$RES/${label}-r${rep}"; mkdir -p "$dir"
  echo "=== read ${label} rep${rep} ===" | tee -a "$RES/_runs.txt"
  "$BIN/rqload" -mode read -addr "$addr" -concurrency 8 -level "$level" -freshness 1s \
    -rows 20000 -duration 20s -warmup 2s -summary "$dir/summary.json" -label "$label" >/dev/null 2>&1 &
  local load=$!
  sleep 4
  pidstat -p "$(leader_pid)" 1 12 >"$dir/pidstat-leader.txt" 2>&1 || true
  wait "$load" 2>/dev/null || true
  jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$dir/summary.json" | tee -a "$RES/_runs.txt"
  tail -1 "$dir/pidstat-leader.txt" | tee -a "$RES/_runs.txt"
  if [ "$label" = "router" ]; then
    curl -s "http://$ROUTER/__router_stats" >"$dir/router-stats.json" 2>/dev/null || true
  fi
}

start_router
for rep in 1 2 3; do
  run_read leader     "$LEADER" weak "$rep"
  run_read native-rr  "$R4,$R5" none "$rep"
  run_read router     "$ROUTER" none "$rep"
done

echo "=== fault injection: kill read replica node4 ===" | tee -a "$RES/_runs.txt"
N4PID=$(pgrep -f 'rqlited -node-id 4 ' | head -1)
kill -9 "$N4PID" 2>/dev/null || true
sleep 1
for rep in 1 2; do
  run_read native-rr-fault "$R4,$R5" none "$rep"
  run_read router-fault "$ROUTER" none "$rep"
done

echo "=== restart node4 ===" | tee -a "$RES/_runs.txt"
t0=$(date +%s%N)
setsid nohup "$BIN/rqlited" -node-id 4 -http-addr 127.0.0.1:4007 -raft-addr 127.0.0.1:4008 \
  -http-pprof -raft-snap 1000000000 -raft-snap-wal-size 0 -raft-non-voter \
  /data/rqlite-course/node.4 >>"$PROJ/logs/node.4.log" 2>&1 </dev/null &
for i in $(seq 1 600); do
  if curl -sf --max-time 1 "http://127.0.0.1:4007/readyz" >/dev/null 2>&1; then
    t1=$(date +%s%N); echo "node4 readyz rto_ms=$(( (t1-t0)/1000000 ))" | tee -a "$RES/_runs.txt"; break
  fi
  sleep 0.1
done
sleep 2
snapshot_all >/dev/null 2>&1

echo "=== aggregate ===" | tee -a "$RES/aggregate.txt"
python3 - <<'PY' | tee -a "$RES/aggregate.txt"
import json, glob, os, statistics
res='/root/rqlite-course/results/w3/B-router'
groups={}
for d in glob.glob(res+'/*-r*/'):
    name=os.path.basename(d.rstrip('/')).rsplit('-r',1)[0]
    try: s=json.load(open(d+'/summary.json'))
    except Exception: continue
    cpu=None
    try:
        lines=[l for l in open(d+'/pidstat-leader.txt').read().splitlines() if l.startswith('Average')]
        if lines: cpu=float(lines[0].split()[7])
    except Exception: pass
    groups.setdefault(name,[]).append((s,cpu))
print('scenario\tn\tqps\tp50_us\tp99_us\terr_rate\tleader_cpu')
for k,v in sorted(groups.items()):
    def med(f): return statistics.median([f(x[0]) for x in v])
    err=sum(x[0]['errors']/max(x[0]['requests'],1) for x in v)/len(v)*100
    cpus=[x[1] for x in v if x[1] is not None]
    print(f"{k}\t{len(v)}\t{med(lambda s:s['requests_per_sec']):.0f}\t{med(lambda s:s['latency']['p50_us']):.0f}\t{med(lambda s:s['latency']['p99_us']):.0f}\t{err:.2f}%\t{statistics.median(cpus) if cpus else 0:.0f}%")
PY
stop_router
echo "=== done ==="
