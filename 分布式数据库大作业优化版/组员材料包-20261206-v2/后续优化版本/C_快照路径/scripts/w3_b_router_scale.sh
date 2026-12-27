#!/usr/bin/env bash
set -uo pipefail
# shellcheck -F
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w3/B-router-scale"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
R4=127.0.0.1:4007
R5=127.0.0.1:4009

start_routers() {
  pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
  sleep 0.5
  for port in 5001 5002 5003; do
    setsid nohup "$BIN/rqrouter" -listen "127.0.0.1:$port" -leader "$LEADER" \
      -replicas "$R4,$R5" -lag-threshold 200 -poll-interval 300ms \
      >>"$RES/router.log" 2>&1 </dev/null &
  done
  sleep 1
  for port in 5001 5002 5003; do
    printf "router %s: " "$port"
    curl -s --max-time 2 "http://127.0.0.1:$port/__router_stats" | jq -c '{leader_commit,replicas:[.replicas[]|{addr,healthy,lag}]}' 2>/dev/null || echo down
  done
}

run_read() {
  local label="$1" addr="$2" rep="$3"
  local dir="$RES/${label}-r${rep}"; mkdir -p "$dir"
  "$BIN/rqload" -mode read -addr "$addr" -concurrency 8 -level none -freshness 1s \
    -rows 20000 -duration 20s -warmup 2s -summary "$dir/summary.json" -label "$label" >/dev/null 2>&1 &
  local load=$!
  sleep 4
  pidstat -p "$(pgrep -f 'rqlited -node-id 1 ' | head -1)" 1 12 >"$dir/pidstat-leader.txt" 2>&1 || true
  wait "$load" 2>/dev/null || true
  echo "--- $label rep$rep ---"
  jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors}' "$dir/summary.json"
  tail -1 "$dir/pidstat-leader.txt"
}

start_routers
for rep in 1 2 3; do
  run_read two-router "127.0.0.1:5001,127.0.0.1:5002" "$rep"
done
for rep in 1 2; do
  run_read three-router "127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003" "$rep"
done

echo "=== aggregate ==="
python3 - <<'PY'
import json, glob, os, statistics
res='/root/rqlite-course/results/w3/B-router-scale'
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
pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
echo "=== done ==="
