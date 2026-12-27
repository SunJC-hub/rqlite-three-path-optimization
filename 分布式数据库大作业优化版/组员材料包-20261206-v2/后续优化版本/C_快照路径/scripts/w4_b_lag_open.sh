#!/usr/bin/env bash
# W4-B 补充实验：副本 lag 注入（SIGSTOP 5s）在高并发 c=32 下的对照
# 目的：闭环 c=8 时在途请求少，lag 注入只体现为个别 5s 级请求；提高并发以放大"停滞副本"的影响，
#       检验滞后感知路由器能否在停滞期间把流量切到健康副本（原生轮询会把一半 worker 卡住）。
# 场景：native-rr-base-c32、router-base-c32、native-rr-lag-c32、router-lag-c32；每 rep 4 个场景。
# 用法： REPS=5 bash w4_b_lag_open.sh
# 结果： /root/rqlite-course/results/w4/B-lag → 同步到 Windows results/W4/B-lag
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-$PROJ/results/w4}/B-lag"
mkdir -p "$RES"
REPS=${REPS:-5}
DUR=${DUR:-20s}
WARM=${WARM:-2s}
CONC=${CONC:-32}
ROUTER=127.0.0.1:5001
rm -f "$RES/_runs.txt"
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/_runs.txt"; }

setup_rep() {
  local rep="$1"
  runlog "===== rep $rep: fresh cluster + preload 20k orders ====="
  pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
  cluster_down
  cluster_up_fresh 1 >/dev/null
  curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
    "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
    "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
  ]' >/dev/null 2>&1
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 \
    -summary "$RES/preload-r${rep}.json" >/dev/null 2>&1
  snapshot_all >/dev/null 2>&1
  sleep 1
}

start_router() {
  pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true
  sleep 0.3
  setsid nohup "$BIN/rqrouter" -listen "$ROUTER" -leader "$LEADER" \
    -replicas "127.0.0.1:4007,127.0.0.1:4009" -lag-threshold 200 -poll-interval 300ms \
    >"$RES/router.log" 2>&1 </dev/null &
  sleep 1
}
stop_router() { pkill -f '/root/rqlite-course/bin/rqrouter' 2>/dev/null || true; }

cpu_avg() { grep '^Average' "$1" 2>/dev/null | awk '{print $8}' | head -1; }

# $1=label $2=read_addr $3=inject(0|1) $4=rep
run_one() {
  local label="$1" addr="$2" inject="$3" rep="$4"
  local dir="$RES/${label}-r${rep}"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1; sleep 1
  local lp lpid r4pid
  lp=$(leader_port); lpid=$(leader_pid); r4pid=$(node_pid 4)
  case "$label" in router*) start_router ;; esac
  runlog "run $label rep=$rep addr=$addr inject=$inject c=$CONC"
  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 1 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration "$DUR" -warmup "$WARM" -summary "$dir/write.json" >/dev/null 2>&1 &
  local wpid=$!
  "$BIN/rqload" -mode read -addr "$addr" -concurrency "$CONC" -level none -freshness 1s \
    -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "$label" >/dev/null 2>&1 &
  local rpid=$!
  sleep 3
  pidstat -p "$lpid" 1 15 >"$dir/pidstat-leader.txt" 2>&1 &
  local cpid=$!
  if [ "$inject" = "1" ] && [ -n "${r4pid:-}" ]; then
    sleep 2
    runlog "SIGSTOP node4 for 5s (lag injection, c=$CONC)"
    kill -STOP "$r4pid" 2>/dev/null || true
    sleep 5
    kill -CONT "$r4pid" 2>/dev/null || true
    runlog "SIGCONT node4"
  fi
  wait "$rpid" 2>/dev/null || true
  wait "$wpid" 2>/dev/null || true
  wait "$cpid" 2>/dev/null || true
  case "$label" in
    router*) curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$dir/router-stats.json" 2>/dev/null || true
             stop_router ;;
  esac
  local cpu
  cpu=$(cpu_avg "$dir/pidstat-leader.txt")
  cat >"$dir/env.json" <<EOF
{"scenario":"$label","rep":$rep,"read_addr":"$addr","concurrency":$CONC,"lag_injection":$inject,
 "leader_port":$lp,"leader_cpu_pct":${cpu:-null}}
EOF
  runlog "$label rep$rep done: $(jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,p999:.latency.p999_us,max:.latency.max_us,errs:.errors,reqs:.requests}' "$dir/read.json" 2>/dev/null) cpu=${cpu:-NA}%"
  wait_catchup 60 || runlog "WARN catchup after lag injection"
  snapshot_all >/dev/null 2>&1
}

for rep in $(seq 1 "$REPS"); do
  setup_rep "$rep"
  run_one native-rr-base-c32 "127.0.0.1:4007,127.0.0.1:4009" 0 "$rep"
  run_one router-base-c32    "$ROUTER" 0 "$rep"
  run_one native-rr-lag-c32  "127.0.0.1:4007,127.0.0.1:4009" 1 "$rep"
  run_one router-lag-c32     "$ROUTER" 1 "$rep"
done
stop_router

runlog "===== B-lag 补充实验完成，快速汇总 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
groups = {}
for d in sorted(glob.glob(res + '/*-r*')):
    if not os.path.isdir(d):
        continue
    name = os.path.basename(d.rstrip('/')).rsplit('-r', 1)[0]
    try:
        s = json.load(open(d + '/read.json'))
    except Exception:
        continue
    groups.setdefault(name, []).append(s)
print('scenario\tn\tqps\tp50_us\tp99_us\tp999_us\tmax_us\terr_rate')
for k, v in sorted(groups.items()):
    def med(f):
        xs = [f(x) for x in v]
        return statistics.median(xs) if xs else 0
    err = sum(x['errors'] / max(x['requests'], 1) for x in v) / len(v) * 100
    print('%s\t%d\t%.0f\t%.0f\t%.0f\t%.0f\t%.0f\t%.2f%%' % (
        k, len(v), med(lambda x: x['requests_per_sec']), med(lambda x: x['latency']['p50_us']),
        med(lambda x: x['latency']['p99_us']), med(lambda x: x['latency']['p999_us']),
        med(lambda x: x['latency']['max_us']), err))
PY

OUT_WS="$WS/results/W4/B-lag"
mkdir -p "$OUT_WS"
cp -r "$RES"/. "$OUT_WS"/
runlog "synced -> results/W4/B-lag"
