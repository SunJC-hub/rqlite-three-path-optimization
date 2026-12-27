#!/usr/bin/env bash
# 补跑 W4-B 故障场景（修复原脚本缺陷：原脚本在 native-rr-fault 结束时重启 node4，
# 导致随后的 router-fault 实际在"副本健康"状态下运行，数据无效）。
# 正确做法：每个故障场景开始前 kill node4，场景结束后再重启并等待追平。
# 覆盖 results/W4/B/{native-rr-fault,router-fault}-r{1..5} 并同步 Windows。
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-$PROJ/results/w4}/B"
mkdir -p "$RES"
REPS=${REPS:-5}
DUR=${DUR:-20s}
WARM=${WARM:-2s}
ROUTER=127.0.0.1:5001
runlog() { echo "[$(date +%H:%M:%S)] [b-fault-rerun] $*" | tee -a "$RES/_runs-fault-rerun.txt"; }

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
    -summary "$RES/_preload-fault-r${rep}.json" >/dev/null 2>&1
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

kill_node4() {
  local pid; pid=$(node_pid 4)
  runlog "kill -9 node4 (pid=$pid) for fault scenario"
  [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  sleep 1
  local alive; alive=$(node_pid 4)
  [ -n "$alive" ] && runlog "ERROR node4 still alive" || true
}

restart_node4() {
  local rto
  rto=$(kill_restart_node 4 4007 4008 "-raft-non-voter" 2>/dev/null)
  runlog "node4 restarted rto=${rto}ms"
  wait_catchup 90 || runlog "WARN catchup after node4 restart"
}

# $1=label $2=read_addr $3=rep
run_fault() {
  local label="$1" addr="$2" rep="$3"
  local dir="$RES/${label}-r${rep}"; rm -rf "$dir"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1; sleep 1
  local lp lpid
  lp=$(leader_port); lpid=$(leader_pid)
  case "$label" in router*) start_router ;; esac
  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 1 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration "$DUR" -warmup "$WARM" -summary "$dir/write.json" >/dev/null 2>&1 &
  local wpid=$!
  "$BIN/rqload" -mode read -addr "$addr" -concurrency 8 -level none -freshness 1s \
    -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "$label" >/dev/null 2>&1 &
  local rpid=$!
  sleep 3
  pidstat -p "$lpid" 1 15 >"$dir/pidstat-leader.txt" 2>&1 &
  local cpid=$!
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
{"scenario":"$label","rep":$rep,"read_addr":"$addr","fault_node":4,"fault_active":true,
 "leader_port":$lp,"leader_cpu_pct":${cpu:-null},"rerun":"fixed-fault-sequence"}
EOF
  runlog "$label rep$rep done: $(jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors,reqs:.requests}' "$dir/read.json" 2>/dev/null) cpu=${cpu:-NA}%"
}

for rep in $(seq 1 "$REPS"); do
  setup_rep "$rep"
  # 原生轮询 + 死副本
  kill_node4
  run_fault native-rr-fault "127.0.0.1:4007,127.0.0.1:4009" "$rep"
  restart_node4
  # 路由器 + 死副本
  kill_node4
  run_fault router-fault "$ROUTER" "$rep"
  restart_node4
done
stop_router

runlog "===== B 故障场景补跑完成，汇总 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary-fault-rerun.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
groups = {}
for d in sorted(glob.glob(res + '/*-fault-r*')):
    if not os.path.isdir(d):
        continue
    name = os.path.basename(d.rstrip('/')).rsplit('-r', 1)[0]
    try:
        s = json.load(open(d + '/read.json'))
    except Exception:
        continue
    cpu = None
    try:
        lines = [l for l in open(d + '/pidstat-leader.txt') if l.startswith('Average')]
        if lines:
            cpu = float(lines[0].split()[7])
    except Exception:
        pass
    groups.setdefault(name, []).append((s, cpu))
print('scenario\tn\tattempted_qps\tsuccess_qps\terr_rate\tp50_us\tp99_us\tleader_cpu_pct')
for k, v in sorted(groups.items()):
    def med(f):
        xs = [f(x) for x in v if f(x) is not None]
        return statistics.median(xs) if xs else 0
    err = sum(x[0]['errors'] / max(x[0]['requests'], 1) for x in v) / len(v) * 100
    print('%s\t%d\t%.0f\t%.0f\t%.2f%%\t%.0f\t%.0f\t%.0f' % (
        k, len(v), med(lambda x: x[0]['requests_per_sec']),
        med(lambda x: x[0]['statements_per_sec']), err,
        med(lambda x: x[0]['latency']['p50_us']), med(lambda x: x[0]['latency']['p99_us']),
        med(lambda x: x[1])))
PY

OUT_WS="$WS/results/W4/B"
for rep in $(seq 1 "$REPS"); do
  cp -r "$RES/native-rr-fault-r${rep}" "$RES/router-fault-r${rep}" "$OUT_WS"/
done
cp "$RES/_runs-fault-rerun.txt" "$RES/quick-summary-fault-rerun.txt" "$OUT_WS"/ 2>/dev/null || true
runlog "synced fault rerun -> results/W4/B"
