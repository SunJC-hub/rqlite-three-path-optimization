#!/usr/bin/env bash
# W4-B 正式实验：读取路径（Leader / 原生轮询副本 / 滞后感知路由器 / 副本故障 / 副本 lag 注入）
# 场景：混合负载（写 batch=8 c=1 + 读 c=8），每轮 20s 测量 + 2s 预热；每 repetition 重启干净集群并预载 20k orders。
# 指标：读 QPS / p50 / p99 / 错误率 / Leader CPU / 副本 applied lag（entries）
# 用法： REPS=5 bash w4_b_router.sh
# 结果： /root/rqlite-replay-20261215/results/w4/B → 同步到 Windows results/W4/B
set -uo pipefail
WS=/root/rqlite-replay-20261215
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-$PROJ/results/w4}/B"
mkdir -p "$RES"
REPS=${REPS:-5}
DUR=${DUR:-20s}
WARM=${WARM:-2s}
ROUTER=127.0.0.1:5001
rm -f "$RES/_runs.txt"
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/_runs.txt"; }

setup_rep() {
  local rep="$1"
  runlog "===== rep $rep: fresh cluster + preload 20k orders ====="
  pkill -f '/root/rqlite-replay-20261215/bin/rqrouter' 2>/dev/null || true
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
  pkill -f '/root/rqlite-replay-20261215/bin/rqrouter' 2>/dev/null || true
  sleep 0.3
  setsid nohup "$BIN/rqrouter" -listen "$ROUTER" -leader "$LEADER" \
    -replicas "127.0.0.1:4007,127.0.0.1:4009" -lag-threshold 200 -poll-interval 300ms \
    >"$RES/router.log" 2>&1 </dev/null &
  sleep 1
}
stop_router() { pkill -f '/root/rqlite-replay-20261215/bin/rqrouter' 2>/dev/null || true; }

# 副本 applied lag 采样：$1=out $2=stopfile
sample_lag() {
  local out="$1" stopfile="$2"
  : >"$out"
  while [ ! -f "$stopfile" ]; do
    local lc a4 a5
    lc=$(curl -s --max-time 1 "http://$LEADER/status" 2>/dev/null | jq -r '.store.raft.commit_index // 0' 2>/dev/null)
    a4=$(curl -s --max-time 1 "http://127.0.0.1:4007/status" 2>/dev/null | jq -r '.store.raft.applied_index // -1' 2>/dev/null)
    a5=$(curl -s --max-time 1 "http://127.0.0.1:4009/status" 2>/dev/null | jq -r '.store.raft.applied_index // -1' 2>/dev/null)
    echo "$(date +%s%N) ${lc:-0} ${a4:--1} ${a5:--1}" >>"$out"
    sleep 0.5
  done
}

cpu_avg() { grep '^Average' "$1" 2>/dev/null | awk '{print $8}' | head -1; }

# 一次读场景；$1=label $2=read_addr $3=level $4=rep $5=fault_node(4|0) $6=lag_mid(1|0)
run_scenario() {
  local label="$1" addr="$2" level="$3" rep="$4" fault="${5:-0}" lagmid="${6:-0}"
  local dir="$RES/${label}-r${rep}"; mkdir -p "$dir"
  local fault_active=false
  if [ "$fault" = 4 ]; then
    if [ -n "$(node_pid 4)" ]; then echo "ERROR fault node4 still alive"; exit 1; fi
    fault_active=true
  fi
  snapshot_all >/dev/null 2>&1
  sleep 1
  local lp lpid r4pid wal0 wal1
  lp=$(leader_port); lpid=$(leader_pid); r4pid=$(node_pid 4)
  wal0=$(wal_mb)
  case "$label" in
    router*) start_router ;;
  esac
  local stopfile="$dir/.stop"; rm -f "$stopfile"
  sample_lag "$dir/lag.txt" "$stopfile" &
  local lagpid=$!

  runlog "run $label rep=$rep read_addr=$addr level=$level fault=$fault lagmid=$lagmid"
  # 混合负载：写干扰（rqload 会为每个地址补 http:// 前缀）
  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 1 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration "$DUR" -warmup "$WARM" -summary "$dir/write.json" >/dev/null 2>&1 &
  local wpid=$!
  # 被测读负载
  "$BIN/rqload" -mode read -addr "$addr" -concurrency 8 -level "$level" -freshness 1s \
    -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "$label" >/dev/null 2>&1 &
  local rpid=$!
  sleep 3
  pidstat -p "$lpid" 1 15 >"$dir/pidstat-leader.txt" 2>&1 &
  local cpid=$!
  local rpidstat=""
  if [ -n "${r4pid:-}" ]; then
    pidstat -p "$r4pid" 1 15 >"$dir/pidstat-replica.txt" 2>&1 &
    rpidstat=$!
  fi
  if [ "$lagmid" = "1" ] && [ -n "${r4pid:-}" ]; then
    sleep 2
    runlog "SIGSTOP node4 for 5s (lag injection)"
    kill -STOP "$r4pid" 2>/dev/null || true
    sleep 5
    kill -CONT "$r4pid" 2>/dev/null || true
    runlog "SIGCONT node4"
  fi
  wait "$rpid" 2>/dev/null || true
  wait "$wpid" 2>/dev/null || true
  wait "$cpid" 2>/dev/null || true
  [ -n "$rpidstat" ] && wait "$rpidstat" 2>/dev/null || true
  case "$label" in
    router*) curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$dir/router-stats.json" 2>/dev/null || true
             stop_router ;;
  esac
  touch "$stopfile"; wait "$lagpid" 2>/dev/null || true
  wal1=$(wal_mb)
  local cpu
  cpu=$(cpu_avg "$dir/pidstat-leader.txt")
  cat >"$dir/env.json" <<EOF
{"scenario":"$label","rep":$rep,"read_addr":"$addr","level":"$level","fault_node":$fault,"lag_injection":$lagmid,
 "fault_active":$fault_active,"protocol":"fixed-fault-sequence","leader_port":$lp,"wal_before_mb":$wal0,"wal_after_mb":$wal1,"leader_cpu_pct":${cpu:-null}}
EOF
  runlog "$label rep$rep done: $(jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,errs:.errors,reqs:.requests}' "$dir/read.json" 2>/dev/null) cpu=${cpu:-NA}%"
  if [ "$fault" = "4" ]; then
    runlog "restart node4 after fault scenario"
    kill_restart_node 4 4007 4008 "-raft-non-voter" >/dev/null 2>&1
    wait_catchup 90 || runlog "WARN catchup after node4 restart"
  fi
  snapshot_all >/dev/null 2>&1
}

for rep in $(seq 1 "$REPS"); do
  setup_rep "$rep"
  run_scenario leader            "$LEADER" weak "$rep" 0 0
  run_scenario native-rr         "127.0.0.1:4007,127.0.0.1:4009" none "$rep" 0 0
  run_scenario router            "$ROUTER" none "$rep" 0 0
  # 副本故障：kill node4 后测
  runlog "kill -9 node4 (read replica) for fault scenario"
  N4PID=$(node_pid 4); kill -9 "$N4PID" 2>/dev/null || true; sleep 1
  run_scenario native-rr-fault   "127.0.0.1:4007,127.0.0.1:4009" none "$rep" 4 0
  N4PID=$(node_pid 4); kill -9 "$N4PID" 2>/dev/null || true; sleep 1
  run_scenario router-fault      "$ROUTER" none "$rep" 4 0
  # lag 注入：SIGSTOP node4 5s
  run_scenario native-rr-lag     "127.0.0.1:4007,127.0.0.1:4009" none "$rep" 0 1
  run_scenario router-lag        "$ROUTER" none "$rep" 0 1
done
stop_router

runlog "===== B 实验完成，快速汇总 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
groups = {}
for d in sorted(glob.glob(res + '/*-r*')):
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
    lag = None
    try:
        vals = [int(l.split()[1]) - int(l.split()[2]) for l in open(d + '/lag.txt') if len(l.split()) == 4 and int(l.split()[2]) >= 0]
        lag = statistics.median(vals) if vals else None
    except Exception:
        pass
    groups.setdefault(name, []).append((s, cpu, lag))
print('scenario\tn\tqps\tp50_us\tp99_us\terr_rate\treqs\tleader_cpu_pct\tmedian_lag_entries')
for k, v in sorted(groups.items()):
    def med(f):
        xs = [f(x) for x in v if f(x) is not None]
        return statistics.median(xs) if xs else 0
    err = sum(x[0]['errors'] / max(x[0]['requests'], 1) for x in v) / len(v) * 100
    print('%s\t%d\t%.0f\t%.0f\t%.0f\t%.2f%%\t%d\t%.0f\t%.0f' % (
        k, len(v), med(lambda x: x[0]['requests_per_sec']),
        med(lambda x: x[0]['latency']['p50_us']), med(lambda x: x[0]['latency']['p99_us']),
        err, sum(x[0]['requests'] for x in v), med(lambda x: x[1]), med(lambda x: x[2])))
PY

runlog "synced -> results/W4/B"
