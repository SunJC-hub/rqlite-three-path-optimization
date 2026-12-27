#!/usr/bin/env bash
# 15_b_lag_c32.sh — B 路径 c=32 高并发正式补充实验（对齐 14_b_formal.sh 口径）
# 目的：高并发放大"停滞副本"影响，检验滞后感知路由器在 lag 恢复 + cooldown 期的行为。
# 场景（每 rep 6 个，5 次重复 = 30 次）：
#   原生轮询（2）：native-rr-base-c32（健康）/ native-rr-lag-c32（暂停注入）
#   原版 router（2）：router-orig-base-c32 / router-orig-lag-c32   → rqrouter-原始版本（无 cooldown 冷却）
#   优化 router（2）：router-opt-base-c32  / router-opt-lag-c32    → rqrouter-candidate(-proxy-fast -replica-timeout 250ms，含 cooldown)
# 负载口径：读 c=32、level none、freshness 1s、rows 20000；写干扰 batch=8 c=1；每场景 20s 测量 + 2s 预热。
# 注入：lag = SIGSTOP node4 5s 后 SIGCONT；SIGCONT 后额外抓 router-stats-recovery.json 记录 cooldown 恢复期。
# 新增：采集 Router CPU（pidstat -p router_pid）。
# 用法： REPS=5 bash 15_b_lag_c32.sh
# 输出： /mnt/d/rqlite-work/b-lag-c32（ASCII 临时目录，跑完再分发到中文交付目录）
set -uo pipefail
# 环境守卫：12 逻辑 CPU + /data 挂载（WSL 重启后会掉）
[ "$(nproc)" = 12 ] || { echo "FATAL: nproc=$(nproc) != 12"; exit 1; }
mkdir -p /data
mountpoint -q /data || mount LABEL=rqlite-data /data
[ "$(findmnt -n -o LABEL /data)" = rqlite-data ] || { echo "FATAL: /data not rqlite-data"; exit 1; }
WS=/root/rqlite-replay-20261215
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-/mnt/d/rqlite-work/b-lag-c32}"
mkdir -p "$RES"
REPS=${REPS:-5}
DUR=${DUR:-20s}
WARM=${WARM:-2s}
CONC=${CONC:-32}
ROUTER=127.0.0.1:5001
REPLICAS="127.0.0.1:4007,127.0.0.1:4009"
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

# variant: orig -> rqrouter-原始版本；opt -> rqrouter-candidate + proxy-fast + replica-timeout 250ms
start_router() {
  local variant="$1"
  pkill -f '/root/rqlite-replay-20261215/bin/rqrouter' 2>/dev/null || true
  sleep 0.3
  if [ "$variant" = "opt" ]; then
    setsid nohup "$BIN/rqrouter-candidate" -listen "$ROUTER" -leader "$LEADER" \
      -replicas "$REPLICAS" -lag-threshold 200 -poll-interval 300ms \
      -proxy-fast=true -replica-timeout 250ms \
      >"$RES/router.log" 2>&1 </dev/null &
  else
    setsid nohup "$BIN/rqrouter-原始版本" -listen "$ROUTER" -leader "$LEADER" \
      -replicas "$REPLICAS" -lag-threshold 200 -poll-interval 300ms \
      >"$RES/router.log" 2>&1 </dev/null &
  fi
  sleep 1
}
stop_router() { pkill -f '/root/rqlite-replay-20261215/bin/rqrouter' 2>/dev/null || true; }
router_pid() { pgrep -f '/root/rqlite-replay-20261215/bin/rqrouter' | head -1; }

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

# $1=label $2=read_addr $3=inject(0|1) $4=rep $5=variant(orig|opt|none)
run_one() {
  local label="$1" addr="$2" inject="$3" rep="$4" variant="${5:-none}"
  local dir="$RES/${label}-r${rep}"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  sleep 1
  local lp lpid r4pid rtrpid wal0 wal1
  lp=$(leader_port); lpid=$(leader_pid); r4pid=$(node_pid 4)
  wal0=$(wal_mb)
  case "$label" in
    router-*) start_router "$variant" ;;
  esac
  rtrpid=$(router_pid)
  local stopfile="$dir/.stop"; rm -f "$stopfile"
  sample_lag "$dir/lag.txt" "$stopfile" &
  local lagpid=$!

  runlog "run $label rep=$rep addr=$addr inject=$inject c=$CONC variant=$variant"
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
  local rpidstat=""
  if [ -n "${rtrpid:-}" ]; then
    pidstat -p "$rtrpid" 1 15 >"$dir/pidstat-router.txt" 2>&1 &
    rpidstat=$!
  fi
  if [ "$inject" = "1" ] && [ -n "${r4pid:-}" ]; then
    sleep 2
    runlog "SIGSTOP node4 for 5s (lag injection, c=$CONC)"
    kill -STOP "$r4pid" 2>/dev/null || true
    sleep 5
    kill -CONT "$r4pid" 2>/dev/null || true
    runlog "SIGCONT node4 (recovery + cooldown window)"
    sleep 1
    if [ -n "${rtrpid:-}" ]; then
      curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$dir/router-stats-recovery.json" 2>/dev/null || true
    fi
  fi
  wait "$rpid" 2>/dev/null || true
  wait "$wpid" 2>/dev/null || true
  wait "$cpid" 2>/dev/null || true
  [ -n "$rpidstat" ] && wait "$rpidstat" 2>/dev/null || true
  case "$label" in
    router-*) curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$dir/router-stats.json" 2>/dev/null || true
              stop_router ;;
  esac
  touch "$stopfile"; wait "$lagpid" 2>/dev/null || true
  wal1=$(wal_mb)
  local cpu rcpu
  cpu=$(cpu_avg "$dir/pidstat-leader.txt")
  rcpu=$(cpu_avg "$dir/pidstat-router.txt")
  cat >"$dir/env.json" <<EOF
{"scenario":"$label","rep":$rep,"read_addr":"$addr","concurrency":$CONC,"lag_injection":$inject,
 "variant":"$variant","leader_port":$lp,"wal_before_mb":$wal0,"wal_after_mb":$wal1,
 "leader_cpu_pct":${cpu:-null},"router_cpu_pct":${rcpu:-null}}
EOF
  runlog "$label rep$rep done: $(jq -c '{qps:.requests_per_sec,p50:.latency.p50_us,p99:.latency.p99_us,p999:.latency.p999_us,max:.latency.max_us,errs:.errors,reqs:.requests}' "$dir/read.json" 2>/dev/null) lcpu=${cpu:-NA}% rcpu=${rcpu:-NA}%"
  wait_catchup 60 || runlog "WARN catchup after scenario"
  snapshot_all >/dev/null 2>&1
}

for rep in $(seq 1 "$REPS"); do
  setup_rep "$rep"
  run_one native-rr-base-c32  "$REPLICAS" 0 "$rep" none
  run_one router-orig-base-c32 "$ROUTER"  0 "$rep" orig
  run_one router-opt-base-c32  "$ROUTER"  0 "$rep" opt
  run_one native-rr-lag-c32   "$REPLICAS" 1 "$rep" none
  run_one router-orig-lag-c32  "$ROUTER"  1 "$rep" orig
  run_one router-opt-lag-c32   "$ROUTER"  1 "$rep" opt
done
stop_router

runlog "===== B-lag c32 补充实验完成，快速汇总 ====="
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
    def cpu(f):
        try:
            lines = [l for l in open(d + '/' + f) if l.startswith('Average')]
            return float(lines[0].split()[7]) if lines else None
        except Exception:
            return None
    groups.setdefault(name, []).append((s, cpu('pidstat-leader.txt'), cpu('pidstat-router.txt')))
print('scenario\tn\tqps\tp50_us\tp99_us\tp999_us\tmax_us\terr_rate\tleader_cpu\trouter_cpu')
for k, v in sorted(groups.items()):
    def med(f):
        xs = [f(x) for x in v if f(x) is not None]
        return statistics.median(xs) if xs else None
    def fmt(x):
        return ('%.0f' % x) if x is not None else 'NA'
    err = sum(x[0]['errors'] / max(x[0]['requests'], 1) for x in v) / len(v) * 100
    print('%s\t%d\t%s\t%s\t%s\t%s\t%s\t%.2f%%\t%s\t%s' % (
        k, len(v), fmt(med(lambda x: x[0]['requests_per_sec'])),
        fmt(med(lambda x: x[0]['latency']['p50_us'])), fmt(med(lambda x: x[0]['latency']['p99_us'])),
        fmt(med(lambda x: x[0]['latency']['p999_us'])), fmt(med(lambda x: x[0]['latency']['max_us'])),
        err, fmt(med(lambda x: x[1])), fmt(med(lambda x: x[2]))))
PY
runlog "B_LAG_C32_DONE -> $RES"
