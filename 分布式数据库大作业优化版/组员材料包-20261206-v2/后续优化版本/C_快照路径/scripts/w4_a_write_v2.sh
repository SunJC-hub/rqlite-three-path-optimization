#!/usr/bin/env bash
# W4-A v2 正式实验：写入路径（每配置独立全新集群，消除数据库增长/前序配置的状态污染）
# 设计：30 次运行 = 6 配置 × 5 重复；每次运行前：重启干净集群（快照关闭）→ 建表 →
#       预载 20k orders（读干扰数据）→ 手动快照 → 记录 DB 行数（证明初始状态一致）→
#       写负载 30s + 2s 预热，第 10s 起叠加 12s、c=8 弱一致读干扰 → 采 leader CPU / WAL。
# 配置顺序在重复间轮转，降低时间漂移影响。
# 用法： REPS=5 bash w4_a_write_v2.sh
# 结果： /root/rqlite-course/results/w4/A（v1 已移到 A-v1-noisy 供审计）
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-$PROJ/results/w4}/A"
mkdir -p "$RES"
REPS=${REPS:-5}
DUR=${DUR:-30s}
WARM=${WARM:-2s}
INTERF=${INTERF:-12s}
SLO_MS=${SLO_MS:-80}
CFGS=(static-b8 static-b32 static-b64 tx-b64 queued-b1 adaptive)
rm -f "$RES/_runs.txt"
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/_runs.txt"; }

cpu_avg() { grep '^Average' "$1" 2>/dev/null | awk '{print $8}' | head -1; }

# 每次运行前的干净环境：$1=rep $2=cfg
setup_fresh() {
  local rep="$1" cfg="$2"
  cluster_down
  cluster_up_fresh 1 >/dev/null
  curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
    "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
    "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
  ]' >/dev/null 2>&1
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 \
    -summary "$RES/_preload-${cfg}-r${rep}.json" >/dev/null 2>&1
  snapshot_all >/dev/null 2>&1
  sleep 1
}

# 运行一次写负载 + 读干扰：$1=cfg $2=rep
run_cfg() {
  local cfg="$1" rep="$2"
  local dir="$RES/${cfg}-r${rep}"; rm -rf "$dir"; mkdir -p "$dir"
  runlog "===== $cfg rep$rep: fresh cluster + preload ====="
  setup_fresh "$rep" "$cfg"
  local lp pid wal0 smoke0
  lp=$(leader_port); pid=$(leader_pid); wal0=$(wal_mb)
  smoke0=$(curl -s -G "http://127.0.0.1:${lp}/db/query" --data-urlencode 'q=SELECT COUNT(*) FROM smoke' | jq -r '.results[0].values[0][0]' 2>/dev/null)
  local -a wextra=()
  local batch=8
  case "$cfg" in
    static-b8)  batch=8 ;;
    static-b32) batch=32 ;;
    static-b64) batch=64 ;;
    tx-b64)     batch=64; wextra+=(-transaction) ;;
    queued-b1)  batch=1;  wextra+=(-queue) ;;
  esac
  runlog "run $cfg rep=$rep leader=$lp batch=$batch smoke_rows_before=${smoke0:-NA}"
  if [ "$cfg" = "adaptive" ]; then
    "$BIN/rqadapt" -addr "127.0.0.1:$lp" -concurrency 8 -duration "$DUR" -warmup "$WARM" \
      -target-p99 "${SLO_MS}ms" -min-batch 1 -max-batch 128 -initial-batch 8 \
      -summary "$dir/summary.json" -label adaptive >/dev/null 2>&1 &
  else
    "$BIN/rqload" -mode write -addr "127.0.0.1:$lp" -batch "$batch" -concurrency 8 \
      -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
      -duration "$DUR" -warmup "$WARM" "${wextra[@]}" \
      -csv "$dir/lat.csv" -summary "$dir/summary.json" -label "$cfg" >/dev/null 2>&1 &
  fi
  local loadpid=$!
  sleep 10
  "$BIN/rqload" -mode read -addr "127.0.0.1:$lp" -concurrency 8 -level weak \
    -rows 20000 -duration "$INTERF" -warmup 1s -summary "$dir/interference.json" >/dev/null 2>&1 &
  local rpid=$!
  pidstat -p "$pid" 1 26 >"$dir/pidstat-leader.txt" 2>&1 &
  local cpid=$!
  wait "$loadpid" 2>/dev/null || true
  wait "$rpid" 2>/dev/null || true
  wait "$cpid" 2>/dev/null || true
  local wal1 cpu
  wal1=$(wal_mb)
  cpu=$(cpu_avg "$dir/pidstat-leader.txt")
  cat >"$dir/env.json" <<EOF
{"config":"$cfg","rep":$rep,"leader_port":$lp,"fresh_cluster":true,
 "smoke_rows_before":${smoke0:-null},"wal_before_mb":$wal0,"wal_after_mb":$wal1,
 "wal_growth_mb":$((wal1-wal0)),"leader_cpu_pct":${cpu:-null},
 "duration":"$DUR","warmup":"$WARM","interference":"$INTERF","design":"v2-fresh-cluster-per-run"}
EOF
  runlog "$cfg rep$rep done: $(jq -c '{stmts:.statements_per_sec,stmt:.statements,errs:.errors,p50:(.p50_us // .latency.p50_us),p99:(.p99_us // .latency.p99_us)}' "$dir/summary.json" 2>/dev/null) wal+=$((wal1-wal0))MB cpu=${cpu:-NA}%"
}

for rep in $(seq 1 "$REPS"); do
  start=$(( (rep - 1) % ${#CFGS[@]} ))
  for k in $(seq 0 $(( ${#CFGS[@]} - 1 ))); do
    idx=$(( (start + k) % ${#CFGS[@]} ))
    run_cfg "${CFGS[$idx]}" "$rep"
  done
done

runlog "===== A v2 实验完成，快速汇总 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
groups = {}
for d in sorted(glob.glob(res + '/*-r*')):
    if not os.path.isdir(d):
        continue
    name = os.path.basename(d.rstrip('/')).rsplit('-r', 1)[0]
    try:
        s = json.load(open(d + '/summary.json'))
    except Exception:
        continue
    cpu = None
    try:
        lines = [l for l in open(d + '/pidstat-leader.txt') if l.startswith('Average')]
        if lines:
            cpu = float(lines[0].split()[7])
    except Exception:
        pass
    wal = None
    try:
        wal = json.load(open(d + '/env.json'))['wal_growth_mb']
    except Exception:
        pass
    groups.setdefault(name, []).append((s, cpu, wal))
print('config\tn\tstmt_s\tp50_us\tp99_us\tp999_us\terrs\twal_growth_mb\tleader_cpu_pct')
for k, v in sorted(groups.items()):
    def med(f):
        xs = [f(x) for x in v if f(x) is not None]
        return statistics.median(xs) if xs else 0
    print('%s\t%d\t%.1f\t%.0f\t%.0f\t%.0f\t%d\t%.0f\t%.0f' % (
        k, len(v), med(lambda x: x[0].get('statements_per_sec', 0)),
        med(lambda x: x[0].get('p50_us', x[0].get('latency', {}).get('p50_us'))),
        med(lambda x: x[0].get('p99_us', x[0].get('latency', {}).get('p99_us'))),
        med(lambda x: x[0].get('p999_us', x[0].get('latency', {}).get('p999_us'))),
        sum(x[0].get('errors', 0) for x in v), med(lambda x: x[2]), med(lambda x: x[1])))
PY

OUT_WS="$WS/results/W4/A"
mkdir -p "$OUT_WS"
cp -r "$RES"/. "$OUT_WS"/
runlog "synced -> results/W4/A"
