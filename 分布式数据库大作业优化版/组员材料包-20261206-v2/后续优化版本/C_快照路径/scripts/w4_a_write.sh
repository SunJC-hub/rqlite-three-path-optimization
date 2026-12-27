#!/usr/bin/env bash
# W4-A 正式实验：写入路径（自适应批量 vs 静态批量/事务/Queued）
# 场景：混合负载（写为主 + 固定读干扰），每配置每轮 30s 测量 + 2s 预热；
#       每轮前 snapshot 清 WAL；每 repetition 重启干净集群并预载 20k orders；
#       配置顺序在 repetition 间轮转以抵消顺序效应。
# 用法： REPS=5 bash w4_a_write.sh
# 结果： /root/rqlite-course/results/w4/A → 同步到 Windows results/W4/A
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

setup_rep() { # $1=rep
  local rep="$1"
  runlog "===== rep $rep: fresh cluster + preload 20k orders ====="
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

# 采样 leader CPU：$1=pid $2=samples $3=outfile
sample_cpu() {
  local pid="$1" n="$2" out="$3"
  if [ -n "$pid" ]; then
    pidstat -p "$pid" 1 "$n" >"$out" 2>&1 || true
  else
    : >"$out"
  fi
}

cpu_avg() { # $1=pidstat file
  grep '^Average' "$1" 2>/dev/null | awk '{print $8}' | head -1
}

# 运行一次写负载 + 读干扰；$1=cfg $2=rep
run_cfg() {
  local cfg="$1" rep="$2"
  local dir="$RES/${cfg}-r${rep}"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  sleep 1
  local lp pid wal0
  lp=$(leader_port); pid=$(leader_pid); wal0=$(wal_mb)
  local -a common=(-addr "127.0.0.1:$lp" -concurrency 8 -duration "$DUR" -warmup "$WARM")
  local -a wextra=()
  local batch=8
  case "$cfg" in
    static-b8)  batch=8 ;;
    static-b32) batch=32 ;;
    static-b64) batch=64 ;;
    tx-b64)     batch=64; wextra+=(-transaction) ;;
    queued-b1)  batch=1;  wextra+=(-queue) ;;
  esac
  runlog "run $cfg rep=$rep leader=$lp batch=$batch"
  if [ "$cfg" = "adaptive" ]; then
    "$BIN/rqadapt" -addr "127.0.0.1:$lp" -concurrency 8 -duration "$DUR" -warmup "$WARM" \
      -target-p99 "${SLO_MS}ms" -min-batch 1 -max-batch 128 -initial-batch 8 \
      -summary "$dir/summary.json" -label adaptive >/dev/null 2>&1 &
  else
    "$BIN/rqload" -mode write -addr "127.0.0.1:$lp" -batch "$batch" \
      -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
      "${common[@]}" "${wextra[@]}" \
      -csv "$dir/lat.csv" -summary "$dir/summary.json" -label "$cfg" >/dev/null 2>&1 &
  fi
  local loadpid=$!
  sleep 10
  # 固定位置读干扰：10s 后开始，持续 INTERF
  "$BIN/rqload" -mode read -addr "127.0.0.1:$lp" -concurrency 8 -level weak \
    -rows 20000 -duration "$INTERF" -warmup 1s -summary "$dir/interference.json" >/dev/null 2>&1 &
  local rpid=$!
  sample_cpu "$pid" 26 "$dir/pidstat-leader.txt" &
  local cpid=$!
  wait "$loadpid" 2>/dev/null || true
  wait "$rpid" 2>/dev/null || true
  wait "$cpid" 2>/dev/null || true
  local wal1
  wal1=$(wal_mb)
  local cpu
  cpu=$(cpu_avg "$dir/pidstat-leader.txt")
  cat >"$dir/env.json" <<EOF
{"config":"$cfg","rep":$rep,"leader_port":$lp,"wal_before_mb":$wal0,"wal_after_mb":$wal1,
 "wal_growth_mb":$((wal1-wal0)),"leader_cpu_pct":${cpu:-null},"duration":"$DUR","warmup":"$WARM","interference":"$INTERF"}
EOF
  runlog "$cfg rep$rep done: $(jq -c '{stmt_s:.statements_per_sec,stmt:.statements,errs:.errors,p50:(.p50_us // .latency.p50_us),p99:(.p99_us // .latency.p99_us)}' "$dir/summary.json" 2>/dev/null) wal+=$((wal1-wal0))MB cpu=${cpu:-NA}%"
  snapshot_all >/dev/null 2>&1
}

for rep in $(seq 1 "$REPS"); do
  setup_rep "$rep"
  start=$(( (rep - 1) % ${#CFGS[@]} ))
  for k in $(seq 0 $(( ${#CFGS[@]} - 1 ))); do
    idx=$(( (start + k) % ${#CFGS[@]} ))
    run_cfg "${CFGS[$idx]}" "$rep"
  done
done

runlog "===== A 实验完成，快速汇总 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
groups = {}
for d in sorted(glob.glob(res + '/*-r*')):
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
        e = json.load(open(d + '/env.json'))
        wal = e['wal_growth_mb']
    except Exception:
        pass
    groups.setdefault(name, []).append((s, cpu, wal))
print('config\tn\tstmt_s\tp50_us\tp99_us\tp999_us\terrs\twal_growth_mb\tleader_cpu_pct')
for k, v in sorted(groups.items()):
    def med(f):
        xs = [f(x) for x in v if f(x) is not None]
        return statistics.median(xs) if xs else 0
    print('%s\t%d\t%.1f\t%.0f\t%.0f\t%.0f\t%d\t%.0f\t%.0f' % (
        k, len(v),
        med(lambda x: x[0].get('statements_per_sec', 0)),
        med(lambda x: x[0].get('p50_us', x[0].get('latency', {}).get('p50_us'))),
        med(lambda x: x[0].get('p99_us', x[0].get('latency', {}).get('p99_us'))),
        med(lambda x: x[0].get('p999_us', x[0].get('latency', {}).get('p999_us'))),
        sum(x[0].get('errors', 0) for x in v),
        med(lambda x: x[2]),
        med(lambda x: x[1])))
PY

OUT_WS="$WS/results/W4/A"
mkdir -p "$OUT_WS"
cp -r "$RES"/. "$OUT_WS"/
runlog "synced -> results/W4/A"
