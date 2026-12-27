#!/usr/bin/env bash
# W4-A 自适应配置复跑（rqadapt 计数口径修正后：requests/statements/违规数只统计测量窗口，排除 2s 预热）
# 结果覆盖 results/w4/A/adaptive-r{1..REPS}，并同步更新 results/W4/A/adaptive-r*
# 用法： REPS=5 bash w4_a_adaptive_rerun.sh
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
runlog() { echo "[$(date +%H:%M:%S)] [adaptive-rerun] $*" | tee -a "$RES/_runs-adaptive-rerun.txt"; }

for rep in $(seq 1 "$REPS"); do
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

  local dir="$RES/adaptive-r${rep}"; rm -rf "$dir"; mkdir -p "$dir"
  local lp pid wal0 wal1
  lp=$(leader_port); pid=$(leader_pid); wal0=$(wal_mb)
  local cmd=("$BIN/rqadapt" -addr "127.0.0.1:$lp" -concurrency 8 -duration "$DUR" -warmup "$WARM" \
    -target-p99 "${SLO_MS}ms" -min-batch 1 -max-batch 128 -initial-batch 8 \
    -summary "$dir/summary.json" -label adaptive)
  runlog "run adaptive rep=$rep leader=$lp cmd: ${cmd[*]}"
  "${cmd[@]}" >/dev/null 2>&1 &
  local loadpid=$!
  sleep 10
  "$BIN/rqload" -mode read -addr "127.0.0.1:$lp" -concurrency 8 -level weak -rows 20000 \
    -duration "$INTERF" -warmup 1s -summary "$dir/interference.json" >/dev/null 2>&1 &
  local rpid=$!
  pidstat -p "$pid" 1 26 >"$dir/pidstat-leader.txt" 2>&1 &
  local cpid=$!
  wait "$loadpid" 2>/dev/null || true
  wait "$rpid" 2>/dev/null || true
  wait "$cpid" 2>/dev/null || true
  wal1=$(wal_mb)
  local cpu
  cpu=$(grep '^Average' "$dir/pidstat-leader.txt" 2>/dev/null | awk '{print $8}' | head -1)
  cat >"$dir/env.json" <<EOF
{"config":"adaptive","rep":$rep,"leader_port":$lp,"wal_before_mb":$wal0,"wal_after_mb":$wal1,
 "wal_growth_mb":$((wal1-wal0)),"leader_cpu_pct":${cpu:-null},"duration":"$DUR","warmup":"$WARM",
 "interference":"$INTERF","counting":"measure-window-only","harness_version":"rqadapt-warmup-fix"}
EOF
  runlog "adaptive rep$rep done: $(jq -c '{stmt_s:.statements_per_sec,reqs:.requests,stmt:.statements,errs:.errors,p50:.p50_us,p99:.p99_us,viol:.slo_violations,final_batch:.final_batch}' "$dir/summary.json" 2>/dev/null) cpu=${cpu:-NA}%"
  snapshot_all >/dev/null 2>&1
done

runlog "===== adaptive 复跑完成 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary-adaptive-rerun.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
rows = []
for d in sorted(glob.glob(res + '/adaptive-r*')):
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
    rows.append((s, cpu))
print('adaptive n=%d' % len(rows))
print('rep\tstmt_s\tp50_us\tp99_us\terrs\tviol_rate\tfinal_batch\tcpu')
for i, (s, cpu) in enumerate(rows, 1):
    viol = s['slo_violations'] / max(s['requests'], 1) * 100
    print('%d\t%.1f\t%.0f\t%.0f\t%d\t%.2f%%\t%d\t%.0f' % (
        i, s['statements_per_sec'], s['p50_us'], s['p99_us'], s['errors'], viol,
        s.get('final_batch', 0), cpu or 0))
def med(f):
    xs = [f(r) for r in rows if f(r) is not None]
    return statistics.median(xs) if xs else 0
print('median\t%.1f\t%.0f\t%.0f\t-\t%.2f%%\t-\t%.0f' % (
    med(lambda r: r[0]['statements_per_sec']), med(lambda r: r[0]['p50_us']),
    med(lambda r: r[0]['p99_us']),
    med(lambda r: r[0]['slo_violations'] / max(r[0]['requests'], 1) * 100), med(lambda r: r[1])))
PY

OUT_WS="$WS/results/W4/A"
mkdir -p "$OUT_WS"
for rep in $(seq 1 "$REPS"); do
  cp -r "$RES/adaptive-r${rep}" "$OUT_WS"/
done
cp "$RES/_runs-adaptive-rerun.txt" "$RES/quick-summary-adaptive-rerun.txt" "$OUT_WS"/ 2>/dev/null || true
runlog "synced adaptive rerun -> results/W4/A"
