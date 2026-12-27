#!/usr/bin/env bash
# 补跑 W4-A v2 的 adaptive rep5（该轮因集群启动异常 leader 为空，产生 472,444 个快速错误，作废重跑）
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"
RES="${OUTBASE:-$PROJ/results/w4}/A"
rep=5
DUR=30s; WARM=2s; INTERF=12s; SLO_MS=80
runlog() { echo "[$(date +%H:%M:%S)] [fix-adaptive-r5] $*" | tee -a "$RES/_runs-fix.txt"; }

runlog "===== adaptive rep5: fresh cluster + preload ====="
cluster_down
cluster_up_fresh 1 >/dev/null
curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
  "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
  "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
]' >/dev/null 2>&1
"$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 \
  -summary "$RES/_preload-adaptive-r5.json" >/dev/null 2>&1
snapshot_all >/dev/null 2>&1; sleep 1
dir="$RES/adaptive-r5"; rm -rf "$dir"; mkdir -p "$dir"
lp=$(leader_port); pid=$(leader_pid); wal0=$(wal_mb)
runlog "leader=$lp"
"$BIN/rqadapt" -addr "127.0.0.1:$lp" -concurrency 8 -duration "$DUR" -warmup "$WARM" \
  -target-p99 "${SLO_MS}ms" -min-batch 1 -max-batch 128 -initial-batch 8 \
  -summary "$dir/summary.json" -label adaptive >/dev/null 2>&1 &
loadpid=$!
sleep 10
"$BIN/rqload" -mode read -addr "127.0.0.1:$lp" -concurrency 8 -level weak \
  -rows 20000 -duration "$INTERF" -warmup 1s -summary "$dir/interference.json" >/dev/null 2>&1 &
rpid=$!
pidstat -p "$pid" 1 26 >"$dir/pidstat-leader.txt" 2>&1 &
cpid=$!
wait "$loadpid" 2>/dev/null || true; wait "$rpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true
wal1=$(wal_mb); cpu=$(grep '^Average' "$dir/pidstat-leader.txt" 2>/dev/null | awk '{print $8}' | head -1)
cat >"$dir/env.json" <<EOF
{"config":"adaptive","rep":5,"leader_port":$lp,"fresh_cluster":true,"wal_before_mb":$wal0,
 "wal_after_mb":$wal1,"wal_growth_mb":$((wal1-wal0)),"leader_cpu_pct":${cpu:-null},
 "duration":"$DUR","warmup":"$WARM","interference":"$INTERF","design":"v2-fresh-cluster-per-run",
 "note":"rerun after infra failure in original rep5"}
EOF
runlog "adaptive rep5 done: $(jq -c '{stmts:.statements_per_sec,stmt:.statements,errs:.errors,p99:.p99_us,final_batch:.final_batch}' "$dir/summary.json" 2>/dev/null) cpu=${cpu:-NA}%"
snapshot_all >/dev/null 2>&1
OUT_WS="$WS/results/W4/A"
cp -r "$dir" "$OUT_WS"/
cp "$RES/_runs-fix.txt" "$OUT_WS"/ 2>/dev/null || true
runlog "synced -> results/W4/A/adaptive-r5"
