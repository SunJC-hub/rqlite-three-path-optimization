#!/usr/bin/env bash
# LEGACY（历史配对复跑）：调用 w4_b_router.sh / w4_b_lag_open.sh，输出到 结果_本次重跑/配对轮次*。
# 它不能重建交付的 正式 / 正式_c32 结果；最终 B 路线复现请使用 01_run_all.sh。
# 本文件仅保留用于追溯；DEST 仍为原机器路径，复用前请改为自己的交付目录。
set -euo pipefail
RT=/root/rqlite-replay-20261215
DEST='/mnt/d/wechat/xwechat_files/wxid_1lp90wrnf1zk22_a936/msg/file/2026-12/组员材料包-20261206-v2/组员材料包-20261206-v2/07_优化对比'
export PATH=/usr/local/go/bin:$PATH
mkdir -p "$DEST/执行日志"
exec >>"$DEST/执行日志/全部实验.log" 2>&1
step() {
 echo "===== START $(date -Is) $1 ====="
 bash "$RT/scripts/$1" >"$DEST/执行日志/$1.log" 2>&1
 echo "===== DONE $(date -Is) $1 ====="
}
trap 'echo "FAILED line=$LINENO time=$(date -Is)"' ERR
# W0 uses the distribution filesystem; W1/W2/B use the dedicated SSD VHD.
[ "$(nproc)" = 12 ]
mountpoint -q /data
[ "$(findmnt -n -o LABEL /data)" = rqlite-data ]
step w0_cluster_up.sh
for f in w0_smoke.sh w0_tracing_test.sh w0_syscall_probe.sh w0_perf_probe.sh; do step "$f"; done
export RQLITE_DATA_ROOT=/data/rqlite-replay-20261215 DISABLE_AUTOSNAP=1
step w1_ssd_verify.sh
step w1_cluster_up_ssd.sh
# Initialize schema for all subsequent write traces.
curl -sf -XPOST http://127.0.0.1:4001/db/execute -H 'Content-Type: application/json' -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]'
for f in w1_calibrate.sh w1_baseline_full.sh w1_write_baseline_v2.sh w1_queue_tx_test.sh w1_snapshot_baseline.sh w1_cpu_measure.sh w2_trace_write.sh w2_fdatasync_pernode.sh w2_mixed_read_baseline.sh w2_c_large_snapshot.sh; do step "$f"; done
# Paired run order alternates across repetitions to reduce temporal drift.
for rep in 1 2 3 4 5; do
 variants='原始版本 优化版本'
 if (( rep % 2 == 0 )); then variants='优化版本 原始版本'; fi
 for variant in $variants; do
  cp "$RT/bin/rqrouter-$variant" "$RT/bin/rqrouter"
  export OUTBASE="$DEST/B_读取路径/$variant/结果_本次重跑/配对轮次$rep"
  export REPS=1 DUR=20s WARM=2s CONC=32
  mkdir -p "$OUTBASE"
  for task in w4_b_router.sh w4_b_lag_open.sh; do
   echo "===== B rep=$rep variant=$variant task=$task $(date -Is) ====="
   bash "$RT/scripts/$task" >"$OUTBASE/$task.log" 2>&1
  done
  # Preserve standard *-rN schema for unchanged analysis script.
  for suite in B B-lag; do
   target="$DEST/B_读取路径/$variant/结果_本次重跑/$suite"
   mkdir -p "$target"
   for run in "$OUTBASE/$suite/"*-r1; do
    [ -d "$run" ] || continue
    name=$(basename "$run"); mv "$run" "$target/${name%-r1}-r$rep"
   done
  done
 done
done
for variant in 原始版本 优化版本; do
 for suite in B B-lag; do
  res="$DEST/B_读取路径/$variant/结果_本次重跑/$suite"
  extra=(); [ "$suite" = B-lag ] && extra=(--control native-rr-base-c32)
  python3 "$RT/scripts/w4_analyze.py" --results "$res" --mode b --reps 5 --outdir "$res/analysis" "${extra[@]}"
 done
done
step w0_cluster_down.sh
echo "ALL_DONE $(date -Is)"
