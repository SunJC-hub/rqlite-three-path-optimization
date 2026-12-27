#!/usr/bin/env bash
# 正式实验后的补跑链：
#   1) 重建 harness（rqadapt 计数口径修正：requests/statements/违规数只统计测量窗口）
#   2) 机器静默时复跑 A 路径（覆盖被并发文档任务污染的 A 数据）
#   3) B 路径 lag 注入高并发补充实验（c=32）
# 用法： bash w4_post_formal.sh
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
PROJ=${PROJ:-/root/rqlite-course}
LOG="$PROJ/results/w4/_post-formal.log"
mkdir -p "$PROJ/results/w4"
{
  echo "=================================================="
  echo "=== W4 post-formal (quiet rerun) START $(date '+%F %T') ==="
  echo "=================================================="
} | tee -a "$LOG"

t0=$(date +%s)
bash "$WS/scripts/w1_sync_harness.sh" 2>&1 | tee -a "$LOG"; h=$?
echo "=== harness rebuild exit=$h ===" | tee -a "$LOG"
"$PROJ/bin/rqadapt" -h 2>&1 | head -1 | tee -a "$LOG"

t1=$(date +%s)
bash "$WS/scripts/w4_a_write.sh" 2>&1 | tee -a "$LOG"; a=$?
echo "=== A quiet rerun exit=$a elapsed=$(( $(date +%s) - t1 ))s ===" | tee -a "$LOG"

t2=$(date +%s)
bash "$WS/scripts/w4_b_lag_open.sh" 2>&1 | tee -a "$LOG"; bl=$?
echo "=== B-lag exit=$bl elapsed=$(( $(date +%s) - t2 ))s ===" | tee -a "$LOG"

echo "=== POST-FORMAL DONE $(date '+%F %T') total=$(( $(date +%s) - t0 ))s harness=$h A=$a Blag=$bl ===" | tee -a "$LOG"
