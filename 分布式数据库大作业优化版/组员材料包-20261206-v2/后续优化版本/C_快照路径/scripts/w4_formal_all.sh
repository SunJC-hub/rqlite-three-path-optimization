#!/usr/bin/env bash
# W4 正式实验串联执行：A（写入）→ B（读取）→ C（快照）
# 用法： nohup bash w4_formal_all.sh > results/w4/_formal-console.log 2>&1 &
# 结果： /root/rqlite-course/results/w4/{A,B,C}，并自动同步到 Windows results/W4
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
PROJ=${PROJ:-/root/rqlite-course}
LOG="$PROJ/results/w4/_formal.log"
mkdir -p "$PROJ/results/w4"
{
  echo "=================================================="
  echo "=== W4 formal experiments START $(date '+%F %T') ==="
  echo "=================================================="
} | tee -a "$LOG"

t0=$(date +%s)
bash "$WS/scripts/w4_a_write.sh" 2>&1 | tee -a "$LOG"; a=$?
echo "=== A exit=$a elapsed=$(( $(date +%s) - t0 ))s ===" | tee -a "$LOG"
t1=$(date +%s)
bash "$WS/scripts/w4_b_router.sh" 2>&1 | tee -a "$LOG"; b=$?
echo "=== B exit=$b elapsed=$(( $(date +%s) - t1 ))s ===" | tee -a "$LOG"
t2=$(date +%s)
bash "$WS/scripts/w4_c_snapshot.sh" 2>&1 | tee -a "$LOG"; c=$?
echo "=== C exit=$c elapsed=$(( $(date +%s) - t2 ))s ===" | tee -a "$LOG"

echo "==================================================" | tee -a "$LOG"
echo "=== ALL DONE $(date '+%F %T') total=$(( $(date +%s) - t0 ))s A=$a B=$b C=$c ===" | tee -a "$LOG"
echo "==================================================" | tee -a "$LOG"
