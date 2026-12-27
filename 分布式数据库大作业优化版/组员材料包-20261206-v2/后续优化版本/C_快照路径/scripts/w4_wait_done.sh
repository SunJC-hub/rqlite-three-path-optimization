#!/usr/bin/env bash
# 等待 W4 正式实验 + post-formal 补跑全部结束（以日志哨兵为准），供 DSH 后台 job 通知使用
set -uo pipefail
LOG=/root/rqlite-course/results/w4/_post-formal.log
FORMAL=/root/rqlite-course/results/w4/_formal.log
for i in $(seq 1 480); do
  if grep -q 'POST-FORMAL DONE' "$LOG" 2>/dev/null; then
    echo "ALL_DONE: post-formal finished"
    tail -3 "$LOG"
    exit 0
  fi
  # 若正式实验已结束但 post-formal 迟迟未启动，输出诊断
  if [ $((i % 20)) -eq 0 ]; then
    echo "[$(date '+%H:%M:%S')] waiting... formal_tail=$(tail -1 "$FORMAL" 2>/dev/null | head -c 120)"
  fi
  sleep 15
done
echo "TIMEOUT waiting for post-formal"
exit 1
