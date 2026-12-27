#!/usr/bin/env bash
# 等待 W4 正式实验（A→B→C 串联）结束后，自动执行 post-formal 补跑链。
# 由后台 job 启动： nohup bash w4_watch_and_post.sh &
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
PROJ=/root/rqlite-course
LOG="$PROJ/results/w4/_watch.log"
echo "[$(date '+%F %T')] watcher started; waiting for w4_formal_all.sh to exit" | tee -a "$LOG"
for i in $(seq 1 720); do
  if ! pgrep -f 'w4_formal_all.sh' >/dev/null 2>&1; then
    echo "[$(date '+%F %T')] formal chain finished (or not running); starting post-formal" | tee -a "$LOG"
    break
  fi
  sleep 10
done
# 额外确认：没有正在运行的 w4_c_snapshot.sh
while pgrep -f 'w4_c_snapshot.sh' >/dev/null 2>&1; do sleep 10; done
bash "$WS/scripts/w4_post_formal.sh" 2>&1 | tee -a "$LOG"
echo "[$(date '+%F %T')] post-formal finished" | tee -a "$LOG"
