#!/usr/bin/env bash
# W4 脚本冒烟测试：用极小参数跑通 A/B/C 三个脚本（结果写到 results/w4-smoke，不污染正式数据）
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
export OUTBASE=/root/rqlite-course/results/w4-smoke
rm -rf "$OUTBASE"; mkdir -p "$OUTBASE"

echo "##################### A smoke #####################"
REPS=1 DUR=6s WARM=1s INTERF=3s bash "$WS/scripts/w4_a_write.sh"
echo "A exit=$?"

echo "##################### B smoke #####################"
REPS=1 DUR=8s WARM=1s bash "$WS/scripts/w4_b_router.sh"
echo "B exit=$?"

echo "##################### C smoke #####################"
REPS=1 SCALE=20000 PARTS=2 PART_SECS=5s GAP_SECS=2 bash "$WS/scripts/w4_c_snapshot.sh"
echo "C exit=$?"

echo "##################### smoke artifacts #####################"
find "$OUTBASE" -maxdepth 2 -type d | sort
echo "A summary:"; cat "$OUTBASE/A/quick-summary.txt" 2>/dev/null
echo "B summary:"; cat "$OUTBASE/B/quick-summary.txt" 2>/dev/null
echo "C summary:"; cat "$OUTBASE/C/quick-summary.txt" 2>/dev/null
echo "##################### smoke done #####################"
