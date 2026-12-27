#!/usr/bin/env bash
# 2026-12-27 稳定复测：重建运行时并跑全部 B 路线测试。
set -uo pipefail
PKG="/mnt/d/大作业/分布式数据库大作业/分布式数据库大作业优化版/组员材料包-20261206-v2/后续优化版本"
LOG="/tmp/b_p1_retest_prepare.log"
sudo bash "$PKG/运行脚本/00_prepare.sh" >"$LOG" 2>&1
code=$?
echo "EXIT=$code"
tail -90 "$LOG"
exit $code
