#!/usr/bin/env bash
# 2026-12-27 稳定复测第二批（独立重复）：c=32，healthy+sigstop 各 5 轮，20 s + 2 s 预热。
# 与第一批相同的脚本、参数、入口顺序轮换规则；只换新的 OUTBASE，不覆盖第一批。
set -uo pipefail
PKG="/mnt/d/大作业/分布式数据库大作业/分布式数据库大作业优化版/组员材料包-20261206-v2/后续优化版本"
NEW="$PKG/B_读取路径/优化版本/结果/进程内路由原型_稳定复测_第二批"
LOG="/tmp/b_p1_retest_c32_b2.log"
sudo env PATH=/usr/local/go/bin:$PATH SKIP_BUILD=1 CONC=32 REPS=5 SIGSTOP_REPS=5 SCENARIOS=healthy,sigstop DUR=20s WARM=2s OUTBASE="$NEW" bash "$PKG/运行脚本/19_b_inproc_compare.sh" >"$LOG" 2>&1
code=$?
echo "EXIT=$code"
tail -80 "$LOG"
exit $code
