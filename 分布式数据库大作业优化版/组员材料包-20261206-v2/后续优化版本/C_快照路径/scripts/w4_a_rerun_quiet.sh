#!/usr/bin/env bash
# 正式实验机器静默后复跑 A 路径（排除并发文档/分析任务对性能测量的干扰）
# 使用修正后的 rqadapt（warmup 计数口径）与 rqload；覆盖 results/w4/A 与 results/W4/A
# 用法： bash w4_a_rerun_quiet.sh
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
export OUTBASE=${OUTBASE:-/root/rqlite-course/results/w4}
exec bash "$WS/scripts/w4_a_write.sh"
