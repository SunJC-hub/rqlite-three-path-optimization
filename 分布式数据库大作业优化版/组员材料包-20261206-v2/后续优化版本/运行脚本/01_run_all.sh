#!/usr/bin/env bash
# 01_run_all.sh — B 路线最终复现入口（P0 合入后的版本）
#
# 流程：
#   00_prepare.sh（构建 + 单测）→ 14_b_formal.sh（c=8 正式 5 轮）→ 15_b_lag_c32.sh（c=32 补充 5 轮）
#   → 18_b_split_formal.py（拆成 原始版本/优化版本 两份交付视图，旧结果先备份）
#   → 17_b_separate_version_charts.py（重新生成图表、tables.md、数据来源.json、图表说明.md）
#
# 用法（root；正式数据默认写 /data，需确保 /data 有足够空间与正常磁盘性能）：
#   sudo bash 01_run_all.sh
# 常用环境变量：
#   REPS=5   DUR=20s   WARM=2s   SKIP_PREPARE=0   RUN_CHARTS=1   RUN_SMOKE=0
#   RAW_BASE=/path/to/new/staging      默认 B/优化版本/结果/正式复跑_<timestamp>
#   FORMAL_ROOT=/data/rqlite-replay-20261215
#   RUN_SMOKE=1 会在正式复跑后额外运行 16_b_fault_smoke.sh（smoke 使用 /dev/shm 或 ROOT 指定的 tmpfs）
#
# 注意：本脚本会更新 B 的 原始版本/结果 与 优化版本/结果，旧结果自动备份到
#       <RAW_BASE>/_previous/；已交付图表也会被重新生成。预算 20–30 分钟（视机器）。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEST="${DEST:-$(cd "$SCRIPT_DIR/.." && pwd)}"
B="$DEST/B_读取路径"
RUNTIME="${RUNTIME:-/root/rqlite-replay-20261215}"
REPS="${REPS:-5}"
DUR="${DUR:-20s}"
WARM="${WARM:-2s}"
FORMAL_ROOT="${FORMAL_ROOT:-/data/rqlite-replay-20261215}"
STAMP="$(date +%Y%m%d-%H%M%S)"
RAW_BASE="${RAW_BASE:-$B/优化版本/结果/正式复跑_$STAMP}"
export PATH=/usr/local/go/bin:$PATH

[ "$(id -u)" = "0" ] || { echo "FATAL: run as root (sudo bash $0)" >&2; exit 1; }
[ -d "$B/优化版本/代码" ] || { echo "FATAL: B dir not found under $DEST" >&2; exit 1; }
mkdir -p "$RAW_BASE"
LOG="$RAW_BASE/_run_all.log"
exec > >(tee -a "$LOG") 2>&1
echo "===== B final reproduction $(date -Is) ====="
echo "DEST=$DEST REPS=$REPS RAW_BASE=$RAW_BASE FORMAL_ROOT=$FORMAL_ROOT"

if [ "${SKIP_PREPARE:-0}" != "1" ]; then
  bash "$SCRIPT_DIR/00_prepare.sh"
fi

# 14/15 将全部组输出到 staging；18 负责拆分并备份旧版本结果。
echo "===== 14_b_formal.sh (c=8) ====="
ROOT="$FORMAL_ROOT" OUTBASE="$RAW_BASE/b-formal" REPS="$REPS" DUR="$DUR" WARM="$WARM" \
  bash "$RUNTIME/scripts/14_b_formal.sh"
echo "===== 15_b_lag_c32.sh (c=32) ====="
ROOT="$FORMAL_ROOT" OUTBASE="$RAW_BASE/b-lag-c32" REPS="$REPS" DUR="$DUR" WARM="$WARM" CONC=32 \
  bash "$RUNTIME/scripts/15_b_lag_c32.sh"

echo "===== split raw results into version views ====="
python3 "$SCRIPT_DIR/18_b_split_formal.py" --raw "$RAW_BASE" --b "$B" --reps "$REPS"

if [ "${RUN_CHARTS:-1}" = "1" ]; then
  echo "===== regenerate charts / tables / manifests ====="
  if python3 -c 'import numpy, matplotlib' >/dev/null 2>&1; then
    python3 "$SCRIPT_DIR/17_b_separate_version_charts.py"
  else
    echo "WARN: current python3 lacks numpy/matplotlib; run on Windows with tools/pydeps:" >&2
    echo "  PYTHONPATH=tools/pydeps python $SCRIPT_DIR/17_b_separate_version_charts.py" >&2
  fi
fi

if [ "${RUN_SMOKE:-0}" = "1" ]; then
  echo "===== real-fault smoke ====="
  OUTBASE="$B/优化版本/结果/真实故障Smoke" bash "$SCRIPT_DIR/16_b_fault_smoke.sh"
fi

echo "===== B reproduction complete: $RAW_BASE ====="
echo "old results backed up under: $RAW_BASE/_previous/"
