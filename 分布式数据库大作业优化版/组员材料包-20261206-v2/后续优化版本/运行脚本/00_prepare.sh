#!/usr/bin/env bash
# 00_prepare.sh — 构建 B 路线复现环境（P0 合入后的最终版）
#
# 用法（需要 root；路径会自动按本脚本所在位置推导）：
#   sudo bash 00_prepare.sh
# 可选环境变量：
#   RUNTIME=/root/rqlite-replay-20261215   运行时目录（14/15/16 默认使用）
#   SRC_BIN=/root/rqlite-course/bin         rqlited/rqlite/rqbench 来源
#
# 做的事：
#   1) 建运行时目录，复制 rqlited/rqlite/rqbench 与运行脚本；
#   2) 构建 rqrouter-原始版本 / rqrouter-优化版本（P0 最终版）/ rqrouter-candidate / rqrouter-preP0；
#   3) 构建 rqload；
#   4) 构建 P1-1 进程内路由读压测器 rqloadrt；
#   5) 对 P0 最终版与 rqroute 跑 vet、测试和 -race；
#   6) bash -n 检查运行脚本。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEST="${DEST:-$(cd "$SCRIPT_DIR/.." && pwd)}"
RUNTIME="${RUNTIME:-/root/rqlite-replay-20261215}"
SRC_BIN="${SRC_BIN:-/root/rqlite-course/bin}"
B="$DEST/B_读取路径"
export PATH=/usr/local/go/bin:$PATH

echo "=== prepare B route runtime: DEST=$DEST RUNTIME=$RUNTIME ==="
mkdir -p "$RUNTIME"/{bin,scripts,data,logs,results}
for f in rqlited rqlite rqbench; do
  if [ -x "$SRC_BIN/$f" ]; then
    cp "$SRC_BIN/$f" "$RUNTIME/bin/$f"
  elif [ ! -x "$RUNTIME/bin/$f" ]; then
    echo "FATAL: missing $f (set SRC_BIN to the rqlite binary directory)" >&2
    exit 1
  fi
done

# 运行时脚本只复制 shell 脚本（Python 分析/打包脚本留在 Windows 侧用 numpy/matplotlib 运行）。
cp "$SCRIPT_DIR/"*.sh "$RUNTIME/scripts/"
chmod +x "$RUNTIME/scripts/"*.sh "$RUNTIME/bin/"*

echo "=== building B routers (Go $(go version | awk '{print $3}')) ==="
go build -tags rqrouter -o "$RUNTIME/bin/rqrouter-原始版本" "$B/原始版本/代码/rqrouter.go"
go build -tags rqrouter -o "$RUNTIME/bin/rqrouter-优化版本" "$B/优化版本/代码/rqrouter.go"
cp "$RUNTIME/bin/rqrouter-优化版本" "$RUNTIME/bin/rqrouter-candidate"
# preP0 = P0 补丁合入前的优化版，仅用于真实故障 smoke 的 A/B 对照；不是最终实现。
go build -tags rqrouter -o "$RUNTIME/bin/rqrouter-preP0" "$B/优化版本/代码/rqrouter.pre_p0.go"
go build -o "$RUNTIME/bin/rqload" "$B/原始版本/代码/rqload.go"
(cd "$B/优化版本/代码/rqroute" && go build -o "$RUNTIME/bin/rqloadrt" ./cmd/rqloadrt)
chmod +x "$RUNTIME/bin/"*

echo "=== tests (original 3 + P0 edge 4 + race) ==="
TMP="$(mktemp -d /tmp/b_p0_test.XXXXXX)"
trap 'rm -rf "$TMP"' EXIT
cp "$B/优化版本/代码/rqrouter.go" "$B/优化版本/代码/rqrouter_test.go" "$B/优化版本/代码/rqrouter_edge_test.go" "$TMP/"
(
  cd "$TMP"
  go mod init b_p0_test >/dev/null 2>&1
  go vet -tags rqrouter ./...
  go test -tags rqrouter -count=1 ./...
  go test -tags rqrouter -race -count=1 ./...
)
rm -rf "$TMP"
trap - EXIT

echo "=== P1-1 rqroute tests (vet + unit + race) ==="
(
  cd "$B/优化版本/代码/rqroute"
  go vet ./...
  go test -count=1 ./...
  go test -race -count=1 ./...
)

echo "=== bash -n ==="
for f in "$RUNTIME/scripts/"*.sh; do bash -n "$f"; done
echo "=== built binaries ==="
for f in rqrouter-原始版本 rqrouter-优化版本 rqrouter-candidate rqrouter-preP0 rqload rqloadrt; do
  printf "%-24s %s\n" "$f" "$(sha256sum "$RUNTIME/bin/$f" | awk '{print $1}')"
done
echo "SETUP_OK"
