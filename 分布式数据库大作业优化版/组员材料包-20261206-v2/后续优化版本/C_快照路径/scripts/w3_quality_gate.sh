#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

# W3 quality gate: Go native fuzz targets (4) + coverage.
# Usage: bash w3_quality_gate.sh [fuzz_seconds]
# Results: /root/rqlite-course/results/w3/quality-gate, synced to
#          <workspace>/results/W3/quality-gate

PROJ=/root/rqlite-course
SRC="$PROJ/src/rqlite"
FUZZ_SRC="/mnt/d/大作业/分布式数据库大作业/fuzz"
RES="${QG_DIR:-$PROJ/results/w3/quality-gate}"
OUT_WS="/mnt/d/大作业/分布式数据库大作业/results/W3/$(basename "$RES")"
FUZZ_SECS="${1:-45}"
rm -rf "$RES"
mkdir -p "$RES"
cd "$SRC" || exit 1
cp "$FUZZ_SRC"/http_fuzz_gate_test.go "$SRC/http/"
cp "$FUZZ_SRC"/snapshot_fuzz_gate_test.go "$SRC/snapshot/"
cp "$FUZZ_SRC"/command_fuzz_gate_test.go "$SRC/command/"

{
  echo "quality_gate_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "go=$(go version)"
  echo "fuzz_secs=$FUZZ_SECS"
  echo "targets=http/FuzzParseRequest http/FuzzQueryParams snapshot/FuzzRestore command/FuzzUnmarshalCommand"
  nproc
} | tee "$RES/environment.txt"

echo "=== fuzz targets staged ==="

run_fuzz() {
  local pkg="$1" target="$2" secs="${3:-45}"
  local dir="$RES/${pkg}-${target}"; mkdir -p "$dir"
  local log="$dir/fuzz.log"
  echo "==================== $pkg $target (${secs}s) ===================="
  timeout $((secs + 120)) go test -run='^$' -fuzz="^${target}\$" -fuzztime="${secs}s" "./$pkg" >"$log" 2>&1
  local code=$?
  echo "exit=$code"
  tail -6 "$log"
  local crash=0
  if [ "$code" -ne 0 ]; then crash=1; fi
  if grep -qE 'Failing input written|panic:' "$log"; then crash=1; fi
  # coverage: normal run with seed corpus; then with generated corpus if available
  go test -run="^${target}\$" -coverprofile="$dir/cover-seed.out" "./$pkg" >"$dir/cover-seed.log" 2>&1 || true
  local cov_seed
  cov_seed=$(go tool cover -func="$dir/cover-seed.out" 2>/dev/null | tail -1 | awk '{print $NF}')
  local cov_gen="-"
  local fuzzcache; fuzzcache=$(go env GOCACHE)/fuzz
  if [ -d "$fuzzcache" ]; then
    mkdir -p "$SRC/$pkg/testdata/fuzz/$target"
    find "$fuzzcache" -type f -path "*${target}*" -exec cp -n {} "$SRC/$pkg/testdata/fuzz/$target/" \; 2>/dev/null || true
    go test -run="^${target}\$" -coverprofile="$dir/cover-gen.out" "./$pkg" >"$dir/cover-gen.log" 2>&1 || true
    cov_gen=$(go tool cover -func="$dir/cover-gen.out" 2>/dev/null | tail -1 | awk '{print $NF}')
  fi
  local execs
  execs=$(grep -oE 'execs: [0-9]+' "$log" | tail -1 | awk '{print $2}')
  echo "${pkg}/${target}	crash=${crash}	execs=${execs:-0}	cov_seed=${cov_seed:-NA}	cov_with_corpus=${cov_gen:-NA}" | tee -a "$RES/fuzz-summary.tsv"
}

run_fuzz http FuzzParseRequest "$FUZZ_SECS"
run_fuzz http FuzzQueryParams "$FUZZ_SECS"
run_fuzz snapshot FuzzRestore "$FUZZ_SECS"
run_fuzz command FuzzUnmarshalCommand "$FUZZ_SECS"

echo "=== summary ==="
cat "$RES/fuzz-summary.tsv" 2>/dev/null || true
echo "=== sync to windows workspace ==="
mkdir -p "$OUT_WS"
cp -r "$RES"/. "$OUT_WS"/
echo "synced -> results/W3/quality-gate"
echo "=== done ==="
