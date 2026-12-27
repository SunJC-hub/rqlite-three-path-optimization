#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w1"
mkdir -p "$RES"

echo "=== cluster state ==="
for p in 4001 4003 4005 4007 4009; do
  printf "%s: " "$p"
  curl -s --max-time 2 "http://127.0.0.1:$p/status" | jq -r '.store.raft.state // "down"' 2>/dev/null || echo down
done

# make sure the smoke table exists (idempotent)
curl -s -XPOST 'http://127.0.0.1:4001/db/execute' -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null

echo "=== rqbench batch calibration (10 requests per batch size) ==="
for b in 1 8 32 64 128 256; do
  out="$RES/rqbench-cal-b${b}.txt"
  start=$(date +%s%N)
  "$BIN/rqbench" -a 127.0.0.1:4001 -b "$b" -n 10 'INSERT INTO smoke(v) VALUES("cal")' >"$out" 2>&1 || true
  end=$(date +%s%N)
  wall_ms=$(( (end - start) / 1000000 ))
  echo "--- batch=$b wall=${wall_ms}ms ---"
  grep -E 'Total duration|Requests/sec|Statements/sec' "$out" || tail -3 "$out"
done

echo "=== queued writes calibration (rqbench -q, 10 requests) ==="
for b in 1 64; do
  out="$RES/rqbench-queue-b${b}.txt"
  start=$(date +%s%N)
  "$BIN/rqbench" -a 127.0.0.1:4001 -q -b "$b" -n 10 'INSERT INTO smoke(v) VALUES("qcal")' >"$out" 2>&1 || true
  end=$(date +%s%N)
  wall_ms=$(( (end - start) / 1000000 ))
  echo "--- queue batch=$b wall=${wall_ms}ms ---"
  grep -E 'Total duration|Requests/sec|Statements/sec' "$out" || tail -3 "$out"
done

echo "=== done: $RES ==="
ls -lh "$RES"
