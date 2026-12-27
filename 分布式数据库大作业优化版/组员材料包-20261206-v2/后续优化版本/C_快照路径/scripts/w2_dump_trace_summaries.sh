#!/usr/bin/env bash
set -uo pipefail
RES=/root/rqlite-course/results/w2/write-trace
for d in "$RES"/*/; do
  label=$(basename "$d")
  echo "################ ${label} ################"
  echo "----- bpftrace fdatasync (count + hist) -----"
  grep -E '@count|@us|^\[|^@' "$d/bpftrace-fdatasync.txt" 2>/dev/null | head -20
  echo "----- pprof cpu top -----"
  head -18 "$d/cpu-top.txt" 2>/dev/null
  echo "----- strace summary -----"
  grep -E 'fdatasync|fsync|total' "$d/strace.txt" 2>/dev/null | head -5
  echo "----- perf top symbols -----"
  grep -E '^ +[0-9]+\.[0-9]+%' "$d/perf-report.txt" 2>/dev/null | head -8
  echo
done
