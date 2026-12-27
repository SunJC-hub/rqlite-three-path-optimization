#!/usr/bin/env bash
# W4-C 动态策略复跑（修复 rqsnap 速率估计器后）：
# 原 W4-C 使用旧估计器（ticker 时间戳整数秒除法），在负载突发期会周期性地把 rate 估计为 0，
# 使 "entries>=soft && rate<=low-rate" 判据在写高峰误触发（实际 20/20 事件落在突发段内）。
# 修复后用真实采样间隔（浮点 dt）估计速率；本脚本重跑 dynamic 5 轮，覆盖 results/W4/C/dynamic-r*。
# 前置：集群保留 500k 行 orders 数据（C 实验准备阶段已建立）；每轮保留数据目录重启以切换快照参数。
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-$PROJ/results/w4}/C"
mkdir -p "$RES"
REPS=${REPS:-5}
PARTS=${PARTS:-4}
PART_SECS=${PART_SECS:-10s}
GAP_SECS=${GAP_SECS:-5}
strategy=dynamic
runlog() { echo "[$(date +%H:%M:%S)] [c-dynamic-rerun] $*" | tee -a "$RES/_runs-dynamic-rerun.txt"; }

bursty_load() { # $1=leader port $2=dir
  local lp="$1" dir="$2" c
  for c in $(seq 1 "$PARTS"); do
    "$BIN/rqload" -mode write -addr "127.0.0.1:$lp" -batch 8 -concurrency 4 \
      -duration "$PART_SECS" -warmup 0 \
      -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
      -csv "$dir/part-c${c}.csv" -summary "$dir/part-c${c}.json" >/dev/null 2>&1
    [ "$c" -lt "$PARTS" ] && sleep "$GAP_SECS"
  done
}

run_dynamic() { # $1=rep
  local rep="$1" dir="$RES/dynamic-r${rep}"
  rm -rf "$dir"; mkdir -p "$dir"
  SNAPFLAGS="-raft-snap 1000000000 -raft-snap-wal-size 0"; export SNAPFLAGS
  runlog "===== dynamic rep=$rep: restart cluster (autosnap off, keep data) ====="
  if ! restart_all_keep 150; then runlog "ERROR restart_all_keep failed"; return 1; fi
  local lp lnode lpid walpath
  lp=$(leader_port); lnode=$(port_to_node "$lp"); lpid=$(node_pid "$lnode")
  walpath="$ROOT/node.$lnode/db.sqlite-wal"
  sleep 1
  snapshot_all >/dev/null 2>&1; sleep 1
  local snaps_before wal0 cnt
  snaps_before=$(ls "$ROOT/node.$lnode/wsnapshots" 2>/dev/null | wc -l)
  wal0=$(node_wal_mb "$lnode")
  cnt=$(curl -s -G "http://127.0.0.1:${lp}/db/query" --data-urlencode 'q=SELECT COUNT(*) FROM orders' | jq -r '.results[0].values[0][0]')
  echo "$snaps_before" >"$dir/snaps-before.txt"
  runlog "leader=node$lnode orders_rows=$cnt snaps_before=$snaps_before wal0=${wal0}MB"

  local stopfile="$dir/.stop"; rm -f "$stopfile"
  wal_sampler "$lnode" "$dir/wal_bytes.txt" "$stopfile" &
  local wpid=$!
  "$BIN/rqsnap" -duration 62s -leader "127.0.0.1:$lp" \
    -wal-path "$walpath" \
    -soft-entries 500 -hard-entries 10000000 -hard-wal-mb 128 -low-rate 20 \
    -min-interval 3s -max-interval 20s -trailing-logs 1000 \
    -summary "$dir/controller.json" >"$dir/controller.log" 2>&1 &
  local ctrl_pid=$!
  bursty_load "$lp" "$dir"
  touch "$stopfile"
  wait "$wpid" 2>/dev/null || true
  wait "$ctrl_pid" 2>/dev/null || true
  local snaps_after new_snaps wal_peak
  snaps_after=$(ls "$ROOT/node.$lnode/wsnapshots" 2>/dev/null | wc -l)
  new_snaps=$((snaps_after - snaps_before))
  echo "$new_snaps" >"$dir/snapshots.txt"
  wal_peak=$(awk 'BEGIN{m=0}{if($1>m)m=$1}END{print int(m/1024/1024)}' "$dir/wal_bytes.txt" 2>/dev/null)
  echo "${wal_peak:-0}" >"$dir/wal_peak_mb.txt"
  # 快照耗时：先写一行再手动快照（若本轮已有快照则可能快速返回，报告中注明）
  curl -s -o /dev/null -XPOST "http://127.0.0.1:${lp}/db/execute" \
    -H 'Content-Type: application/json' -d '[["INSERT INTO smoke(v) VALUES(?)", "snapmark"]]' --max-time 30 || true
  local snapdur
  snapdur=$(curl -s -o /dev/null -w '%{time_total}' -XPOST \
    "http://127.0.0.1:${lp}/snapshot?trailing_logs=1000" --max-time 120)
  echo "$snapdur" >"$dir/snapshot_duration_s.txt"
  local rto
  rto=$(kill_restart_node 4 4007 4008 "-raft-non-voter" 2>/dev/null)
  echo "${rto:--1}" >"$dir/rto_ms.txt"
  wait_catchup 120 || runlog "WARN catchup after node4 restart"
  snapshot_all >/dev/null 2>&1
  local wal_after
  wal_after=$(node_wal_mb "$lnode")
  cat >"$dir/env.json" <<EOF
{"strategy":"$strategy","rep":$rep,"leader_node":$lnode,"leader_port":$lp,"scale":500000,
 "parts":$PARTS,"part_secs":"$PART_SECS","gap_secs":$GAP_SECS,
 "wal_before_mb":$wal0,"wal_peak_mb":${wal_peak:-0},"wal_after_mb":$wal_after,
 "snapshots_during_run":$new_snaps,"snapshot_duration_s":${snapdur:-null},"rto_ms":${rto:--1},
 "rerun":"fixed-rqsnap-rate-estimator","orders_rows_at_start":${cnt:-null}}
EOF
  runlog "dynamic rep$rep done: $(jq -c '{events:([.events[].reason]), rates:([.events[].entries_per_sec])}' "$dir/controller.json" 2>/dev/null) snaps=$new_snaps wal_peak=${wal_peak}MB snapdur=${snapdur}s rto=${rto}ms"
}

for rep in $(seq 1 "$REPS"); do
  run_dynamic "$rep"
done

runlog "===== dynamic 复跑完成，事件摘要 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary-dynamic-rerun.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
rows = []
for d in sorted(glob.glob(res + '/dynamic-r*')):
    try:
        c = json.load(open(d + '/controller.json'))
    except Exception:
        continue
    evs = c.get('events') or []
    wal = 0
    try:
        wal = int(open(d + '/wal_peak_mb.txt').read().strip())
    except Exception:
        pass
    lats = []
    for f in glob.glob(d + '/part-c*.csv'):
        try:
            with open(f) as fh:
                next(fh)
                for line in fh:
                    p = line.strip().split(',')
                    if len(p) >= 4:
                        lats.append(int(p[3]))
        except Exception:
            pass
    lats.sort()
    p99 = lats[int(len(lats) * 0.99)] if lats else 0
    rows.append(dict(run=os.path.basename(d), n=len(evs),
                     reasons=[e.get('reason') for e in evs],
                     rates=[e.get('entries_per_sec') for e in evs],
                     entries=[e.get('entries_since_snapshot') for e in evs],
                     durs=[e.get('snapshot_duration_ms') for e in evs],
                     wal=wal, p99=p99))
for r in rows:
    print(r['run'], 'events=%d' % r['n'], 'reasons=%s' % r['reasons'], 'rates=%s' % r['rates'],
          'entries=%s' % r['entries'], 'durs=%s' % r['durs'], 'wal_peak=%dMB' % r['wal'], 'p99_us=%d' % r['p99'])
if rows:
    all_ev = sum(r['n'] for r in rows)
    print('总事件=%d, 每轮中位=%s' % (all_ev, statistics.median([r['n'] for r in rows])))
PY

OUT_WS="$WS/results/W4/C"
for rep in $(seq 1 "$REPS"); do
  cp -r "$RES/dynamic-r${rep}" "$OUT_WS"/
done
cp "$RES/_runs-dynamic-rerun.txt" "$RES/quick-summary-dynamic-rerun.txt" "$OUT_WS"/ 2>/dev/null || true
runlog "synced dynamic rerun -> results/W4/C"
