#!/usr/bin/env bash
# W4-C 正式实验：快照/恢复路径（默认自动快照 / 大阈值静态 / 负载感知动态调度）
# 数据规模：orders 预载 500k 行（一次性）；写负载为 4 段 10s 突发 + 5s 间隔（共 55s）。
# 每策略每轮：保留数据目录重启集群（改变快照参数）→ 采 WAL 曲线 → 突发写 → 快照计数/耗时
#              → 只读副本 kill -9 重启 RTO；策略顺序在 repetition 间轮转。
# 用法： REPS=5 bash w4_c_snapshot.sh
# 结果： /root/rqlite-course/results/w4/C → 同步到 Windows results/W4/C
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"

RES="${OUTBASE:-$PROJ/results/w4}/C"
mkdir -p "$RES"
REPS=${REPS:-5}
SCALE=${SCALE:-500000}
PARTS=${PARTS:-4}
PART_SECS=${PART_SECS:-10s}
GAP_SECS=${GAP_SECS:-5}
STRATS=(default high dynamic)
rm -f "$RES/_runs.txt"
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/_runs.txt"; }

# 一次性数据准备：默认快照参数下预载 orders（自动快照保持 WAL 受控）
prepare_data() {
  runlog "===== prepare data: fresh cluster (autosnap ON) + preload $SCALE rows ====="
  cluster_down
  cluster_up_fresh 0 >/dev/null
  curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
    "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
    "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
  ]' >/dev/null 2>&1
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows "$SCALE" -batch 256 -concurrency 4 \
    -summary "$RES/preload.json" >/dev/null 2>&1
  snapshot_all >/dev/null 2>&1
  sleep 2
  local cnt
  cnt=$(local_sum 4001 orders payload | jq -r '.[0]')
  runlog "orders rows after preload: ${cnt:-NA}"
  echo "$cnt" >"$RES/preload-rows.txt"
  runlog "preload elapsed: $(jq -r '.elapsed_sec' "$RES/preload.json" 2>/dev/null)s rows/s=$(jq -r '.rows_per_sec' "$RES/preload.json" 2>/dev/null)"
}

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

# 单个策略单轮
run_strategy() { # $1=strategy $2=rep
  local strategy="$1" rep="$2"
  local dir="$RES/${strategy}-r${rep}"; mkdir -p "$dir"
  case "$strategy" in
    default) SNAPFLAGS="" ;;
    *)       SNAPFLAGS="-raft-snap 1000000000 -raft-snap-wal-size 0" ;;
  esac
  export SNAPFLAGS
  runlog "===== strategy=$strategy rep=$rep (SNAPFLAGS='$SNAPFLAGS') ====="
  if ! restart_all_keep 150; then runlog "ERROR: restart_all_keep failed"; return 1; fi
  local lp lnode lpid walpath
  lp=$(leader_port); lnode=$(port_to_node "$lp"); lpid=$(node_pid "$lnode")
  walpath="$ROOT/node.$lnode/db.sqlite-wal"
  sleep 1
  snapshot_all >/dev/null 2>&1
  sleep 1
  local snaps_before wal0
  snaps_before=$(ls "$ROOT/node.$lnode/wsnapshots" 2>/dev/null | wc -l)
  wal0=$(node_wal_mb "$lnode")
  echo "$snaps_before" >"$dir/snaps-before.txt"
  runlog "leader=node$lnode($lp) snaps_before=$snaps_before wal0=${wal0}MB"

  local stopfile="$dir/.stop"; rm -f "$stopfile"
  wal_sampler "$lnode" "$dir/wal_bytes.txt" "$stopfile" &
  local wpid=$!
  local ctrl_pid=""
  if [ "$strategy" = "dynamic" ]; then
    "$BIN/rqsnap" -duration 62s -leader "127.0.0.1:$lp" \
      -wal-path "$walpath" \
      -soft-entries 500 -hard-entries 10000000 -hard-wal-mb 128 -low-rate 20 \
      -min-interval 3s -max-interval 20s -trailing-logs 1000 \
      -summary "$dir/controller.json" >"$dir/controller.log" 2>&1 &
    ctrl_pid=$!
  fi
  bursty_load "$lp" "$dir"
  touch "$stopfile"
  wait "$wpid" 2>/dev/null || true
  if [ -n "$ctrl_pid" ]; then wait "$ctrl_pid" 2>/dev/null || true; fi
  local snaps_after new_snaps wal_peak
  snaps_after=$(ls "$ROOT/node.$lnode/wsnapshots" 2>/dev/null | wc -l)
  new_snaps=$((snaps_after - snaps_before))
  echo "$new_snaps" >"$dir/snapshots.txt"
  wal_peak=$(awk 'BEGIN{m=0}{if($1>m)m=$1}END{print int(m/1024/1024)}' "$dir/wal_bytes.txt" 2>/dev/null)
  echo "${wal_peak:-0}" >"$dir/wal_peak_mb.txt"

  # 快照耗时（先写一行确保有新日志，再手动触发，量当前数据规模下的快照时长）
  curl -s -o /dev/null -XPOST "http://127.0.0.1:${lp}/db/execute" \
    -H 'Content-Type: application/json' -d '[["INSERT INTO smoke(v) VALUES(?)", "snapmark"]]' --max-time 30 || true
  local snapdur
  snapdur=$(curl -s -o /dev/null -w '%{time_total}' -XPOST \
    "http://127.0.0.1:${lp}/snapshot?trailing_logs=1000" --max-time 120)
  echo "$snapdur" >"$dir/snapshot_duration_s.txt"

  # 只读副本 kill -9 重启 RTO（restart 后等追平）
  local rto
  rto=$(kill_restart_node 4 4007 4008 "-raft-non-voter" 2>/dev/null)
  echo "${rto:--1}" >"$dir/rto_ms.txt"
  wait_catchup 120 || runlog "WARN catchup after node4 restart"
  snapshot_all >/dev/null 2>&1
  local wal_after
  wal_after=$(node_wal_mb "$lnode")
  cat >"$dir/env.json" <<EOF
{"strategy":"$strategy","rep":$rep,"leader_node":$lnode,"leader_port":$lp,"scale":$SCALE,
 "parts":$PARTS,"part_secs":"$PART_SECS","gap_secs":$GAP_SECS,
 "wal_before_mb":$wal0,"wal_peak_mb":${wal_peak:-0},"wal_after_mb":$wal_after,
 "snapshots_during_run":$new_snaps,"snapshot_duration_s":${snapdur:-null},"rto_ms":${rto:--1}}
EOF
  runlog "$strategy rep$rep done: snaps=$new_snaps wal_peak=${wal_peak}MB snapdur=${snapdur}s rto=${rto}ms"
}

prepare_data

for rep in $(seq 1 "$REPS"); do
  start=$(( (rep - 1) % ${#STRATS[@]} ))
  for k in $(seq 0 $(( ${#STRATS[@]} - 1 ))); do
    idx=$(( (start + k) % ${#STRATS[@]} ))
    run_strategy "${STRATS[$idx]}" "$rep"
  done
done

runlog "===== C 实验完成，快速汇总 ====="
python3 - "$RES" <<'PY' | tee -a "$RES/quick-summary.txt"
import glob, json, os, statistics, sys
res = sys.argv[1]
groups = {}
for d in sorted(glob.glob(res + '/*-r*')):
    if not os.path.isdir(d):
        continue
    name = os.path.basename(d.rstrip('/')).rsplit('-r', 1)[0]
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
    def readint(fn, default=0):
        try:
            return int(open(d + '/' + fn).read().strip())
        except Exception:
            return default
    try:
        env = json.load(open(d + '/env.json'))
    except Exception:
        env = {}
    groups.setdefault(name, []).append(dict(lats=lats, env=env,
        snaps=readint('snapshots.txt'), walpeak=readint('wal_peak_mb.txt'),
        rto=readint('rto_ms.txt', -1),
        snapdur=env.get('snapshot_duration_s')))
print('strategy\tn\treq/s\tstmt/s\tp50_us\tp99_us\tp999_us\tmax_us\twal_peak_mb\tsnapshots\tsnap_dur_s\trto_ms')
for k, v in sorted(groups.items()):
    all_lat = [x for g in v for x in g['lats']]
    def med(f):
        xs = [f(x) for x in v if f(x) is not None]
        return statistics.median(xs) if xs else 0
    n = len(v)
    if all_lat:
        all_lat.sort()
        p = lambda q: all_lat[int(len(all_lat) * q)]
        rates = '%.0f\t%.0f' % (len(all_lat) / 55 / n, len(all_lat) * 8 / 55 / n)
        lat = '%.0f\t%.0f\t%.0f\t%d' % (p(0.5), p(0.99), p(0.999), all_lat[-1])
    else:
        rates, lat = '0\t0', '0\t0\t0\t0'
    print('%s\t%d\t%s\t%s\t%.0f\t%.0f\t%.2f\t%.0f' % (
        k, n, rates, lat, med(lambda x: x['walpeak']), med(lambda x: x['snaps']),
        med(lambda x: x['snapdur']), med(lambda x: x['rto'])))
PY

OUT_WS="$WS/results/W4/C"
mkdir -p "$OUT_WS"
cp -r "$RES"/. "$OUT_WS"/
runlog "synced -> results/W4/C"
