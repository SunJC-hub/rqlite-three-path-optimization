#!/usr/bin/env bash
# W3 收尾 / W4：正确性与故障注入验证（A 写入路径、C 快照路径）
#   A1: 写入压力下 kill -9 Leader -> 重新选举 -> 重启节点 -> 新 Leader 继续写入 -> 三投票节点校验和对账 + 无丢写
#   A2: 写入压力下 kill -9 非 Leader 投票节点 -> 重启追赶 -> 校验和对账 + 零客户端错误
#   C1: 快照进行中 kill -9 Leader -> 重启恢复 -> 校验和/完整性/无丢写 + 快照可恢复性（生产 snapshot.Store+Restore）
#   C2: 全集群停机重启（持久性）-> 校验和不变 + 完整性
# 结果: /root/rqlite-course/results/w4/correctness，结束时同步到 Windows results/W4/correctness
set -uo pipefail
WS=/mnt/d/大作业/分布式数据库大作业
source "$WS/scripts/w4_lib.sh"

RES="$PROJ/results/w4/correctness"
rm -rf "$RES"; mkdir -p "$RES"
pass=0; fail=0
check() { # $1=name $2=0(ok)/1(fail) $3=detail
  if [ "$2" = "0" ]; then
    echo "PASS	$1	$3" | tee -a "$RES/report.txt"; pass=$((pass+1))
  else
    echo "FAIL	$1	$3" | tee -a "$RES/report.txt"; fail=$((fail+1))
  fi
}
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RES/_runs.txt"; }
jget() { jq -r "$1" "$2" 2>/dev/null; }

create_tables() {
  curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
    "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)",
    "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"
  ]' >/dev/null 2>&1
}

# 两段 load 的成功语句/错误求和
sum_loads() { # $1=outjson $2=load1 $3=load2
  jq -s '{statements: (map(.statements)|add), errors: (map(.errors)|add), requests: (map(.requests)|add)}' "$2" "$3" >"$1"
}

# 数据对账: $1=dir $2=tag $3=combined load json $4=before(json) $5=after(json)
reconcile() {
  local dir="$1" tag="$2" loadj="$3" before="$4" after="$5"
  local stmts errs c0 c1 delta missing extra
  stmts=$(jget '.statements' "$loadj"); errs=$(jget '.errors' "$loadj")
  c0=$(echo "$before" | jq -r '.[0]' 2>/dev/null); c1=$(echo "$after" | jq -r '.[0]' 2>/dev/null)
  stmts=${stmts:-0}; errs=${errs:-0}; c0=${c0:-0}; c1=${c1:-0}
  delta=$((c1 - c0)); missing=$((stmts - delta)); extra=$((delta - stmts))
  {
    echo "--- reconcile $tag ---"
    echo "successful_statements=$stmts client_errors=$errs rows_before=$c0 rows_after=$c1 row_delta=$delta"
    echo "missing_acknowledged_writes=$missing extra_rows_from_lost_responses=$extra"
  } | tee -a "$RES/_runs.txt"
  echo "statements=$stmts errors=$errs before=$c0 after=$c1 delta=$delta missing=$missing extra=$extra" >"$dir/reconcile.txt"
  [ "$missing" -le 0 ] && [ "$c1" -ge "$c0" ]
  return $?
}

take_sums() { # $1=outfile $2=table $3=col
  : >"$1"
  local port
  for port in "${PORTS_ALL[@]}"; do
    echo "$port	$(local_sum "$port" "$2" "$3")" >>"$1"
  done
  cat "$1" | tee -a "$RES/_runs.txt"
}

integrity_all() { # $1=outfile
  : >"$1"
  local port v
  for port in "${PORTS_ALL[@]}"; do
    v=$(integrity_check "$port"); echo "$port	$v" >>"$1"
  done
  cat "$1" | tee -a "$RES/_runs.txt"
}

integrity_ok() { # $1=file -> 0 if every line ends with ok
  grep -qv '	ok$' "$1" && return 1
  return 0
}

wait_new_leader() { # $1=old port, $2=timeout_100ms_iters ; echo new port
  local old="$1" tries="${2:-300}" i lp
  for i in $(seq 1 "$tries"); do
    lp=$(current_leader_port 3 2>/dev/null || true)
    if [ -n "$lp" ] && [ "$lp" != "$old" ]; then echo "$lp"; return 0; fi
    sleep 0.05
  done
  return 1
}

# ---------------------------------------------------------------- A1
test_a1() {
  local dir="$RES/A1-leader-kill"; mkdir -p "$dir"
  runlog "================ A1: kill -9 leader during write load ================"
  cluster_down; cluster_up_fresh 1 >/dev/null; create_tables
  snapshot_all >/dev/null
  local before after load1 load2 newleader t0 t1 rto
  before=$(local_sum 4001 orders payload); echo "$before" >"$dir/sums-before.json"

  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 8 -duration 20s -warmup 0 \
    -write-sql 'INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)' \
    -write-with-id=true -id-start 100000000 \
    -csv "$dir/lat-load1.csv" -summary "$dir/load1.json" -label a1-load1 >/dev/null 2>&1 &
  local loadpid=$!
  sleep 5
  local pid; pid=$(node_pid 1)
  runlog "kill node1 (leader) pid=$pid"
  t0=$(date +%s%N)
  kill -9 "$pid" 2>/dev/null
  newleader=$(wait_new_leader 4001 600 || true)
  t1=$(date +%s%N)
  echo $(( (t1 - t0) / 1000000 )) >"$dir/failover_ms.txt"
  runlog "new leader=$newleader failover_ms=$(( (t1 - t0) / 1000000 ))"
  sleep 1
  rto=$(kill_restart_node 1 4001 4002 "" 2>/dev/null)
  echo "${rto:--1}" >"$dir/restart_ms.txt"
  runlog "node1 restarted rto_ms=$rto"
  wait "$loadpid" 2>/dev/null || true

  runlog "post-failover load to new leader $newleader"
  "$BIN/rqload" -mode write -addr "127.0.0.1:$newleader" -batch 8 -concurrency 8 -duration 10s -warmup 0 \
    -write-sql 'INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)' \
    -write-with-id=true -id-start 110000000 \
    -csv "$dir/lat-load2.csv" -summary "$dir/load2.json" -label a1-load2 >/dev/null 2>&1

  wait_catchup 90 || runlog "WARN catchup timeout"
  snapshot_all >/dev/null; sleep 1
  after=$(local_sum 4001 orders payload); echo "$after" >"$dir/sums-after.json"
  take_sums "$dir/sums-all-nodes.txt" orders payload
  integrity_all "$dir/integrity.txt"
  sum_loads "$dir/load-combined.json" "$dir/load1.json" "$dir/load2.json"

  local m
  check_consistency orders payload >"$dir/consistency.txt" 2>&1; m=$?
  check "A1.consistent-checksum" $m "$(cat "$dir/consistency.txt")"
  integrity_ok "$dir/integrity.txt"; m=$?
  check "A1.integrity-check" $m "$(tr '\n' ';' <"$dir/integrity.txt")"
  reconcile "$dir" A1 "$dir/load-combined.json" "$before" "$after"; m=$?
  check "A1.no-lost-acknowledged-writes" $m "$(cat "$dir/reconcile.txt")"
  local stmts2 errs2
  stmts2=$(jget '.statements' "$dir/load2.json"); errs2=$(jget '.errors' "$dir/load2.json")
  check "A1.post-failover-writes-accepted" $([ "${stmts2:-0}" -gt 1000 ] && [ "${errs2:-1}" = "0" ] && echo 0 || echo 1) "load2 statements=$stmts2 errors=$errs2"
  check "A1.failover-elected" $([ -n "${newleader:-}" ] && [ "$newleader" != "4001" ] && echo 0 || echo 1) "new leader port=$newleader"
}

# ---------------------------------------------------------------- A2
test_a2() {
  local dir="$RES/A2-follower-kill"; mkdir -p "$dir"
  runlog "================ A2: kill -9 non-leader voter during write load ================"
  local leader_port victim_port victim_id before after rto
  leader_port=$(current_leader_port 20)
  if [ "$leader_port" = "4003" ]; then victim_port=4005; victim_id=3; else victim_port=4003; victim_id=2; fi
  runlog "leader=$leader_port victim=node$victim_id port=$victim_port"
  before=$(local_sum 4001 orders payload); echo "$before" >"$dir/sums-before.json"

  "$BIN/rqload" -mode write -addr "127.0.0.1:$leader_port" -batch 8 -concurrency 8 -duration 20s -warmup 0 \
    -write-sql 'INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)' \
    -write-with-id=true -id-start 120000000 \
    -csv "$dir/lat.csv" -summary "$dir/load.json" -label a2 >/dev/null 2>&1 &
  local loadpid=$!
  sleep 5
  case "$victim_id" in
    2) rto=$(kill_restart_node 2 4003 4004 "" 2>/dev/null) ;;
    3) rto=$(kill_restart_node 3 4005 4006 "" 2>/dev/null) ;;
  esac
  echo "${rto:--1}" >"$dir/restart_ms.txt"
  runlog "victim node$victim_id restarted rto_ms=$rto"
  wait "$loadpid" 2>/dev/null || true

  wait_catchup 90 || runlog "WARN catchup timeout"
  snapshot_all >/dev/null; sleep 1
  after=$(local_sum 4001 orders payload); echo "$after" >"$dir/sums-after.json"
  take_sums "$dir/sums-all-nodes.txt" orders payload
  integrity_all "$dir/integrity.txt"
  local m
  check_consistency orders payload >"$dir/consistency.txt" 2>&1; m=$?
  check "A2.consistent-checksum" $m "$(cat "$dir/consistency.txt")"
  reconcile "$dir" A2 "$dir/load.json" "$before" "$after"; m=$?
  check "A2.no-lost-acknowledged-writes" $m "$(cat "$dir/reconcile.txt")"
  local errs; errs=$(jget '.errors' "$dir/load.json")
  check "A2.zero-client-errors" $([ "${errs:-1}" = "0" ] && echo 0 || echo 1) "errors=$errs statements=$(jget '.statements' "$dir/load.json")"
}

# ---------------------------------------------------------------- C1
test_c1() {
  local dir="$RES/C1-snapshot-kill"; mkdir -p "$dir"
  runlog "================ C1: kill -9 leader during snapshot ================"
  cluster_down; cluster_up_fresh 1 >/dev/null; create_tables
  runlog "preload 100k orders"
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows 100000 -batch 256 -concurrency 4 \
    -summary "$dir/preload.json" >/dev/null 2>&1
  snapshot_all >/dev/null; sleep 1
  local before n_before
  before=$(local_sum 4001 orders payload); echo "$before" >"$dir/sums-before.json"
  n_before=$(ls "$ROOT/node.1/wsnapshots" 2>/dev/null | wc -l)

  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 4 -duration 25s -warmup 0 \
    -write-sql 'INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)' \
    -write-with-id=true -id-start 200000000 \
    -csv "$dir/lat-load1.csv" -summary "$dir/load1.json" -label c1-load1 >/dev/null 2>&1 &
  local loadpid=$!
  sleep 5
  local pid t0 t1 newleader rto
  pid=$(node_pid 1)
  t0=$(date +%s%N)
  ( curl -s -o "$dir/snapshot-response.txt" -w '%{http_code}' -XPOST \
      "http://$LEADER/snapshot?trailing_logs=1000" --max-time 60 >"$dir/snapshot-http.txt" 2>&1 ) &
  local curlpid=$!
  local newdir="" i n_now
  for i in $(seq 1 2000); do
    n_now=$(ls "$ROOT/node.1/wsnapshots" 2>/dev/null | wc -l)
    if [ "$n_now" -gt "$n_before" ]; then
      newdir=$(ls -t "$ROOT/node.1/wsnapshots" 2>/dev/null | head -1)
      break
    fi
    sleep 0.003
  done
  kill -9 "$pid" 2>/dev/null
  wait "$curlpid" 2>/dev/null || true
  local mid=0
  if [ -n "$newdir" ] && [ ! -f "$ROOT/node.1/wsnapshots/$newdir/meta.json" ]; then mid=1; fi
  ls -la "$ROOT/node.1/wsnapshots" >"$dir/snapshots-at-kill.txt" 2>&1
  echo "mid_snapshot_at_kill=$mid newdir=$newdir http=$(cat "$dir/snapshot-http.txt" 2>/dev/null)" | tee -a "$RES/_runs.txt"
  echo "$mid" >"$dir/mid_snapshot_killed.txt"
  check "C1.killed-during-snapshot" $([ "$mid" = "1" ] && echo 0 || echo 1) "newdir=$newdir meta_absent_at_kill=$mid"

  newleader=$(wait_new_leader 4001 600 || true)
  t1=$(date +%s%N)
  echo $(( (t1 - t0) / 1000000 )) >"$dir/failover_ms.txt"
  runlog "new leader=$newleader failover_ms=$(( (t1 - t0) / 1000000 ))"
  sleep 1
  rto=$(kill_restart_node 1 4001 4002 "" 2>/dev/null)
  echo "${rto:--1}" >"$dir/restart_ms.txt"
  runlog "node1 restarted rto_ms=$rto after mid-snapshot kill"
  ls -la "$ROOT/node.1/wsnapshots" >"$dir/snapshots-after-restart.txt" 2>&1
  wait "$loadpid" 2>/dev/null || true

  runlog "post-recovery load to new leader $newleader"
  "$BIN/rqload" -mode write -addr "127.0.0.1:$newleader" -batch 8 -concurrency 4 -duration 10s -warmup 0 \
    -write-sql 'INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)' \
    -write-with-id=true -id-start 210000000 \
    -csv "$dir/lat-load2.csv" -summary "$dir/load2.json" -label c1-load2 >/dev/null 2>&1

  wait_catchup 120 || runlog "WARN catchup timeout"
  snapshot_all >/dev/null; sleep 1
  local after
  after=$(local_sum 4001 orders payload); echo "$after" >"$dir/sums-after.json"
  take_sums "$dir/sums-all-nodes.txt" orders payload
  integrity_all "$dir/integrity.txt"
  sum_loads "$dir/load-combined.json" "$dir/load1.json" "$dir/load2.json"
  local m
  check_consistency orders payload >"$dir/consistency.txt" 2>&1; m=$?
  check "C1.consistent-checksum" $m "$(cat "$dir/consistency.txt")"
  integrity_ok "$dir/integrity.txt"; m=$?
  check "C1.integrity-check" $m "$(tr '\n' ';' <"$dir/integrity.txt")"
  reconcile "$dir" C1 "$dir/load-combined.json" "$before" "$after"; m=$?
  check "C1.no-lost-acknowledged-writes" $m "$(cat "$dir/reconcile.txt")"

  # ---- 快照可恢复性验证（生产 snapshot.Store + snapshot.Restore）
  runlog "restore-test: quiesce -> snapshot -> restore newest snapshot"
  sleep 2
  snapshot_all >/dev/null; sleep 1
  local count_now restored_db integ restored_count
  count_now=$(local_sum 4001 orders payload | jq -r '.[0]')
  restored_db=/tmp/rq-c1-restored.db
  rm -f "$restored_db"
  "$BIN/rqverify" -store "$ROOT/node.1/wsnapshots" -dst "$restored_db" >"$dir/restore.txt" 2>&1; m=$?
  cat "$dir/restore.txt" | tee -a "$RES/_runs.txt"
  check "C1.snapshot-restore-function" $m "$(head -1 "$dir/restore.txt")"
  restored_count=$(sqlite3 "$restored_db" "SELECT COUNT(*) FROM orders;" 2>/dev/null)
  integ=$(sqlite3 "$restored_db" "PRAGMA integrity_check;" 2>/dev/null | head -1)
  echo "source_rows_at_snapshot=$count_now restored_rows=$restored_count restored_integrity=$integ" | tee -a "$RES/_runs.txt"
  echo "source=$count_now restored=$restored_count integrity=$integ" >"$dir/restore-check.txt"
  check "C1.restore-rowcount-match" $([ "${count_now:-x}" = "${restored_count:-y}" ] && echo 0 || echo 1) "source=$count_now restored=$restored_count"
  check "C1.restore-integrity" $([ "$integ" = "ok" ] && echo 0 || echo 1) "integrity=$integ"
  local n_after
  n_after=$(ls "$ROOT/node.1/wsnapshots" 2>/dev/null | wc -l)
  echo "snapshots_before=$n_before after=$n_after" >"$dir/snapshot-counts.txt"
  check "C1.snapshot-created" $([ "$n_after" -gt "$n_before" ] && echo 0 || echo 1) "snapshots $n_before -> $n_after"
}

# ---------------------------------------------------------------- C2
test_c2() {
  local dir="$RES/C2-restart-durability"; mkdir -p "$dir"
  runlog "================ C2: full-cluster restart durability ================"
  local before after i
  before=$(local_sum 4001 orders payload); echo "$before" >"$dir/sums-before.json"
  runlog "stop all nodes (data dirs kept)"
  pkill -9 -f '/root/rqlite-course/bin/rqlited' 2>/dev/null || true
  sleep 2
  runlog "restart all nodes from disk"
  start_node_keep 1 4001 4002 "" >/dev/null 2>&1
  for i in $(seq 1 150); do curl -sf --max-time 1 http://127.0.0.1:4001/readyz >/dev/null 2>&1 && break; sleep 0.2; done
  start_node_keep 2 4003 4004 "" >/dev/null 2>&1
  start_node_keep 3 4005 4006 "" >/dev/null 2>&1
  start_node_keep 4 4007 4008 "-raft-non-voter" >/dev/null 2>&1
  start_node_keep 5 4009 4010 "-raft-non-voter" >/dev/null 2>&1
  sleep 3
  local lp=""
  for i in $(seq 1 120); do lp=$(current_leader_port 3 2>/dev/null || true); [ -n "$lp" ] && break; sleep 1; done
  runlog "leader after restart=$lp"
  wait_catchup 120 || runlog "WARN catchup timeout"
  snapshot_all >/dev/null; sleep 1
  after=$(local_sum 4001 orders payload); echo "$after" >"$dir/sums-after.json"
  take_sums "$dir/sums-all-nodes.txt" orders payload
  integrity_all "$dir/integrity.txt"
  local m
  check_consistency orders payload >"$dir/consistency.txt" 2>&1; m=$?
  check "C2.consistent-checksum-after-restart" $m "identical=$(cat "$dir/consistency.txt")"
  check "C2.rowcount-unchanged" $([ "${before:-a}" = "${after:-b}" ] && echo 0 || echo 1) "before=$before after=$after"
  integrity_ok "$dir/integrity.txt"; m=$?
  check "C2.integrity-check" $m "$(tr '\n' ';' <"$dir/integrity.txt")"
  local cnt
  cnt=$(local_sum 4001 orders payload | jq -r '.[0]')
  local restored_db=/tmp/rq-c2-restored.db integ
  rm -f "$restored_db"
  "$BIN/rqverify" -store "$ROOT/node.1/wsnapshots" -dst "$restored_db" >"$dir/restore.txt" 2>&1
  integ=$(sqlite3 "$restored_db" "PRAGMA integrity_check;" 2>/dev/null | head -1)
  check "C2.snapshot-restore-after-restart" $([ "$integ" = "ok" ] && echo 0 || echo 1) "$(head -1 "$dir/restore.txt"); integrity=$integ"
}

# ---------------------------------------------------------------- main
runlog "build rqverify"
mkdir -p "$PROJ/src/rqlite/cmd/rqverify"
cp "$WS/harness/rqverify/main.go" "$PROJ/src/rqlite/cmd/rqverify/main.go"
( cd "$PROJ/src/rqlite" && source /etc/profile.d/go.sh && \
  go build -o "$BIN/rqverify" ./cmd/rqverify ) >"$RES/build-rqverify.log" 2>&1
if [ -x "$BIN/rqverify" ]; then runlog "rqverify built"; else runlog "ERROR rqverify build failed"; cat "$RES/build-rqverify.log"; fi

test_a1
test_a2
test_c1
test_c2

echo "==============================================" | tee -a "$RES/report.txt"
echo "SUMMARY pass=$pass fail=$fail" | tee -a "$RES/report.txt"
echo "==============================================" | tee -a "$RES/report.txt"

OUT_WS="$WS/results/W4/correctness"
mkdir -p "$OUT_WS"
cp -r "$RES"/. "$OUT_WS"/
runlog "synced -> results/W4/correctness"
