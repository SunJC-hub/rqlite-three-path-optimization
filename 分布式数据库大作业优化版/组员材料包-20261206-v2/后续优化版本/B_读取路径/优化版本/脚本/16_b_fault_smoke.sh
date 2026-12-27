#!/usr/bin/env bash
# 16_b_fault_smoke.sh — B 路线真实故障 smoke（P0 语义回退 + 客户端取消保护合入后）
#
# 目标：在真实五节点 rqlite 10.8.1 集群上做小样本（非正式 5 轮）验证：
#   1) sigstop   : c=8 读 + 写干扰，SIGSTOP node4 5 秒；回归检查 P0 未破坏 250ms 回退收益。
#   2) midkill   : 运行第 5 秒 kill -9 node4；验证在途/后续请求回退 Leader，客户端 0 错误。
#   3) partition : 无写稳态读，用 tc 阻断 node4 的 Raft 4008 端口（HTTP 4007 仍可用），
#                  使 node4 真实返回 HTTP 200 {"error":"stale read"}；对比 preP0 与 candidate。
#                  preP0 预期把 stale read 当成功透传 -> rqload errors > 0；candidate 预期语义回退 -> 0 错误。
#   另在 partition 前做 SQL 错误透传探针：不重试、不冷却副本。
#
# 前置：
#   - /root/rqlite-replay-20261215/bin 已有 rqrouter-candidate / rqrouter-preP0 / rqload
#   - /root/rqlite-replay-20261215/scripts 已有 w1_cluster_up_ssd.sh / w0_cluster_down.sh / w4_lib.sh
#   - 以 root 运行（需要 tc、/root、/data 写权限）
# 用法：
#   sudo bash "$B/优化版本/脚本/16_b_fault_smoke.sh" [sigstop] [midkill] [partition]
# 输出：
#   $OUTBASE（默认 ../结果/真实故障Smoke）

set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNTIME="${RUNTIME:-/root/rqlite-replay-20261215}"
BIN="$RUNTIME/bin"
ROUTER=127.0.0.1:5001
LEADER=127.0.0.1:4001
REPLICAS=127.0.0.1:4007,127.0.0.1:4009
# 本轮故障 smoke 用 tmpfs：当前 WSL 的 /data 所在 ext4 在本次会话 fsync 中位约 50ms，
# 会把写吞吐压到 ~35 stmt/s，扭曲恢复期行为。smoke 只验证语义/故障路径；绝对 QPS 不与 SSD 正式实验对比。
# 如需复用 SSD/VHD，按 ROOT=/data/... 覆盖即可。
export ROOT="${ROOT:-/dev/shm/rqlite-b-smoke}"
export RQLITE_DATA_ROOT="$ROOT"
export WS="$RUNTIME"
source "$SCRIPT_DIR/w4_lib.sh"
OUTBASE="${OUTBASE:-$SCRIPT_DIR/../结果/真实故障Smoke}"
mkdir -p "$OUTBASE"
RUNLOG="$OUTBASE/_runs.txt"
: >"$RUNLOG"

DUR="${DUR:-20s}"
WARM="${WARM:-2s}"
CONC="${CONC:-8}"
FRESH="${FRESH:-1s}"
SIGSTOP_REPS="${SIGSTOP_REPS:-2}"
MIDKILL_REPS="${MIDKILL_REPS:-2}"
PARTITION_DUR="${PARTITION_DUR:-14s}"
NODE4_HTTP=4007
NODE4_RAFT=4008

runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RUNLOG"; }
die() { runlog "FATAL: $*"; exit 1; }
cleanup() {
  sudo tc qdisc del dev lo root 2>/dev/null || true
  stop_router 2>/dev/null || true
}
trap cleanup EXIT

router_pid() {
  local f="$1/router.pid"
  [ -f "$f" ] && cat "$f" || true
}
stop_router() {
  local pid
  pid=$(pgrep -f "$BIN/rqrouter-(candidate|preP0|优化版本|原始版本)" | head -1 || true)
  [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null || true
  sleep 0.2
}
start_router() { # dir variant
  local dir="$1" variant="$2" bin
  case "$variant" in
    candidate) bin="$BIN/rqrouter-candidate" ;;
    preP0)     bin="$BIN/rqrouter-preP0" ;;
    *) die "unknown router variant: $variant" ;;
  esac
  [ -x "$bin" ] || die "missing router binary: $bin"
  stop_router
  setsid nohup "$bin" \
    -listen "$ROUTER" -leader "$LEADER" -replicas "$REPLICAS" \
    -lag-threshold 200 -poll-interval 300ms -cooldown 3s \
    -proxy-fast=true -replica-timeout 250ms \
    >"$dir/router.log" 2>&1 </dev/null &
  echo $! >"$dir/router.pid"
  sleep 0.3
  wait_router_ready "$dir" || die "router not ready in $dir"
}
wait_router_ready() { # dir
  local dir="$1" i st ok
  for i in $(seq 1 60); do
    st=$(curl -s --max-time 2 "http://$ROUTER/__router_stats" 2>/dev/null || true)
    ok=$(printf '%s' "$st" | jq -r '((.leader_commit // 0) > 0) and (([.replicas[] | select(.healthy == true and ((.applied_index // 0) > 0))] | length) == 2)' 2>/dev/null || true)
    if [ "$ok" = "true" ]; then
      printf '%s' "$st" >"$dir/router-ready.json"
      return 0
    fi
    sleep 0.25
  done
  return 1
}
setup_rep() { # label
  local label="$1"
  local res="$OUTBASE/preload-${label}.json"
  runlog "===== setup $label: fresh cluster + preload 20k ====="
  stop_router
  cluster_down
  cluster_up_fresh 1 || die "cluster_up_fresh failed for $label"
  curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
    "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
    "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
  ]' >/dev/null 2>&1 || die "schema creation failed"
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 \
    -summary "$res" >/dev/null 2>&1 || die "preload failed for $label"
  jq -e '.errors == 0 and .rows == 20000' "$res" >/dev/null || die "preload receipt bad for $label"
  snapshot_all >/dev/null 2>&1
  sleep 1
}
start_load() { # dir label with_writer
  local dir="$1" label="$2" with_writer="$3"
  if [ "$with_writer" = "1" ]; then
    "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 1 \
      -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
      -duration "$DUR" -warmup "$WARM" -summary "$dir/write.json" >/dev/null 2>&1 &
    W_PID=$!
  else
    W_PID=""
  fi
  "$BIN/rqload" -mode read -addr "$ROUTER" -concurrency "$CONC" -level none -freshness "$FRESH" \
    -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "$label" >/dev/null 2>&1 &
  R_PID=$!
}
wait_load() {
  wait "$R_PID" 2>/dev/null || true
  [ -n "${W_PID:-}" ] && wait "$W_PID" 2>/dev/null || true
}
collect_stats() { # dir
  local dir="$1"
  curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$dir/router-stats.json" 2>/dev/null || true
  cp "$dir/router.log" "$dir/router.log.keep" 2>/dev/null || true
}
write_env() { # dir json-extra
  local dir="$1" extra="${2:-{\}}"
  jq -n \
    --arg scenario "${SCENARIO:-}" --arg variant "${VARIANT:-candidate}" --argjson rep "${REP:-1}" \
    --argjson concurrency "$CONC" --arg freshness "$FRESH" --argjson duration "${DUR%s}" --argjson warmup "${WARM%s}" \
    --argjson replica_timeout_ms 250 --argjson lag_threshold 200 --argjson cooldown_s 3 \
    --argjson extra "$extra" \
    '{scenario:$scenario,variant:$variant,rep:$rep,concurrency:$concurrency,freshness:$freshness,duration_s:$duration,warmup_s:$warmup,replica_timeout_ms:$replica_timeout_ms,lag_threshold:$lag_threshold,cooldown_s:$cooldown_s} + $extra' \
    >"$dir/env.json"
}
sha256_of() { sha256sum "$1" 2>/dev/null | awk '{print $1}'; }
write_build_info() {
  {
    echo "timestamp=$(date -Is)"
    echo "go=$(go version 2>/dev/null || true)"
    echo "rqlited=$("$BIN/rqlited" -version 2>&1 | head -1 || true)"
    echo "kernel=$(uname -a)"
    echo "nproc=$(nproc)"
    echo "data_root=$ROOT"
    echo "data_root_fstype=$(stat -f -c %T "$ROOT" 2>/dev/null || true)"
    echo "candidate_sha256=$(sha256_of "$BIN/rqrouter-candidate")"
    echo "preP0_sha256=$(sha256_of "$BIN/rqrouter-preP0")"
    echo "original_sha256=$(sha256_of "$BIN/rqrouter-原始版本")"
    echo "rqload_sha256=$(sha256_of "$BIN/rqload")"
  } >"$OUTBASE/_build-info.txt"
}

tc_block_node4_raft() {
  tc_unblock_raft
  tc qdisc add dev lo root handle 1: prio bands 3 || return 1
  tc qdisc add dev lo parent 1:3 handle 30: netem loss 100% || return 1
  tc filter add dev lo parent 1:0 protocol ip prio 1 u32 match ip dport "$NODE4_RAFT" 0xffff flowid 1:3 || return 1
  tc filter add dev lo parent 1:0 protocol ip prio 2 u32 match ip sport "$NODE4_RAFT" 0xffff flowid 1:3 || return 1
}
tc_unblock_raft() { tc qdisc del dev lo root 2>/dev/null || true; }

wait_node4_fresh() { # timeout_s
  local timeout="${1:-20}" i resp
  for i in $(seq 1 "$((timeout*2))"); do
    resp=$(curl -s --max-time 2 -G "http://127.0.0.1:$NODE4_HTTP/db/query?level=none&freshness=1s" --data-urlencode 'q=SELECT 1' 2>/dev/null || true)
    if [ -n "$resp" ] && ! printf '%s' "$resp" | grep -q '"error"'; then return 0; fi
    sleep 0.5
  done
  return 1
}

direct_probe() { # outfile
  local out="$1"
  : >"$out"
  echo "timestamp=$(date -Is)" >>"$out"
  for p in "$NODE4_HTTP" 4009; do
    echo "--- node $p level=none freshness=1s ---" >>"$out"
    curl -s --max-time 3 -G -w '\nHTTP %{http_code}\n' "http://127.0.0.1:$p/db/query?level=none&freshness=1s" --data-urlencode 'q=SELECT COUNT(*) FROM orders' >>"$out" 2>&1 || true
    echo "--- node $p freshness_strict ---" >>"$out"
    curl -s --max-time 3 -G -w '\nHTTP %{http_code}\n' "http://127.0.0.1:$p/db/query?level=none&freshness=1s&freshness_strict" --data-urlencode 'q=SELECT COUNT(*) FROM orders' >>"$out" 2>&1 || true
  done
}

sql_error_probe() { # dir variant
  local dir="$1" variant="$2" before="$1/sql-stats-before.json" after="$1/sql-stats-after.json" ok
  local resp="$dir/sql-error-response.json"
  curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$before" 2>/dev/null || true
  local i code
  : >"$dir/sql-error-responses.txt"
  for i in 1 2 3 4; do
    code=$(curl -s --max-time 5 -G -w '%{http_code}' "http://$ROUTER/db/query?level=none" --data-urlencode 'q=SELECT * FROM definitely_missing_smoke_table' -o "$resp" 2>/dev/null || echo ERR)
    echo "attempt=$i http=$code body=$(cat "$resp" 2>/dev/null)" >>"$dir/sql-error-responses.txt"
  done
  curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$after" 2>/dev/null || true
  ok=$(python3 - "$before" "$after" "$dir/sql-error-responses.txt" "$variant" <<'PY'
import json, sys
b=json.load(open(sys.argv[1])); a=json.load(open(sys.argv[2])); txt=open(sys.argv[3], errors='replace').read(); variant=sys.argv[4]
def attempts(s): return sum(r.get('attempts',0) for r in s.get('replicas',[]))
def rep_errors(s): return sum(r.get('errors',0) for r in s.get('replicas',[]))
checks={
 'responses_are_sql_error': sum(1 for line in txt.splitlines() if 'http=200' in line and 'no such table: definitely_missing_smoke_table' in line)==4,
 'no_fallbacks': a.get('fallbacks',0)==b.get('fallbacks',0),
 'no_router_errors': a.get('errors',0)==b.get('errors',0),
 'no_successful_fallbacks': a.get('successful_fallbacks',0)==b.get('successful_fallbacks',0),
 'no_replica_errors': rep_errors(a)==rep_errors(b),
 'replicas_still_healthy': all(r.get('healthy') for r in a.get('replicas',[])),
 'replicas_were_used': attempts(a)>attempts(b),
}
if variant=='candidate':
    checks['no_semantic_errors']=a.get('replica_semantic_errors',0)==0
    checks['no_status_errors']=a.get('replica_status_errors',0)==0
ok=all(checks.values())
json.dump({'ok':ok,'checks':checks,'before':b,'after':a}, open(sys.argv[1].replace('sql-stats-before.json','sql-probe.json'),'w'), ensure_ascii=False, indent=2)
print('true' if ok else 'false')
PY
)
  runlog "SQL-error probe $variant: ok=$ok ($dir/sql-error-responses.txt)"
  [ "$ok" = "true" ]
}

run_sigstop() { # rep
  local rep="$1"
  local dir="$OUTBASE/sigstop-r${rep}" dirpid
  rm -rf "$dir"; mkdir -p "$dir"
  SCENARIO=sigstop; VARIANT=candidate; REP="$rep"
  setup_rep "sigstop-r${rep}"
  start_router "$dir" candidate
  write_env "$dir" '{"injection":"SIGSTOP node4 5s","injection_at_s":5}'
  runlog "===== sigstop r${rep}: start read/write ====="
  start_load "$dir" "smoke-sigstop" 1
  local t0=$(date +%s%N)
  sleep 5
  dirpid=$(node_pid 4); [ -n "$dirpid" ] || die "node4 pid not found"
  kill -STOP "$dirpid" 2>/dev/null || die "SIGSTOP failed"
  local t_stop=$(date +%s%N)
  runlog "SIGSTOP node4 pid=$dirpid"
  sleep 5
  kill -CONT "$dirpid" 2>/dev/null || true
  local t_cont=$(date +%s%N)
  runlog "SIGCONT node4"
  wait_load
  collect_stats "$dir"
  jq -n --argjson t_stop_ns "$t_stop" --argjson t_cont_ns "$t_cont" --argjson t0_ns "$t0" \
    '{injection:"SIGSTOP node4 5s", stop_at_ms: (($t_stop_ns-$t0_ns)/1000000|floor), cont_at_ms:(($t_cont_ns-$t0_ns)/1000000|floor), stop_ms:(($t_cont_ns-$t_stop_ns)/1000000|floor)}' >"$dir/fault.json"
  stop_router
  wait_catchup 60 || runlog "WARN catchup after sigstop"
  snapshot_all >/dev/null 2>&1
  runlog "sigstop r${rep} done: $(jq -c '{qps:.requests_per_sec,p99:.latency.p99_us,max:.latency.max_us,errors:.errors,requests:.requests}' "$dir/read.json" 2>/dev/null)"
}

run_midkill() { # rep
  local rep="$1"
  local dir="$OUTBASE/midkill-r${rep}" pid t_kill rto
  rm -rf "$dir"; mkdir -p "$dir"
  SCENARIO=midkill; VARIANT=candidate; REP="$rep"
  setup_rep "midkill-r${rep}"
  start_router "$dir" candidate
  write_env "$dir" '{"injection":"kill -9 node4 mid-run at 5s"}'
  runlog "===== midkill r${rep}: start read/write ====="
  start_load "$dir" "smoke-midkill" 1
  local t0=$(date +%s%N)
  sleep 5
  pid=$(node_pid 4); [ -n "$pid" ] || die "node4 pid not found"
  kill -9 "$pid" 2>/dev/null || die "kill -9 failed"
  t_kill=$(date +%s%N)
  runlog "kill -9 node4 pid=$pid at ~5s"
  wait_load
  collect_stats "$dir"
  jq -n --argjson t_kill_ns "$t_kill" --argjson t0_ns "$t0" \
    '{injection:"kill -9 node4 at 5s", kill_at_ms:(($t_kill_ns-$t0_ns)/1000000|floor)}' >"$dir/fault.json"
  stop_router
  rto=$(kill_restart_node 4 "$NODE4_HTTP" "$NODE4_RAFT" "-raft-non-voter" 2>/dev/null || echo -1)
  wait_catchup 90 || runlog "WARN catchup after midkill restart"
  snapshot_all >/dev/null 2>&1
  runlog "midkill r${rep} done: $(jq -c '{qps:.requests_per_sec,p99:.latency.p99_us,max:.latency.max_us,errors:.errors,requests:.requests}' "$dir/read.json" 2>/dev/null) node4_restart_rto_ms=$rto"
}

run_partition() { # variant
  local variant="$1"
  local dir="$OUTBASE/partition-${variant}"
  rm -rf "$dir"; mkdir -p "$dir"
  SCENARIO=partition; VARIANT="$variant"; REP=1; DUR="$PARTITION_DUR"; WARM=1s
  setup_rep "partition-${variant}"
  start_router "$dir" "$variant"
  write_env "$dir" '{"injection":"tc drop node4 Raft port 4008 (HTTP 4007 remains up)","writer":false}'
  # 1) SQL error must pass through untouched.
  sql_error_probe "$dir" "$variant" || runlog "WARN SQL probe failed for $variant"
  # 2) Read-only workload, then partition node4 Raft while HTTP stays reachable.
  "$BIN/rqload" -mode read -addr "$ROUTER" -concurrency "$CONC" -level none -freshness "$FRESH" \
    -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "smoke-partition-${variant}" >/dev/null 2>&1 &
  R_PID=$!
  sleep 2
  local t0=$(date +%s%N)
  tc_block_node4_raft || die "tc block failed (need root/CAP_NET_ADMIN)"
  local t_block=$(date +%s%N)
  runlog "partition $variant: node4 Raft 4008 blocked at ~2s"
  sleep 2
  direct_probe "$dir/partition-direct-probe.txt"
  sleep 8
  wait "$R_PID" 2>/dev/null || true
  collect_stats "$dir"
  local t_collect=$(date +%s%N)
  jq -n --argjson t_block_ns "$t_block" --argjson t0_ns "$t0" --argjson t_collect_ns "$t_collect" \
    '{injection:"tc drop node4 Raft 4008; HTTP 4007 stays up", block_at_ms:(($t_block_ns-$t0_ns)/1000000|floor), collect_at_ms:(($t_collect_ns-$t0_ns)/1000000|floor), writer:false}' >"$dir/fault.json"
  stop_router
  tc_unblock_raft
  if wait_node4_fresh 20; then runlog "partition $variant: node4 freshness recovered"; else runlog "WARN node4 freshness not recovered in 20s"; fi
  wait_catchup 90 || runlog "WARN catchup after partition"
  snapshot_all >/dev/null 2>&1
  DUR=20s; WARM=2s
  runlog "partition $variant done: $(jq -c '{qps:.requests_per_sec,p99:.latency.p99_us,max:.latency.max_us,errors:.errors,requests:.requests}' "$dir/read.json" 2>/dev/null)"
}

write_build_info
runlog "runtime=$RUNTIME root=$ROOT out=$OUTBASE"
runlog "binaries: candidate=$(sha256_of "$BIN/rqrouter-candidate") preP0=$(sha256_of "$BIN/rqrouter-preP0")"
SCENARIOS=("$@")
[ ${#SCENARIOS[@]} -eq 0 ] && SCENARIOS=(sigstop midkill partition)
for s in "${SCENARIOS[@]}"; do
  case "$s" in
    sigstop)   for rep in $(seq 1 "$SIGSTOP_REPS"); do run_sigstop "$rep"; done ;;
    midkill)   for rep in $(seq 1 "$MIDKILL_REPS"); do run_midkill "$rep"; done ;;
    partition) run_partition preP0; run_partition candidate ;;
    *) die "unknown scenario: $s" ;;
  esac
done

stop_router
tc_unblock_raft
cluster_down
runlog "===== smoke complete ====="
