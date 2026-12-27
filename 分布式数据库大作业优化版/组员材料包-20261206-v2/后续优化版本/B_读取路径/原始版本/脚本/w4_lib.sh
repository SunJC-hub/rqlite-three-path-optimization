#!/usr/bin/env bash
# W4 公共库：集群启停/状态/一致性校验辅助函数。
# 用法： source /root/rqlite-replay-20261215/scripts/w4_lib.sh

PROJ=${PROJ:-/root/rqlite-replay-20261215}
BIN=${BIN:-$PROJ/bin}
ROOT=${ROOT:-/data/rqlite-replay-20261215}
LEADER=${LEADER:-127.0.0.1:4001}
WS=/root/rqlite-replay-20261215
PORTS_ALL=(4001 4003 4005 4007 4009)
PORTS_VOTERS=(4001 4003 4005)
# 单节点启动时的快照参数：默认关闭自动快照用于受控实验；C 路径 default 策略设 SNAPFLAGS=""
SNAPFLAGS=${SNAPFLAGS-"-raft-snap 1000000000 -raft-snap-wal-size 0"}

log() { echo "[$(date +%H:%M:%S)] $*"; }

snapshot_all() {
  for port in "${PORTS_ALL[@]}"; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 60 || true
  done
}

snapshot_leader() {
  curl -s -o /dev/null -XPOST "http://${LEADER}/snapshot?trailing_logs=${1:-1000}" --max-time 120 || true
}

cluster_down() {
  bash "$WS/scripts/w0_cluster_down.sh" >/dev/null 2>&1 || true
  sleep 1
}

# 干净启动并等待 leader。$1=1 关闭自动快照（默认）
cluster_up_fresh() {
  local dis="${1:-1}"
  if [ "$dis" = "1" ]; then
    DISABLE_AUTOSNAP=1 RQLITE_DATA_ROOT="$ROOT" bash "$WS/scripts/w1_cluster_up_ssd.sh" >/dev/null 2>&1
  else
    RQLITE_DATA_ROOT="$ROOT" bash "$WS/scripts/w1_cluster_up_ssd.sh" >/dev/null 2>&1
  fi
  wait_leader 120 || true
}

wait_leader() {
  local tries="${1:-60}" i
  for i in $(seq 1 "$tries"); do
    if curl -sf --max-time 1 "$LEADER/readyz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.3
  done
  return 1
}

# 返回当前 leader 的 HTTP 端口（最多等 tries 轮）
current_leader_port() {
  local tries="${1:-50}" i lp port
  for i in $(seq 1 "$tries"); do
    for port in "${PORTS_ALL[@]}"; do
      lp=$(curl -s --max-time 1 "http://127.0.0.1:${port}/leader" 2>/dev/null | jq -r '.api_addr // empty' 2>/dev/null)
      if [ -n "$lp" ]; then echo "${lp##*:}"; return 0; fi
    done
    sleep 0.2
  done
  return 1
}

# 节点 Raft 状态（compact JSON）
node_raft() {
  local port="$1"
  curl -s --max-time 2 "http://127.0.0.1:${port}/status" 2>/dev/null |
    jq -c '.store.raft | {state,commit_index,applied_index,last_log_index,last_snapshot_index}' 2>/dev/null
}

# 等待所有节点 commit_index 追平 leader 的 last_log_index
wait_catchup() {
  local timeout="${1:-60}" i port ci leader_port leader_idx ok
  for i in $(seq 1 "$timeout"); do
    leader_port=$(current_leader_port 5 2>/dev/null) || true
    if [ -z "${leader_port:-}" ]; then sleep 1; continue; fi
    leader_idx=$(curl -s --max-time 2 "http://127.0.0.1:${leader_port}/status" 2>/dev/null | jq -r '.store.raft.last_log_index // 0' 2>/dev/null)
    if [ -z "${leader_idx:-}" ] || [ "${leader_idx:-0}" = "0" ]; then sleep 1; continue; fi
    ok=1
    for port in "${PORTS_ALL[@]}"; do
      ci=$(curl -s --max-time 2 "http://127.0.0.1:${port}/status" 2>/dev/null | jq -r '.store.raft.commit_index // 0' 2>/dev/null)
      if [ -z "$ci" ] || [ "$ci" -lt "$leader_idx" ]; then ok=0; fi
    done
    if [ "$ok" = "1" ]; then sleep 1; return 0; fi
    sleep 1
  done
  return 1
}

# 本地读取一致性摘要：[[COUNT(*), SUM(id), SUM(LENGTH(col))]]
local_sum() {
  local port="$1" table="$2" col="${3:-v}"
  curl -s -G --max-time 10 "http://127.0.0.1:${port}/db/query?level=none" \
    --data-urlencode "q=SELECT COUNT(*) AS n, COALESCE(SUM(id),0) AS s, COALESCE(SUM(LENGTH(${col})),0) AS l FROM ${table}" 2>/dev/null |
    jq -c '.results[0].values[0]' 2>/dev/null
}

# 校验三投票节点本地摘要一致
check_consistency() {
  local table="$1" col="${2:-v}"
  local s1 s2 s3
  s1=$(local_sum 4001 "$table" "$col")
  s2=$(local_sum 4003 "$table" "$col")
  s3=$(local_sum 4005 "$table" "$col")
  echo "consistency ${table}: 4001=$s1 4003=$s2 4005=$s3"
  if [ -n "$s1" ] && [ "$s1" != "null" ] && [ "$s1" = "$s2" ] && [ "$s2" = "$s3" ]; then
    return 0
  fi
  return 1
}

integrity_check() {
  local port="$1"
  curl -s -XPOST --max-time 30 "http://127.0.0.1:${port}/db/query" \
    -H 'Content-Type: application/json' -d '["PRAGMA integrity_check"]' 2>/dev/null |
    jq -r '.results[0].values[0][0] // "ERR"' 2>/dev/null
}

wal_mb() {
  echo $(( $(stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0) / 1024 / 1024 ))
}

# 启动单个节点（保留数据目录）：$1=node id $2=http port $3=raft port $4=额外参数
start_node_keep() {
  local n="$1" hp="$2" rp="$3" extra="${4:-}"
  # shellcheck disable=SC2086
  setsid nohup "$BIN/rqlited" -node-id "$n" -http-addr "127.0.0.1:$hp" -raft-addr "127.0.0.1:$rp" \
    -http-pprof $SNAPFLAGS $extra \
    "$ROOT/node.$n" >>"$PROJ/logs/node.$n.log" 2>&1 </dev/null &
  echo $! >"$ROOT/node.$n.pid"
}

# 保留数据目录重启全集群（不 wipe），成功后等待 leader 与追平
restart_all_keep() {
  local timeout="${1:-120}" i lp
  pkill -9 -f '/root/rqlite-replay-20261215/bin/rqlited' 2>/dev/null || true
  sleep 2
  start_node_keep 1 4001 4002 "" >/dev/null 2>&1
  for i in $(seq 1 100); do curl -sf --max-time 1 http://127.0.0.1:4001/readyz >/dev/null 2>&1 && break; sleep 0.2; done
  start_node_keep 2 4003 4004 "" >/dev/null 2>&1
  start_node_keep 3 4005 4006 "" >/dev/null 2>&1
  start_node_keep 4 4007 4008 "-raft-non-voter" >/dev/null 2>&1
  start_node_keep 5 4009 4010 "-raft-non-voter" >/dev/null 2>&1
  sleep 3
  for i in $(seq 1 "$timeout"); do
    lp=$(current_leader_port 3 2>/dev/null || true)
    [ -n "$lp" ] && break
    sleep 1
  done
  [ -n "${lp:-}" ] || return 1
  wait_catchup "$timeout" || return 1
  return 0
}

# 当前 leader 的进程 pid
leader_pid() {
  local lp id
  lp=$(current_leader_port 20 2>/dev/null) || return 1
  case "$lp" in
    4001) id=1 ;; 4003) id=2 ;; 4005) id=3 ;; 4007) id=4 ;; 4009) id=5 ;; *) return 1 ;;
  esac
  node_pid "$id"
}

# 当前 leader 的 HTTP 端口（默认 4001）
leader_port() { current_leader_port 20 2>/dev/null; }

# HTTP 端口 -> node id
port_to_node() {
  case "$1" in
    4001) echo 1 ;; 4003) echo 2 ;; 4005) echo 3 ;; 4007) echo 4 ;; 4009) echo 5 ;; *) echo 0 ;;
  esac
}

# 指定节点的 WAL 大小（MB）
node_wal_mb() {
  echo $(( $(stat -c%s "$ROOT/node.$1/db.sqlite-wal" 2>/dev/null || echo 0) / 1024 / 1024 ))
}

# 采样指定节点 WAL 字节数直到 stopfile 出现：$1=nodeid $2=out $3=stopfile
wal_sampler() {
  local n="$1" out="$2" stopfile="$3"
  : >"$out"
  while [ ! -f "$stopfile" ]; do
    stat -c%s "$ROOT/node.$n/db.sqlite-wal" 2>/dev/null >>"$out" || echo 0 >>"$out"
    sleep 0.2
  done
}

node_pid() { pgrep -f "rqlited -node-id $1 " | head -1; }

# 杀掉某节点并重启，stdout 输出 RTO 毫秒
kill_restart_node() {
  local n="$1" hp="$2" rp="$3" extra="${4:-}"
  local pid t0 t1 i
  pid=$(node_pid "$n")
  [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null
  sleep 0.5
  t0=$(date +%s%N)
  start_node_keep "$n" "$hp" "$rp" "$extra" >&2
  for i in $(seq 1 600); do
    if curl -sf --max-time 1 "http://127.0.0.1:${hp}/readyz" >/dev/null 2>&1; then
      t1=$(date +%s%N)
      echo $(( (t1 - t0) / 1000000 ))
      return 0
    fi
    sleep 0.1
  done
  echo -1
  return 1
}
