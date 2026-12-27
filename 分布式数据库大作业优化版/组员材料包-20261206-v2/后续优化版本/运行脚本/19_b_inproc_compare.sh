#!/usr/bin/env bash
# 19_b_inproc_compare.sh — P1-1 in-process RoundTripper pilot/compare
#
# Compares three read entry points under one rqlite cluster and workload:
#   native : existing rqload -> two read replicas in round-robin
#   proxy  : existing rqload -> optimized rqrouter -> replicas/leader
#   inproc : rqloadrt with rqroute RoundTripper -> rqlite nodes directly
#
# Scenarios: healthy writer interference; single-replica SIGSTOP 5s.
# This is a development/evaluation output. It never writes the delivered
# 正式/正式_c32 result directories.
set -euo pipefail

[ "$(id -u)" = "0" ] || { echo "FATAL: run as root" >&2; exit 1; }
export PATH=/usr/local/go/bin:$PATH

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEST="${DEST:-$(cd "$SCRIPT_DIR/.." && pwd)}"
B="$DEST/B_读取路径"
RUNTIME="${RUNTIME:-/root/rqlite-replay-20261215}"
BIN="$RUNTIME/bin"
export ROOT="${ROOT:-/dev/shm/rqlite-b-inproc}"
export RQLITE_DATA_ROOT="$ROOT"
export WS="$RUNTIME"
source "$SCRIPT_DIR/w4_lib.sh"

REPS="${REPS:-1}"
DUR="${DUR:-10s}"
WARM="${WARM:-2s}"
CONC="${CONC:-8}"
RES="${OUTBASE:-$B/优化版本/结果/进程内路由原型}/c${CONC}"
mkdir -p "$RES"
SIGSTOP_REPS="${SIGSTOP_REPS:-$REPS}"
SCENARIOS="${SCENARIOS:-healthy,sigstop}"
ROUTER="${ROUTER:-127.0.0.1:5001}"
LEADER="${LEADER:-127.0.0.1:4001}"
REPLICAS="${REPLICAS:-127.0.0.1:4007,127.0.0.1:4009}"
SAMPLES="${DUR%s}"
[[ "$SAMPLES" =~ ^[0-9]+$ ]] || { echo "FATAL: DUR must be an integer number of seconds" >&2; exit 2; }

RUNLOG="$RES/_runs.txt"
: >"$RUNLOG"
runlog() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$RUNLOG"; }
die() { runlog "FATAL: $*"; exit 1; }

ROUTER_PID=""
stop_router() {
  if [ -n "${ROUTER_PID:-}" ]; then
    kill "$ROUTER_PID" 2>/dev/null || true
    wait "$ROUTER_PID" 2>/dev/null || true
    ROUTER_PID=""
  fi
}
cleanup() {
  tc qdisc del dev lo root 2>/dev/null || true
  stop_router
  cluster_down
}
trap cleanup EXIT

runlog "===== P1-1 in-process compare: CONC=$CONC REPS=$REPS DUR=$DUR WARM=$WARM scenarios=$SCENARIOS ====="
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  bash "$SCRIPT_DIR/00_prepare.sh" >>"$RUNLOG" 2>&1
  (cd "$B/优化版本/代码/rqroute" && go build -o "$BIN/rqloadrt" ./cmd/rqloadrt)
fi
[ -x "$BIN/rqroute" ] 2>/dev/null || true
for f in rqlited rqlited rqload rqrouter-candidate rqloadrt; do
  [ -x "$BIN/$f" ] || die "missing built binary $BIN/$f"
done
for tool in pidstat jq curl; do command -v "$tool" >/dev/null || die "missing $tool"; done

{
  echo "timestamp=$(date -Is)"
  echo "go=$(go version)"
  echo "rqlited=$($BIN/rqlited -version 2>&1 | head -1)"
  echo "kernel=$(uname -a)"
  echo "nproc=$(nproc)"
  echo "root=$ROOT fstype=$(stat -f -c %T "$ROOT" 2>/dev/null || echo absent)"
  echo "concurrency=$CONC reps=$REPS dur=$DUR warm=$WARM scenarios=$SCENARIOS"
  echo "rqloadrt_sha256=$(sha256sum "$BIN/rqloadrt" | awk '{print $1}')"
  echo "rqrouter_candidate_sha256=$(sha256sum "$BIN/rqrouter-candidate" | awk '{print $1}')"
  echo "rqload_sha256=$(sha256sum "$BIN/rqload" | awk '{print $1}')"
} >"$RES/_build-info.txt"

setup_rep() {
  local rep="$1"
  runlog "===== setup rep $rep: fresh five-node cluster + preload 20k ====="
  tc qdisc del dev lo root 2>/dev/null || true
  stop_router
  cluster_down
  cluster_up_fresh 1 || die "cluster_up_fresh failed"
  curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
    "CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)",
    "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)"
  ]' >/dev/null || die "schema creation failed"
  "$BIN/rqload" -mode preload -addr "$LEADER" -rows 20000 -batch 256 -concurrency 2 \
    -summary "$RES/preload-r${rep}.json" >/dev/null 2>&1 || die "preload failed"
  jq -e '.errors == 0 and .rows == 20000' "$RES/preload-r${rep}.json" >/dev/null || die "bad preload receipt"
  snapshot_all >/dev/null 2>&1
  sleep 1
}

start_proxy() {
  local dir="$1"
  stop_router
  setsid nohup "$BIN/rqrouter-candidate" \
    -listen "$ROUTER" -leader "$LEADER" -replicas "$REPLICAS" \
    -lag-threshold 200 -poll-interval 300ms -poll-timeout 800ms \
    -cooldown 3s -proxy-fast=true -replica-timeout 250ms \
    >"$dir/router.log" 2>&1 </dev/null &
  ROUTER_PID=$!
  local i st ok
  for i in $(seq 1 80); do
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

start_pidstat() { # pid file samples
  local pid="$1" out="$2" samples="$3"
  [ -n "$pid" ] || return 0
  pidstat -p "$pid" 1 "$samples" >"$out" 2>&1 &
  echo $!
}

run_case() { # scenario variant rep
  local scenario="$1" variant="$2" rep="$3"
  local dir="$RES/$scenario/$variant-r$rep"
  rm -rf "$dir"; mkdir -p "$dir"
  snapshot_all >/dev/null 2>&1
  sleep 1
  local lp leader_node r4pid r5pid
  lp=$(leader_pid); r4pid=$(node_pid 4); r5pid=$(node_pid 5)
  [ -n "$lp" ] && [ -n "$r4pid" ] && [ -n "$r5pid" ] || die "node pid lookup failed"

  if [ "$variant" = "proxy" ]; then
    start_proxy "$dir" || die "proxy not ready for $dir"
  fi

  runlog "run scenario=$scenario variant=$variant rep=$rep"
  "$BIN/rqload" -mode write -addr "$LEADER" -batch 8 -concurrency 1 \
    -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
    -duration "$DUR" -warmup "$WARM" -summary "$dir/write.json" >/dev/null 2>&1 &
  local wpid=$!

  local rpid
  case "$variant" in
    native)
      "$BIN/rqload" -mode read -addr "$REPLICAS" -concurrency "$CONC" -level none -freshness 1s \
        -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "native-c${CONC}" \
        >"$dir/client.stdout" 2>"$dir/client.stderr" &
      rpid=$!
      ;;
    proxy)
      "$BIN/rqload" -mode read -addr "$ROUTER" -concurrency "$CONC" -level none -freshness 1s \
        -rows 20000 -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "proxy-c${CONC}" \
        >"$dir/client.stdout" 2>"$dir/client.stderr" &
      rpid=$!
      ;;
    inproc)
      "$BIN/rqloadrt" -leader "$LEADER" -replicas "$REPLICAS" -lag-threshold 200 \
        -poll-interval 300ms -poll-timeout 800ms -cooldown 3s -replica-timeout 250ms \
        -concurrency "$CONC" -level none -freshness 1s -rows 20000 \
        -duration "$DUR" -warmup "$WARM" -summary "$dir/read.json" -label "inproc-c${CONC}" \
        >"$dir/client.stdout" 2>"$dir/client.stderr" &
      rpid=$!
      ;;
    *) die "unknown variant $variant" ;;
  esac

  local p_client p_router="" p_leader p_r4 p_r5
  p_client=$(start_pidstat "$rpid" "$dir/pidstat-client.txt" "$SAMPLES")
  [ -n "${ROUTER_PID:-}" ] && p_router=$(start_pidstat "$ROUTER_PID" "$dir/pidstat-router.txt" "$SAMPLES")
  p_leader=$(start_pidstat "$lp" "$dir/pidstat-leader.txt" "$SAMPLES")
  p_r4=$(start_pidstat "$r4pid" "$dir/pidstat-node4.txt" "$SAMPLES")
  p_r5=$(start_pidstat "$r5pid" "$dir/pidstat-node5.txt" "$SAMPLES")

  if [ "$scenario" = "sigstop" ]; then
    local t0 t_stop t_cont
    t0=$(date +%s%N)
    sleep 5
    kill -STOP "$r4pid" 2>/dev/null || die "SIGSTOP failed"
    t_stop=$(date +%s%N)
    runlog "SIGSTOP node4 pid=$r4pid variant=$variant rep=$rep"
    sleep 5
    kill -CONT "$r4pid" 2>/dev/null || true
    t_cont=$(date +%s%N)
    runlog "SIGCONT node4 variant=$variant rep=$rep"
    jq -n --argjson t0 "$t0" --argjson ts "$t_stop" --argjson tc "$t_cont" \
      '{injection:"SIGSTOP node4 5s",stop_at_ms:(($ts-$t0)/1000000|floor),cont_at_ms:(($tc-$t0)/1000000|floor),stop_ms:(($tc-$ts)/1000000|floor)}' >"$dir/fault.json"
  elif [ "$scenario" != "healthy" ]; then
    die "unknown scenario $scenario"
  fi

  wait "$rpid" 2>/dev/null || true
  wait "$wpid" 2>/dev/null || true
  [ -n "$p_client" ] && wait "$p_client" 2>/dev/null || true
  [ -n "$p_router" ] && wait "$p_router" 2>/dev/null || true
  [ -n "$p_leader" ] && wait "$p_leader" 2>/dev/null || true
  [ -n "$p_r4" ] && wait "$p_r4" 2>/dev/null || true
  [ -n "$p_r5" ] && wait "$p_r5" 2>/dev/null || true

  if [ "$variant" = "proxy" ]; then
    curl -s --max-time 3 "http://$ROUTER/__router_stats" >"$dir/router-stats.json" 2>/dev/null || true
  elif [ "$variant" = "inproc" ]; then
    jq '.routing' "$dir/read.json" >"$dir/router-stats.json"
  fi
  jq -n --arg scenario "$scenario" --arg variant "$variant" --argjson rep "$rep" \
    --argjson concurrency "$CONC" --argjson replica_timeout_ms 250 --argjson lag_threshold 200 --argjson cooldown_s 3 \
    '{scenario:$scenario,variant:$variant,rep:$rep,concurrency:$concurrency,replica_timeout_ms:$replica_timeout_ms,lag_threshold:$lag_threshold,cooldown_s:$cooldown_s}' >"$dir/env.json"
  runlog "$scenario/$variant r$rep: $(jq -c '{qps:.requests_per_sec,p50_us:.latency.p50_us,p99_us:.latency.p99_us,p999_us:.latency.p999_us,max_us:.latency.max_us,errors:.errors,requests:.requests}' "$dir/read.json")"
  stop_router
  if [ "$scenario" = "sigstop" ]; then
    wait_catchup 60 || runlog "WARN: catchup timeout after $dir"
  fi
}

run_scenarios() {
  local scenarios="${SCENARIOS//,/ }" s
  for s in $scenarios; do
    case "$s" in healthy|sigstop) ;; *) die "unsupported scenario $s" ;; esac
  done
}
run_scenarios

for rep in $(seq 1 "$REPS"); do
  setup_rep "$rep"
  base=(native proxy inproc)
  offset=$(( (rep - 1) % 3 ))
  for scenario in ${SCENARIOS//,/ }; do
    if [ "$scenario" = "sigstop" ] && [ "$rep" -gt "$SIGSTOP_REPS" ]; then continue; fi
    for j in 0 1 2; do
      variant=${base[$(( (offset + j) % 3 ))]}
      run_case "$scenario" "$variant" "$rep"
    done
  done
done

python3 - "$RES" <<'PY' | tee "$RES/summary.tsv"
import glob, json, os, statistics, sys
res=sys.argv[1]
def cpu(path):
    try:
        lines=[l for l in open(path,errors='replace') if l.startswith('Average')]
        return float(lines[0].split()[7]) if lines else None
    except Exception:
        return None
def med(xs):
    xs=[x for x in xs if x is not None]
    return statistics.median(xs) if xs else 0
groups={}
for p in sorted(glob.glob(res+'/*/*-r*/read.json')):
    d=os.path.dirname(p)
    try: r=json.load(open(p))
    except Exception: continue
    env=json.load(open(d+'/env.json'))
    key=(env['scenario'],env['variant'])
    cpu_client=cpu(d+'/pidstat-client.txt'); cpu_router=cpu(d+'/pidstat-router.txt')
    try:
        st=json.load(open(d+'/router-stats.json'))
    except Exception: st={}
    groups.setdefault(key,[]).append((r,cpu_client,cpu_router,st))
print('scenario\tvariant\tn\tqps\tp50_us\tp99_us\tp999_us\tmax_us\terrors\tclient_cpu_pct\trouter_cpu_pct\treplica_timeouts\tfallbacks\tsemantic_errors\treplica_hits\tleader_hits')
for (scenario,variant), rows in sorted(groups.items()):
    def gv(r,path):
        cur=r
        for k in path.split('.'):
            cur=cur.get(k,0) if isinstance(cur,dict) else 0
        return cur
    print('\t'.join(map(str,[scenario,variant,len(rows),round(med([x[0]['requests_per_sec'] for x in rows])),round(med([gv(x[0],'latency.p50_us') for x in rows])),round(med([gv(x[0],'latency.p99_us') for x in rows])),round(med([gv(x[0],'latency.p999_us') for x in rows])),round(med([gv(x[0],'latency.max_us') for x in rows])),sum(x[0]['errors'] for x in rows),round(med([x[1] for x in rows]),1),round(med([x[2] for x in rows]),1) if variant=='proxy' else '-',round(med([x[3].get('replica_timeouts',0) for x in rows])),round(med([x[3].get('fallbacks',0) for x in rows])),round(med([x[3].get('replica_semantic_errors',0) for x in rows])),round(med([x[3].get('replica_hits',0) for x in rows])),round(med([x[3].get('leader_hits',0) for x in rows]))])))
PY

runlog "INPROC_COMPARE_DONE -> $RES"
