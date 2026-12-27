#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w1/write-v2"
mkdir -p "$RES"
LEADER=127.0.0.1:4001
ROOT=/data/rqlite-replay-20261215

DURATION="${DURATION:-6s}"
WARMUP="${WARMUP:-1s}"
RUNS="${RUNS:-5}"

snapshot_host() {
  local port="$1"
  local out
  out=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 10 || echo ERR)
  echo "$out"
}

snapshot_all() {
  local ok=0
  for port in 4001 4003 4005 4007 4009; do
    code=$(snapshot_host "$port")
    echo "snapshot node:$port -> $code"
  done
}

wal_mb() { echo $(( $(stat -c%s "$ROOT/node.1/db.sqlite-wal" 2>/dev/null || echo 0) / 1024 / 1024 )); }

echo "=== create smoke table ==="
curl -sf -XPOST "http://$LEADER/db/execute" -H 'Content-Type: application/json' \
  -d '["CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)"]' >/dev/null

echo "=== W1-A v2 write baseline: b x concurrency, runs=$RUNS, duration=$DURATION ==="
run=0
for b in 1 8 32 64 128; do
  for c in 1 8; do
    for r in $(seq 1 "$RUNS"); do
      run=$((run + 1))
      snapshot_all >/dev/null 2>&1 || true
      out="$RES/write-b${b}-c${c}-r${r}.json"
      "$BIN/rqload" -mode write -addr "$LEADER" -batch "$b" -concurrency "$c" \
        -duration "$DURATION" -warmup "$WARMUP" \
        -write-sql 'INSERT INTO smoke(v) VALUES(?)' -write-with-id=false \
        -label "write-b${b}-c${c}-r${r}" -summary "$out" >/dev/null 2>&1
      wn=$(wal_mb)
      printf "b=%-3s c=%-2s r=%s  " "$b" "$c" "$r"
      jq -r '"stmt/s=\(.statements_per_sec) p50=\(.latency.p50_us)us p95=\(.latency.p95_us)us p99=\(.latency.p99_us)us errs=\(.errors)"' "$out" 2>/dev/null || echo "no-summary"
      echo "   wal_before_snapshot=${wn}MB"
    done
  done
done

# final cleanup snapshot
snapshot_all >/dev/null 2>&1 || true

echo "=== aggregate (median over runs) ==="
python3 - <<'PY'
import json, glob, statistics
res='/root/rqlite-replay-20261215/results/w1/write-v2'
rows=[json.load(open(f)) for f in sorted(glob.glob(res+'/*.json'))]
groups={}
for d in rows:
    groups.setdefault((d['batch'],d['concurrency']),[]).append(d)
out=[]
for k in sorted(groups):
    v=groups[k]
    def med(key): return statistics.median([x['latency'][key] for x in v])
    out.append(dict(
        batch=k[0], conc=k[1], runs=len(v),
        stmt_s=round(statistics.median([x['statements_per_sec'] for x in v]),2),
        req_s=round(statistics.median([x['requests_per_sec'] for x in v]),2),
        p50=med('p50_us'), p95=med('p95_us'), p99=med('p99_us'), p999=med('p999_us'),
        errs=sum(x['errors'] for x in v)))
json.dump(out, open(res+'/aggregate.json','w'), indent=1)
with open(res+'/aggregate.tsv','w') as fh:
    fh.write('batch\tconc\truns\tstmt_s\treq_s\tp50_us\tp95_us\tp99_us\tp999_us\terrs\n')
    for x in out:
        fh.write('\t'.join(str(x[k]) for k in ['batch','conc','runs','stmt_s','req_s','p50','p95','p99','p999','errs'])+'\n')
PY
cat "$RES/aggregate.tsv"
echo "=== done ==="
