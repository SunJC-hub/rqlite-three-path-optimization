#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-replay-20261215
BIN="$PROJ/bin"
RES="$PROJ/results/w1/read"
mkdir -p "$RES"
ROOT=/data/rqlite-replay-20261215

snapshot_all() {
  for port in 4001 4003 4005 4007 4009; do
    curl -s -o /dev/null -XPOST "http://127.0.0.1:${port}/snapshot?trailing_logs=1000" --max-time 10 || true
  done
}

echo "=== ensure orders schema + fresh dataset ==="
curl -sf -XPOST 'http://127.0.0.1:4001/db/execute' -H 'Content-Type: application/json' -d '[
 "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)",
 "CREATE INDEX IF NOT EXISTS idx_orders_user ON orders(user_id)",
 "CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status)"
]' >/dev/null
curl -sf -XPOST 'http://127.0.0.1:4001/db/execute' -H 'Content-Type: application/json' -d '["DELETE FROM orders"]' >/dev/null

echo "=== preload 100k rows (b=256 concurrency=4) ==="
"$BIN/rqload" -mode preload -addr 127.0.0.1:4001 -rows 100000 -batch 256 -concurrency 4 \
  -summary "$RES/preload.json" 2>&1 | tail -8
echo "=== snapshot after preload (checkpoint WAL) ==="
snapshot_all
sleep 1
ls -lh "$ROOT/node.1/db.sqlite" "$ROOT/node.1/db.sqlite-wal" || true

curl -sf -G 'http://127.0.0.1:4001/db/query' --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | jq -c '.results'

DURATION="${DURATION:-6s}"
WARMUP="${WARMUP:-1s}"
RUNS="${RUNS:-5}"
ROWS=100000

run_one() {
  local label="$1" addr="$2" level="$3" freshness="$4" conc="$5" rep="$6"
  local out="$RES/read-${label}-c${conc}-r${rep}.json"
  local extra=()
  if [ -n "$level" ]; then extra+=(-level "$level"); fi
  if [ -n "$freshness" ]; then extra+=(-freshness "$freshness"); fi
  "$BIN/rqload" -mode read -addr "$addr" -concurrency "$conc" \
    -duration "$DURATION" -warmup "$WARMUP" -rows "$ROWS" \
    -label "read-${label}-c${conc}-r${rep}" -summary "$out" "${extra[@]}" >/dev/null 2>&1
  printf "%-14s c=%-2s r=%s  " "$label" "$conc" "$rep"
  jq -r '"qps=\(.requests_per_sec) p50=\(.latency.p50_us)us p95=\(.latency.p95_us)us p99=\(.latency.p99_us)us errs=\(.errors)"' "$out" 2>/dev/null || echo "no-summary"
}

echo "=== W1-B read baseline (duration=$DURATION, runs=$RUNS) ==="
for rep in $(seq 1 "$RUNS"); do
  for c in 1 4 16; do
    run_one leader-weak 127.0.0.1:4001 weak "" "$c" "$rep"
  done
done
for rep in $(seq 1 "$RUNS"); do
  for c in 4 16; do
    run_one replica-none 127.0.0.1:4007 none 1s "$c" "$rep"
    run_one replica-auto 127.0.0.1:4007 auto 1s "$c" "$rep"
  done
done

echo "=== aggregate (median over runs) ==="
python3 - <<'PY'
import json, glob, statistics
res='/root/rqlite-replay-20261215/results/w1/read'
rows=[json.load(open(f)) for f in sorted(glob.glob(res+'/read-*.json'))]
groups={}
for d in rows:
    label=d['label'].rsplit('-r',1)[0]
    groups.setdefault(label,[]).append(d)
out=[]
for k in sorted(groups):
    v=groups[k]
    def med(key): return statistics.median([x['latency'][key] for x in v])
    out.append(dict(label=k, runs=len(v),
        qps=round(statistics.median([x['requests_per_sec'] for x in v]),2),
        p50=med('p50_us'), p95=med('p95_us'), p99=med('p99_us'), p999=med('p999_us'),
        errs=sum(x['errors'] for x in v)))
json.dump(out, open(res+'/aggregate.json','w'), indent=1)
with open(res+'/aggregate.tsv','w') as fh:
    fh.write('label\truns\tqps\tp50_us\tp95_us\tp99_us\tp999_us\terrs\n')
    for x in out:
        fh.write('\t'.join(str(x[k]) for k in ['label','runs','qps','p50','p95','p99','p999','errs'])+'\n')
PY
cat "$RES/aggregate.tsv"
echo "=== done ==="
