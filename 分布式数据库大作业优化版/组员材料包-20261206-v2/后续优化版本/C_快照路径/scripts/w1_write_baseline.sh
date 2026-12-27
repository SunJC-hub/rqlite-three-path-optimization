#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w1/write"
mkdir -p "$RES"

DURATION="${DURATION:-8s}"
WARMUP="${WARMUP:-1s}"
RUNS="${RUNS:-3}"
LEADER="${LEADER:-127.0.0.1:4001}"

echo "=== W1-A write baseline: b x concurrency, runs=$RUNS, duration=$DURATION ==="
run=0
for b in 1 8 32 64 128; do
  for c in 1 8; do
    for r in $(seq 1 "$RUNS"); do
      run=$((run + 1))
      id_start=$((1000000000 + run * 10000000))
      out="$RES/write-b${b}-c${c}-r${r}.json"
      "$BIN/rqload" -mode write -addr "$LEADER" -batch "$b" -concurrency "$c" \
        -duration "$DURATION" -warmup "$WARMUP" -id-start "$id_start" \
        -label "write-b${b}-c${c}-r${r}" -summary "$out" >/dev/null 2>&1
      if [ ! -s "$out" ]; then echo "FAILED b=$b c=$c r=$r"; fi
      printf "b=%-3s c=%-2s r=%s  " "$b" "$c" "$r"
      jq -r '"stmt/s=\(.statements_per_sec) p50=\(.latency.p50_us)us p99=\(.latency.p99_us)us errs=\(.errors)"' "$out" 2>/dev/null || echo "no-summary"
    done
  done
done

echo "=== aggregate (median over runs) ==="
python3 - <<'PY'
import json, glob, statistics
res='/root/rqlite-course/results/w1/write'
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
