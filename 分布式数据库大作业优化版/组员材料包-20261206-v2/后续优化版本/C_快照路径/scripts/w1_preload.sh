#!/usr/bin/env bash
set -uo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

PROJ=/root/rqlite-course
BIN="$PROJ/bin"
RES="$PROJ/results/w1"
mkdir -p "$RES/preload"

ROWS="${ROWS:-100000}"
BATCH="${BATCH:-256}"
CONC="${CONC:-4}"
LEADER="${LEADER:-127.0.0.1:4001}"

echo "=== preload ${ROWS} rows (batch=${BATCH}, concurrency=${CONC}) ==="
"$BIN/rqload" -mode preload -addr "$LEADER" -rows "$ROWS" -batch "$BATCH" -concurrency "$CONC" \
  -summary "$RES/preload/preload-${ROWS}-b${BATCH}-c${CONC}.json" -progress 10000 2>&1 | tail -20

echo "=== verify counts (leader + replica) ==="
curl -sf -G "http://$LEADER/db/query" --data-urlencode 'q=SELECT COUNT(*) AS n, MIN(id) AS mn, MAX(id) AS mx FROM orders' | tee "$RES/preload/count-leader.json" | jq -c '.results'
curl -sf -G 'http://127.0.0.1:4007/db/query?level=none&freshness=2s' --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | tee "$RES/preload/count-replica.json" | jq -c '.results'
