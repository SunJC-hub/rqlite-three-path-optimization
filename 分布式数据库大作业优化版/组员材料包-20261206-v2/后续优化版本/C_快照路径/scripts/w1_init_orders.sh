#!/usr/bin/env bash
set -euo pipefail
# W1: initialize the experiment schema on the leader.

LEADER=http://127.0.0.1:4001
RES=/root/rqlite-course/results/w1
mkdir -p "$RES"

echo "=== create schema ==="
curl -sf -XPOST "$LEADER/db/execute" -H 'Content-Type: application/json' -d '[
 "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)",
 "CREATE INDEX IF NOT EXISTS idx_orders_user ON orders(user_id)",
 "CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status)"
]' | tee "$RES/schema-create.json" | jq -c '.results' 

echo "=== verify schema ==="
curl -sf -XPOST "$LEADER/db/query" -H 'Content-Type: application/json' -d '["SELECT name, sql FROM sqlite_master WHERE type=\"table\" AND name=\"orders\""]' | tee "$RES/schema-verify.json" | jq -c '.results'

echo "=== clear old rows (fresh dataset) ==="
curl -sf -XPOST "$LEADER/db/execute" -H 'Content-Type: application/json' -d '["DELETE FROM orders"]' >/dev/null || true
curl -sf -G "$LEADER/db/query" --data-urlencode 'q=SELECT COUNT(*) AS n FROM orders' | tee "$RES/count-after-clear.json" | jq -c '.results'
