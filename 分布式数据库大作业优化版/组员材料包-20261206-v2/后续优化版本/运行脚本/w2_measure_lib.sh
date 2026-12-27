#!/usr/bin/env bash
MEASURE_SCRIPTS="$PROJ/scripts"
BASE=${RQLITE_HTTP_BASE_PORT:-4001}
PORTS_ALL=("$BASE" "$((BASE+2))" "$((BASE+4))" "$((BASE+6))" "$((BASE+8))")
wal_capture(){ python3 "$MEASURE_SCRIPTS/w2_capture_wal.py" "$ROOT" "$1"; }
queue_drain(){
 curl -sf --max-time 35 -XPOST "http://$LEADER/db/execute?queue&wait&timeout=30s" -H 'Content-Type: application/json' -d '["SELECT 1"]' >"$1"
 jq -e 'has("sequence_number") and (has("error")|not)' "$1" >/dev/null
}
trace_fdatasync(){
 local state; state=$(curl -sf "http://$LEADER/status" | jq -r '.store.raft.state')
 [ "$state" = Leader ] || { echo "node1 is not Leader" >&2; return 1; }
 local inode; inode=$(stat -Lc %i "/proc/$LEADER_PID/ns/pid")
 timeout 18 bpftrace "$MEASURE_SCRIPTS/w2_fdatasync.bt" "$LEADER_PID" "$inode"
}
