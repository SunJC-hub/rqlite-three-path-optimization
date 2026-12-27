#!/usr/bin/env bash
set -uo pipefail

# W0: stop the local rqlite cluster started by w0_cluster_up.sh
pkill -f '/root/rqlite-course/bin/rqlited' 2>/dev/null || true
sleep 1
pgrep -af '/root/rqlite-course/bin/rqlited' || echo "no rqlited processes"
