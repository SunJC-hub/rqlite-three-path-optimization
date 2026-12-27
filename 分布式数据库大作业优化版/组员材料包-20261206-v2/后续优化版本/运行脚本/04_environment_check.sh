#!/usr/bin/env bash
set -euo pipefail
echo "date=$(date -Is)"
nproc
free -m
uname -a
findmnt /data
lsblk -o NAME,SIZE,FSTYPE,LABEL,MOUNTPOINTS
sysctl kernel.kptr_restrict kernel.perf_event_paranoid
/usr/local/go/bin/go version
/usr/local/go/bin/go env GOPROXY GOSUMDB GOTOOLCHAIN
fio --version
sqlite3 --version
bpftrace --version
/root/rqlite-replay-20261215/bin/rqlited -version
sha256sum /root/rqlite-replay-20261215/bin/{rqlited,rqload,rqrouter-*}
[ "$(nproc)" = 12 ]
[ "$(findmnt -n -o LABEL /data)" = rqlite-data ]
awk '/SwapTotal/{if ($2 != 4194304) exit 1}' /proc/meminfo
echo ENV_CHECK_OK
