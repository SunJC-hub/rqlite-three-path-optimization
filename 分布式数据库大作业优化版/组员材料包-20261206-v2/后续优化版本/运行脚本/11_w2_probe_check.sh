#!/usr/bin/env bash
set -euo pipefail
source /etc/profile.d/go.sh
mkdir -p /data
mountpoint -q /data || mount LABEL=rqlite-data /data
mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true
bpftrace -e 'BEGIN { $t=curtask->group_leader; printf("kernel_pid=%d level=%d n0=%d n1=%d n2=%d\n",pid,$t->thread_pid->level,$t->thread_pid->numbers[0].nr,$t->thread_pid->numbers[1].nr,$t->thread_pid->numbers[2].nr); exit(); }' &
p=$!; echo "bpftrace distro pid=$p"; wait "$p"
