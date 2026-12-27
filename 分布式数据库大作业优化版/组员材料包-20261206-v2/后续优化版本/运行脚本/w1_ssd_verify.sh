#!/usr/bin/env bash
set -euo pipefail
RES=/root/rqlite-replay-20261215/results/w0/ssd
mkdir -p "$RES" /data/rqlite-replay-20261215/probe
findmnt /data | tee "$RES/ssd-setup.txt"
echo "=== fsync microbench on SSD VHD (/data) ===" | tee -a "$RES/ssd-setup.txt"
python3 - <<'PY' | tee -a "$RES/ssd-fsync.txt"
import os, time, statistics
path='/data/rqlite-replay-20261215/probe/fsync-test.dat'
lat=[]
for i in range(100):
    fd=os.open(path, os.O_CREAT|os.O_WRONLY|os.O_APPEND, 0o644)
    t0=time.perf_counter(); os.write(fd,b'x'*4096); os.fsync(fd); lat.append((time.perf_counter()-t0)*1000); os.close(fd)
print('ssd-vhdx fsync ms: n=%d median=%.3f p95=%.3f max=%.3f' % (len(lat), statistics.median(lat), sorted(lat)[int(len(lat)*.95)], max(lat)))
os.remove(path)
PY

fio --name=ssd-fsync --filename=/data/rqlite-replay-20261215/probe/fio.dat --size=16m --rw=write --bs=4k \
  --fsync=1 --numjobs=1 --runtime=10 --time_based --group_reporting \
  --output-format=normal >"$RES/ssd-fio.txt" 2>&1 || true
grep -E 'iops|lat \(msec\)' "$RES/ssd-fio.txt" | head -3 | tee -a "$RES/ssd-setup.txt"
rm -f /data/rqlite-replay-20261215/probe/fio.dat
echo "=== SSD setup done ==="
