#!/usr/bin/env bash
set -uo pipefail
# Prepare the dedicated SSD data disk (VHDX on C:, attached by Windows as a block device)
# and mount it at /data.

RES=/root/rqlite-course/results/w0/ssd
mkdir -p "$RES"

echo "=== block devices ===" | tee "$RES/ssd-setup.txt"
lsblk | tee -a "$RES/ssd-setup.txt"

DEV=$(blkid -L rqlite-data 2>/dev/null || true)
if [ -z "$DEV" ]; then
  # Find the dedicated 40G data disk: a whole disk, no mountpoint, no partitions,
  # size between 20G and 100G (excludes the 1TB WSL root disk /dev/sdd).
  for cand in /dev/sd*; do
    [ -b "$cand" ] || continue
    typ=$(lsblk -dno TYPE "$cand" 2>/dev/null)
    [ "$typ" = "disk" ] || continue
    size=$(lsblk -bdno SIZE "$cand" 2>/dev/null || echo 0)
    mp=$(lsblk -dno MOUNTPOINT "$cand" 2>/dev/null)
    [ -z "$mp" ] || continue
    parts=$(lsblk -no TYPE "$cand" 2>/dev/null | grep -c '^part$' || true)
    [ "${parts:-0}" -eq 0 ] || continue
    if [ "$size" -gt 20000000000 ] && [ "$size" -lt 100000000000 ]; then
      DEV="$cand"
      break
    fi
  done
  if [ -z "$DEV" ]; then
    echo "ERROR: SSD VHD device not found; mount the VHD from Windows first" | tee -a "$RES/ssd-setup.txt"
    exit 1
  fi
  echo "formatting $DEV ($(lsblk -dno SIZE "$DEV")) as ext4 (label=rqlite-data)" | tee -a "$RES/ssd-setup.txt"
  mkfs.ext4 -F -q -L rqlite-data "$DEV" >/dev/null
fi

mkdir -p /data
if ! mountpoint -q /data; then
  mount LABEL=rqlite-data /data
fi
mkdir -p /data/rqlite-course
echo "=== /data mounted ===" | tee -a "$RES/ssd-setup.txt"
df -h /data | tee -a "$RES/ssd-setup.txt"
mount | grep ' /data ' | tee -a "$RES/ssd-setup.txt"

echo "=== fsync microbench on SSD VHD (/data) ===" | tee -a "$RES/ssd-setup.txt"
python3 - <<'PY' | tee -a "$RES/ssd-fsync.txt"
import os, time, statistics
path='/data/fsync-test.dat'
lat=[]
for i in range(100):
    fd=os.open(path, os.O_CREAT|os.O_WRONLY|os.O_APPEND, 0o644)
    t0=time.perf_counter(); os.write(fd,b'x'*4096); os.fsync(fd); lat.append((time.perf_counter()-t0)*1000); os.close(fd)
print('ssd-vhdx fsync ms: n=%d median=%.3f p95=%.3f max=%.3f' % (len(lat), statistics.median(lat), sorted(lat)[int(len(lat)*.95)], max(lat)))
os.remove(path)
PY

fio --name=ssd-fsync --filename=/data/fio.dat --size=16m --rw=write --bs=4k \
  --fsync=1 --numjobs=1 --runtime=10 --time_based --group_reporting \
  --output-format=normal >"$RES/ssd-fio.txt" 2>&1 || true
grep -E 'iops|lat \(msec\)' "$RES/ssd-fio.txt" | head -3 | tee -a "$RES/ssd-setup.txt"
rm -f /data/fio.dat
echo "=== SSD setup done ==="
