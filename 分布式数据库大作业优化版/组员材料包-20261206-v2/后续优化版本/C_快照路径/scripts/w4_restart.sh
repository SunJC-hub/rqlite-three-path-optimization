#!/usr/bin/env bash
# 干净重启集群 + 重建 harness + 验证（交接文档 1.2/1.3）
set -uo pipefail
source /etc/profile.d/go.sh

echo "=== 1) stop old cluster ==="
bash '/mnt/d/大作业/分布式数据库大作业/scripts/w0_cluster_down.sh' 2>&1 | tail -3
sleep 1

echo "=== 2) start fresh cluster (autosnap off) ==="
DISABLE_AUTOSNAP=1 RQLITE_DATA_ROOT=/data/rqlite-course \
  bash '/mnt/d/大作业/分布式数据库大作业/scripts/w1_cluster_up_ssd.sh' 2>&1 | tail -20

echo "=== 3) rebuild harness ==="
bash '/mnt/d/大作业/分布式数据库大作业/scripts/w1_sync_harness.sh' 2>&1 | tail -10

echo "=== 4) verify ==="
for p in 4001 4003 4005 4007 4009; do
  printf '%s: ' "$p"
  curl -s --max-time 2 "http://127.0.0.1:${p}/status" | jq -r '.store.raft.state + " commit=" + ((.store.raft.commit_index//0)|tostring)' 2>/dev/null || echo DOWN
done
echo "--- leader ---"
curl -s http://127.0.0.1:4001/leader 2>/dev/null | jq -c '.'
echo "--- readyz ---"
curl -s -o /dev/null -w 'readyz=%{http_code}\n' http://127.0.0.1:4001/readyz
echo "--- bin ---"
ls -la /root/rqlite-course/bin | tail -8
echo "--- data ---"
du -sh /data/rqlite-course
