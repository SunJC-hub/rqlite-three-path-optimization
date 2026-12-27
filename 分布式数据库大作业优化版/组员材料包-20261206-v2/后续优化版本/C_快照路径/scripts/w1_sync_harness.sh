#!/usr/bin/env bash
set -euo pipefail
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

SRC="/mnt/d/大作业/分布式数据库大作业/harness"
DST=/root/rqlite-course/bench
mkdir -p "$DST"
rm -rf "$DST"/*.go "$DST"/go.mod 2>/dev/null || true
cp -a "$SRC"/. "$DST"/

cd "$DST"
export CGO_ENABLED=0
go build -o /root/rqlite-course/bin/rqload .
go build -tags rqadapt -o /root/rqlite-course/bin/rqadapt .
go build -tags rqrouter -o /root/rqlite-course/bin/rqrouter .
go build -tags rqsnap -o /root/rqlite-course/bin/rqsnap .
ls -lh /root/rqlite-course/bin/rqload /root/rqlite-course/bin/rqadapt /root/rqlite-course/bin/rqrouter /root/rqlite-course/bin/rqsnap
