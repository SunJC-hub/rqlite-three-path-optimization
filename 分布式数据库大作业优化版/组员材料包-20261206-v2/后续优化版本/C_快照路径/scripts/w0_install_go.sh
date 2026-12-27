#!/usr/bin/env bash
set -euo pipefail

# W0: install the latest stable Go toolchain (from go.dev, reachable from WSL)
ver=$(curl -fsSL 'https://go.dev/dl/?mode=json' | jq -r '.[0].version')
echo "latest go version: ${ver}"

cd /tmp
wget -q "https://go.dev/dl/${ver}.linux-amd64.tar.gz" -O go.tar.gz
ls -lh go.tar.gz

rm -rf /usr/local/go
tar -C /usr/local -xzf go.tar.gz
ln -sf /usr/local/go/bin/go /usr/local/bin/go
ln -sf /usr/local/go/bin/gofmt /usr/local/bin/gofmt

# persist environment for login shells and non-interactive bash -lc
cat > /etc/profile.d/go.sh <<'EOF'
export PATH=$PATH:/usr/local/go/bin
export GOPROXY=https://goproxy.cn,direct
export GOSUMDB=off
export GOTOOLCHAIN=local
EOF
chmod 644 /etc/profile.d/go.sh
# shellcheck disable=SC1091
source /etc/profile.d/go.sh

go version
go env GOPROXY GOSUMDB GOTOOLCHAIN
