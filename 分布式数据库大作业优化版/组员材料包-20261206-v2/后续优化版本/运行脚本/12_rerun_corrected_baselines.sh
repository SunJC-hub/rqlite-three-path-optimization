#!/usr/bin/env bash
set -euo pipefail
source /etc/profile.d/go.sh
DIR="$(cd "$(dirname "$0")" && pwd)"
python3 "$DIR/w2_corrected_run.py"
