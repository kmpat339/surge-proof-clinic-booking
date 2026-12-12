#!/usr/bin/env bash
# The in-process experiments (escrow staleness, clock skew), on Linux/macOS/WSL.
#   raft/scripts/exp/run-local.sh && python3 raft/scripts/exp/analyze.py raft/results/local
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
cd "$ROOT"
EXP_OUT="$ROOT/raft/results/local" go test ./raft/client -run 'TestExp' -v -count=1 -timeout 60m
echo "CSV files in raft/results/local; now: python3 raft/scripts/exp/analyze.py raft/results/local"
