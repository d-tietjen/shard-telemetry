#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

python3 scripts/check-bincode-dependency.py

if grep -R -n -E --include='*.rs' '\bbincode\b' src; then
  echo "bincode must not be used directly by ShardTelemetry" >&2
  exit 1
fi

echo "RUSTSEC-2025-0141 remains confined to the approved promql-parser 0.11.1 graph"
