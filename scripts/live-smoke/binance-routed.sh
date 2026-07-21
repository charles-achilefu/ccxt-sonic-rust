#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

export CCXT_CONNECTIVITY_CONFIG="${CCXT_CONNECTIVITY_CONFIG:-${repo_root}/config/connectivity.toml}"

echo "MODE=shared-routed"
timeout "${BINANCE_ROUTED_TIMEOUT:-120}s" \
  cargo run -p ccxt-exchanges --example routed_live_smoke -- binance
