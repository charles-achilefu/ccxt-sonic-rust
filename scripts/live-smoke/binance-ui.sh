#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

export CCXT_CONNECTIVITY_CONFIG="${CCXT_CONNECTIVITY_CONFIG:-${repo_root}/config/connectivity.toml}"
echo "MODE=raw-parser-baseline CONNECTIVITY=managed"
exec cargo run --release -p ccxt-binance-ws-bench --features ui -- "${1:-btcusdt}"
