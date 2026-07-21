#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

export CCXT_CONNECTIVITY_CONFIG="${CCXT_CONNECTIVITY_CONFIG:-${repo_root}/config/connectivity.toml}"

exec cargo run -p ccxt-diagnostics -- binance-ab \
  --endpoint-profile "${BINANCE_ENDPOINT_PROFILE:-spot}" \
  --symbol "${BINANCE_SYMBOL:-btcusdt}" \
  --streams "${BINANCE_AB_STREAMS:-aggTrade,kline_1s}"
