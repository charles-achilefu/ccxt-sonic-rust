#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

echo "MODE=raw-parser-baseline"

export KLINE_CAPTURE_MESSAGES="${KLINE_CAPTURE_MESSAGES:-30}"
export KLINE_CAPTURE_TIMEOUT_SECS="${KLINE_CAPTURE_TIMEOUT_SECS:-90}"

timeout "${BINANCE_SMOKE_TIMEOUT:-180}s" \
  cargo bench --bench binance_kline_1s_top10

echo "PASS Binance live capture + Sonic/Serde parse comparison"
