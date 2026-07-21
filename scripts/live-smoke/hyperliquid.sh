#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

timeout "${HYPERLIQUID_SMOKE_TIMEOUT:-120}s" \
  cargo run -p ccxt-exchanges --example routed_live_smoke -- hyperliquid

echo "PASS HyperLiquid live ticker/trades/order-book smoke"
