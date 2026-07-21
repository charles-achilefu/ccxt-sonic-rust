#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

exec cargo run --release -p ccxt-binance-ws-bench --features ui -- "${1:-btcusdt}"
