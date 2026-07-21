#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

venue="${1:?usage: venue-connectivity.sh <binance|okx|bybit|bitget|hyperliquid> <on|off> [-- command ...]}"
state="${2:?state must be on or off}"
case "${venue}" in
  binance) variable="CCXT_CONNECTOR_BINANCE_SPOT_PUBLIC" ;;
  okx) variable="CCXT_CONNECTOR_OKX_PUBLIC" ;;
  bybit) variable="CCXT_CONNECTOR_BYBIT_PUBLIC" ;;
  bitget) variable="CCXT_CONNECTOR_BITGET_PUBLIC" ;;
  hyperliquid) variable="CCXT_CONNECTOR_HYPERLIQUID_PUBLIC" ;;
  *) echo "unknown venue: ${venue}" >&2; exit 2 ;;
esac
case "${state}" in
  on) value="on" ;;
  off) value="off" ;;
  *) echo "state must be on or off" >&2; exit 2 ;;
esac

export CCXT_CONNECTIVITY_CONFIG="${CCXT_CONNECTIVITY_CONFIG:-${repo_root}/config/connectivity.toml}"
export "${variable}=${value}"
echo "VENUE=${venue} ${variable}=${value}"

shift 2
if [[ "${1:-}" == "--" ]]; then
  shift
fi
if (($# == 0)); then
  exec "${repo_root}/scripts/live-smoke/connectivity-status.sh"
fi
exec "$@"
