#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
script_dir="${repo_root}/scripts/live-smoke"
export CCXT_CONNECTIVITY_CONFIG="${CCXT_CONNECTIVITY_CONFIG:-${repo_root}/config/connectivity.toml}"
run_id="$(date -u +%Y%m%dT%H%M%SZ)"
log_dir="${LIVE_SMOKE_LOG_DIR:-${repo_root}/artifacts/live-smoke/${run_id}}"
mkdir -p "${log_dir}"

run_gate() {
  local name="$1"
  shift
  echo "START gate=${name} log=${log_dir}/${name}.log"
  if "$@" 2>&1 | tee "${log_dir}/${name}.log"; then
    echo "PASS gate=${name}"
  else
    local status=${PIPESTATUS[0]}
    echo "FAIL gate=${name} exit=${status}" | tee -a "${log_dir}/${name}.log"
    return "${status}"
  fi
}

failures=0
run_gate preflight "${script_dir}/preflight.sh" || failures=$((failures + 1))
run_gate deterministic "${script_dir}/deterministic.sh" || failures=$((failures + 1))
run_gate binance "${script_dir}/binance.sh" || failures=$((failures + 1))
run_gate binance_ab "${script_dir}/binance-ab.sh" || failures=$((failures + 1))
run_gate routed_venues "${script_dir}/routed-venues.sh" all || failures=$((failures + 1))

echo "NOTE candle routes are not implemented by the current OKX/Bybit/Bitget/HyperLiquid WsExchange adapters."
echo "NOTE controlled reconnect injection and production ack correlation remain separate open gates."
if ((failures > 0)); then
  echo "FAIL live smoke failures=${failures} log_dir=${log_dir}"
  exit 1
fi
echo "PASS all available five-venue pipeline smoke gates log_dir=${log_dir}"
