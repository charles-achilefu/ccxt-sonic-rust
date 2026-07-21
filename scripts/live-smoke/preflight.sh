#!/usr/bin/env bash
set -Eeuo pipefail

endpoints=(
  data-stream.binance.vision:443
  ws.okx.com:8443
  stream.bybit.com:443
  ws.bitget.com:443
  api.hyperliquid.xyz:443
)

failures=0
for endpoint in "${endpoints[@]}"; do
  host="${endpoint%:*}"
  echo "PREFLIGHT endpoint=${endpoint}"
  if ! getent ahosts "${host}" | head -n 1; then
    echo "FAIL dns host=${host}"
    failures=$((failures + 1))
    continue
  fi
  if ! timeout 15s openssl s_client \
    -connect "${endpoint}" \
    -servername "${host}" \
    -brief </dev/null; then
    echo "FAIL tls endpoint=${endpoint}"
    failures=$((failures + 1))
  fi
done

if ((failures > 0)); then
  echo "FAIL preflight failures=${failures}"
  exit 1
fi
echo "PASS preflight"
