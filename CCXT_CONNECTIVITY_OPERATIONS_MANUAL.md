# CCXT Connectivity Operations Manual

## 1. Initial setup

```bash
cd /home/charl/dev/ccxt-sonic-rust

export CCXT_CONNECTIVITY_CONFIG="$PWD/config/connectivity.toml"
export CCXT_CONNECTIVITY_MODE=managed
export CCXT_NETWORK_SCOPE="direct-isp-v1"
```

Use a different non-secret scope when the egress path changes:

```bash
# VPN off
export CCXT_NETWORK_SCOPE="direct-isp-v1"

# VPN on
export CCXT_NETWORK_SCOPE="vpn-provider-region-v1"
```

This prevents IP history learned through one route from being reused through another.

## 2. Inspect effective status

```bash
./scripts/live-smoke/connectivity-status.sh
```

Each line reports connector ID, effective enable state, policy, network scope, endpoint, and private
cache path.

## 3. Enable or disable venues independently

For the current shell/process:

```bash
export CCXT_CONNECTOR_BINANCE_SPOT_PUBLIC=on
export CCXT_CONNECTOR_OKX_PUBLIC=off
export CCXT_CONNECTOR_BYBIT_PUBLIC=off
export CCXT_CONNECTOR_BITGET_PUBLIC=off
export CCXT_CONNECTOR_HYPERLIQUID_PUBLIC=on
```

Accepted on values are `1`, `true`, `on`, `yes`, and `enabled`. Every other explicit value is off.

The helper can wrap one command:

```bash
./scripts/live-smoke/venue-connectivity.sh binance on -- \
  ./scripts/live-smoke/routed-venues.sh binance

./scripts/live-smoke/venue-connectivity.sh okx off
```

For a persistent default, edit only the connector's `enabled` value in
`config/connectivity.toml`, then restart the process.

## 4. Binance public endpoint smoke test

VPN off:

```bash
export CCXT_NETWORK_SCOPE="direct-isp-v1"
export RUST_LOG="ccxt_connectivity=info,ccxt_core=info"

timeout 180s ./scripts/live-smoke/binance-ab.sh 2>&1 | \
  tee artifacts/binance-public-direct.log
```

VPN on:

```bash
export CCXT_NETWORK_SCOPE="vpn-provider-region-v1"

timeout 180s ./scripts/live-smoke/binance-ab.sh 2>&1 | \
  tee artifacts/binance-public-vpn.log
```

The URI must begin with:

```text
AB_URI=wss://stream.binance.com:9443/stream?streams=
```

A full A/B pass ends with:

```text
RESULT_DIRECT=succeeded
RESULT_SHARED=succeeded
RESULT=both-succeeded SAME_URI=true
```

The diagnostic now runs both cases even if the direct case fails. This distinguishes a legacy path
failure from managed fallback behavior.

## 5. Full Binance routed fan-out

```bash
BINANCE_ROUTED_TIMEOUT=180 \
  ./scripts/live-smoke/binance-routed.sh 2>&1 | \
  tee artifacts/binance-routed-public.log
```

Required health values:

```text
unknown_frames=0
ingress_saturation=0
readiness=MarketDataFlowing
```

The test covers BTC/ETH trades, tickers, duplicate BTC ticker subscribers, one-second klines, BTC
depth, one physical reader, and bounded shutdown.

## 6. Test venues separately

```bash
./scripts/live-smoke/routed-venues.sh binance
./scripts/live-smoke/routed-venues.sh okx
./scripts/live-smoke/routed-venues.sh bybit
./scripts/live-smoke/routed-venues.sh bitget
./scripts/live-smoke/routed-venues.sh hyperliquid
```

Run blocked venues with the VPN and a VPN-specific network scope. Do not reuse `direct-isp-v1` while
the VPN is active.

The interactive raw-parser dashboard also uses managed connectivity:

```bash
./scripts/live-smoke/binance-ui.sh btcusdt
```

## 7. Read connectivity telemetry

```bash
export RUST_LOG="ccxt_connectivity=info,ccxt_core=info"
./scripts/live-smoke/routed-venues.sh binance
```

Important events:

- `StageStarted`: a resolver/route stage began;
- `ResolutionSucceeded` / `ResolutionFailed`;
- `CachedCandidatesUsed`;
- `TcpConnected` and `TlsConnected`;
- `ProtocolReady`: first valid frame/heartbeat promoted the IP;
- `AttemptFailed`;
- `FallbackActivated`;
- `StageSkippedCircuitOpen`;
- `ConnectionExhausted`.

## 8. Inspect isolated IP caches

```bash
find state/connectivity -maxdepth 1 -type f -name '*.json' -print

jq . state/connectivity/binance-spot-public.json
jq . state/connectivity/okx-public.json
```

The files contain addresses and health timing only. They must not contain credentials, cookies,
tokens, or subscription payloads.

To retire one venue's learned history without affecting the others, move only that file:

```bash
mkdir -p artifacts/connectivity-cache-backups
mv state/connectivity/binance-spot-public.json \
  "artifacts/connectivity-cache-backups/binance-spot-public-$(date -u +%Y%m%dT%H%M%SZ).json"
```

Restart the process afterward. The cache is recreated from DNS results.

## 9. Resolver policy changes

The default chain is:

```text
direct-system
direct-cloudflare-doh
direct-google-doh
direct-quad9-dot
```

Reorder or remove stages under `[policies.resilient_public]`. Never replace a venue hostname with an
IP in a WebSocket URL or TLS server name. Bootstrap IPs are only for reaching encrypted resolvers.

Validate every configuration change:

```bash
cargo test -p ccxt-connectivity
./scripts/live-smoke/connectivity-status.sh
```

## 10. Rollback

To bypass managed DNS/cache/dialing while retaining the code and cache files:

```bash
export CCXT_CONNECTIVITY_MODE=legacy
```

Restart the process. Restore managed behavior with:

```bash
export CCXT_CONNECTIVITY_MODE=managed
```

Rollback never changes TLS hostname verification.

## 11. Failure interpretation

| Last successful stage | Likely fault |
|---|---|
| no DNS result | resolver path/configuration |
| DNS only | TCP routing/firewall |
| TCP only | TLS/SNI/certificate/path block |
| TLS only | WebSocket HTTP upgrade/path block |
| HTTP 101 only | reader/subscription/readiness |
| raw frame only | JSON classification/route key |
| routed frame, no shutdown | lifecycle cancellation |

If every resolver reaches TCP but every stage times out in TLS, DNS fallback is operating correctly;
the remaining failure is the venue TLS network path. Use a permitted VPN/proxy route or a network
where that production hostname is reachable.
