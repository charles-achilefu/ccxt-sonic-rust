# CCXT Connectivity Integration Report

Date: 2026-07-21  
Scope: public WebSocket transport for Binance, OKX, Bybit, Bitget, and HyperLiquid

## Outcome

The routed WebSocket path now has a shared, policy-driven connectivity substrate derived from the
Axiora reference package. Binance production traffic no longer defaults to
`data-stream.binance.vision`; it uses the original ccxt-rust Spot public endpoint:

```text
wss://stream.binance.com:9443
```

Combined-stream paths are rendered as:

```text
wss://stream.binance.com:9443/stream?streams=...
```

The five venues are independently configurable and maintain separate address-book files, circuit
state, resolver-stage state, cache keys, and on/off controls.

## Architecture

`ccxt-connectivity` owns:

- system DNS, static DNS, DoH, DoT, DoQ, and optional DoH3 resolver profiles;
- ordered per-connector fallback policies;
- IPv4/IPv6 staggered dialing;
- TCP and hostname-preserving TLS establishment;
- TTL-aware fresh, stale-while-revalidate, stale-if-error, and hard-expiry behavior;
- per-connector persisted IP ranking and last-known-good reuse;
- circuit breakers, retry budgets, backoff, failure classification, and telemetry;
- connector enable/disable decisions.

`ccxt-core::WsClient` continues to own:

- WebSocket upgrade;
- one physical reader and writer;
- subscription replay;
- Sonic JSON validation and parsing;
- bounded inbound delivery;
- connection epochs, reconnects, heartbeat, and shutdown.

Venue modules continue to own subscription formats, route keys, parsers, order-book state, and
sequence recovery. The router and order-book assemblers were not replaced.

## Readiness and cache promotion

An address is not promoted after DNS, TCP, TLS, or HTTP 101 alone. The connectivity engine returns a
one-shot readiness handle to `WsClient`. The physical reader promotes the selected IP only after a
valid JSON frame or heartbeat is received. Runtime reader failures are fed back to the connector's
private address book.

The cache isolation boundary is:

```text
network_scope + connector_id + endpoint_id + host + port + route_id
```

Explicit files are configured as:

```text
state/connectivity/binance-spot-public.json
state/connectivity/okx-public.json
state/connectivity/bybit-public.json
state/connectivity/bitget-public.json
state/connectivity/hyperliquid-public.json
```

These runtime files are Git-ignored.

## Connector bindings

| Connector | Endpoint | Default | Cache |
|---|---|---:|---|
| `binance.spot.public` | `stream.binance.com:9443` | on | `binance-spot-public.json` |
| `okx.public` | `ws.okx.com:8443` | on | `okx-public.json` |
| `bybit.public` | `stream.bybit.com:443` | on | `bybit-public.json` |
| `bitget.public` | `ws.bitget.com:443` | on | `bitget-public.json` |
| `hyperliquid.public` | `api.hyperliquid.xyz:443` | on | `hyperliquid-public.json` |

All use the `resilient_public` policy by default:

```text
system DNS -> Cloudflare DoH -> Google DoH -> Quad9 DoT
```

Fallback is bounded and limited to configured path-failure classes. Configuration, certificate, and
authentication failures do not weaken TLS or trigger indiscriminate route changes.

## TLS properties

- TCP connects to the selected cached/resolved IP.
- TLS SNI and certificate verification always use the original venue hostname.
- Resolver TLS uses its configured resolver hostname and bootstrap IPs.
- The workspace uses one rustls crypto provider (`aws-lc-rs`) to avoid process-level provider
  ambiguity with reqwest/tokio-tungstenite.

## Configuration and rollout controls

Primary configuration:

```text
config/connectivity.toml
```

Runtime controls:

```text
CCXT_CONNECTIVITY_CONFIG=/absolute/path/to/connectivity.toml
CCXT_CONNECTIVITY_MODE=managed|legacy
CCXT_NETWORK_SCOPE=<egress-scope>
CCXT_CONNECTOR_BINANCE_SPOT_PUBLIC=on|off
CCXT_CONNECTOR_OKX_PUBLIC=on|off
CCXT_CONNECTOR_BYBIT_PUBLIC=on|off
CCXT_CONNECTOR_BITGET_PUBLIC=on|off
CCXT_CONNECTOR_HYPERLIQUID_PUBLIC=on|off
```

When managed mode has no config file and no explicit `CCXT_CONNECTIVITY_CONFIG`, unmatched clients
retain the legacy connector path. When a configured connector is explicitly off, connection fails
closed with `FailureClass::Disabled`.

## Verification completed

- `cargo check --workspace --all-targets`: passed after integration.
- `cargo test -p ccxt-connectivity`: 9 tests passed.
- Five connector bindings and five unique cache files: passed.
- Binance endpoint/SNI test for `stream.binance.com:9443`: passed.
- Axiora circuit-breaker, family interleaving, cache promotion, and config tests: passed.
- Connectivity status command: passed and reported all five independent bindings.

Live observation on the current non-VPN path:

- system DNS and TCP to `stream.binance.com:9443` succeeded;
- direct TLS/WebSocket upgrade timed out;
- managed mode exhausted system, Cloudflare DoH, Google DoH, and Quad9 DoT with a final
  stage-specific `TlsHandshake` timeout;
- this is consistent with an egress/SNI/path block: changing DNS answers cannot repair a path that
  blocks TLS to the Binance production hostname.
- a managed HyperLiquid run completed DNS/TCP/TLS/WebSocket setup and delivered BTC/ETH ticker and
  book routes plus the duplicate subscriber; the separate full smoke gate remained red because the
  ETH trade sample timed out.

A VPN-on live pass is still required for the new Binance production endpoint. The previous
`.vision` success is not evidence for `stream.binance.com:9443`, because they are different hosts and
network policies.

## Deliberate boundaries

- The Ratatui raw-parser comparison now uses managed connectivity without moving transport work into
  its parser timers. The Criterion capture benchmark remains an explicit direct/raw baseline.
- REST pool integration is not included in this WebSocket repair.
- HTTP CONNECT and SOCKS5 remain typed, fail-closed extension points from the reference package.
- DNSSEC activation remains unsupported until trust-anchor behavior is separately validated.
- Network scope changes are operator supplied; automatic VPN/interface change detection is not
  implemented.
