# Axiora Connectivity — SOTA Reference Package

This package turns the successful Binance-specific DNS-over-HTTPS workaround into a shared,
policy-driven connectivity substrate for every Axiora venue connector.

## What is implemented

- per-connector named connection policies;
- ordered fallback stages;
- direct TCP routing;
- system DNS and static resolver backends;
- Hickory-backed DoH, DoT and DoQ profiles, with optional DoH3;
- bootstrap IPs for encrypted resolvers;
- persistent, route- and network-scoped address history;
- DNS TTL-aware freshness;
- stale-while-revalidate and bounded stale-if-error;
- promotion of an IP only after full venue protocol readiness;
- EWMA latency and success/failure ranking;
- rapid reconnect using last-known-good IPs while DNS refresh runs concurrently;
- dual-stack staggered connection racing;
- circuit breakers and bounded retry/fallback;
- TLS SNI/certificate verification against the original hostname;
- venue-specific `ProtocolSessionFactory` integration seam;
- structured telemetry events;
- configuration validation and atomic cache persistence.

## Deliberately explicit extension points

`http_connect` and `socks5` routes are represented in configuration but not silently emulated.
Activating them in this reference package returns `FailureClass::Unsupported`. Implement them as
separate route adapters, with secret injection, proxy authentication and independent health state.

## Axiora placement

Recommended target:

```text
crates/axiora-connectivity/     # this crate
crates/axiora-config/           # loads and validates ConnectivityConfig
crates/axiora-stream/           # WS session factories + supervisor callbacks
crates/axiora-exec/             # REST/HTTP connector adapter
crates/axiora/                   # constructs one shared ConnectionEngine
```

## Important lifecycle rule

A TCP or TLS connection is not a successful venue connection. An IP is promoted only after the
connector has completed its WebSocket/HTTP handshake, authentication where applicable,
subscription acknowledgement and initial readiness checks.

## Files

- `docs/AXIORA_CONNECTIVITY_ENGINEERING_SPEC.md` — normative engineering specification.
- `docs/AXIORA_INTEGRATION_HANDOVER.md` — implementation and migration handover.
- `examples/connectivity.toml` — global profiles plus per-connector policies.
- `src/` — reference Rust implementation.

## Validation status

The TOML example and artifact structure were validated in the generation environment. The Rust
source was not compiled there because no Rust toolchain was installed and the current Axiora source
archive was not available in the active runtime. Treat this as a high-fidelity reference branch:
run the gates in the integration handover after placing it in the actual workspace.
