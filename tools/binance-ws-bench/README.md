# Binance WebSocket benchmark dashboard

An opt-in live terminal utility for comparing native `sonic_rs::Value` parsing
with `serde_json::Value` on public Binance `aggTrade` and one-minute kline
streams. It is isolated from the production crates; Ratatui and Crossterm are
compiled only when the `ui` feature is explicitly enabled.

```bash
cargo run --release -p ccxt-binance-ws-bench \
  --features ui -- btcusdt
```

The optional positional argument accepts forms such as `BTC/USDT`, `BTC-USDT`,
or `btcusdt`. Set `BINANCE_WS_ENDPOINT` to override the original ccxt-rust
public endpoint (`wss://stream.binance.com:9443`). The raw parser comparison
uses the shared managed DNS/DoH/TCP/TLS substrate when
`CCXT_CONNECTIVITY_CONFIG` is set, while keeping parser timings outside that
transport work. Press `q`, `Esc`, or Ctrl-C to exit.

The dashboard includes:

- live message throughput and connection health;
- native Sonic and Serde last/mean/p50/p95/p99 parse latency;
- per-feed Sonic speedup and rolling latency sparklines;
- exchange-event-to-local-receive latency;
- parser, compatibility-conversion, and value-mismatch counters;
- the latest trade and kline values.

Parser order alternates on each message to reduce first-run bias. The Sonic
timer covers parsing bytes into `sonic_rs::Value`. Conversion to
`serde_json::Value` for equality checking and display happens after the timer.
This is a live observational tool; use the deterministic Criterion benchmarks
for reproducible comparisons.
