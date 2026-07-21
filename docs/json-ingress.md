# Sonic-native JSON ingress and project integration

REST and WebSocket payloads for Binance, OKX, Bybit, Bitget, and Hyperliquid use
`ccxt_core::json::JsonValue` (`sonic_rs::Value`) throughout the internal ingress
and normalization path.

```text
REST response bytes ─┐
                     ├─> checked Sonic parse -> venue parser -> typed model
WebSocket frame bytes ┘                              └─> Serde raw `info` at egress
```

HTTP native methods (`fetch_native`, `get_native`, `post_native`, `put_native`,
and `delete_native`) return an `HttpResponse` whose status, headers, and body are
separate. JSON bodies are parsed once from bounded response bytes. The legacy
HTTP methods call the native methods and convert only their final result.

`WsClient::receive` dequeues a Sonic value. `receive_legacy` is the explicit raw
Serde compatibility path. Venue routing channels also carry Sonic values; text
and binary frames are parsed directly from bytes after size and depth checks.

## Add the library to a project

Until this branch is released as a crate version, consume it from Git and pin a
commit in production:

```toml
[dependencies]
ccxt-core = { git = "https://github.com/charles-achilefu/ccxt-sonic-rust", branch = "agent/sonic-native-ingress-five-venues", features = ["rustls-tls", "websocket"] }
ccxt-exchanges = { git = "https://github.com/charles-achilefu/ccxt-sonic-rust", branch = "agent/sonic-native-ingress-five-venues", features = ["rustls-tls", "websocket"] }
sonic-rs = "0.5.8"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Replace `branch = ...` with `rev = "<reviewed-commit-sha>"` for a reproducible
deployment. After publication, use matching released versions of `ccxt-core`
and `ccxt-exchanges` instead. The direct `sonic-rs` dependency enables the
extension traits used in the raw JSON examples below; applications using only
typed exchange models can omit it.

The default features already select Rustls and WebSocket support. Select
`native-tls` instead of `rustls-tls` only when the host application requires the
platform TLS stack. The old `sonic-ingress` and `serde-ingress` feature names
are compatibility no-ops; ingress is always Sonic-native.

## Working with the canonical JSON type

Use the directional aliases instead of an unqualified `Value` in code that
handles both network responses and request bodies:

```rust
use ccxt_core::json::{JsonValue as IngressJsonValue, LegacyJsonValue};
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

fn exchange_code(value: &IngressJsonValue) -> Option<i64> {
    value.get("code").and_then(|code| code.as_i64())
}

fn public_raw_value(value: &IngressJsonValue) -> ccxt_core::Result<LegacyJsonValue> {
    // Do this only at a public or legacy egress boundary.
    ccxt_core::json::to_legacy(value)
}
```

`JsonValueTrait` supplies scalar accessors such as `as_str`, `as_i64`, and
`as_bool`. `JsonContainerTrait` supplies object and array access. Keep
`serde_json::Value` for outbound request bodies, signing inputs, and APIs whose
public contract explicitly returns legacy raw JSON.

## Native HTTP integration

Use the `*_native` methods when application code needs response metadata or
wants to remain on the Sonic hot path:

```rust,no_run
use ccxt_core::http_client::{HttpClient, HttpConfig, HttpResponseBody};
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

# async fn example() -> ccxt_core::Result<()> {
let client = HttpClient::new(HttpConfig::default())?;
let response = client
    .get_native("https://api.example.com/v1/ticker", None)
    .await?;

println!("status: {}", response.status);
if let Some(request_id) = response.headers.get("x-request-id") {
    println!("request id: {:?}", request_id);
}

match response.body {
    HttpResponseBody::Json(body) => {
        let symbol = body.get("symbol").and_then(|symbol| symbol.as_str());
        println!("symbol: {symbol:?}");
    }
    HttpResponseBody::Text(body) => println!("text response: {body}"),
    HttpResponseBody::Empty => println!("empty response"),
}
# Ok(())
# }
```

Native responses keep `status`, `headers`, and `body` separate. They do not add
a synthetic `responseHeaders` property to the JSON body. Existing `get`,
`post`, `put`, `delete`, and `fetch` methods remain compatibility wrappers that
return `serde_json::Value`; use those only where the legacy shape is required.

Outbound bodies passed to `post_native`, `put_native`, or `fetch_native` remain
`Option<serde_json::Value>`. This preserves serialized body and signing
behavior while making the response path Sonic-native.

## Native WebSocket integration

`WsClient::receive` is the canonical raw receiver:

```rust,no_run
use ccxt_core::ws_client::{WsClient, WsConfig};
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

# async fn example() -> ccxt_core::Result<()> {
let client = WsClient::new(WsConfig {
    url: "wss://stream.example.com/ws".to_owned(),
    ..WsConfig::default()
});
client.connect().await?;

while let Some(message) = client.receive().await {
    if let Some(event) = message.get("event").and_then(|event| event.as_str()) {
        println!("event: {event}");
    }
}
# Ok(())
# }
```

Use `receive_legacy().await?` only for an existing consumer that requires
`serde_json::Value`. Both text and binary frames are parsed directly into Sonic;
there is no intermediate UTF-8 `String` allocation on the JSON path.

### Why Binance raw subscription receivers still return Serde JSON

Binance has an additional fan-out layer: `MessageRouter` dispatches each Sonic
message through `SubscriptionManager` into per-stream Sonic channels. Those
channels feed typed parsers, order-book synchronization, caches, and multiple
subscribers without crossing into Serde.

The existing public `subscribe_ticker`, `subscribe_trades`,
`subscribe_orderbook`, and related raw methods already promise
`mpsc::Receiver<serde_json::Value>`. They preserve that public contract by
adapting the internal Sonic receiver with `into_legacy_receiver`:

```text
frame bytes -> Sonic router -> per-stream Receiver<sonic_rs::Value>
                                      |
                                      +-> typed/internal consumer (no conversion)
                                      +-> public raw receiver -> Serde conversion
```

Only callers choosing a legacy raw Binance subscription pay for the second JSON
tree. OKX, Bybit, Bitget, and Hyperliquid do not expose the same per-subscription
raw receiver contract; their native `receive` and typed watch paths remain
Sonic throughout.

## Migrating an existing integration

1. Replace assumptions that `WsClient::receive()` returns
   `serde_json::Value`; it now returns `ccxt_core::json::JsonValue`.
2. Import Sonic's `JsonValueTrait` and `JsonContainerTrait` where field access
   requires them.
3. Prefer native HTTP methods and inspect status and headers on `HttpResponse`.
4. Keep request construction and signed payload serialization on Serde JSON.
5. Convert with `json::to_legacy` only when handing raw JSON to a legacy/public
   interface. Do not serialize Sonic and parse the resulting bytes with Serde.
6. If a public model already contains an `info: serde_json::Value` field, treat
   that field as the compatibility boundary; normalized fields were extracted
   from Sonic first.

The five supported venues now follow the same inbound rule:

| Venue | REST ingress | WebSocket ingress | Outbound/signing |
|---|---|---|---|
| Binance | Sonic | Sonic internally; legacy raw receiver adapter | Serde JSON |
| OKX | Sonic | Sonic | Serde JSON |
| Bybit | Sonic | Sonic | Serde JSON |
| Bitget | Sonic | Sonic | Serde JSON |
| Hyperliquid | Sonic | Sonic | Serde JSON |

## Compatibility and behavioral notes

Serde JSON remains intentional for:

- outbound REST bodies and query/signature inputs;
- WebSocket subscription, login, and authentication messages;
- existing public raw-JSON return values;
- public model `info` fields, converted only after typed normalization.

Sonic semantics are canonical for duplicate keys, so a legacy value reflects
the already-resolved Sonic tree (the last duplicate value wins). Sonic also
canonicalizes JSON negative zero to numeric zero in its DOM. Neither behavior
causes a second parse.

Checked parsing, HTTP response-size limits, WebSocket message/frame limits, the
127-level WebSocket nesting limit, invalid-frame recovery, and backpressure
behavior remain enabled. A conversion with `to_legacy` allocates a second tree;
avoid it in loops unless the receiver contract requires it.

## Benchmarking the integration

The deterministic five-venue benchmark is available with:

```bash
RUSTFLAGS="-C target-cpu=native" \
  cargo bench -p ccxt-exchanges --bench sonic_ingress_five_venues
```

It separately measures Serde parsing, Sonic parsing, Sonic parsing plus typed
normalization, and Sonic parsing plus the optional Serde compatibility egress
for REST and WebSocket corpora from all five venues.

The opt-in live terminal dashboard is isolated in a utility crate, so Ratatui
and Crossterm are not dependencies of the production library. Enable its `ui`
feature explicitly:

```bash
cargo run --release -p ccxt-binance-ws-bench \
  --features ui -- btcusdt
```

The dashboard consumes public Binance `aggTrade` and one-minute kline streams.
It shows native Sonic-versus-Serde parse latency, p50/p95/p99, rolling
sparklines, relative speedup, event-to-receive latency, message throughput, and
parser/conversion integrity. Press `q`, `Esc`, or Ctrl-C to exit. It requires
network access but no API credentials. Override its default public market-data
endpoint with `BINANCE_WS_ENDPOINT` when required by the local network.

For a live capture followed by a Criterion replay of ten one-second kline
streams:

```bash
RUSTFLAGS="-C target-cpu=native" \
  cargo bench --bench binance_kline_1s_top10
```

Configure it with `BINANCE_SYMBOLS` (exactly ten comma-separated symbols),
`KLINE_CAPTURE_MESSAGES`, `KLINE_CAPTURE_TIMEOUT_SECS`, `BINANCE_WS_ENDPOINT`,
and `BINANCE_KLINE_CORPUS`. Network capture and corpus validation happen before
the timed replay. Both live tools construct a real `sonic_rs::Value`; any Serde
compatibility conversion used to compare values happens outside the timed Sonic
parse.
