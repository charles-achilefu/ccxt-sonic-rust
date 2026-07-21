# CCXT Sonic Multi‑Venue Ingress Lab
## Implementation Blueprint for Codex in VS Code + WSL2

**Target repository:** `ccxt-sonic-rust`  
**Base branch:** `agent/sonic-native-ingress-five-venues`  
**Proposed working branch:** `agent/multi-venue-ingress-lab`  
**Primary deliverable:** a production-grade Ratatui dashboard and headless test harness that exercises the forked `ccxt-core` and `ccxt-exchanges` WebSocket paths across Binance, OKX, Bybit, Bitget, and HyperLiquid.

---

# 1. Codex execution contract

You are implementing this specification inside the existing `ccxt-sonic-rust` workspace. Do not build a second direct-WebSocket demo that merely lives inside the repository.

The existing `tools/binance-ws-bench` utility is a raw parser benchmark. It directly calls `tokio_tungstenite::connect_async`, constructs a Binance URL, receives raw bytes, and parses them with Sonic and Serde. It does **not** exercise the fork's exchange adapters, connection managers, subscription routers, symbol normalization, typed models, order-book logic, backpressure, reconnection, or public `WsExchange` API.

The new application must use the fork as its data plane:

```text
Ratatui application
    -> venue adapter in ccxt-ingress-lab
        -> ccxt_exchanges::<venue>
            -> ccxt_core::WsExchange
                -> fork WebSocket client/router
                    -> Sonic-native venue parser
                        -> typed CCXT model
                            -> dashboard validator/aggregator
```

## Non-negotiable rules

1. The default application path must not call `connect_async`, `WebSocketStream`, or a venue WebSocket URL directly.
2. The application must have explicit path dependencies on `../../ccxt-core` and `../../ccxt-exchanges`.
3. All live market events displayed in the default mode must come from `WsExchange::watch_*` or a new fork-owned unified streaming API introduced by this work.
4. A raw socket/parser baseline may remain as a **separate executable or explicit `raw-baseline` feature**, but it must be visually and operationally labelled as bypassing CCXT.
5. Do not report an incremental order-book delta as a complete book.
6. Do not hide unsupported venue/channel combinations. Mark them `UNSUPPORTED`, `UNSAFE`, or `DEGRADED` with a reason.
7. No unbounded channel is permitted in the new dashboard hot path.
8. The UI render loop must never parse exchange payloads, await network I/O, or lock a high-contention shared map.
9. Terminal teardown must be guaranteed on normal exit, error, panic, Ctrl-C, and cancellation.
10. The tool must run without API credentials for public market-data tests.

---

# 2. Executive decision

Build a new workspace utility named:

```text
tools/ccxt-ingress-lab
```

Package and executable names:

```text
package: ccxt-ingress-lab
binary:  ccxt-ingress-lab
```

The application has three explicit operating modes:

| Mode | Purpose | Data path | Status |
|---|---|---|---|
| `routed` | Normal multi-venue/multi-symbol testing | Fork-owned shared connection and central router | Default after P0 fixes |
| `isolated` | Diagnose a venue before shared routing is trusted | One fork exchange instance/connection per subscription or subscription group | Temporary but supported |
| `raw-baseline` | Compare transport/parser overhead only | Direct socket, outside CCXT path | Optional feature; never default |

`routed` mode is the product. `isolated` mode is a containment mechanism for the current fork while shared routing is repaired. `raw-baseline` is a scientifically separate benchmark.

## Disposition of the current Binance benchmark

Retain `tools/binance-ws-bench` only as a parser/transport baseline, or rename it to `tools/binance-raw-parser-bench` to remove ambiguity. Its header must display:

```text
MODE   RAW BASELINE — BYPASSES CCXT FORK
SOURCE BINANCE SPOT PUBLIC MARKET-DATA ENDPOINT
PATH   tokio-tungstenite -> bytes -> Sonic/Serde
```

It must not share the same package name, dashboard title, or report schema as `ccxt-ingress-lab`. Parser microbenchmarks and fork end-to-end tests answer different questions and should remain separate.

---

# 3. Current repository findings that must shape the implementation

The dashboard must not be layered over known defects and then presented as proof of correctness.

## 3.1 Competing consumers on a single receive queue — P0

In the current OKX, Bybit, Bitget, and HyperLiquid implementations, multiple `watch_*` calls independently execute a loop equivalent to:

```rust
while let Some(message) = client.receive().await {
    if message_matches_this_subscription(&message) {
        // parse and emit
    }
}
```

Each task drains the same single receiver. A message consumed by the wrong task is filtered out and lost to the correct subscription. Running ticker, trades, and order-book streams concurrently can therefore cause cross-stream message theft.

Examples include:

```text
ccxt-exchanges/src/okx/ws.rs
ccxt-exchanges/src/bybit/ws.rs
ccxt-exchanges/src/bitget/ws.rs
ccxt-exchanges/src/hyperliquid/ws_exchange_impl.rs
```

### Required correction

Implement exactly one receive loop per physical WebSocket connection. That loop must classify every inbound message and fan it out to subscription-specific bounded channels.

```text
physical socket
    -> one reader
        -> venue message classifier
            -> SubscriptionKey(channel, venue_symbol, market_type)
                -> one or more bounded subscriber queues
```

No `watch_*` method may call the underlying raw `receive()` method after the central router exists.

Binance already has a materially better central routing structure. Generalize the architectural pattern, not necessarily the exact Binance implementation.

## 3.2 `DropOldest` currently drops the newest message — P0

The implementation in:

```text
ccxt-core/src/ws_client/mod.rs
```

states that it is dropping the oldest queued item but actually drops the newly rejected item because a Tokio `mpsc::Sender` cannot remove from the receiver side.

### Required correction

Choose one of these honest implementations:

1. Implement a real bounded drop-oldest queue using `VecDeque + Mutex + Notify` with a single consumer; or
2. Use a broadcast/ring structure whose documented lag behavior really evicts oldest elements; or
3. Remove/rename `DropOldest` until genuine behavior exists.

Do not preserve a knowingly false semantic. Expose per-queue drop counters labelled by actual policy.

## 3.3 Order-book reconstruction — P0

Bybit level-50 and several OKX/Bitget depth feeds are incremental. A fresh `OrderBook` built from each update is not a valid complete order book.

Every order-book stream used by this application must be classified as one of:

```rust
BookSemantics::Snapshot
BookSemantics::SnapshotThenDelta
BookSemantics::PartialSnapshot
BookSemantics::UnknownUnsafe
```

For `SnapshotThenDelta`, maintain venue-specific local state with:

- initial snapshot acquisition;
- sequence/update ID continuity;
- insert/update/delete semantics;
- checksum validation where supported;
- gap detection;
- automatic resubscribe/resnapshot;
- stale-book detection;
- crossed-book detection;
- depth truncation only after applying the full update;
- numeric price ordering.

Do not use strings as sortable price keys. Use `Decimal`, `Price`, or a validated integer tick representation.

## 3.4 Binance order-book key ordering — P0

Any `BTreeMap<String, ...>` used to order price levels must be replaced. Lexicographic string ordering is not numerical ordering and fails at digit boundaries.

Preferred internal key:

```rust
rust_decimal::Decimal
```

Alternative for a known market tick size:

```rust
struct PriceTicks(i64);
```

## 3.5 Capability honesty — P1

Not all five adapters implement all `WsExchange` methods. For example, some `watch_ohlcv` and multi-ticker paths currently return `not_implemented`.

Build a runtime capability matrix. Never assume interface presence means implementation support.

```rust
pub enum CapabilityState {
    Supported,
    Unsupported { reason: String },
    UnsafeUntilFixed { issue: String },
    Degraded { reason: String },
}
```

---

# 4. Product goals

The finished application must:

1. Run five venues concurrently.
2. Run multiple instrument pairs per venue concurrently.
3. Run multiple stream kinds per pair concurrently.
4. Use the fork's normalized typed output.
5. Show connection, throughput, latency, queue, correctness, and reconnect telemetry.
6. Allow subscriptions to be added, removed, paused, resumed, and reconnected at runtime.
7. Distinguish transport health from data correctness.
8. Provide high-signal Ratatui visualizations without making the UI task process every market event.
9. Support deterministic headless tests and live interactive operation.
10. Export machine-readable session results for comparison across commits.

## Recommended first live matrix

Use an explicit mapping rather than assuming identical venue symbols:

| Canonical instrument | Binance | OKX | Bybit | Bitget | HyperLiquid |
|---|---|---|---|---|---|
| BTC perpetual | `BTC/USDT:USDT` | `BTC/USDT:USDT` | `BTC/USDT:USDT` | `BTC/USDT:USDT` | `BTC/USDC:USDC` |
| ETH perpetual | `ETH/USDT:USDT` | `ETH/USDT:USDT` | `ETH/USDT:USDT` | `ETH/USDT:USDT` | `ETH/USDC:USDC` |
| SOL perpetual | `SOL/USDT:USDT` | `SOL/USDT:USDT` | `SOL/USDT:USDT` | `SOL/USDT:USDT` | `SOL/USDC:USDC` |

The actual symbols must be validated through each adapter's loaded market catalogue before subscribing.

---

# 5. Non-goals for the first release

- Order entry or authenticated trading.
- Portfolio/PnL management.
- Strategy execution.
- Arbitrage order routing.
- Replacing Criterion microbenchmarks.
- Rendering every raw message.
- Promising nanosecond end-to-end accuracy without synchronized clocks and explicit instrumentation.
- Treating exchange event timestamps as local network latency without caveats.

---

# 6. Proposed workspace layout

Add the crate to the root workspace:

```toml
[workspace]
members = [
    ".",
    "ccxt-core",
    "ccxt-exchanges",
    "tools/binance-ws-bench",
    "tools/ccxt-ingress-lab",
]
```

Create:

```text
tools/ccxt-ingress-lab/
├── Cargo.toml
├── README.md
├── config/
│   ├── example.toml
│   ├── five-venue-smoke.toml
│   └── five-venue-soak.toml
├── fixtures/
│   ├── synthetic/
│   └── replay/
├── scripts/
│   ├── run-smoke.sh
│   ├── run-soak.sh
│   └── compare-sessions.py
├── src/
│   ├── main.rs
│   ├── cli.rs
│   ├── config.rs
│   ├── error.rs
│   ├── action.rs
│   ├── event.rs
│   ├── app.rs
│   ├── tui.rs
│   ├── reducer.rs
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── venue.rs
│   │   ├── instrument.rs
│   │   ├── subscription.rs
│   │   ├── market_event.rs
│   │   ├── telemetry.rs
│   │   └── health.rs
│   ├── adapters/
│   │   ├── mod.rs
│   │   ├── factory.rs
│   │   ├── binance.rs
│   │   ├── okx.rs
│   │   ├── bybit.rs
│   │   ├── bitget.rs
│   │   └── hyperliquid.rs
│   ├── runtime/
│   │   ├── mod.rs
│   │   ├── supervisor.rs
│   │   ├── venue_worker.rs
│   │   ├── subscription_worker.rs
│   │   ├── registry.rs
│   │   ├── sampler.rs
│   │   ├── validator.rs
│   │   ├── recorder.rs
│   │   └── shutdown.rs
│   ├── metrics/
│   │   ├── mod.rs
│   │   ├── counters.rs
│   │   ├── latency.rs
│   │   ├── rolling.rs
│   │   └── session_report.rs
│   └── ui/
│       ├── mod.rs
│       ├── theme.rs
│       ├── layout.rs
│       ├── format.rs
│       ├── widgets/
│       │   ├── mod.rs
│       │   ├── health_badge.rs
│       │   ├── heatmap.rs
│       │   ├── orderbook_ladder.rs
│       │   ├── candle.rs
│       │   ├── latency_histogram.rs
│       │   └── topology.rs
│       └── screens/
│           ├── mod.rs
│           ├── overview.rs
│           ├── venue.rs
│           ├── instrument.rs
│           ├── orderbook.rs
│           ├── performance.rs
│           ├── correctness.rs
│           ├── topology.rs
│           ├── logs.rs
│           └── help.rs
└── tests/
    ├── config_tests.rs
    ├── adapter_contract.rs
    ├── reducer_tests.rs
    ├── routing_tests.rs
    ├── backpressure_tests.rs
    ├── book_invariant_tests.rs
    ├── headless_ui_snapshots.rs
    └── graceful_shutdown.rs
```

---

# 7. Cargo manifest

Use the repository's versions where they already exist. The important point is that the application links to the fork directly.

```toml
[package]
name = "ccxt-ingress-lab"
version = "0.1.0"
edition = "2024"
rust-version = "1.91"
publish = false
description = "Fork-backed multi-venue WebSocket ingress validation and Ratatui dashboard"

[features]
default = ["ui"]
ui = ["dep:ratatui", "dep:crossterm"]
raw-baseline = ["dep:tokio-tungstenite"]

[dependencies]
# The actual system under test.
ccxt-core = { path = "../../ccxt-core", features = ["rustls-tls", "websocket"] }
ccxt-exchanges = { path = "../../ccxt-exchanges", features = ["rustls-tls", "websocket"] }

anyhow = { workspace = true }
async-trait = { workspace = true }
chrono = { workspace = true }
dashmap = { workspace = true }
futures-util = { workspace = true }
parking_lot = { workspace = true }
rust_decimal = { workspace = true }
serde = { workspace = true }
serde_json = { workspace = true }
sonic-rs = { workspace = true }
tokio = { workspace = true }
tokio-util = { workspace = true, features = ["rt"] }
tracing = { workspace = true }
tracing-subscriber = { workspace = true }

ratatui = { version = "0.30.2", optional = true }
crossterm = { version = "0.29.0", features = ["event-stream"], optional = true }
color-eyre = "0.6"
clap = { version = "4", features = ["derive"] }
hdrhistogram = "7"
humantime-serde = "1"
toml = "0.9"
unicode-width = "0.2"

# Only compiled for the explicitly labelled raw baseline.
tokio-tungstenite = { workspace = true, optional = true }

[dev-dependencies]
proptest = { workspace = true }
tokio-test = { workspace = true }
```

Run `cargo tree -p ccxt-ingress-lab` and verify that `ccxt-core` and `ccxt-exchanges` resolve to local workspace paths.

---

# 8. Configuration model

Use TOML for reproducible live and headless sessions. Environment variables may override secrets and network options, but the public test should need no credentials.

## Example configuration

```toml
[session]
name = "five-venue-three-pair-smoke"
mode = "routed"                 # routed | isolated | raw-baseline
run_for = "10m"
render_fps = 15
sample_interval = "200ms"
stale_after = "5s"
shutdown_grace = "5s"
record = true
record_raw = false
output_dir = "target/ingress-lab"

[limits]
ui_event_capacity = 2048
worker_event_capacity = 4096
subscription_output_capacity = 1024
max_log_entries = 2000
max_chart_points = 600
max_trade_rows = 200
max_book_levels = 50

[validation]
reject_timestamp_regression = false
flag_timestamp_regression = true
flag_duplicate_trade_ids = true
flag_crossed_books = true
flag_empty_updates = true
flag_non_positive_price = true
flag_non_positive_amount = true
book_gap_resync = true

[venues.binance]
enabled = true
default_type = "swap"
sandbox = false
connection_mode = "shared"

[venues.okx]
enabled = true
default_type = "swap"
sandbox = false
connection_mode = "shared"

[venues.bybit]
enabled = true
default_type = "swap"
sandbox = false
connection_mode = "shared"

[venues.bitget]
enabled = true
default_type = "swap"
product_type = "USDT-FUTURES"
sandbox = false
connection_mode = "shared"

[venues.hyperliquid]
enabled = true
default_type = "swap"
testnet = false
connection_mode = "shared"

[instruments.btc_perp]
canonical = "BTC-PERP"

[instruments.btc_perp.symbols]
binance = "BTC/USDT:USDT"
okx = "BTC/USDT:USDT"
bybit = "BTC/USDT:USDT"
bitget = "BTC/USDT:USDT"
hyperliquid = "BTC/USDC:USDC"

[instruments.eth_perp]
canonical = "ETH-PERP"

[instruments.eth_perp.symbols]
binance = "ETH/USDT:USDT"
okx = "ETH/USDT:USDT"
bybit = "ETH/USDT:USDT"
bitget = "ETH/USDT:USDT"
hyperliquid = "ETH/USDC:USDC"

[[subscription_sets]]
name = "core-market-data"
instruments = ["btc_perp", "eth_perp"]
venues = ["binance", "okx", "bybit", "bitget", "hyperliquid"]
streams = ["ticker", "trades", "orderbook"]
orderbook_depth = 20

[[subscription_sets]]
name = "candles-where-supported"
instruments = ["btc_perp", "eth_perp"]
venues = ["binance", "bybit", "bitget"]
streams = ["ohlcv"]
timeframe = "1m"
```

## Configuration requirements

- Validate duplicate subscription IDs.
- Validate each canonical instrument has a venue-specific symbol for every selected venue.
- Ask each adapter to load/resolve the symbol before launching the stream.
- Produce a dry-run plan with expected connections and subscriptions.
- Refuse `routed` mode for an adapter still marked `UnsafeUntilFixed` unless `--allow-unsafe` is explicitly supplied.
- Never read API secrets from the TOML file by default. Use environment variables.

---

# 9. Core domain types

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Ord, PartialOrd, serde::Serialize)]
pub enum VenueId {
    Binance,
    Okx,
    Bybit,
    Bitget,
    HyperLiquid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
pub enum StreamKind {
    Ticker,
    Trades,
    OrderBook,
    Ohlcv,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
pub enum RunMode {
    Routed,
    Isolated,
    RawBaseline,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize)]
pub struct SubscriptionId {
    pub venue: VenueId,
    pub canonical_instrument: String,
    pub venue_symbol: String,
    pub stream: StreamKind,
    pub qualifier: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SubscriptionSpec {
    pub id: SubscriptionId,
    pub orderbook_depth: Option<u32>,
    pub timeframe: Option<ccxt_core::types::Timeframe>,
    pub connection_mode: ConnectionMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionMode {
    SharedRouted,
    IsolatedPerSubscription,
}
```

## Normalized event envelope

The fork returns typed models, but the dashboard also needs local receive metadata.

```rust
#[derive(Debug, Clone)]
pub struct ObservedEvent {
    pub subscription_id: SubscriptionId,
    pub local_received_at: std::time::Instant,
    pub local_received_unix_ns: i128,
    pub exchange_timestamp_ms: Option<i64>,
    pub payload: MarketEvent,
}

#[derive(Debug, Clone)]
pub enum MarketEvent {
    Ticker(ccxt_core::types::Ticker),
    Trades(Vec<ccxt_core::types::Trade>),
    OrderBook(ccxt_core::types::OrderBook),
    Ohlcv(ccxt_core::types::Ohlcv),
}
```

Do not copy large book structures into the global UI action channel on every update. The subscription worker owns the full live state and publishes sampled snapshots.

---

# 10. Adapter interface

Do not scatter venue `match` statements through the runtime and UI.

```rust
use async_trait::async_trait;
use futures_util::Stream;
use std::{pin::Pin, sync::Arc};

type ObservedStream = Pin<
    Box<dyn Stream<Item = ccxt_core::Result<MarketEvent>> + Send + 'static>
>;

#[async_trait]
pub trait VenueAdapter: Send + Sync {
    fn venue(&self) -> VenueId;
    fn label(&self) -> &'static str;
    fn capabilities(&self) -> VenueCapabilities;
    fn mode(&self) -> ConnectionMode;

    async fn load_markets(&self) -> anyhow::Result<()>;
    async fn resolve_symbol(&self, configured: &str) -> anyhow::Result<ResolvedSymbol>;
    async fn connect(&self) -> anyhow::Result<()>;
    async fn disconnect(&self) -> anyhow::Result<()>;
    fn connection_state(&self) -> ccxt_core::ws_client::WsConnectionState;

    async fn subscribe(&self, spec: &SubscriptionSpec) -> anyhow::Result<ObservedStream>;
}
```

Each venue adapter wraps the concrete exchange type and calls only fork APIs.

## Example Binance adapter shape

```rust
pub struct BinanceAdapter {
    exchange: Arc<ccxt_exchanges::binance::Binance>,
    capabilities: VenueCapabilities,
    mode: ConnectionMode,
}

#[async_trait]
impl VenueAdapter for BinanceAdapter {
    fn venue(&self) -> VenueId {
        VenueId::Binance
    }

    async fn subscribe(&self, spec: &SubscriptionSpec) -> anyhow::Result<ObservedStream> {
        use ccxt_core::WsExchange;
        let symbol = spec.id.venue_symbol.as_str();

        let stream: ObservedStream = match spec.id.stream {
            StreamKind::Ticker => {
                let source = self.exchange.watch_ticker(symbol).await?;
                Box::pin(source.map_ok(MarketEvent::Ticker))
            }
            StreamKind::Trades => {
                let source = self.exchange.watch_trades(symbol).await?;
                Box::pin(source.map_ok(MarketEvent::Trades))
            }
            StreamKind::OrderBook => {
                let source = self.exchange
                    .watch_order_book(symbol, spec.orderbook_depth)
                    .await?;
                Box::pin(source.map_ok(MarketEvent::OrderBook))
            }
            StreamKind::Ohlcv => {
                let timeframe = spec.timeframe
                    .ok_or_else(|| anyhow::anyhow!("OHLCV requires timeframe"))?;
                let source = self.exchange.watch_ohlcv(symbol, timeframe).await?;
                Box::pin(source.map_ok(MarketEvent::Ohlcv))
            }
        };

        Ok(stream)
    }
}
```

Use equivalent wrappers for the other venues.

## Isolated mode factory

For adapters whose shared router has not yet passed the routing contract tests, `isolated` mode must create a separate concrete exchange object for each subscription or safe subscription bundle. It must still use the fork.

```text
NOT acceptable: isolated mode -> direct connect_async
ACCEPTABLE:     isolated mode -> new BybitBuilder -> Bybit -> WsExchange::watch_trades
```

Display the physical connection count so the user can see the cost of isolation.

---

# 11. Required fork-level routing architecture

The preferred long-term correction is a reusable routing primitive in `ccxt-core`, with a venue classifier supplied by each exchange.

## Subscription key

```rust
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SubscriptionKey {
    pub channel: Arc<str>,
    pub venue_symbol: Option<Arc<str>>,
    pub market_type: Option<MarketType>,
    pub private_scope: Option<Arc<str>>,
}
```

## Router responsibilities

```text
WsClient
  -> one canonical Sonic receive stream
      -> VenueMessageClassifier::classify(&JsonValue)
          -> zero, one, or multiple SubscriptionKey values
              -> bounded fan-out queues
```

The router must:

- keep one reader task per socket;
- route one message to all matching subscribers;
- handle acknowledgements, errors, ping/pong, and control messages separately;
- maintain per-key subscriber counts;
- issue network subscribe only for the first local subscriber;
- issue network unsubscribe after the final local subscriber leaves;
- preserve subscriptions across reconnect;
- expose queue depth, drops, and subscriber count;
- cancel cleanly;
- avoid holding a registry lock across `.await`;
- prevent one slow subscriber from blocking unrelated subscriptions;
- use a documented backpressure policy per subscriber;
- emit a correctness event when routing classification fails.

## Suggested core trait

```rust
pub trait VenueMessageClassifier: Send + Sync + 'static {
    fn classify(
        &self,
        message: &ccxt_core::json::JsonValue,
        output: &mut Vec<SubscriptionKey>,
    ) -> Classification;
}

pub enum Classification {
    Data,
    Control(ControlMessage),
    Unmatched,
    Invalid(String),
}
```

Avoid converting Sonic to Serde for classification.

## Router test that must fail before the fix and pass after it

Generate interleaved synthetic messages:

```text
BTC ticker 1
ETH trade 1
BTC book 1
ETH ticker 1
BTC trade 1
ETH book 1
```

Launch six subscriptions concurrently on one simulated connection. Assert that every message reaches exactly the intended receiver, with no message theft, duplication, or cross-channel loss.

---

# 12. Runtime concurrency model

Use message passing and ownership boundaries. Do not place the entire application behind `Arc<Mutex<App>>`.

```text
                         ┌──────────────────────┐
Crossterm EventStream ──>│                      │
Timer ticks ─────────────>│  App reducer task   │──> immutable render snapshot
Worker summaries ────────>│  (single owner)     │
Control results ─────────>│                      │
                         └─────────┬────────────┘
                                   │ commands
                                   v
                         ┌──────────────────────┐
                         │ Runtime supervisor   │
                         └──────┬───────┬───────┘
                                │       │
                       venue supervisor per venue
                                │
                     subscription worker per stream
                                │
                       fork WsExchange stream
```

## Task ownership

### Main/reducer task

- owns `AppState`;
- processes `Action` messages sequentially;
- updates navigation and sampled data;
- renders at a fixed maximum frame rate;
- never consumes raw exchange messages.

### Venue supervisor

- owns one adapter or adapter factory;
- owns venue cancellation token;
- starts/stops subscriptions;
- aggregates connection state;
- performs reconnect commands;
- reports lifecycle events.

### Subscription worker

- consumes every typed event from one `watch_*` stream;
- validates it;
- updates local counters/histograms/ring buffers;
- keeps latest ticker/trade/book/candle state;
- emits a compact sampled `SubscriptionSnapshot` at 5–10 Hz;
- emits errors and correctness violations immediately;
- does not send every trade or book update to the UI reducer.

### Sampler

A sampler can be embedded in each worker using an interval:

```rust
loop {
    tokio::select! {
        _ = token.cancelled() => break,
        item = stream.next() => handle_stream_item(item),
        _ = sample_tick.tick() => publish_snapshot(),
    }
}
```

## Shutdown

Use:

- `tokio_util::sync::CancellationToken` for hierarchical cancellation;
- `tokio_util::task::TaskTracker` for task completion;
- a terminal guard whose `Drop` restores raw mode, cursor, mouse capture, and alternate screen;
- a panic hook that attempts terminal restoration before forwarding the panic.

Shutdown sequence:

```text
user quits / Ctrl-C / fatal error
    -> cancel root token
    -> stop accepting commands
    -> cancel subscription workers
    -> unsubscribe/disconnect venues
    -> close TaskTracker
    -> await tracked tasks up to shutdown_grace
    -> write final report
    -> restore terminal
```

---

# 13. Action/reducer architecture

Use a single action enum for UI and runtime feedback.

```rust
pub enum Action {
    Tick,
    Render,
    Resize(u16, u16),
    Key(crossterm::event::KeyEvent),
    Mouse(crossterm::event::MouseEvent),

    StartSession,
    StopSession,
    PauseSelected,
    ResumeSelected,
    AddSubscription(SubscriptionSpec),
    RemoveSubscription(SubscriptionId),
    ReconnectVenue(VenueId),
    ReconnectAll,

    VenueStateChanged(VenueStateSnapshot),
    SubscriptionSnapshot(SubscriptionSnapshot),
    CorrectnessViolation(CorrectnessEvent),
    RuntimeError(RuntimeErrorEvent),
    Log(LogEntry),

    ExportSnapshot,
    Quit,
}
```

`AppState::update(Action)` is deterministic and should be unit tested without a terminal.

---

# 14. Telemetry model

Measure separate layers. Do not collapse everything into one misleading latency number.

## Consumer-visible metrics available immediately

These can be measured without deeper fork instrumentation:

- typed events received per second;
- typed payload units per second, e.g. number of trades within trade vectors;
- interval between local receives;
- exchange timestamp to local receive age, clearly labelled `event age`, not pure network RTT;
- stream idle age;
- errors per minute;
- reconnect count if exposed;
- duplicate IDs;
- sequence/checksum gaps if available in typed or side-channel metadata;
- crossed/stale book count;
- best bid/ask, spread, mid, imbalance;
- UI sampler loss/coalescing count.

## Fork instrumentation required for real pipeline profiling

Add an optional no-op observer to `ccxt-core` and the venue routers.

```rust
#[derive(Debug, Clone, Copy)]
pub enum IngressStage {
    FrameReceived,
    ParseStarted,
    ParseCompleted,
    Classified,
    Routed,
    VenueNormalized,
    ConsumerEnqueued,
}

#[derive(Debug, Clone)]
pub struct IngressObservation {
    pub connection_id: u64,
    pub venue: Option<&'static str>,
    pub stage: IngressStage,
    pub monotonic_ns: u64,
    pub frame_bytes: Option<usize>,
    pub subscription_key_hash: Option<u64>,
    pub queue_depth: Option<usize>,
}

pub trait IngressObserver: Send + Sync {
    fn observe(&self, observation: IngressObservation);
}
```

Requirements:

- default observer is no-op;
- hot-path callback does not allocate;
- dashboard observer writes to lock-free/low-contention counters, not the UI channel;
- no wall-clock call at every stage if a monotonic fast clock is sufficient;
- feature-gate detailed instrumentation if benchmark impact is measurable;
- add Criterion tests for observer overhead.

## Required displayed metrics

Per venue and per subscription:

| Category | Metrics |
|---|---|
| Connection | state, endpoint identity, physical connections, uptime, reconnects, last pong, RTT if real |
| Traffic | messages/s, payload units/s, bytes/s when observable, peak rate |
| Latency | consumer event-age p50/p95/p99, parse p50/p95/p99, route p50/p95/p99, end-to-end p50/p95/p99 |
| Queue | capacity, depth, high-water mark, dropped newest, dropped oldest, lagged subscribers |
| Correctness | parse errors, unmatched messages, sequence gaps, checksum failures, crossed books, stale books, duplicate trades, timestamp regressions |
| Market | last, bid, ask, spread bps, mid, volume, trade imbalance, book imbalance |
| Lifecycle | subscriptions, resubscriptions, reconnects, time since last event, task state |

Use HDR histograms for latency. Keep rolling chart samples separately.

---

# 15. Backpressure policy

Backpressure is part of the test, not an implementation detail to hide.

## Channel classes

| Channel | Recommended policy | Reason |
|---|---|---|
| Socket reader -> central router | `Block` or sufficiently sized queue | Losing raw book deltas can corrupt state |
| Router -> order-book reconstructor | `Block` or disconnect/resync on overflow | Silent loss is invalid |
| Router -> trades/ticker consumer | configurable drop policy with counters | Latest-state workloads may tolerate loss |
| Worker -> UI reducer snapshots | coalesce/latest | UI needs current state, not every sample |
| Error/correctness events | bounded high-priority channel | Must not be silently hidden |
| Logs | bounded ring buffer | Prevent memory growth |

## Correctness rule

If any order-book delta is dropped, immediately mark the book invalid and trigger resynchronization. Do not continue displaying it as healthy.

---

# 16. Order-book validator and reconstructor

Create a reusable validator in the dashboard even after the venue adapter reconstructs the book. It validates the typed output exposed to clients.

## Invariants

For every emitted complete/partial snapshot:

```text
bids sorted descending numerically
asks sorted ascending numerically
all prices > 0
all quantities >= 0, with zero levels removed from final snapshots
best_bid < best_ask unless explicitly an auction/crossed state
timestamps non-regressive where promised
sequence continuous where promised
checksum matches where promised
```

## Derived metrics

```rust
mid = (best_bid + best_ask) / 2
spread = best_ask - best_bid
spread_bps = spread / mid * 10_000
imbalance_n = bid_qty_top_n / (bid_qty_top_n + ask_qty_top_n)
microprice = weighted price using best-level opposing quantities
```

## Book health state

```rust
pub enum BookHealth {
    Initializing,
    Healthy,
    Stale,
    GapDetected,
    ChecksumFailed,
    Crossed,
    Resyncing,
    UnsupportedSemantics,
}
```

The UI must visually prioritize `GapDetected`, `ChecksumFailed`, and `Crossed` over low latency. A fast wrong book is a failure.

---

# 17. Ratatui information architecture

Use a restrained, professional monitoring interface. Avoid decorative animations that consume CPU or obscure metrics.

## Global frame

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│ CCXT INGRESS LAB │ ROUTED │ LIVE │ 5 venues │ 28/30 streams │ 00:18:42     │
├─────────────────────────────────────────────────────────────────────────────┤
│ [1 Overview] [2 Venues] [3 Instruments] [4 Books] [5 Perf] [6 Correctness] │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│                              active screen                                  │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│ ↑↓ select  Enter inspect  a add  d remove  r reconnect  / command  ? help  │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Screen 1 — Overview

Top: venue health matrix.

```text
Venue       State   Conn Subs Msg/s   p95 age  Drops Gaps Reconn Last event
Binance     OK      1    8    4.8k    42 ms    0     0    0      12 ms
OKX         WARN    1    6    3.1k    71 ms    0     2    1      28 ms
Bybit       OK      1    6    5.4k    38 ms    0     0    0      9 ms
Bitget      STALE   1    4    0        —        0     0    3      8.2 s
HyperLiquid OK      1    4    1.2k    55 ms    0     0    0      41 ms
```

Middle-left: cross-venue instrument price matrix with basis/spread.

Middle-right: rolling aggregate message rate and p95 event age `Chart`.

Bottom-left: error/correctness heatmap by venue × stream.

Bottom-right: high-priority event log.

## Screen 2 — Venue detail

- connection lifecycle timeline;
- endpoint identity returned by the fork;
- physical connection count;
- subscription table;
- per-stream throughput sparklines;
- queue gauges;
- reconnect and heartbeat telemetry;
- raw/unmatched/control message counts;
- selected venue logs.

Do not print a hardcoded URL from the dashboard. Expose the actual resolved endpoint/market type from the fork through a diagnostic API.

## Screen 3 — Instrument detail

- same canonical instrument across venues;
- last/mid/spread comparison;
- basis to selected reference venue;
- event-age comparison;
- rolling trade imbalance;
- price divergence chart;
- stale venue highlighting;
- symbol mapping table.

## Screen 4 — Order books

Create a custom `OrderBookLadder` stateful widget.

```text
        ASK QTY        PRICE          BID QTY
        ███████        68425.2
        ████           68425.1
Spread: 0.8 / 0.12 bps ───────────────
                                      68424.3       ██████
                                      68424.2       █████████
```

Features:

- numeric ordering;
- depth bars normalized to visible maximum;
- optional cumulative depth;
- selected venue or side-by-side venue comparison;
- mid/microprice/spread/imbalance header;
- visible `PARTIAL`, `DELTA`, `RESYNC`, `STALE`, or `CHECKSUM FAIL` badge;
- no green/healthy state before the first valid snapshot.

## Screen 5 — Performance

- messages/s and payload units/s line charts;
- p50/p95/p99 latency lines;
- custom histogram bar widget;
- parse/normalize/route/consumer stage waterfall when fork observer is enabled;
- queue high-water gauges;
- CPU and memory only if measured reliably;
- dropped/coalesced counters;
- selectable time window: 10 s, 1 m, 5 m, full session.

## Screen 6 — Correctness

A sortable table of violations:

```text
Time       Venue   Symbol            Stream      Severity  Violation
10:34:21   OKX     BTC/USDT:USDT     orderbook   CRITICAL  sequence gap 918->921
10:34:23   Bitget  ETH/USDT:USDT     orderbook   CRITICAL  crossed book
10:34:26   Bybit   BTC/USDT:USDT     trades      WARN      duplicate trade id
```

Side panel:

- invariant pass rates;
- resync attempts/successes;
- unmatched router messages;
- messages received by wrong subscription — this must remain zero;
- timestamp regression count;
- parser errors and sample sanitized payload path.

## Screen 7 — Topology

Use Ratatui `Canvas` or a custom widget to show:

```text
Venue connection -> router -> subscription -> validator -> sampler -> UI
```

Node style reflects health. Edge labels show message rate and queue depth. This screen is diagnostic, not decorative.

## Screen 8 — Logs

- bounded log view;
- filter by venue, subscription, severity, component;
- pause autoscroll;
- copy/export selected entry;
- search with `/`;
- never leak credentials or signed payloads.

---

# 18. UX and keyboard controls

| Key | Action |
|---|---|
| `1`–`8` | switch screen |
| `Tab` / `Shift-Tab` | next/previous focus |
| arrows or `j/k/h/l` | navigate |
| `Enter` | inspect selected row/card |
| `Space` | pause/resume selected visualization; workers continue |
| `a` | add subscription modal |
| `d` | remove selected subscription with confirmation |
| `r` | reconnect selected venue/subscription |
| `R` | reconnect all after confirmation |
| `p` | pause/resume selected subscription worker |
| `/` | command palette/search |
| `f` | filter modal |
| `s` | save current snapshot |
| `e` | export session report |
| `[` / `]` | reduce/increase time window |
| `m` | cycle metric overlay |
| `?` | help |
| `q` / `Esc` | quit or close modal |
| `Ctrl-C` | graceful shutdown |

## Command palette examples

```text
:add venue=okx symbol=SOL/USDT:USDT streams=trades,orderbook depth=50
:remove venue=bitget symbol=ETH/USDT:USDT stream=orderbook
:reconnect venue=bybit
:filter severity>=warn venue=okx
:window 5m
:export json
:mode isolated
```

Parse commands into typed actions. Do not execute arbitrary shell commands.

---

# 19. Rendering and performance rules

1. Cap rendering at 15–20 FPS; default 15 FPS.
2. Network workers operate independently of render ticks.
3. Use fixed-capacity `VecDeque` ring buffers for chart points.
4. Pre-format only what changes; avoid repeated decimal/string allocation where practical.
5. Use `TableState`, `ListState`, and `ScrollbarState` for navigation.
6. Use `Chart` for ordered time series, `Sparkline` for compact rates, `Gauge` for bounded utilization, `Table` for precise comparisons, and `Canvas` only for topology/custom geometry.
7. The reducer owns presentation state; render functions borrow immutable state.
8. Render responsive layouts for widths: `<100`, `100–159`, and `>=160` columns.
9. Under small terminal sizes, show a clear minimum-size message rather than panicking.
10. Add headless snapshot tests with Ratatui `TestBackend` for all layouts.

---

# 20. Data reduction strategy

A five-venue, multi-pair session may produce tens of thousands of events per second. The UI does not need every event.

## Worker-local hot state

```rust
pub struct SubscriptionTelemetry {
    pub event_count: u64,
    pub payload_unit_count: u64,
    pub error_count: u64,
    pub duplicate_count: u64,
    pub last_event_at: Option<Instant>,
    pub event_age_histogram: hdrhistogram::Histogram<u64>,
    pub interarrival_histogram: hdrhistogram::Histogram<u64>,
    pub rolling_msg_rate: RollingCounter,
    pub rolling_payload_rate: RollingCounter,
    pub latest_ticker: Option<TickerSummary>,
    pub latest_trades: VecDeque<TradeSummary>,
    pub latest_book: Option<BookSummary>,
    pub latest_candle: Option<CandleSummary>,
}
```

Every `sample_interval`, emit a compact immutable snapshot.

```rust
pub struct SubscriptionSnapshot {
    pub id: SubscriptionId,
    pub health: SubscriptionHealth,
    pub msg_rate: f64,
    pub payload_rate: f64,
    pub event_age_p50_us: Option<u64>,
    pub event_age_p95_us: Option<u64>,
    pub event_age_p99_us: Option<u64>,
    pub last_event_age_ms: Option<u64>,
    pub queue: QueueSnapshot,
    pub correctness: CorrectnessSnapshot,
    pub market: MarketSummary,
}
```

If the UI snapshot channel is full, replace/coalesce the previous snapshot for that subscription rather than blocking the market-data worker.

---

# 21. Session recording and reproducibility

The app must write a final report even in headless mode.

## Files

```text
target/ingress-lab/<session-id>/
├── session.json
├── subscriptions.json
├── samples.jsonl
├── violations.jsonl
├── reconnects.jsonl
├── logs.jsonl
├── final-summary.json
└── config.resolved.toml
```

Optional raw frame capture must be implemented in the fork observer/recorder layer, not by bypassing the fork. Raw capture is off by default and must redact private data.

## Final summary

Include:

- Git commit SHA;
- dirty-tree flag;
- mode;
- Rust/compiler versions;
- OS/WSL details;
- config hash;
- session start/end/duration;
- venue and subscription counts;
- physical connection counts;
- total messages and payload units;
- latency percentiles;
- drops and queue high-water marks;
- reconnects;
- correctness violations;
- pass/fail against configured thresholds.

Provide a comparison script that accepts two `final-summary.json` files and reports regressions.

---

# 22. CLI

```text
ccxt-ingress-lab [OPTIONS]

Options:
  -c, --config <PATH>          TOML configuration
      --mode <MODE>            routed | isolated | raw-baseline
      --headless               Do not start Ratatui
      --run-for <DURATION>     Override configured duration
      --venue <VENUE>          Repeatable venue filter
      --instrument <NAME>      Repeatable canonical instrument filter
      --stream <STREAM>        Repeatable stream filter
      --allow-unsafe           Run adapters marked unsafe
      --dry-run                Validate and print execution plan
      --output <DIR>           Session output directory
      --no-record              Disable sampled recording
      --log-level <LEVEL>      trace | debug | info | warn | error
      --ascii                  Avoid Unicode/Braille symbols
      --no-mouse               Disable mouse capture
  -h, --help
  -V, --version
```

Example:

```bash
cargo run --release -p ccxt-ingress-lab -- \
  --config tools/ccxt-ingress-lab/config/five-venue-smoke.toml
```

Headless CI smoke:

```bash
cargo run --release -p ccxt-ingress-lab -- \
  --headless \
  --run-for 60s \
  --config tools/ccxt-ingress-lab/config/five-venue-smoke.toml
```

---

# 23. WSL2 and VS Code setup

Run all commands inside the same WSL2 distribution used by VS Code and Codex.

```bash
sudo apt-get update
sudo apt-get install -y \
  build-essential pkg-config cmake ninja-build clang lld git curl

rustup toolchain install 1.91.0 --profile minimal \
  --component rustfmt --component clippy

cd ~/src/ccxt-sonic-rust
rustup override set 1.91.0
rustc --version
cargo --version
code .
```

## Codex + GitNexus MCP

```bash
node --version
npm --version
codex mcp add gitnexus -- npx -y gitnexus@latest mcp

cd ~/src/ccxt-sonic-rust
npx -y gitnexus@latest analyze
npx -y gitnexus@latest status
```

Equivalent `~/.codex/config.toml`:

```toml
[mcp_servers.gitnexus]
command = "npx"
args = ["-y", "gitnexus@latest", "mcp"]
```

Before changing central WebSocket symbols, Codex must inspect their context and blast radius with GitNexus. Refresh the index after each architecture-level refactor.

---

# 24. Implementation sequence

Do not attempt all UI polish before correcting the shared data plane.

## Phase 0 — Establish baseline

1. Create branch `agent/multi-venue-ingress-lab`.
2. Run and save:

```bash
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

3. Record current failures separately from new failures.
4. Run GitNexus analysis.
5. Add an architecture decision record explaining the three operating modes.

Suggested commit:

```text
chore(lab): establish multi-venue ingress baseline and ADR
```

## Phase 1 — Fix central correctness blockers

### 1A. Real routing for OKX, Bybit, Bitget, HyperLiquid

- introduce one reader task per physical connection;
- add per-subscription bounded fan-out;
- migrate `watch_*` methods to register receivers instead of calling `receive()`;
- restore subscriptions on reconnect;
- add interleaved routing tests.

### 1B. Honest backpressure

- implement or remove false `DropOldest`;
- expose actual drops by policy;
- add saturation tests.

### 1C. Order-book semantics

- implement snapshot/delta state where required;
- replace string-sorted prices;
- add gap/checksum/resync tests;
- expose book health metadata through a diagnostic side channel if public model changes are undesirable.

Suggested commits:

```text
fix(ws): add single-reader subscription routing for non-Binance venues
fix(ws): implement honest bounded backpressure policies
fix(orderbook): add numeric snapshot-delta reconstruction and gap recovery
```

### Phase 1 gate

Do not enable shared `routed` mode for a venue until:

- interleaved multi-subscription test passes;
- reconnect/resubscribe test passes;
- no order-book delta is silently lost;
- book invariants pass;
- task leak test passes.

## Phase 2 — Scaffold `ccxt-ingress-lab`

- add workspace member;
- add CLI/config/error modules;
- implement terminal guard and basic event loop;
- add dry-run execution plan;
- create empty screens and help.

Suggested commit:

```text
feat(lab): scaffold fork-backed async Ratatui application
```

## Phase 3 — Venue adapters and supervisor

- implement adapter factory;
- implement five concrete adapters;
- load and validate markets;
- implement routed and isolated modes;
- add dynamic lifecycle commands;
- add capability matrix.

Suggested commit:

```text
feat(lab): add five-venue adapters and supervised subscriptions
```

## Phase 4 — Validation and telemetry

- subscription workers;
- rolling rates and HDR histograms;
- ticker/trade/book/candle summaries;
- correctness validator;
- optional fork ingress observer;
- final session report.

Suggested commit:

```text
feat(lab): add ingress telemetry, validation, and session reports
```

## Phase 5 — Ratatui UX

Implement in this order:

1. overview table and navigation;
2. venue detail;
3. instrument comparison;
4. order-book ladder;
5. performance charts;
6. correctness screen;
7. logs;
8. topology;
9. command palette and modals;
10. responsive layouts and ASCII mode.

Suggested commit:

```text
feat(lab): add multi-screen monitoring UI and command palette
```

## Phase 6 — Headless mode, replay, and tests

- headless runner;
- deterministic fixture adapter;
- replay source through the same worker/validator path;
- TestBackend snapshots;
- soak scripts;
- comparison script.

Suggested commit:

```text
test(lab): add deterministic replay, headless validation, and soak tooling
```

## Phase 7 — Documentation and hardening

- README with screenshots generated from TestBackend or VHS;
- architecture diagram;
- capability table;
- known limitations;
- benchmark methodology;
- remove debug prints;
- run full validation suite.

Suggested commit:

```text
docs(lab): document fork-backed multi-venue ingress testing
```

---

# 25. Test plan

## 25.1 Unit tests

- config parsing and validation;
- symbol mapping;
- capability gating;
- rolling rate calculation;
- histogram percentile extraction;
- event-age calculation;
- reducer navigation and modal behavior;
- book sorting and invariants;
- duplicate trade detection;
- stale-state transitions;
- command parser;
- terminal size layout decisions.

## 25.2 Router contract tests

For each venue classifier:

- interleaved ticker/trade/book messages;
- two symbols on same channel;
- one message matching multiple local subscribers;
- acknowledgement and control messages;
- malformed message;
- unknown channel;
- subscriber dropped;
- subscriber queue full;
- reconnect and resubscribe;
- no wrong-receiver consumption.

## 25.3 Order-book tests

- snapshot only;
- snapshot plus ordered deltas;
- update existing level;
- insert new level;
- delete zero-size level;
- duplicate sequence;
- skipped sequence;
- out-of-order sequence;
- checksum success/failure;
- crossed book;
- decimal ordering across `9.9`, `10.0`, and `100.0`;
- resync after gap;
- queue overflow invalidates book.

## 25.4 Integration tests

Use a deterministic mock WebSocket server or injectable transport. Do not make ordinary CI depend on live exchanges.

- five venue supervisors start;
- multiple symbols and streams;
- dynamic add/remove;
- forced disconnect;
- reconnect backoff;
- graceful shutdown;
- recorder output schema;
- final report thresholds.

## 25.5 Headless UI tests

Use Ratatui `TestBackend` at:

```text
80x24
100x30
140x40
200x55
```

Snapshot:

- healthy overview;
- mixed venue states;
- stale feed;
- critical book gap;
- command palette;
- help screen;
- minimum-size warning;
- ASCII mode.

## 25.6 Live smoke test

Run two instruments, ticker + trades first. Add order books only after venue book reconstruction is trusted.

```text
5 venues × 2 instruments × 2 stream kinds = up to 20 subscriptions
```

Duration: 5–10 minutes.

Pass criteria:

- all supported subscriptions receive data;
- no task panic;
- no wrong-route events;
- no unexplained stream starvation;
- terminal remains responsive;
- Ctrl-C restores terminal;
- session report written.

## 25.7 Live matrix test

```text
5 venues × 3 instruments × ticker/trades/orderbook
```

Duration: 30 minutes.

Track physical connection counts and subscription counts. Verify shared routed mode is actually sharing connections as designed.

## 25.8 Soak test

Duration: 2–6 hours.

Pass criteria:

- bounded memory;
- no monotonically growing task count;
- no unbounded log growth;
- reconnects recover subscriptions;
- stale feeds detected;
- order-book gaps resync;
- UI frame rate remains usable;
- final report is complete.

## 25.9 Fault injection

- terminate network interface briefly;
- DNS failure;
- TLS connection failure;
- server close frame;
- silent socket;
- malformed JSON;
- oversized frame;
- burst above channel capacity;
- subscriber intentionally slowed;
- sequence gap;
- checksum mismatch;
- system clock adjustment.

---

# 26. Acceptance criteria

The implementation is complete only when all of the following are true.

## Fork usage

- [ ] `ccxt-ingress-lab` depends on local `ccxt-core` and `ccxt-exchanges` paths.
- [ ] Default mode contains no direct venue WebSocket connection.
- [ ] UI displays the selected mode prominently.
- [ ] Actual endpoint identity is obtained from fork diagnostics, not hardcoded.
- [ ] Source labels use forms such as `CCXT/FORK · BYBIT · SWAP`, not a raw URL presented as the system under test.

## Concurrency

- [ ] One reader per physical socket in routed mode.
- [ ] Concurrent stream consumers do not steal messages.
- [ ] All worker channels are bounded or explicit latest-value channels.
- [ ] Subscription cancellation does not terminate unrelated streams.
- [ ] Dynamic add/remove works.
- [ ] Reconnect restores intended subscriptions.

## Correctness

- [ ] No string-sorted price maps.
- [ ] Incremental books are reconstructed.
- [ ] Sequence/checksum gaps are surfaced and resynced.
- [ ] Queue loss invalidates delta books.
- [ ] Crossed/stale books are clearly shown.
- [ ] Unsupported streams are not rendered as healthy.

## Metrics

- [ ] Messages/s and payload units/s are separate.
- [ ] p50/p95/p99 are based on a bounded histogram/window.
- [ ] `event age` is not mislabelled network latency.
- [ ] Parse/route latency is shown only when fork instrumentation supplies it.
- [ ] Drop, gap, unmatched, and reconnect counters are visible.
- [ ] Final JSON report contains commit/config/session metadata.

## UI/UX

- [ ] Overview, venue, instrument, book, performance, correctness, logs, and help screens work.
- [ ] Keyboard navigation is documented and tested.
- [ ] UI supports terminal resize.
- [ ] Minimum-size handling does not panic.
- [ ] Terminal restores on all exits.
- [ ] Headless mode works without Ratatui interaction.

## Quality

- [ ] `cargo fmt --all -- --check` passes.
- [ ] `cargo check --workspace --all-targets` passes.
- [ ] `cargo test --workspace --all-targets` passes.
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` passes.
- [ ] GitNexus change analysis matches intended blast radius.
- [ ] No credentials, private keys, or signed payloads are logged.

---

# 27. Codex working rules

1. Read the existing fork implementation before generating abstractions.
2. Use GitNexus `context` and `impact` on central symbols before editing.
3. Prefer small compilable commits.
4. Never mask a failing test by weakening the assertion unless the documented contract changes.
5. Do not replace typed CCXT models with dashboard-specific JSON parsing.
6. Do not add direct venue parsing to the UI crate.
7. Do not use `unwrap()` or `expect()` in live runtime paths except for statically impossible states with explanation.
8. Do not hold locks over `.await`.
9. Do not use unbounded channels for exchange data.
10. Do not clone full order books into high-frequency UI channels.
11. Keep public API changes minimal and documented.
12. Add tests before or with each routing/order-book correction.
13. Preserve Sonic-native ingress. Do not convert to Serde before venue normalization.
14. Keep outbound/signing serialization behavior unchanged.
15. After every substantive phase, run the full workspace validation commands.
16. Update `README.md`, `docs/json-ingress.md`, and `handover.md` where claims about the dashboard or routing behavior change.

---

# 28. Suggested first Codex prompt

Paste the following into Codex after opening the repository in VS Code WSL2:

```text
Implement Phase 0 and Phase 1 of CCXT_MULTI_VENUE_RATATUI_CODEX_BLUEPRINT.md.

First inspect the repository and use GitNexus context/impact for:
- ccxt_core::ws_client::WsClient::receive
- WsClient::start_message_loop
- WsClient::send_with_backpressure
- OKX/Bybit/Bitget/HyperLiquid watch_ticker, watch_trades, and watch_order_book
- Binance MessageRouter and SubscriptionManager
- all venue order-book parser/reconstruction paths

Do not create the Ratatui crate yet. First produce:
1. a concise current-flow map for each venue;
2. failing regression tests proving competing receive consumers lose or misroute interleaved messages;
3. a reusable single-reader routing design;
4. an honest fix for DropOldest;
5. numeric order-book key and snapshot/delta corrections;
6. passing fmt/check/test/clippy.

Preserve Sonic-native inbound JSON. Do not add direct WebSocket paths or early Sonic-to-Serde conversion. Commit in small logical units and report exact files changed, tests added, and remaining venue limitations.
```

After Phase 1 passes, use:

```text
Implement Phases 2 and 3 of CCXT_MULTI_VENUE_RATATUI_CODEX_BLUEPRINT.md.

Create tools/ccxt-ingress-lab as a workspace member. It must depend directly on local ccxt-core and ccxt-exchanges. Implement CLI, TOML config, dry-run planning, five venue adapters, routed and isolated connection modes, CancellationToken/TaskTracker supervision, bounded channels, capability gating, and a minimal Ratatui shell.

The default mode must not import or call tokio_tungstenite. Add tests showing the adapter calls the fork's WsExchange methods and that unsupported capabilities are surfaced rather than silently ignored. Run the complete workspace validation suite.
```

Then:

```text
Implement Phases 4 through 6 of CCXT_MULTI_VENUE_RATATUI_CODEX_BLUEPRINT.md.

Add worker-local telemetry, HDR histograms, rolling rates, correctness validation, sampled immutable UI snapshots, final JSON session reports, all specified Ratatui screens, command palette, custom order-book ladder, headless mode, deterministic replay, TestBackend snapshots, smoke/soak scripts, and comparison tooling.

Keep rendering independent of network ingestion. No unbounded market-data channels. Do not label exchange-event age as network RTT. Do not display an order book as healthy before snapshot/sequence validation. Complete all acceptance criteria and run fmt/check/test/clippy.
```

---

# 29. Reference architecture principles

The Ratatui project uses immediate-mode rendering: application code owns event handling and state, and `terminal.draw` renders the current state. Its official async patterns use Tokio and Crossterm's event stream, while Tokio's `CancellationToken` and task tracking are suitable for hierarchical graceful shutdown.

Use these official references while implementing:

- Ratatui documentation and widgets: <https://ratatui.rs/>
- Ratatui component architecture: <https://ratatui.rs/concepts/application-patterns/component-architecture/>
- Ratatui async tutorial: <https://ratatui.rs/tutorials/counter-async-app/>
- Ratatui widget examples: <https://ratatui.rs/examples/widgets/>
- Crossterm event-stream documentation: <https://docs.rs/crossterm/latest/crossterm/event/struct.EventStream.html>
- Tokio graceful shutdown: <https://tokio.rs/tokio/topics/shutdown>

---

# 30. Final product definition

The finished application is not merely a prettier benchmark. It is a live, fork-backed **ingress observability and correctness laboratory**.

It should answer, in one session:

- Are all selected venues connected through our fork?
- Which physical connection and routed subscription produced each stream?
- Are multiple pairs and channels truly concurrent without stealing messages?
- Is the data fresh?
- Is the parser/normalizer/router path fast?
- Are queues dropping or lagging?
- Did reconnection recover all subscriptions?
- Are order books complete, ordered, sequence-valid, and uncrossed?
- Which venue or stream is degraded, unsupported, stale, or incorrect?
- Did this commit improve or regress throughput, latency, correctness, or stability?

That is the standard against which Codex should implement and review the work.
