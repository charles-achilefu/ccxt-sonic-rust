# CCXT-Rust Routed WebSocket and Order-Book Correctness Repair

## Implementation blueprint for Codex in VS Code + WSL2, with mandatory GitNexus control

**Target repository:** the `ccxt-sonic-rust` fork containing Sonic-native ingress for Binance, OKX, Bybit, Bitget, and HyperLiquid  
**Primary objective:** repair the shared-receiver architecture and order-book correctness before any Ratatui multi-venue dashboard is allowed to run in `routed` mode  
**Suggested branch:** `agent/fix-routed-ws-orderbooks`  
**Out of scope:** Ratatui UI work, strategy logic, order execution, private-key handling, and unrelated REST refactors

---

## 1. Executive directive

Do not build or enable the multi-venue Ratatui routed dashboard yet.

The fork currently contains two P0 correctness classes:

1. **Shared-receiver message theft**
   - `WsClient` exposes one bounded `mpsc::Receiver<JsonValue>` behind `Arc<RwLock<_>>`.
   - OKX, Bybit, Bitget, and HyperLiquid create separate `watch_*` tasks that all call the same `receive()` method.
   - Each task consumes whichever message it wins, then discards messages that do not match its own channel/symbol.
   - Concurrent streams therefore steal and discard each other’s messages.

2. **Invalid order-book semantics**
   - The shared `OrderBook` cache uses `BTreeMap<String, Decimal>` for prices, causing lexicographic rather than numeric ordering.
   - Bybit, OKX incremental channels, and Bitget `books` updates are parsed as independent complete books instead of being merged into a maintained local book.
   - Sequence gaps, subscriber lag, reconnect boundaries, and checksum failures are not consistently treated as book invalidation events.

This branch must implement:

- exactly one physical inbound reader per WebSocket connection;
- route-aware fan-out to independent logical subscribers;
- explicit lag, disconnect, reconnect, and unknown-message events;
- bounded channels only;
- deterministic subscription ownership and resubscription;
- numeric order-book storage;
- venue-specific snapshot/delta assembly and integrity checks;
- tests that prove no message stealing and no false complete books.

`routed` mode remains disabled until every acceptance gate in this document passes.

---

## 2. Current defects and affected symbols

### 2.1 Core shared receiver

Current file:

```text
ccxt-core/src/ws_client/mod.rs
```

Affected symbols:

```text
WsClient
WsClient::new
WsClient::receive
WsClient::start_message_loop
WsClient::send_with_backpressure
BackpressureStrategy
WsConfig
```

Current unsafe shape:

```rust
message_tx: mpsc::Sender<JsonValue>,
message_rx: Arc<RwLock<mpsc::Receiver<JsonValue>>>,

pub async fn receive(&self) -> Option<JsonValue> {
    let mut rx = self.message_rx.write().await;
    rx.recv().await
}
```

This serializes access to a single queue but does **not** broadcast. Multiple callers receive disjoint subsets of the physical stream.

### 2.2 Direct competing consumers

Migrate every direct `client.receive().await` loop in:

```text
ccxt-exchanges/src/okx/ws.rs
ccxt-exchanges/src/bybit/ws.rs
ccxt-exchanges/src/bitget/ws.rs
ccxt-exchanges/src/hyperliquid/ws.rs
ccxt-exchanges/src/hyperliquid/ws_exchange_impl.rs
```

At minimum, inspect and migrate:

```text
OkxWs::watch_tickers
OkxWs::watch_ticker
OkxWs::watch_order_book
OkxWs::watch_trades
OkxWs::login
OkxWs::watch_balance
OkxWs::watch_orders
OkxWs::watch_my_trades

BybitWs::watch_tickers
BybitWs::watch_ticker
BybitWs::watch_order_book
BybitWs::watch_trades

BitgetWs::watch_tickers
BitgetWs::watch_ticker
BitgetWs::watch_order_book
BitgetWs::watch_trades
BitgetWs::login
BitgetWs::watch_balance
BitgetWs::watch_orders
BitgetWs::watch_my_trades

HyperLiquid WsExchange::watch_ticker
HyperLiquid WsExchange::watch_order_book
HyperLiquid WsExchange::watch_trades
HyperLiquid WsExchange::watch_orders
HyperLiquid WsExchange::watch_my_trades
```

Binance already has a central `MessageRouter`, so it is not affected by the same competing-consumer defect. It is still affected by order-book numeric ordering and must participate in the common correctness tests.

### 2.3 False `DropOldest`

Current implementation in:

```text
ccxt-core/src/ws_client/mod.rs
WsClient::send_with_backpressure
```

The `DropOldest` branch currently drops the incoming newest item because a Tokio `mpsc::Sender` cannot remove from the receiver side. The public enum and documentation therefore lie about behavior.

This must be corrected, not merely relabelled in comments.

### 2.4 Numeric price ordering defect

Current file:

```text
ccxt-core/src/types/orderbook.rs
```

Current fields:

```rust
pub bids_map: BTreeMap<String, Decimal>,
pub asks_map: BTreeMap<String, Decimal>,
```

A string map sorts `"100"` before `"99"`, and `"10"` before `"9.9"`, which can corrupt best bid/ask reconstruction.

### 2.5 Incremental feeds exposed as complete snapshots

Current parsers and watcher paths construct new `OrderBook` objects directly from each message:

```text
ccxt-exchanges/src/okx/ws.rs::parse_ws_orderbook
ccxt-exchanges/src/bybit/ws.rs::parse_ws_orderbook
ccxt-exchanges/src/bitget/ws.rs::parse_ws_orderbook
```

This is valid only for snapshot-only channels. It is invalid for incremental channels.

---

## 3. Non-negotiable invariants

Codex must preserve these invariants throughout the implementation.

### 3.1 Physical connection invariant

```text
One physical WebSocket connection -> exactly one inbound reader owner.
```

No venue watcher, parser, login method, or consumer may call the low-level transport receiver directly after this migration.

### 3.2 Logical subscription invariant

```text
One physical message -> zero or more matching logical route subscribers.
```

Two consumers subscribed to the same route must each receive the message. Consumers on unrelated routes must not receive it.

### 3.3 Ordering invariant

For each route, messages must be emitted in the same order in which the physical reader accepted them.

### 3.4 Loss invariant

No order-book delta may be silently dropped.

If any layer loses an incremental order-book message, the book becomes invalid immediately and must stop emitting trusted snapshots until resynchronized.

### 3.5 Book validity invariant

A public `OrderBook` emitted from an incremental feed must represent the locally assembled full state, not just the latest delta payload.

### 3.6 Reconnect invariant

A reconnect creates a new connection epoch.

Incremental state from a prior epoch must not be continued blindly. Subscription restoration and book resynchronization are mandatory.

### 3.7 Bounded-memory invariant

Do not use `mpsc::unbounded_channel()` for market-data fan-out.

Every queue must have a configured capacity, a documented overflow policy, and observable counters.

### 3.8 Sonic ingress invariant

Inbound JSON remains:

```rust
ccxt_core::json::JsonValue // sonic_rs::Value
```

Do not convert raw inbound messages to `serde_json::Value` merely to implement routing.

---

# Part I — Mandatory GitNexus workflow

## 4. WSL2 and Codex MCP setup

Run Node, GitNexus, Codex, Cargo, Git, and the repository inside the same WSL2 distribution.

```bash
cd ~/src/ccxt-sonic-rust

node --version
npm --version
git --version
cargo --version
rustc --version

codex mcp add gitnexus -- npx -y gitnexus@latest mcp
```

Equivalent `~/.codex/config.toml` entry:

```toml
[mcp_servers.gitnexus]
command = "npx"
args = ["-y", "gitnexus@latest", "mcp"]
```

Optional editor setup:

```bash
npx -y gitnexus@latest setup
```

## 5. Create the repair branch and baseline

```bash
cd ~/src/ccxt-sonic-rust
git status --short
git switch -c agent/fix-routed-ws-orderbooks

mkdir -p artifacts/baseline

cargo fmt --all -- --check \
  2>&1 | tee artifacts/baseline/cargo-fmt.log

cargo check --workspace --all-targets \
  2>&1 | tee artifacts/baseline/cargo-check.log

cargo test --workspace --all-targets \
  2>&1 | tee artifacts/baseline/cargo-test.log

cargo clippy --workspace --all-targets -- -D warnings \
  2>&1 | tee artifacts/baseline/cargo-clippy.log
```

Record pre-existing failures separately. Never hide baseline failures by editing tests before recording them.

## 6. Refresh GitNexus before analysis

```bash
npx -y gitnexus@latest analyze
npx -y gitnexus@latest status
npx -y gitnexus@latest list
```

If the repository already uses embeddings:

```bash
npx -y gitnexus@latest analyze --embeddings
```

Use `--force` only if the index does not match the checked-out `HEAD`:

```bash
npx -y gitnexus@latest analyze --force
```

## 7. Required GitNexus MCP calls before editing

Codex must use GitNexus as the primary architecture and blast-radius tool. Raw `rg`/grep may supplement GitNexus but cannot replace it.

### 7.1 Repository selection

1. Call `list_repos`.
2. Select the checked-out CCXT fork explicitly.
3. Confirm the indexed commit matches `git rev-parse HEAD`.

### 7.2 Architecture queries

Call `query` for all of these concepts:

```text
WebSocket inbound message ownership
all callers of WsClient::receive
WebSocket reconnect and resubscription flows
venue watch stream construction
Binance MessageRouter and SubscriptionManager
order-book snapshot and delta processing
OrderBook internal map access
backpressure strategy usage
private WebSocket login response consumption
```

### 7.3 Context and impact analysis

Call `context` and then `impact` for:

```text
WsClient
WsClient::receive
WsClient::start_message_loop
WsClient::send_with_backpressure
WsClient::set_state
WsConfig
BackpressureStrategy
WsEvent
OrderBook
OrderBook::reset_from_snapshot
OrderBook::apply_delta
OrderBook::rebuild_sides
OrderBookDelta
MessageStream

binance::ws::handlers::MessageRouter
binance::ws::subscriptions::SubscriptionManager

OkxWs
BybitWs
BitgetWs
HyperLiquidWs
HyperLiquid WsExchange implementation
```

Also run `impact` on every public type or method whose signature will change.

Any HIGH or CRITICAL impact result must be written to:

```text
artifacts/GITNEXUS_IMPACT_PLAN.md
```

For each result, record:

```text
symbol
impact severity
known callers
planned compatibility strategy
planned tests
```

## 8. GitNexus checkpoints during implementation

At the end of every phase:

1. Call GitNexus `detect_changes`.
2. Confirm changed flows match the phase scope.
3. Run the phase tests.
4. Commit.
5. Refresh the index:

```bash
npx -y gitnexus@latest analyze
npx -y gitnexus@latest status
```

Do not rename central symbols using global search-and-replace. Use GitNexus `rename` with a dry run if a true rename is required.

---

# Part II — Target routed architecture

## 9. Architecture overview

```text
Exchange socket
    |
    v
WsClient read loop
    |
    | parsed once as Sonic JsonValue
    v
BoundedInboundQueue
    |
    | exactly one receiver lease
    v
Venue RoutedWsClient reader task
    |
    +--> venue classifier
    |       |
    |       +--> exact RouteKey
    |       +--> control RouteKey
    |       +--> heartbeat RouteKey
    |       +--> unknown/diagnostic RouteKey
    |
    v
RouteHub: one bounded broadcast ring per route
    |
    +--> watcher A receiver
    +--> watcher B receiver
    +--> second consumer of watcher A route
    +--> diagnostic observer

Order-book route receiver
    |
    v
Venue-specific BookAssembler
    |
    +--> snapshot reset
    +--> delta merge
    +--> sequence/checksum validation
    +--> lag/reconnect invalidation
    |
    v
Trusted full OrderBook output
```

## 10. New core modules

Create:

```text
ccxt-core/src/ws_client/inbound_queue.rs
ccxt-core/src/ws_router/mod.rs
ccxt-core/src/ws_router/classifier.rs
ccxt-core/src/ws_router/envelope.rs
ccxt-core/src/ws_router/hub.rs
ccxt-core/src/ws_router/receiver.rs
ccxt-core/src/ws_router/stats.rs
```

Export the router module from:

```text
ccxt-core/src/lib.rs
```

Recommended exchange-side files:

```text
ccxt-exchanges/src/okx/ws_router.rs
ccxt-exchanges/src/okx/ws_orderbook.rs
ccxt-exchanges/src/bybit/ws_router.rs
ccxt-exchanges/src/bybit/ws_orderbook.rs
ccxt-exchanges/src/bitget/ws_router.rs
ccxt-exchanges/src/bitget/ws_orderbook.rs
ccxt-exchanges/src/hyperliquid/ws_router.rs
ccxt-exchanges/src/hyperliquid/ws_orderbook.rs
```

Keep the initial refactor explicit. Do not prematurely hide venue semantics behind a giant generic macro.

---

## 11. Replace the unsafe inbound receiver with a single-owner lease

### 11.1 Required API

The physical inbound queue must expose one receiver lease exactly once.

Recommended shape:

```rust
pub struct InboundReceiver {
    queue: Arc<BoundedInboundQueue<JsonValue>>,
}

impl InboundReceiver {
    pub async fn recv(&mut self) -> Option<JsonValue>;
}

impl WsClient {
    pub async fn take_inbound_receiver(&self) -> Result<InboundReceiver>;
}
```

Store receiver ownership as:

```rust
inbound_receiver_taken: AtomicBool,
```

or:

```rust
inbound_receiver: Mutex<Option<InboundReceiver>>,
```

Second acquisition must return a typed error such as:

```rust
WsErrorKind::InboundReceiverAlreadyTaken
```

### 11.2 Remove direct receive as a production path

Preferred end state:

```rust
#[deprecated(note = "Use a RoutedWsClient subscription; raw receive is single-owner only")]
pub async fn receive(&self) -> Option<JsonValue>
```

Then remove every production call site. If compatibility requires retaining the method temporarily, it must delegate to the one-time receiver lease and fail deterministically for a second owner. It must never continue to permit competing consumers.

### 11.3 Receiver ownership test

Add:

```rust
#[tokio::test]
async fn inbound_receiver_can_be_taken_only_once()
```

Assertions:

- first acquisition succeeds;
- second acquisition returns the exact ownership error;
- reconnect does not create a second logical receiver;
- the original receiver continues receiving messages across connection epochs.

---

## 12. Implement an honest bounded inbound queue

### 12.1 Why a custom queue is required

Tokio `mpsc::Sender` cannot remove the oldest queued item. Therefore it cannot implement true producer-side `DropOldest`.

Create an internal queue using:

```rust
Mutex<VecDeque<T>>
Notify // not_empty
Notify // not_full
AtomicBool // closed
usize // capacity
```

Suggested API:

```rust
pub enum PushOutcome {
    Enqueued,
    DroppedOldest { dropped: usize },
    DroppedNewest { dropped: usize },
    Closed,
}

pub struct BoundedInboundQueue<T> { /* private */ }

impl<T> BoundedInboundQueue<T> {
    pub fn new(capacity: usize) -> Result<Self>;

    pub async fn push(
        &self,
        value: T,
        strategy: BackpressureStrategy,
    ) -> PushOutcome;

    pub async fn pop(&self) -> Option<T>;
    pub async fn close(&self);
    pub fn len(&self) -> usize;
    pub fn capacity(&self) -> usize;
}
```

### 12.2 Required semantics

- `Block`: wait for capacity; do not busy-spin; wake when the consumer removes an item.
- `DropNewest`: leave existing queue unchanged and discard incoming item.
- `DropOldest`: remove exactly one front item and enqueue the incoming item.
- `capacity == 0`: reject configuration.
- closing wakes blocked producers and consumer.
- cancellation/shutdown cannot deadlock a blocked `Block` producer.

### 12.3 Backpressure tests

Add deterministic tests:

```text
block_waits_then_enqueues
block_unblocks_when_queue_closes
drop_newest_preserves_existing_items
drop_oldest_removes_front_and_keeps_newest
fifo_order_is_preserved_without_overflow
queue_never_exceeds_capacity
```

Add property tests for random push/pop sequences and assert:

```text
len <= capacity
DropOldest always retains the most recent capacity items
DropNewest always retains the earliest accepted capacity items
```

### 12.4 Default policy

For the physical transport queue, set the safe default to:

```rust
BackpressureStrategy::Block
```

Reason: silent physical-message loss can invalidate every incremental route. Route-level rings may be lossy because lag is explicitly reported to each subscriber; the physical ingress queue should prefer TCP backpressure/disconnect over undetected corruption.

---

## 13. State notification and connection epochs

The current atomic state alone is insufficient for consumers to react to disconnect and reconnect.

Add:

```rust
state_tx: watch::Sender<WsConnectionState>
```

Expose:

```rust
pub fn subscribe_state(&self) -> watch::Receiver<WsConnectionState>;
```

Every state transition must update both:

```rust
self.state.store(...)
self.state_tx.send_replace(...)
```

Do not write the atomic directly in spawned read/ping tasks. Route all changes through a shared state setter/helper so the watch channel cannot diverge from the atomic.

Add a monotonically increasing connection epoch:

```rust
connection_epoch: AtomicU64
```

Increment only after a successful new WebSocket connection is established.

Expose:

```rust
pub fn connection_epoch(&self) -> u64;
```

The router will attach the epoch to every envelope.

Tests:

```text
state_subscriber_observes_connect_disconnect_error
connection_epoch_increments_once_per_successful_connection
failed_connect_does_not_increment_epoch
```

---

## 14. Routed message model

### 14.1 Route key

Use a cheap cloneable key:

```rust
#[derive(Debug, Clone, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct RouteKey(Arc<str>);
```

Provide validated constructors and `Display`.

Do not concatenate route strings repeatedly on every watcher poll. Construct them once when subscribing and once when classifying a message.

### 14.2 Inbound envelope

```rust
#[derive(Debug)]
pub struct InboundEnvelope {
    pub ingress_sequence: u64,
    pub connection_epoch: u64,
    pub received_at: Instant,
    pub payload: Arc<JsonValue>,
}
```

The router increments `ingress_sequence` for each physical message it accepts. This is local diagnostic ordering, not an exchange sequence number.

### 14.3 Router events

A route consumer must receive data and lifecycle faults through one typed channel:

```rust
pub enum RoutedEvent {
    Data(Arc<InboundEnvelope>),
    TransportState {
        state: WsConnectionState,
        connection_epoch: u64,
    },
    UnknownMessage(Arc<InboundEnvelope>),
}

pub enum RouteRecvError {
    Lagged { missed: u64 },
    Closed,
}
```

### 14.4 Classifier trait

```rust
pub trait WsMessageClassifier: Send + Sync + 'static {
    fn classify(&self, payload: &JsonValue) -> RouteClassification;
}

pub struct RouteClassification {
    pub routes: Vec<RouteKey>,
    pub kind: RoutedMessageKind,
}

pub enum RoutedMessageKind {
    Data,
    Control,
    Heartbeat,
    Unknown,
}
```

A message may have more than one route when necessary, but avoid broad fan-out by default.

### 14.5 Route hub

Use one Tokio `broadcast` channel per route:

```rust
DashMap<RouteKey, RouteChannel>
```

Each `RouteChannel` contains:

```rust
broadcast::Sender<Arc<RoutedEvent>>
capacity
subscriber_count/reference metadata
drop/lag counters
```

Why `broadcast` is appropriate here:

- every subscriber receives every message for that route;
- the ring is bounded;
- slow consumers receive explicit `Lagged(n)` errors;
- cloning an `Arc<InboundEnvelope>` is cheap;
- the route reader never blocks the physical router task.

Do not use one global broadcast channel for all messages. Route-specific rings reduce cloning and unrelated parsing.

### 14.6 Routed receiver

```rust
pub struct RouteReceiver {
    key: RouteKey,
    receiver: broadcast::Receiver<Arc<RoutedEvent>>,
    release_tx: mpsc::UnboundedSender<RouterCommand>,
}
```

The unbounded command channel is allowed only for low-volume control commands such as unregister/release, never market data.

`Drop` sends a non-blocking `ReleaseRoute` command. The venue subscription registry uses this to decrement logical references and issue remote unsubscribe when the final consumer is gone.

---

## 15. Router task lifecycle

Create a single router task per physical `WsClient`.

Pseudocode:

```rust
loop {
    tokio::select! {
        biased;

        _ = cancel.cancelled() => break,

        changed = state_rx.changed() => {
            if changed.is_err() { break; }
            hub.publish_transport_state(*state_rx.borrow(), client.connection_epoch());
        }

        message = inbound_rx.recv() => {
            let Some(payload) = message else { break; };

            let envelope = Arc::new(InboundEnvelope::new(
                next_ingress_sequence(),
                client.connection_epoch(),
                Arc::new(payload),
            ));

            let classification = classifier.classify(&envelope.payload);

            if classification.routes.is_empty() {
                stats.unknown += 1;
                hub.publish_unknown(envelope);
                continue;
            }

            for route in classification.routes {
                hub.publish(route, envelope.clone());
            }
        }
    }
}
```

Requirements:

- start is idempotent;
- only one task owns the inbound receiver;
- shutdown cancels and joins the task;
- panics are surfaced through a join result and metrics;
- route channels close cleanly;
- unknown messages are counted and inspectable;
- no parser conversion to Serde DOM.

---

# Part III — Venue route classifiers

## 16. OKX classifier

Read:

```text
arg.channel
arg.instId
arg.instType
event
op/id where present
```

Canonical route examples:

```text
okx:data:tickers:BTC-USDT
okx:data:trades:BTC-USDT
okx:data:books5:BTC-USDT
okx:data:books:BTC-USDT
okx:data:books50-l2-tbt:BTC-USDT
okx:data:account:*
okx:data:orders:*
okx:control:login
okx:control:subscribe
okx:control:unsubscribe
okx:heartbeat:pong
okx:unknown
```

Rules:

- data messages use `arg.channel` and `arg.instId`;
- account/order messages without an instrument route to wildcard private keys;
- `event == "login"` routes to login control;
- `event == "subscribe"` and `event == "unsubscribe"` route to control;
- error control messages must not be discarded;
- text heartbeat `pong` must be classified before JSON parsing if OKX sends non-JSON pong payloads; inspect the existing transport handling and add a venue raw-frame hook only if required.

### OKX register-before-send rule

For every watcher:

1. create the route receiver;
2. acquire the logical subscription;
3. send remote subscription only if first reference;
4. return the transformed stream.

For login:

1. subscribe to `okx:control:login`;
2. send login;
3. wait with timeout for the matching response;
4. inspect success/error fields;
5. drop temporary receiver.

Never call `WsClient::receive()` in login.

---

## 17. Bybit classifier

Primary key is the exact `topic` field.

Canonical routes:

```text
bybit:data:tickers.BTCUSDT
bybit:data:orderbook.1.BTCUSDT
bybit:data:orderbook.50.BTCUSDT
bybit:data:orderbook.200.BTCUSDT
bybit:data:publicTrade.BTCUSDT
bybit:data:kline.1.BTCUSDT
bybit:control:subscribe
bybit:control:unsubscribe
bybit:heartbeat:pong
bybit:unknown
```

Rules:

- data with `topic` routes to the exact topic key;
- subscription acknowledgements with `op`, `success`, `req_id`, or `ret_msg` route to control;
- pong messages route to heartbeat;
- do not infer a data topic from payload fields when the official `topic` is available.

A second consumer of `tickers.BTCUSDT` must receive the same messages as the first.

---

## 18. Bitget classifier

Read:

```text
arg.instType
arg.channel
arg.instId
event
action
```

Canonical routes:

```text
bitget:data:SPOT:ticker:BTCUSDT
bitget:data:SPOT:trade:BTCUSDT
bitget:data:SPOT:books1:BTCUSDT
bitget:data:SPOT:books5:BTCUSDT
bitget:data:SPOT:books15:BTCUSDT
bitget:data:SPOT:books:BTCUSDT
bitget:data:private:account:*
bitget:data:private:orders:*
bitget:control:login
bitget:control:subscribe
bitget:control:unsubscribe
bitget:heartbeat:pong
bitget:unknown
```

Rules:

- preserve `instType` in the key; do not collapse Spot and futures into one route;
- login and subscription responses use `event`;
- data messages use `arg`;
- `action` belongs to order-book assembly, not route identity.

---

## 19. HyperLiquid classifier

Read:

```text
channel
data.coin
data.user
subscriptionResponse data
```

Canonical routes:

```text
hyperliquid:data:allMids:*
hyperliquid:data:l2Book:BTC
hyperliquid:data:trades:BTC
hyperliquid:data:candle:BTC:1m
hyperliquid:data:orderUpdates:<user>
hyperliquid:data:userFills:<user>
hyperliquid:data:userEvents:<user>
hyperliquid:control:subscriptionResponse
hyperliquid:heartbeat:pong
hyperliquid:unknown
```

Rules:

- `allMids` routes once to a wildcard route; each ticker stream extracts its coin from the shared payload;
- `l2Book` and trades route by `data.coin` where present;
- private routes include the user address when present; otherwise use a documented wildcard and filter safely;
- `subscriptionResponse` is control, not market data;
- preserve `isSnapshot` for user fill streams.

Remove all per-watcher reconnect loops from `ws_exchange_impl.rs`. Reconnection must be supervised once per venue connection, not independently by every watcher.

---

# Part IV — Subscription registry and reconnect supervisor

## 20. Logical subscription registry

Create or generalize a registry with:

```rust
pub struct LogicalSubscription {
    pub route: RouteKey,
    pub remote_key: RemoteSubscriptionKey,
    pub refs: usize,
    pub state: SubscriptionState,
}

pub enum SubscriptionState {
    Pending,
    Active,
    Failed,
    Restoring,
}
```

Required operations:

```rust
acquire(remote_key, route) -> Acquisition { first_ref: bool, handle }
release(handle) -> Release { last_ref: bool }
active_remote_subscriptions() -> Vec<RemoteSubscriptionKey>
mark_active(...)
mark_failed(...)
mark_all_restoring(new_epoch)
```

Rules:

- duplicate logical watchers share one remote exchange subscription;
- every watcher still receives its own route receiver;
- send remote `SUBSCRIBE` only for the first reference;
- send remote `UNSUBSCRIBE` only after the last reference drops;
- subscription registration happens before sending remote subscribe;
- reconnect restores each active remote subscription once.

## 21. One reconnect supervisor per venue connection

Do not allow each `watch_*` task to reconnect independently.

Create one supervisor that:

1. observes `WsClient` state changes;
2. reconnects with cancellation-aware exponential backoff;
3. increments the connection epoch through `WsClient`;
4. marks subscriptions `Restoring`;
5. resends active subscriptions;
6. waits for acknowledgements where supported;
7. notifies order-book assemblers that the epoch changed;
8. emits metrics and typed failures.

On new epoch:

- incremental order books become unsynchronized immediately;
- snapshot-only books wait for the next snapshot;
- private stream consumers receive a connection-state event;
- no old-epoch delta may mutate a new-epoch book.

### 21.1 Existing subscription vector migration

Current venue fields such as:

```rust
subscriptions: Arc<RwLock<Vec<String>>>
```

are insufficient because they permit duplicates and do not track route receivers or reference counts.

Replace with the logical registry. Preserve the public `subscriptions()` method by returning a stable deduplicated list derived from the registry.

---

# Part V — Numeric book core

## 22. Repair `OrderBook` internal maps

Change:

```rust
BTreeMap<String, Decimal>
```

to a numeric type:

```rust
BTreeMap<Price, Amount>
```

Preferred fields:

```rust
#[serde(skip)]
pub bids_map: BTreeMap<Price, Amount>,

#[serde(skip)]
pub asks_map: BTreeMap<Price, Amount>,
```

Update:

```text
OrderBook::new
OrderBook::reset_from_snapshot
OrderBook::apply_delta
OrderBook::rebuild_sides
OrderBook::reset_for_resync
all constructors/tests accessing the maps
```

`rebuild_sides` becomes direct and cannot fail parsing:

```rust
self.bids = self
    .bids_map
    .iter()
    .rev()
    .map(|(price, amount)| OrderBookEntry::new(*price, *amount))
    .collect();

self.asks = self
    .asks_map
    .iter()
    .map(|(price, amount)| OrderBookEntry::new(*price, *amount))
    .collect();
```

### 22.1 Mandatory regression tests

Add prices that cross lexical boundaries:

```text
9.9
10
99
100
1000
```

Assertions:

```text
best bid is numerically highest
best ask is numerically lowest
zero-size update removes the correct numeric level
same numeric value with different textual scale maps to one price level
```

Example test name:

```rust
orderbook_maps_sort_prices_numerically_not_lexicographically
```

---

## 23. Separate public output from venue assembly state

Do not force every venue’s sequencing model into Binance’s `OrderBookDelta` fields.

Create a small common numeric level store:

```rust
pub struct NumericBook {
    bids: BTreeMap<Price, Amount>,
    asks: BTreeMap<Price, Amount>,
}
```

Suggested methods:

```rust
reset(bids, asks)
apply_bids(updates)
apply_asks(updates)
upsert(side, price, amount)
remove(side, price)
to_order_book(symbol, timestamp, nonce, limit)
best_bid()
best_ask()
is_crossed()
```

Use venue-specific assembler state around `NumericBook`:

```rust
pub enum BookSyncState {
    AwaitingSnapshot,
    Synced,
    Desynced(BookDesyncReason),
}

pub enum BookDesyncReason {
    RouteLag { missed: u64 },
    SequenceGap,
    SequenceRegression,
    ChecksumMismatch,
    ConnectionEpochChanged,
    InvalidPayload,
}
```

No assembler may emit `Ok(OrderBook)` while `Desynced` or `AwaitingSnapshot`, except snapshot-only channels that just accepted a valid new snapshot.

---

# Part VI — Venue-specific order-book algorithms

## 24. Binance

Preserve the existing snapshot-plus-delta model, but repair its numeric storage and strengthen tests.

### Spot continuity

- buffer WebSocket deltas while REST snapshot is fetched;
- discard deltas whose final update ID is not newer than snapshot nonce;
- first accepted delta must bridge `lastUpdateId + 1`;
- subsequent deltas must not create a gap;
- on gap, mark desynced and fetch a fresh snapshot;
- never emit the stale book during resync.

### Futures continuity

- validate `pu == previous u` when present;
- on mismatch, mark desynced and resync;
- reject old-epoch deltas.

### Required Binance tests

```text
spot_snapshot_and_buffered_delta_bridge
spot_gap_marks_book_desynced
futures_pu_mismatch_marks_book_desynced
numeric_price_boundary_regression
route_subscribers_receive_identical_depth_messages
resync_does_not_emit_stale_book
```

Also inspect Binance `Subscription::send`, which currently uses `try_send` and silently leaves a full subscriber channel active. At minimum, add per-subscriber lag/drop metrics and force an order-book resync signal when a depth subscriber channel is full.

---

## 25. OKX

### 25.1 Correct channel selection

Current code maps depth up to 50 to `books50-l2`. Current official naming uses `books50-l2-tbt`, which may require VIP access.

Safe default mapping:

```text
limit <= 5   -> books5       (snapshot updates)
limit > 5    -> books        (400-level initial snapshot + incremental updates, truncate locally)
```

Only use `books50-l2-tbt` when explicitly enabled by configuration and documented as available to the account. Do not silently select a privileged channel.

### 25.2 `books5`

Treat every valid push as a complete snapshot:

```text
replace bids and asks
sort numerically
set nonce/seqId if present
emit trusted snapshot
```

Do not merge `books5` messages as deltas.

### 25.3 `books` and tick-by-tick channels

Parse top-level:

```text
action = snapshot | update
```

Parse data:

```text
bids
asks
ts
prevSeqId
seqId
```

Algorithm:

```text
snapshot:
  require prevSeqId == -1 when supplied
  reset complete numeric book
  last_seq = seqId
  state = Synced
  emit

update while Synced:
  if empty bids/asks and prevSeqId == seqId == last_seq:
      accept heartbeat/no-op, emit nothing

  else if prevSeqId != last_seq:
      state = Desynced(SequenceGap)
      trigger unsubscribe/resubscribe or reconnect policy
      emit error, not a book

  else:
      apply zero-size delete / non-zero upsert
      allow documented maintenance reset where seqId < prevSeqId only when
      prevSeqId == last_seq; record sequence_reset metric
      last_seq = seqId
      emit assembled full book
```

Do not use the deprecated checksum field for current OKX integrity decisions. Use `prevSeqId/seqId`.

### 25.4 OKX tests

```text
books5_replaces_snapshot
books_snapshot_then_updates_merge
books_zero_amount_removes_level
books_prev_seq_gap_desyncs
books_noop_same_seq_is_accepted
books_documented_sequence_reset_is_handled
okx_two_symbols_do_not_steal_messages
okx_ticker_and_book_on_same_connection_do_not_steal
reconnect_requires_new_snapshot_before_book_output
```

---

## 26. Bybit

### 26.1 Message semantics

Use:

```text
topic
message type = snapshot | delta
data.s
data.b
data.a
data.u
data.seq
```

### 26.2 Level 1

Bybit level-1 order book is snapshot-only. Replace the book on each snapshot.

### 26.3 Levels 50/200/500/1000

Algorithm:

```text
snapshot:
  reset complete book from b/a
  last_update_id = u
  last_cross_seq = seq
  state = Synced
  emit

delta while Synced:
  if u == 1:
      treat as service restart/reset boundary
      clear state and require a snapshot/reset payload

  validate cross sequence is not older than the last accepted sequence
  apply b and a:
      amount == 0 -> delete
      absent price -> insert
      existing price -> replace amount
  update last_update_id and last_cross_seq
  emit assembled full book

delta while AwaitingSnapshot/Desynced:
  do not emit
  wait for a fresh snapshot or resubscribe
```

If the exchange sends a new snapshot at any time, overwrite the local book immediately.

### 26.4 Bybit tests

```text
snapshot_then_delta_merges
new_snapshot_overwrites_existing_book
zero_size_deletes_level
u_equal_one_forces_reset
cross_sequence_regression_desyncs
level_one_replaces_not_merges
multiple_bybit_topics_route_independently
two_consumers_same_topic_both_receive_all_messages
```

Note: Bybit ticker messages also use snapshot/delta semantics for derivatives. Do not expand this branch into a full ticker-state cache unless required, but add a tracked follow-up issue if the current ticker parser loses unchanged fields on delta messages.

---

## 27. Bitget

### 27.1 Channel semantics

Treat channels as:

```text
books1   snapshot each push
books5   snapshot each push
books15  snapshot each push
books    initial snapshot then incremental update
```

### 27.2 Snapshot-only channels

For `books1`, `books5`, and `books15`:

```text
require action == snapshot where present
replace complete local view
emit
```

### 27.3 Incremental `books`

Parse:

```text
action
bids
asks
seq
checksum
ts
```

Algorithm:

```text
snapshot:
  reset book
  last_seq = seq
  validate checksum when non-zero/required
  state = Synced
  emit

update while Synced:
  reject duplicate or regressing sequence according to documented policy
  apply zero-size deletes and non-zero upserts
  calculate checksum from the first 25 bids/asks
  compare signed CRC32
  on mismatch -> Desynced(ChecksumMismatch), no book output
  update last_seq
  emit assembled full book
```

### 27.4 Preserve wire text for checksum

Bitget requires original textual price and size representation for checksum construction. Do not reconstruct checksum text from normalized Decimal display values.

Use a Bitget-specific level value:

```rust
struct BitgetLevel {
    price: Price,
    amount: Amount,
    wire_price: Arc<str>,
    wire_amount: Arc<str>,
}
```

Store in maps keyed numerically by `Price`, while retaining the latest wire strings.

Checksum string order:

```text
bid1_price:bid1_amount:ask1_price:ask1_amount:
bid2_price:bid2_amount:ask2_price:ask2_amount:...
```

Skip a missing side at a given rank rather than inserting placeholders.

Use a tested CRC32 implementation and compare as signed 32-bit integer.

Add `crc32fast` only if no suitable dependency already exists. Run GitNexus dependency impact and keep the dependency scoped to `ccxt-exchanges`.

### 27.5 Bitget tests

```text
books15_replaces_snapshot
books_snapshot_then_update_merges
wire_scale_is_preserved_for_checksum
checksum_matches_official_fixture
checksum_mismatch_desyncs
zero_amount_deletes
sequence_regression_desyncs
spot_and_futures_routes_do_not_collide
multiple_bitget_watchers_do_not_steal
```

---

## 28. HyperLiquid

HyperLiquid `l2Book` messages are complete `WsBook` snapshots. Do not merge them as deltas.

Algorithm:

```text
on each l2Book message for matching coin:
  replace numeric book from levels[0] and levels[1]
  timestamp = data.time
  emit snapshot
```

On subscriber lag:

- mark the local view stale;
- wait for the next complete `l2Book` snapshot;
- after receiving the next valid snapshot, restore `Synced` and emit.

For `allMids`, multiple ticker watchers may share one wildcard route and independently extract their coin. They must not compete for the source queue.

For private streams, preserve and expose `isSnapshot` semantics so consumers can distinguish initial snapshots from live updates.

Tests:

```text
l2_book_replaces_each_snapshot
l2_book_routes_by_coin
all_mids_multiple_ticker_watchers_all_receive
order_updates_and_user_fills_do_not_steal
subscription_response_is_not_delivered_as_market_data
lag_waits_for_next_snapshot
```

---

# Part VII — Stream construction

## 29. Replace unbounded intermediate channels

Do not implement watcher output by spawning a task with `mpsc::unbounded_channel()`.

Preferred pattern:

```rust
let mut route_rx = router.subscribe(route_key, capacity)?;
let subscription_handle = registry.acquire(remote_subscription).await?;

let stream = async_stream::stream! {
    let _subscription_handle = subscription_handle;

    loop {
        match route_rx.recv().await {
            Ok(event) => {
                // classify lifecycle/data and yield Result<T>
            }
            Err(RouteRecvError::Lagged { missed }) => {
                // venue and stream-specific behavior
            }
            Err(RouteRecvError::Closed) => break,
        }
    }
};

Ok(Box::pin(stream))
```

If `async-stream` is added to `ccxt-exchanges`, use the workspace dependency pattern and run `cargo deny` only if the repository already uses it.

## 30. Lag behavior by stream criticality

Define:

```rust
pub enum StreamCriticality {
    SnapshotReplaceable,
    IncrementalStateful,
    PrivateStateful,
    LossTolerant,
}
```

Policy:

| Stream type | Lag behavior |
|---|---|
| SnapshotReplaceable | emit lag metric; wait for next full snapshot |
| IncrementalStateful | immediately desync; suppress output; resubscribe/resnapshot |
| PrivateStateful | emit error and restore state through venue-specific snapshot/reconnect |
| LossTolerant | emit lag metric/error and continue |

Order books may never use `LossTolerant`.

---

# Part VIII — Test architecture

## 31. Deterministic router tests without live network

The router must accept an injected inbound receiver so it can be tested with a local producer.

Recommended constructor split:

```rust
RoutedWsClient::from_parts(
    inbound_receiver,
    state_receiver,
    epoch_source,
    classifier,
    config,
)
```

Production `from_ws_client` acquires the one-time receiver and state subscription.

### 31.1 No-stealing test

Feed interleaved messages:

```text
OKX ticker BTC
OKX order book BTC
OKX ticker ETH
OKX trades BTC
OKX order book ETH
```

Subscribe:

```text
BTC ticker consumer A
BTC ticker consumer B
BTC book consumer
ETH ticker consumer
ETH book consumer
BTC trades consumer
```

Assert:

- both BTC ticker consumers receive the same BTC ticker sequence;
- no consumer receives an unrelated route;
- message counts exactly match fixture counts;
- ingress ordering within each route is preserved;
- no message is silently lost.

Repeat equivalent fixtures for Bybit, Bitget, and HyperLiquid.

### 31.2 Concurrency stress test

Use at least:

```text
20 symbols
3 public stream types per symbol
2 consumers for selected routes
10,000 interleaved fixture messages
```

Run on Tokio multi-thread runtime. Assert exact per-route hashes/counts.

Do not assert timing-sensitive task scheduling order across unrelated routes; assert only per-route source ordering and completeness.

### 31.3 Lag tests

With route capacity 2:

1. subscribe but do not poll;
2. publish 10 messages;
3. assert `Lagged` reports missed messages;
4. assert an incremental book transitions to `Desynced`;
5. assert no trusted book is emitted until a new snapshot.

### 31.4 Register-before-send race test

Use a mock exchange writer that emits a snapshot immediately when it receives the subscription command.

Assert the watcher receives the snapshot. This proves the route receiver is registered before the remote subscribe is sent.

### 31.5 Reconnect epoch test

Sequence:

```text
epoch 1 snapshot
epoch 1 delta
disconnect
epoch 2 delta before snapshot
epoch 2 snapshot
epoch 2 delta
```

Assert:

- epoch-2 pre-snapshot delta is not applied;
- no stale epoch-1 output is emitted after disconnect;
- epoch-2 snapshot restores sync;
- subsequent epoch-2 delta is applied.

---

## 32. Fixture files

Create explicit JSON fixtures rather than embedding every payload in test code:

```text
ccxt-exchanges/tests/fixtures/ws/okx/
ccxt-exchanges/tests/fixtures/ws/bybit/
ccxt-exchanges/tests/fixtures/ws/bitget/
ccxt-exchanges/tests/fixtures/ws/hyperliquid/
ccxt-exchanges/tests/fixtures/ws/binance/
```

Include:

```text
subscription acknowledgement
snapshot
valid update
zero-size delete
sequence gap/regression
checksum mismatch where applicable
heartbeat/no-op
unknown message
reconnect boundary sequence
```

Load fixtures through `include_bytes!` and parse with the same Sonic ingress function used by production:

```rust
WsClient::parse_ingress_json(include_bytes!(...))
```

Do not test production parsers using Serde-only fixture parsing.

---

## 33. Live smoke tests

Live tests are supplemental and must be marked `#[ignore]`.

Suggested commands:

```bash
cargo test -p ccxt-exchanges --test ws_routing_live -- --ignored --nocapture
cargo test -p ccxt-exchanges --test orderbook_live -- --ignored --nocapture
```

Environment-controlled symbols:

```text
BINANCE_TEST_SYMBOL=BTCUSDT
OKX_TEST_SYMBOL=BTC-USDT
BYBIT_TEST_SYMBOL=BTCUSDT
BITGET_TEST_SYMBOL=BTCUSDT
HYPERLIQUID_TEST_COIN=BTC
```

A live smoke should subscribe concurrently to at least:

```text
ticker
trades
order book
second consumer of one route
```

It should verify plausible ordering and non-crossed books, but deterministic correctness remains fixture-based.

---

# Part IX — Observability

## 34. Required metrics

Expose snapshots for:

```text
physical_messages_received
physical_queue_depth
physical_drop_oldest
physical_drop_newest
router_messages_classified
router_unknown_messages
route_publish_count
route_subscriber_count
route_lag_events
route_lagged_messages
connection_epoch
reconnect_count
subscription_restore_count
subscription_restore_failures
book_snapshot_count
book_delta_count
book_sequence_gaps
book_sequence_resets
book_checksum_failures
book_resync_count
book_desynced_duration_ms
```

Metrics must be available to the future Ratatui dashboard without parsing logs.

## 35. Structured tracing

Include fields:

```text
venue
route
symbol
channel
connection_epoch
ingress_sequence
exchange_sequence
missed
book_state
reason
```

Do not log entire high-frequency payloads at info level.

---

# Part X — Implementation sequence and Codex prompts

## 36. Phase 0 — Baseline and architecture record

Create:

```text
docs/adr/ADR-WS-ROUTING-001-single-reader-routed-fanout.md
docs/adr/ADR-ORDERBOOK-002-venue-specific-assemblers.md
artifacts/GITNEXUS_IMPACT_PLAN.md
```

ADR decisions:

```text
single physical inbound receiver lease
route-specific broadcast rings
explicit lag errors
numeric price maps
venue-specific book state machines
one reconnect supervisor per venue connection
```

Suggested commit:

```text
chore(ws): record routed ingress and orderbook repair baseline
```

### Codex phase prompt

```text
Use GitNexus list_repos, query, context, and impact before editing. Establish the current baseline and create two ADRs for: (1) a single-owner physical WebSocket receiver feeding route-specific bounded broadcast channels, and (2) venue-specific order-book assemblers using numeric price keys. Do not change runtime code in this phase. Record all HIGH/CRITICAL GitNexus impacts in artifacts/GITNEXUS_IMPACT_PLAN.md. Run fmt/check/test/clippy and preserve logs.
```

---

## 37. Phase 1 — Inbound queue and receiver ownership

Implement:

```text
true bounded queue
true DropOldest
single receiver lease
state watch channel
connection epoch
core tests
```

Do not migrate venues yet.

Suggested commit:

```text
fix(ws-core): enforce single inbound owner and honest backpressure
```

### Codex phase prompt

```text
Use GitNexus context and impact on WsClient, WsClient::receive, WsClient::start_message_loop, WsClient::send_with_backpressure, WsConfig, BackpressureStrategy, WsEvent, and all receive call sites. Implement a tested BoundedInboundQueue with correct Block, DropNewest, and DropOldest semantics. Add a one-time InboundReceiver lease and state watch subscription with connection epochs. Preserve Sonic JsonValue ingress. Do not yet rewrite venue watchers. Add exhaustive unit and property tests, run detect_changes, then fmt/check/test/clippy.
```

---

## 38. Phase 2 — Generic route hub

Implement:

```text
RouteKey
InboundEnvelope
WsMessageClassifier
RouteHub
RouteReceiver
RoutedWsClient
router stats
lifecycle events
```

Use a fake classifier in core tests.

Suggested commit:

```text
feat(ws-router): add bounded route-aware fan-out
```

### Codex phase prompt

```text
Using GitNexus impact analysis, add the generic core ws_router module. The router must be the sole owner of InboundReceiver and publish Arc<InboundEnvelope> through one bounded Tokio broadcast ring per RouteKey. Multiple subscribers to the same route must all receive each message. Slow subscribers must receive explicit Lagged counts. Add deterministic interleaving, duplicate-subscriber, unknown-message, shutdown, and reconnect-state tests. No exchange-specific logic in ccxt-core.
```

---

## 39. Phase 3 — OKX routed migration and book assembler

Migrate all OKX direct receive calls, including login/private paths.

Suggested commits:

```text
feat(okx-ws): route all websocket consumers through one reader
fix(okx-book): assemble snapshot and incremental depth safely
```

### Codex phase prompt

```text
Use GitNexus query/context/impact for OkxWs and every direct WsClient::receive caller in okx/ws.rs. Add an OKX classifier, logical subscription registry integration, and one reconnect supervisor. Register route receivers before sending subscriptions. Replace unbounded watcher channels with route-backed streams. Implement books5 snapshot replacement and books incremental assembly with prevSeqId/seqId validation, no-op handling, maintenance reset handling, desync/resubscribe behavior, and safe channel selection that does not silently request VIP-only depth. Add fixture-driven no-stealing and order-book tests. Remove every OKX production call to WsClient::receive.
```

---

## 40. Phase 4 — Bybit routed migration and book assembler

Suggested commits:

```text
feat(bybit-ws): route concurrent websocket subscriptions safely
fix(bybit-book): maintain snapshot-delta local depth state
```

### Codex phase prompt

```text
Use GitNexus before editing BybitWs and all watch methods. Route by exact Bybit topic. Implement duplicate logical consumers without duplicate remote subscriptions. Replace direct receive loops and unbounded channels. Implement level-1 snapshot replacement and level-50/200/500 snapshot-delta assembly, including zero-size deletion, new snapshot overwrite, u==1 reset handling, cross-sequence regression detection, connection-epoch invalidation, and suppression while desynced. Add deterministic multi-topic and same-topic multi-consumer tests.
```

---

## 41. Phase 5 — Bitget routed migration and book assembler

Suggested commits:

```text
feat(bitget-ws): route public and private websocket streams safely
fix(bitget-book): validate incremental depth and checksum
```

### Codex phase prompt

```text
Use GitNexus context/impact for BitgetWs, login, private watch methods, order-book parsing, and all direct receive call sites. Route by instType/channel/instId and preserve Spot/futures separation. Register control routes before login/subscribe sends. Implement snapshot replacement for books1/books5/books15 and snapshot-update assembly for books. Preserve original wire price/amount strings for signed CRC32 checksum calculation. On checksum mismatch or sequence regression, desync and restore before emitting another trusted book. Add official-style checksum fixtures and concurrent no-stealing tests.
```

---

## 42. Phase 6 — HyperLiquid routed migration

Suggested commits:

```text
feat(hyperliquid-ws): replace competing watchers with routed streams
fix(hyperliquid-book): treat l2Book updates as complete snapshots
```

### Codex phase prompt

```text
Use GitNexus context/impact on HyperLiquidWs, get_ws, and the full WsExchange implementation. Remove every per-watcher receive and reconnect loop. Add one classifier and one supervisor per HyperLiquid connection. Route allMids, l2Book, trades, candles, orderUpdates, userFills, userEvents, subscriptionResponse, and pong. Treat each l2Book as a complete snapshot. Preserve isSnapshot on private time-series streams. Add multi-coin, multi-consumer, private-route separation, and lag recovery tests.
```

---

## 43. Phase 7 — Binance numeric and lag hardening

Suggested commit:

```text
fix(binance-book): use numeric levels and surface subscriber lag
```

### Codex phase prompt

```text
Use GitNexus impact analysis on OrderBook, OrderBookDelta, Binance MessageRouter, SubscriptionManager, handle_orderbook_delta, fetch_orderbook_snapshot, watch_orderbook_internal, and watch_orderbooks_internal. Convert internal price maps to numeric Price keys and Amount values. Add lexical-boundary regression tests. Audit Binance subscription try_send overflow: do not silently lose depth updates; record lag and force book desync/resync. Preserve the existing central router unless a GitNexus-backed change is required.
```

---

## 44. Phase 8 — Cross-venue acceptance suite

Create:

```text
ccxt-exchanges/tests/ws_routing_concurrency.rs
ccxt-exchanges/tests/orderbook_correctness.rs
ccxt-exchanges/tests/ws_reconnect_epochs.rs
ccxt-exchanges/tests/ws_routing_live.rs
```

Suggested commit:

```text
test(ws): gate routed mode on five-venue correctness suite
```

### Codex phase prompt

```text
Build the final deterministic cross-venue test suite. Interleave at least 10,000 messages across five venues, multiple symbols, and ticker/trade/order-book routes. Include two consumers for selected identical routes. Assert exact per-route counts and hashes, no cross-route delivery, no stealing, preserved route ordering, bounded lag reporting, reconnect epoch invalidation, and venue-specific book correctness. Add ignored live smoke tests. Do not enable routed dashboard mode yet.
```

---

## 45. Phase 9 — Readiness gate and handoff

Create:

```text
docs/ROUTED_MODE_READINESS.md
artifacts/GITNEXUS_FINAL_CHANGE_REPORT.md
artifacts/TEST_MATRIX.md
artifacts/KNOWN_LIMITS.md
```

Suggested commit:

```text
docs(ws): certify routed ingress readiness and remaining limits
```

Run final GitNexus:

```text
list_repos
query changed WebSocket flows
context central changed symbols
impact central changed symbols
detect_changes
```

Then refresh:

```bash
npx -y gitnexus@latest analyze
npx -y gitnexus@latest status
```

---

# Part XI — Validation commands

## 46. Per-phase validation

```bash
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test -p ccxt-core --all-targets
cargo test -p ccxt-exchanges --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

## 47. Focused tests

```bash
cargo test -p ccxt-core ws_client:: -- --nocapture
cargo test -p ccxt-core ws_router:: -- --nocapture
cargo test -p ccxt-core orderbook -- --nocapture

cargo test -p ccxt-exchanges okx -- --nocapture
cargo test -p ccxt-exchanges bybit -- --nocapture
cargo test -p ccxt-exchanges bitget -- --nocapture
cargo test -p ccxt-exchanges hyperliquid -- --nocapture
cargo test -p ccxt-exchanges binance -- --nocapture

cargo test -p ccxt-exchanges --test ws_routing_concurrency -- --nocapture
cargo test -p ccxt-exchanges --test orderbook_correctness -- --nocapture
cargo test -p ccxt-exchanges --test ws_reconnect_epochs -- --nocapture
```

## 48. Repeated race/stress execution

```bash
for i in $(seq 1 50); do
  cargo test -p ccxt-exchanges --test ws_routing_concurrency --quiet || exit 1
done
```

Where practical, run Loom tests for the custom queue/ownership primitives. Do not force the entire Tokio network stack under Loom.

## 49. Optional sanitizers and Miri

Use only for compatible targets:

```bash
cargo +nightly miri test -p ccxt-core bounded_inbound_queue
```

If using ThreadSanitizer in WSL2, document toolchain and unsupported dependencies rather than silently omitting failures.

---

# Part XII — Routed-mode acceptance gates

## 50. P0 gates

All must pass:

- [ ] `WsClient` permits exactly one physical inbound receiver owner.
- [ ] No OKX production method calls `WsClient::receive`.
- [ ] No Bybit production method calls `WsClient::receive`.
- [ ] No Bitget production method calls `WsClient::receive`.
- [ ] No HyperLiquid production method calls `WsClient::receive`.
- [ ] Two consumers on one route receive identical ordered message sequences.
- [ ] Different routes cannot steal or discard each other’s messages.
- [ ] Route lag is explicit and counted.
- [ ] Incremental order books desync on lag.
- [ ] No desynced book is emitted as trusted output.
- [ ] Reconnect creates a new epoch and forces required resynchronization.
- [ ] `DropOldest` truly removes the oldest item.
- [ ] Physical and route queues are bounded.
- [ ] Price maps sort numerically.
- [ ] Bybit delta books are assembled correctly.
- [ ] OKX incremental books validate `prevSeqId/seqId`.
- [ ] Bitget incremental books validate checksum.
- [ ] HyperLiquid L2 books are treated as snapshots.
- [ ] Binance snapshot/delta sync still passes after numeric-map migration.

## 51. P1 gates

- [ ] Remote subscription references are deduplicated.
- [ ] Route registration occurs before remote subscribe send.
- [ ] Final receiver drop triggers remote unsubscribe.
- [ ] Active subscriptions restore once after reconnect.
- [ ] Login/control responses are routed, not consumed from raw ingress.
- [ ] Unknown messages are observable.
- [ ] Metrics are exposed through typed snapshots.
- [ ] All new public APIs have rustdoc.
- [ ] No Clippy warnings.
- [ ] GitNexus final index matches `HEAD`.
- [ ] GitNexus `detect_changes` matches intended scope.

## 52. Dashboard gate

The future Ratatui app may enable `routed` mode only when:

```text
cargo test -p ccxt-core --all-targets
cargo test -p ccxt-exchanges --all-targets
cargo test -p ccxt-exchanges --test ws_routing_concurrency
cargo test -p ccxt-exchanges --test orderbook_correctness
cargo test -p ccxt-exchanges --test ws_reconnect_epochs
```

all pass at the exact commit used by the dashboard.

Do not create a manual boolean that can be flipped without tests. Record the certified fork commit in the dashboard build metadata and display it in the UI.

---

# Part XIII — Prohibited shortcuts

## 53. Do not do these

- Do not give each watcher its own physical WebSocket merely to avoid routing.
- Do not switch all consumers to a global broadcast channel and make every consumer parse every venue message.
- Do not retain direct raw `receive()` loops beside the new router.
- Do not use unbounded market-data channels.
- Do not silently drop full route channels.
- Do not continue an incremental book after `Lagged`.
- Do not call a delta payload a complete `OrderBook`.
- Do not use strings as numeric order keys.
- Do not reconstruct Bitget checksum text from normalized decimal output.
- Do not issue duplicate remote subscriptions for duplicate local consumers.
- Do not send the exchange subscription before the local route receiver exists.
- Do not let each watcher independently reconnect the same client.
- Do not convert Sonic values to Serde values for routing convenience.
- Do not enable the Ratatui routed mode before the acceptance suite passes.
- Do not perform blind cross-repository renames without GitNexus.

---

# Part XIV — Required handoff report

## 54. Codex final response format

Codex must provide:

```text
1. Executive summary
2. Branch and final commit
3. Files added/modified
4. Architecture implemented
5. Direct receive call sites removed
6. Order-book algorithms implemented by venue
7. Backpressure behavior
8. Reconnect/resubscription behavior
9. Test commands and results
10. Repeated stress-run results
11. GitNexus context/impact/detect_changes summary
12. Remaining limitations
13. Confirmation whether routed mode gates pass
```

## 55. Required grep checks

Codex must include outputs for:

```bash
rg -n "\.receive\(\)\.await|receive\(\)\.await" \
  ccxt-exchanges/src/okx \
  ccxt-exchanges/src/bybit \
  ccxt-exchanges/src/bitget \
  ccxt-exchanges/src/hyperliquid

rg -n "unbounded_channel" \
  ccxt-exchanges/src/okx \
  ccxt-exchanges/src/bybit \
  ccxt-exchanges/src/bitget \
  ccxt-exchanges/src/hyperliquid

rg -n "BTreeMap<String" ccxt-core/src ccxt-exchanges/src
```

Expected production results:

```text
no direct raw receive loops in the four migrated venues
no unbounded market-data channels in the four migrated venues
no string-keyed order-book price maps
```

Test-only use must be explicitly justified.

---

# Part XV — Master Codex prompt

Paste this into Codex after opening the repository in VS Code WSL2:

```text
You are repairing the ccxt-sonic-rust fork before a multi-venue Ratatui dashboard can use routed mode. Read CCXT_ROUTING_ORDERBOOK_CORRECTNESS_CODEX_FIX.md completely and execute it phase by phase.

MANDATORY CONTROL PLANE:
- Run GitNexus CLI analyze/status at baseline, after every architecture-level phase, and before final handoff.
- Use GitNexus MCP list_repos, query, context, impact, and detect_changes as specified.
- Record HIGH/CRITICAL impacts before editing.
- Never replace GitNexus analysis with grep alone.

PRIMARY DEFECTS:
1. OKX, Bybit, Bitget, and HyperLiquid watch tasks compete for one WsClient receiver and discard each other’s messages.
2. DropOldest is not real.
3. OrderBook uses string price keys.
4. Incremental venue feeds are exposed as complete books.
5. Reconnect and subscriber lag do not reliably invalidate and restore book state.

REQUIRED END STATE:
- one physical receiver lease per connection;
- one central router task per connection;
- route-specific bounded broadcast rings;
- multiple subscribers on the same route each receive all messages;
- explicit Lagged errors and metrics;
- one reconnect/resubscription supervisor per venue connection;
- numeric order-book maps;
- venue-specific book assemblers for Binance, OKX, Bybit, Bitget, and HyperLiquid;
- no trusted output while an incremental book is desynced;
- comprehensive deterministic concurrency, reconnect, lag, sequence, checksum, and numeric-order tests;
- no Ratatui routed-mode enablement until all gates pass.

WORK RULES:
- Preserve Sonic JsonValue on inbound/internal paths.
- Do not use unbounded market-data channels.
- Register local route receivers before sending remote subscriptions.
- Keep commits phase-scoped using the suggested commit sequence.
- Run fmt/check/test/clippy and GitNexus detect_changes before each commit.
- If a baseline failure is unrelated, document it; do not conceal it.
- Finish with the required handoff report and exact command outputs.
```

---

# Part XVI — Protocol references Codex must verify

Verify implementation details against the current official venue documentation before finalizing each assembler:

- Bybit V5 WebSocket public order book: snapshot/delta processing, zero-size deletion, `u`, and cross-sequence `seq`.
- OKX V5 WebSocket order-book channels: snapshot versus incremental channels, `action`, `prevSeqId`, `seqId`, no-op updates, maintenance sequence resets, and current channel names/access restrictions.
- Bitget WebSocket depth channel: snapshot-only `books1/books5/books15`, incremental `books`, raw-text CRC32 construction, and sequence behavior.
- HyperLiquid WebSocket subscriptions: route names, `subscriptionResponse`, `l2Book` snapshot format, `isSnapshot` on time-series private feeds, and heartbeat behavior.
- Binance official depth-stream local-order-book procedure for Spot and Futures.

Store the verification date and any protocol ambiguity in:

```text
docs/ROUTED_MODE_READINESS.md
```

Do not rely solely on stale comments already present in the fork.

---

## Final success condition

This repair is complete only when a deterministic test can run multiple venues, multiple symbols, multiple stream types, and duplicate consumers concurrently through the fork and prove all of the following:

```text
no message theft
no silent route loss
no stale cross-epoch state
no lexicographic price ordering
no delta-as-snapshot output
no trusted book after lag/gap/checksum failure
correct recovery after fresh snapshot/resync
```

Only then may the Ratatui multi-venue application remove its `routed`-mode safety gate.
