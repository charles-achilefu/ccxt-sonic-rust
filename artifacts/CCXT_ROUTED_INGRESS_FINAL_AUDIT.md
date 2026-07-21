# CCXT routed-ingress correctness: final delta audit

Date: 2026-07-21  
Branch: `agent/fix-routed-ws-orderbooks`  
Base/current commit before repair commit: `3824b7da3d09832264495f01f5d02385a09dca0c`

## 1. Executive verdict

**Deterministic correctness gates pass, but Ratatui routed mode is not yet cleared for enablement.**

The candidate implementation now has a structurally exclusive physical receiver, bounded route-aware fan-out, correct `DropOldest`, typed route identity, numeric order-book storage, venue-specific reconstruction, epoch rejection, lag invalidation, and deterministic reconnect subscription planning. Formatting, workspace checking, and strict Clippy pass.

Two release gates remain open:

1. Venue acknowledgement frames are classified and routed, and the canonical registry's epoch-correlation logic is tested, but production venue control consumers do not yet call `WsClient::acknowledge_subscription`.
2. The repository has no concurrent five-venue live smoke harness that captures the required operational counters. Existing live tests are fragmented and do not prove the requested matrix.

The existing circuit-breaker event test also times out when the correct `ccxt-core` package is selected. This is qualified separately and is not represented as a workspace pass.

## 2. State and ownership

User-owned pre-existing changes were preserved:

- deletion of `CCXT_MULTI_VENUE_RATATUI_CODEX_BLUEPRINT.md:Zone.Identifier`
- deletion of `CCXT_ROUTING_ORDERBOOK_CORRECTNESS_CODEX_FIX.md:Zone.Identifier`

Those files were not restored or intentionally included in the repair.

Candidate files changed or added:

- `ccxt-core/src/lib.rs`
- `ccxt-core/src/types/orderbook.rs`
- `ccxt-core/src/ws_client/config.rs`
- `ccxt-core/src/ws_client/inbound_queue.rs` (new)
- `ccxt-core/src/ws_client/mod.rs`
- `ccxt-core/src/ws_client/reconnect.rs`
- `ccxt-core/src/ws_client/subscription.rs`
- `ccxt-core/src/ws_router.rs` (new)
- `ccxt-exchanges/src/orderbook_assembler.rs` (new)
- `ccxt-exchanges/src/ws_routing.rs` (new)
- Binance, OKX, Bybit, Bitget, and HyperLiquid WebSocket adapter files listed by `git status`
- `ccxt-exchanges/tests/orderbook_resync_test.rs`

## 3. Architecture before and after

Before, venue watchers could consume the same physical inbound queue independently, and a slow or racing watcher could steal messages from another logical subscription.

After:

```text
physical socket reader (one lease)
  -> bounded InboundQueue
  -> RoutedWsClient classifier
  -> bounded per-RouteKey broadcast ring
  -> venue parser / book assembler
  -> trusted public stream only after Live
```

`WsClient::take_inbound_receiver` is crate-private and guarded by an atomic one-time lease. Production raw `receive` is no longer public; its compatibility form is test-only. `RoutedWsClient` is the sole physical consumer for the routed venues. Binance uses the same one-reader lease through `spawn_single_reader_dispatch`.

Repository-wide receive audit results:

- `ccxt-core/src/ws_client/mod.rs`: test-only compatibility receive and tests.
- `ccxt-exchanges/src/ws_routing.rs`: architecture-test string checks, not a receive call.
- `examples/binance_websocket_reconnect_example.rs`: printed example text, not executable consumption.
- No venue watcher directly calls production `WsClient::receive`.

The `venue_watchers_cannot_consume_the_physical_receiver` architecture test enforces this boundary for all routed venue watcher sources.

## 4. Bounded fan-out and lag policy

`InboundQueue` supports `Block`, `DropNewest`, and corrected `DropOldest`; the latter removes the front element and retains the new arrival. Route fan-out uses independent bounded broadcast rings. A slow route cannot await/block the central reader.

The deterministic one-reader test saturates route A, proves the exact missed count of 6, continues ordered route-B delivery, continues route-C control/lifecycle delivery, and completes router shutdown within one second. Book-route lag produces a structured `RouteLag { missed }` transition and terminates the trusted stream rather than leaving a silently stale `Live` book.

## 5. Route identity

`RouteKey` is semantic, not display-string identity. It contains:

| Field | Purpose |
|---|---|
| `venue` | Exchange identity |
| `product` | Spot, USD-M, linear, swap, perpetual, private, etc. |
| `category` | Market data, ack, error, heartbeat, lifecycle, unknown, raw |
| `channel` | Exact venue channel |
| `canonical_instrument` | Unified instrument identity |
| `venue_instrument` | Native identifier where needed |
| `depth` | Book depth when protocol-relevant |

Collision fixtures pass for Binance Spot/USD-M, Bybit Spot/Linear, OKX Spot/Swap, Bitget product families, two book depths, trade/book channel separation, and canonical/native instrument differences.

## 6. Control and unknown traffic

Classifiers explicitly identify data, subscription acknowledgement, subscription error, heartbeat, control, and unknown traffic. Connection states are published as routed lifecycle events. Unknown frames are counted, retain a bounded latest structured sample with venue/connection/epoch metadata, and log only the first and each 100th observation.

Unknown diagnostics are available programmatically through `unknown_messages()` and `unknown_sample()` for a future diagnostics screen.

## 7. Per-venue order-book protocol audit

| Venue | Fixture contract | Continuity and recovery | Publication gate |
|---|---|---|---|
| OKX | Spot `books`; `books5` replacement channel | `seqId`/`prevSeqId`; empty `prev==seq` accepted; unexplained gap/regression desynchronizes; documented continuous reset accepted; fixed-zero checksum ignored; new snapshot restores `Live` | Only assembler `Some(book)` is emitted; errors/lifecycle/lag terminate trust |
| Bitget | Current `books`, `books1`, `books5`, `books50` | Current production ignores removed checksum; `seq`/`pseq` gap and regression gates; snapshot channels replace; legacy CRC exists only as explicit test-only compatibility | Gap/regression leaves `Live`; fresh snapshot required |
| Bybit | V5 linear `orderbook.1` and incremental depth 50 | Depth 1 snapshot-only; snapshots and `u=1` replace; zero quantity deletes; stale updates ignored; update/cross-sequence gap or regression desynchronizes; reconnect clears sequence state | Only valid snapshot/delta output is emitted |
| HyperLiquid | Perpetual `l2Book` snapshot | Each snapshot replaces numeric state; malformed/crossed data fails; epoch replacement invalidates old state | Valid replacement snapshot only |
| Binance | Spot/USD-M snapshot plus depth delta | Existing REST snapshot bridge and `U/u/pu` gates retained; numeric BTreeMap levels; generation change forces resync; delayed old-epoch delta rejected | Unsynchronized data buffers; stale epoch cannot mutate levels or nonce |

Protocol references used for the fixture decisions:

- OKX V5 order-book channel documentation and OKX checksum deprecation notice.
- Bitget current contract WebSocket order-book channel documentation.
- Bybit V5 public order-book documentation.
- Binance Spot and USD-M depth-stream sequence contracts.

## 8. Epoch, reconnect, and publication behavior

Inbound envelopes contain stable connection ID, monotonic ingress sequence, successful connection epoch, and local receive timestamps. Venue assemblers record their current epoch. A lower epoch increments a rejection diagnostic and cannot alter numeric levels, nonce, current epoch, or `Live` status. A higher epoch invalidates prior synchronization and requires the venue's authoritative boundary.

The shared epoch-10/epoch-11 OKX test proves replacement state is unchanged after a delayed epoch-10 delta. A separate Binance test proves bids, asks, nonce, and epoch-11 synchronization remain unchanged while the stale rejection counter becomes 1.

Every transition away from `Live` is represented by `BookHealth` with reason, connection epoch, timestamp, and transition count. `routed_book_stream` never emits an assembler error as a trusted book.

## 9. Subscription restoration

The core canonical registry owns subscribe/unsubscribe wire messages, logical reference counts, replay generation, send result, acknowledgement generation, and stable diagnostics. Tests prove:

- duplicate logical consumers share one outbound subscribe;
- release sends unsubscribe only at zero references;
- dropped subscriptions are excluded from replay;
- replay order is deterministic;
- each active subscription is planned once per epoch;
- partial send failure leaves only the failed route `Failed`;
- stale-epoch acknowledgement is rejected;
- current-epoch acknowledgement is accepted;
- repeated replay calls in one epoch do not multiply subscriptions.

OKX, Bybit, Bitget, and HyperLiquid send paths use this canonical registry. Their older typed vectors remain non-authoritative compatibility mirrors. Binance replay stream names are sorted before deterministic chunking.

Open gate: production venue acknowledgement frames currently reach typed control routes but are not consumed to invoke `acknowledge_subscription`. Therefore operational status remains `Sent` until this wiring is added, even though epoch-correlation behavior itself is tested.

## 10. Focused regression results

| Gate | Result |
|---|---|
| `cargo test -p ccxt-core inbound_queue::tests -- --nocapture` | PASS: 8 |
| `cargo test -p ccxt-core ws_router::tests -- --nocapture` | PASS: 8, repeated successfully |
| `cargo test -p ccxt-core numeric_price_order_crosses -- --nocapture` | PASS: 1 |
| `cargo test -p ccxt-core ws_client::subscription::tests -- --nocapture` | PASS: 2 |
| `cargo test -p ccxt-exchanges orderbook_assembler::tests -- --nocapture` | PASS: 11 |
| `cargo test -p ccxt-exchanges --test orderbook_resync_test -- --nocapture` | PASS: 8 |
| `cargo test -p ccxt-exchanges full_subscriber_is_closed_and_lag_is_counted -- --nocapture` | PASS: 1 |
| `cargo test -p ccxt-exchanges ws_routing::tests -- --nocapture` | PASS: 3 |
| Binance handler tests | PASS: 5, including stale epoch |
| Existing venue WebSocket unit groups | PASS: OKX 18, Bybit 23, Bitget 40, HyperLiquid 2 |
| `cargo fmt --all -- --check` | PASS |
| `cargo check --workspace --all-targets` | PASS |
| `cargo clippy --workspace --all-targets -- -D warnings` | PASS |

One initial router-matrix run exposed a test-capacity mistake in the unknown-diagnostics fixture. The fixture used a capacity smaller than lifecycle plus payload traffic. It was corrected to test unknown diagnostics independently; both repeated router runs pass.

## 11. Baseline qualification

| Check | Classification | Evidence |
|---|---|---|
| Exact requested unqualified `cargo test circuit_breaker_with_events ...` | PASS WITH ZERO MATCHED TESTS | Root package does not contain the filtered test; this is not a meaningful gate |
| Package-qualified `timeout 180s cargo test -p ccxt-core circuit_breaker_with_events -- --nocapture --test-threads=1` | PRE-EXISTING TIMEOUT | One test starts and does not finish; external timeout exits 124 |
| Binance resync rate limit | PASS | Production policy remains 5000 ms; stale test/comment claiming 1 second were corrected; 8 integration cases pass |

No claim is made that the unrestricted full workspace test suite passes while the circuit-breaker timeout remains.

## 12. GitNexus verification

Branch index refreshed after edits:

- 9,367 nodes
- 21,448 edges
- 571 clusters
- 300 execution flows
- index status up to date at `3824b7d`

`detect-changes --scope all` maps 15 tracked code/test files to 207 symbols and 54 affected processes, aggregate risk **CRITICAL**. This is expected for a cross-cutting ingress repair and was not ignored. Individual edits were preceded by symbol impact checks. Notable warnings included `WsClient::connect`/replay paths and `BookHealth::transition`; the latter had 5 direct callers, 14 impacted symbols, and one affected flow. All corresponding focused regressions and strict Clippy pass.

The comparison to `main` is broader (129 files/1,088 symbols/154 processes) because the branch contains work predating this delta audit; it is not used as the delta-only scope. Structural cycle check reports `cycleCount: 0`.

## 13. Live/network results

The exact Binance benchmark host was checked without VPN on 2026-07-21:

- TLS connection to `data-stream.binance.vision:443`: PASS, TLS 1.2, certificate `*.binance.vision`, verification OK.
- HTTP reachability to the combined-stream URL: PASS to Binance; HTTP 400 is expected without WebSocket upgrade headers.
- Earlier `binance_kline_1s_top10` capture: 600 messages and 201,277 bytes without VPN.
- Ratatui process under the automation PTY: NOT QUALIFIED; Crossterm could not query cursor position from the non-interactive harness before the network view was available.

The screenshot's no-VPN `tls handshake eof` is therefore best classified as a transient/local network-path failure. The benchmark and UI use the same default host, and the successful corpus capture demonstrates that parser logic is not the handshake cause.

Five-venue concurrent smoke: **NOT RUN / GATE OPEN**. No existing test exercises all five venues, two instruments, all public channels, duplicate consumers, controlled reconnect, and the complete counter set in one bounded harness. Fragmented live tests cannot substitute for that proof.

## 14. Unresolved risks and Ratatui enablement criteria

Ratatui routed mode must remain disabled until all of the following are true:

1. A control-route supervisor correlates OKX, Bybit, Bitget, and HyperLiquid subscription success/failure with the exact canonical key and envelope epoch, and production tests prove stale acknowledgements cannot mark current routes healthy.
2. The package-qualified circuit-breaker event timeout is diagnosed or formally excluded with an approved baseline waiver.
3. A concurrent live harness runs all five venues with at least two instruments where supported, trades, ticker, candles, books, duplicate logical consumers, and controlled reconnect.
4. That harness records connection/subscription/message/parse/unknown/lag/gap/resync/reconnect/replay/stale-epoch/crossed-book/shutdown metrics.
5. After injected lag, gap, or reconnect, no book reports `Live` before an authoritative replacement boundary.
6. The five-venue smoke completes bounded shutdown and shows no multiplied subscriptions after repeated reconnects.

Until those gates pass, the deterministic repair is suitable for continued integration testing but not for declaring routed Ratatui production-ready.
