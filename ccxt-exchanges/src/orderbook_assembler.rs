//! Venue-specific local order-book reconstruction.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use ccxt_core::error::{Error, Result};
use ccxt_core::json::JsonValue;
use ccxt_core::types::financial::{Amount, Price};
use ccxt_core::types::{OrderBook, OrderBookDelta, OrderBookEntry, Symbol};
use rust_decimal::Decimal;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

/// Why a locally reconstructed book stopped being trustworthy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BookDesyncReason {
    RouteLag { missed: u64 },
    SequenceGap,
    SequenceRegression,
    Reconnect,
    InvalidSnapshot,
    MalformedLevel,
    SubscriptionReset,
    CrossedBook,
}

/// Explicit trust state shared by venue-specific assemblers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BookState {
    Uninitialized,
    Buffering,
    Live,
    Desynchronized,
    Resynchronizing,
    Failed,
}

#[derive(Clone, Debug)]
pub(crate) struct BookHealth {
    pub state: BookState,
    pub reason: Option<BookDesyncReason>,
    pub connection_epoch: u64,
    pub instrument: Arc<str>,
    pub transitioned_at: i64,
    pub transition_count: u64,
    pub stale_epoch_rejections: u64,
}

impl BookHealth {
    fn new(instrument: &str) -> Self {
        Self {
            state: BookState::Uninitialized,
            reason: None,
            connection_epoch: 0,
            instrument: Arc::from(instrument),
            transitioned_at: 0,
            transition_count: 0,
            stale_epoch_rejections: 0,
        }
    }

    fn transition(
        &mut self,
        state: BookState,
        reason: Option<BookDesyncReason>,
        connection_epoch: u64,
        timestamp: i64,
    ) {
        self.state = state.clone();
        self.reason.clone_from(&reason);
        self.connection_epoch = connection_epoch;
        self.transitioned_at = timestamp;
        self.transition_count += 1;
        tracing::warn!(
            instrument = %self.instrument,
            ?state,
            ?reason,
            connection_epoch,
            timestamp,
            transition_count = self.transition_count,
            "order_book_state_transition"
        );
    }

    fn live(&mut self, epoch: u64, timestamp: i64) {
        self.transition(BookState::Live, None, epoch, timestamp);
    }

    pub(crate) fn desynchronize(&mut self, reason: BookDesyncReason, epoch: u64, timestamp: i64) {
        self.transition(BookState::Desynchronized, Some(reason), epoch, timestamp);
    }

    fn resynchronizing(&mut self, reason: BookDesyncReason, epoch: u64, timestamp: i64) {
        self.transition(BookState::Resynchronizing, Some(reason), epoch, timestamp);
    }

    fn buffering(&mut self, epoch: u64, timestamp: i64) {
        self.transition(BookState::Buffering, None, epoch, timestamp);
    }

    fn fail(&mut self, reason: BookDesyncReason, epoch: u64, timestamp: i64) {
        self.transition(BookState::Failed, Some(reason), epoch, timestamp);
    }

    fn reject_stale_epoch(&mut self, received_epoch: u64, timestamp: i64) {
        self.stale_epoch_rejections += 1;
        tracing::warn!(
            instrument = %self.instrument,
            current_epoch = self.connection_epoch,
            received_epoch,
            timestamp,
            stale_epoch_rejections = self.stale_epoch_rejections,
            "order_book_stale_epoch_rejected"
        );
    }
}

pub(crate) trait VenueBookAssembler: Send + 'static {
    fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>>;
    fn health_mut(&mut self) -> &mut BookHealth;
}

#[derive(Clone, Debug, Default)]
struct NumericBook {
    bids: BTreeMap<Price, Amount>,
    asks: BTreeMap<Price, Amount>,
}

impl NumericBook {
    fn replace(&mut self, bids: &[OrderBookEntry], asks: &[OrderBookEntry]) {
        self.bids.clear();
        self.asks.clear();
        self.apply(bids, asks);
    }

    fn apply(&mut self, bids: &[OrderBookEntry], asks: &[OrderBookEntry]) {
        Self::apply_side(&mut self.bids, bids);
        Self::apply_side(&mut self.asks, asks);
    }

    fn apply_side(side: &mut BTreeMap<Price, Amount>, updates: &[OrderBookEntry]) {
        for update in updates {
            if update.amount.as_decimal().is_zero() {
                side.remove(&update.price);
            } else {
                side.insert(update.price, update.amount);
            }
        }
    }

    fn order_book(
        &self,
        symbol: &str,
        timestamp: i64,
        nonce: Option<i64>,
        maximum_depth: usize,
    ) -> Result<OrderBook> {
        if self
            .bids
            .last_key_value()
            .zip(self.asks.first_key_value())
            .is_some_and(|((bid, _), (ask, _))| bid >= ask)
        {
            return Err(Error::invalid_request("Crossed order-book snapshot"));
        }
        let bids = self
            .bids
            .iter()
            .rev()
            .take(maximum_depth)
            .map(|(price, amount)| OrderBookEntry::new(*price, *amount))
            .collect();
        let asks = self
            .asks
            .iter()
            .take(maximum_depth)
            .map(|(price, amount)| OrderBookEntry::new(*price, *amount))
            .collect();
        let mut book = OrderBook::new(Symbol::from(symbol), timestamp);
        book.reset_from_snapshot(bids, asks, timestamp, nonce);
        Ok(book)
    }
}

fn text<'a>(value: &'a JsonValue, key: &str) -> Option<&'a str> {
    value.get(key).and_then(|item| item.as_str())
}

fn integer(value: &JsonValue, key: &str) -> Option<i64> {
    value
        .get(key)
        .and_then(|item| item.as_i64().or_else(|| item.as_str()?.parse().ok()))
}

fn timestamp(value: &JsonValue) -> i64 {
    integer(value, "ts").unwrap_or_default()
}

fn levels(value: &JsonValue, key: &str) -> Result<Vec<OrderBookEntry>> {
    let Some(rows) = value.get(key).and_then(|item| item.as_array()) else {
        return Ok(Vec::new());
    };
    rows.iter()
        .map(|row| {
            let row = row
                .as_array()
                .ok_or_else(|| Error::invalid_request("Order-book level must be an array"))?;
            let price = row
                .first()
                .and_then(|item| item.as_str())
                .ok_or_else(|| Error::invalid_request("Order-book level is missing price"))?;
            let amount = row
                .get(1)
                .and_then(|item| item.as_str())
                .ok_or_else(|| Error::invalid_request("Order-book level is missing amount"))?;
            Ok(OrderBookEntry::new(
                Price::new(Decimal::from_str(price).map_err(|error| {
                    Error::invalid_request(format!("Invalid order-book price: {error}"))
                })?),
                Amount::new(Decimal::from_str(amount).map_err(|error| {
                    Error::invalid_request(format!("Invalid order-book amount: {error}"))
                })?),
            ))
        })
        .collect()
}

fn first_data(message: &JsonValue) -> Result<&JsonValue> {
    message
        .get("data")
        .and_then(|data| data.as_array())
        .and_then(|data| data.first())
        .ok_or_else(|| Error::invalid_request("Order-book message is missing data"))
}

/// Reconstructs OKX `books` while treating `books5` as snapshots.
/// Protocol fixture: OKX public books, accessed 2026-07-21. Continuity uses
/// `prevSeqId/seqId`; the deprecated checksum is deliberately ignored.
pub(crate) struct OkxBookAssembler {
    symbol: String,
    snapshot_only: bool,
    numeric: NumericBook,
    health: BookHealth,
    maximum_depth: usize,
    last_seq: Option<i64>,
    epoch: Option<u64>,
}

impl OkxBookAssembler {
    pub(crate) fn new(symbol: String, channel: &str) -> Self {
        Self {
            symbol: symbol.clone(),
            snapshot_only: channel == "books5",
            numeric: NumericBook::default(),
            health: BookHealth::new(&symbol),
            maximum_depth: if channel == "books5" { 5 } else { 400 },
            last_seq: None,
            epoch: None,
        }
    }

    pub(crate) fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        if self.epoch.is_some_and(|current| epoch < current) {
            self.health
                .reject_stale_epoch(epoch, timestamp(first_data(message).unwrap_or(message)));
            return Err(Error::network("Stale OKX connection epoch"));
        }
        if self.epoch.is_some_and(|current| epoch > current) {
            self.numeric = NumericBook::default();
            self.health.resynchronizing(
                BookDesyncReason::Reconnect,
                epoch,
                timestamp(first_data(message).unwrap_or(message)),
            );
            self.last_seq = None;
        }
        self.epoch = Some(epoch);
        let data = first_data(message)?;
        let bids = levels(data, "bids").inspect_err(|_error| {
            self.health
                .fail(BookDesyncReason::MalformedLevel, epoch, timestamp(data));
        })?;
        let asks = levels(data, "asks").inspect_err(|_error| {
            self.health
                .fail(BookDesyncReason::MalformedLevel, epoch, timestamp(data));
        })?;
        let sequence = integer(data, "seqId");
        let previous = integer(data, "prevSeqId");
        let action = text(message, "action").unwrap_or("snapshot");

        if self.snapshot_only || action == "snapshot" {
            if !self.snapshot_only && previous.is_some_and(|value| value != -1) {
                self.health.desynchronize(
                    BookDesyncReason::InvalidSnapshot,
                    epoch,
                    timestamp(data),
                );
                return Err(Error::invalid_request("OKX snapshot prevSeqId must be -1"));
            }
            self.numeric.replace(&bids, &asks);
            self.last_seq = sequence;
            let book = self
                .numeric
                .order_book(&self.symbol, timestamp(data), sequence, self.maximum_depth)
                .inspect_err(|_error| {
                    self.health.desynchronize(
                        BookDesyncReason::CrossedBook,
                        epoch,
                        timestamp(data),
                    );
                })?;
            self.health.live(epoch, timestamp(data));
            return Ok(Some(book));
        }

        if self.health.state != BookState::Live {
            self.health.buffering(epoch, timestamp(data));
            return Err(Error::network("OKX book is awaiting a fresh snapshot"));
        }
        let expected = self
            .last_seq
            .ok_or_else(|| Error::network("OKX sequence is absent"))?;
        let Some(sequence) = sequence else {
            self.health
                .desynchronize(BookDesyncReason::SequenceGap, epoch, timestamp(data));
            return Err(Error::network("OKX order-book sequence is missing"));
        };
        if bids.is_empty() && asks.is_empty() && previous == Some(expected) && sequence == expected
        {
            return Ok(None);
        }
        if previous != Some(expected) {
            self.health
                .desynchronize(BookDesyncReason::SequenceGap, epoch, timestamp(data));
            return Err(Error::network("OKX order-book sequence gap"));
        }
        if sequence == expected {
            self.health
                .desynchronize(BookDesyncReason::SequenceRegression, epoch, timestamp(data));
            return Err(Error::network(
                "OKX repeated sequence contained order-book changes",
            ));
        }
        if sequence < expected {
            tracing::warn!(
                instrument = %self.health.instrument,
                previous_sequence = expected,
                reset_sequence = sequence,
                connection_epoch = epoch,
                "OKX order-book sequence reset with continuous prevSeqId"
            );
        }
        self.numeric.apply(&bids, &asks);
        self.last_seq = Some(sequence);
        let book = self
            .numeric
            .order_book(
                &self.symbol,
                timestamp(data),
                Some(sequence),
                self.maximum_depth,
            )
            .inspect_err(|_error| {
                self.health
                    .desynchronize(BookDesyncReason::CrossedBook, epoch, timestamp(data));
            })?;
        Ok(Some(book))
    }
}

impl VenueBookAssembler for OkxBookAssembler {
    fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        OkxBookAssembler::apply(self, message, epoch)
    }

    fn health_mut(&mut self) -> &mut BookHealth {
        &mut self.health
    }
}

/// Reconstructs Bybit snapshot/delta order books.
/// Protocol fixture: Bybit V5 linear orderbook, accessed 2026-07-21. New
/// snapshots replace state, depth 1 is snapshot-only, and `u=1` is a restart.
pub(crate) struct BybitBookAssembler {
    symbol: String,
    snapshot_only: bool,
    numeric: NumericBook,
    health: BookHealth,
    maximum_depth: usize,
    last_update_id: Option<i64>,
    last_cross_sequence: Option<i64>,
    epoch: Option<u64>,
}

impl BybitBookAssembler {
    pub(crate) fn new(symbol: String, depth: u32) -> Self {
        Self {
            symbol: symbol.clone(),
            snapshot_only: depth == 1,
            numeric: NumericBook::default(),
            health: BookHealth::new(&symbol),
            maximum_depth: depth as usize,
            last_update_id: None,
            last_cross_sequence: None,
            epoch: None,
        }
    }

    pub(crate) fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        if self.epoch.is_some_and(|current| epoch < current) {
            self.health
                .reject_stale_epoch(epoch, integer(message, "ts").unwrap_or_default());
            return Err(Error::network("Stale Bybit connection epoch"));
        }
        if self.epoch.is_some_and(|current| epoch > current) {
            self.health.resynchronizing(
                BookDesyncReason::Reconnect,
                epoch,
                integer(message, "ts").unwrap_or_default(),
            );
            self.numeric = NumericBook::default();
            self.last_update_id = None;
            self.last_cross_sequence = None;
        }
        self.epoch = Some(epoch);
        let data = message
            .get("data")
            .ok_or_else(|| Error::invalid_request("Bybit book is missing data"))?;
        let bids = levels(data, "b").inspect_err(|_error| {
            self.health.fail(
                BookDesyncReason::MalformedLevel,
                epoch,
                integer(message, "ts").unwrap_or_default(),
            );
        })?;
        let asks = levels(data, "a").inspect_err(|_error| {
            self.health.fail(
                BookDesyncReason::MalformedLevel,
                epoch,
                integer(message, "ts").unwrap_or_default(),
            );
        })?;
        let update_id = integer(data, "u");
        let cross_sequence = integer(data, "seq");
        let kind = text(message, "type").unwrap_or("snapshot");

        if kind == "snapshot" || update_id == Some(1) {
            self.numeric.replace(&bids, &asks);
            self.last_update_id = update_id;
            self.last_cross_sequence = cross_sequence;
            let event_time = integer(message, "ts").unwrap_or_default();
            let book = self
                .numeric
                .order_book(&self.symbol, event_time, update_id, self.maximum_depth)
                .inspect_err(|_error| {
                    self.health
                        .desynchronize(BookDesyncReason::CrossedBook, epoch, event_time);
                })?;
            self.health.live(epoch, event_time);
            return Ok(Some(book));
        }
        if self.snapshot_only {
            self.health.desynchronize(
                BookDesyncReason::InvalidSnapshot,
                epoch,
                integer(message, "ts").unwrap_or_default(),
            );
            return Err(Error::network("Bybit depth-1 channel emitted a delta"));
        }
        if self.health.state != BookState::Live {
            self.health
                .buffering(epoch, integer(message, "ts").unwrap_or_default());
            return Err(Error::network("Bybit book is awaiting a fresh snapshot"));
        }
        if update_id
            .zip(self.last_update_id)
            .is_some_and(|(next, last)| next <= last)
        {
            return Ok(None);
        }
        if update_id
            .zip(self.last_update_id)
            .is_some_and(|(next, last)| next != last + 1)
        {
            self.health.desynchronize(
                BookDesyncReason::SequenceGap,
                epoch,
                integer(message, "ts").unwrap_or_default(),
            );
            return Err(Error::network("Bybit order-book update-id gap"));
        }
        if cross_sequence
            .zip(self.last_cross_sequence)
            .is_some_and(|(next, last)| next <= last)
        {
            self.health.desynchronize(
                BookDesyncReason::SequenceRegression,
                epoch,
                integer(message, "ts").unwrap_or_default(),
            );
            return Err(Error::network("Bybit cross-sequence regressed"));
        }
        self.numeric.apply(&bids, &asks);
        self.last_update_id = update_id;
        self.last_cross_sequence = cross_sequence;
        let event_time = integer(message, "ts").unwrap_or_default();
        let book = self
            .numeric
            .order_book(&self.symbol, event_time, update_id, self.maximum_depth)
            .inspect_err(|_error| {
                self.health
                    .desynchronize(BookDesyncReason::CrossedBook, epoch, event_time);
            })?;
        Ok(Some(book))
    }
}

impl VenueBookAssembler for BybitBookAssembler {
    fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        BybitBookAssembler::apply(self, message, epoch)
    }

    fn health_mut(&mut self) -> &mut BookHealth {
        &mut self.health
    }
}

#[derive(Clone, Debug)]
struct BitgetLevel {
    amount: Amount,
}

/// Reconstructs current Bitget books using `seq/pseq` continuity.
/// Protocol fixture: Bitget contract books, accessed 2026-07-21. `books1/5/50`
/// are snapshot-only; the removed legacy checksum is never consulted.
pub(crate) struct BitgetBookAssembler {
    symbol: String,
    snapshot_only: bool,
    bids: BTreeMap<Price, BitgetLevel>,
    asks: BTreeMap<Price, BitgetLevel>,
    health: BookHealth,
    maximum_depth: usize,
    last_seq: Option<i64>,
    epoch: Option<u64>,
}

impl BitgetBookAssembler {
    pub(crate) fn new(symbol: String, channel: &str) -> Self {
        Self {
            symbol: symbol.clone(),
            snapshot_only: matches!(channel, "books1" | "books5" | "books50"),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            health: BookHealth::new(&symbol),
            maximum_depth: channel
                .strip_prefix("books")
                .and_then(|value| value.parse().ok())
                .unwrap_or(400),
            last_seq: None,
            epoch: None,
        }
    }

    pub(crate) fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        if self.epoch.is_some_and(|current| epoch < current) {
            self.health
                .reject_stale_epoch(epoch, timestamp(first_data(message).unwrap_or(message)));
            return Err(Error::network("Stale Bitget connection epoch"));
        }
        if self.epoch.is_some_and(|current| epoch > current) {
            self.health.resynchronizing(
                BookDesyncReason::Reconnect,
                epoch,
                timestamp(first_data(message).unwrap_or(message)),
            );
            self.bids.clear();
            self.asks.clear();
        }
        self.epoch = Some(epoch);
        let data = first_data(message)?;
        let action = text(message, "action").unwrap_or("snapshot");
        let sequence = integer(data, "seq");

        if self.snapshot_only || action == "snapshot" {
            self.bids.clear();
            self.asks.clear();
        } else if self.health.state != BookState::Live {
            self.health.buffering(epoch, timestamp(data));
            return Err(Error::network("Bitget book is awaiting a fresh snapshot"));
        } else if integer(data, "pseq")
            .zip(self.last_seq)
            .is_some_and(|(previous, last)| previous != last)
        {
            self.health
                .desynchronize(BookDesyncReason::SequenceGap, epoch, timestamp(data));
            return Err(Error::network("Bitget order-book sequence gap"));
        } else if sequence
            .zip(self.last_seq)
            .is_some_and(|(next, last)| next <= last)
        {
            self.health
                .desynchronize(BookDesyncReason::SequenceRegression, epoch, timestamp(data));
            return Err(Error::network("Bitget order-book sequence regressed"));
        }

        Self::apply_wire_side(&mut self.bids, data, "bids").inspect_err(|_error| {
            self.health
                .fail(BookDesyncReason::MalformedLevel, epoch, timestamp(data));
        })?;
        Self::apply_wire_side(&mut self.asks, data, "asks").inspect_err(|_error| {
            self.health
                .fail(BookDesyncReason::MalformedLevel, epoch, timestamp(data));
        })?;
        self.last_seq = sequence;
        let book = self
            .order_book(timestamp(data), sequence)
            .inspect_err(|_error| {
                self.health
                    .desynchronize(BookDesyncReason::CrossedBook, epoch, timestamp(data));
            })?;
        self.health.live(epoch, timestamp(data));
        Ok(Some(book))
    }

    fn apply_wire_side(
        side: &mut BTreeMap<Price, BitgetLevel>,
        data: &JsonValue,
        key: &str,
    ) -> Result<()> {
        let Some(rows) = data.get(key).and_then(|item| item.as_array()) else {
            return Ok(());
        };
        for row in rows {
            let row = row
                .as_array()
                .ok_or_else(|| Error::invalid_request("Bitget level must be an array"))?;
            let wire_price = row
                .first()
                .and_then(|item| item.as_str())
                .ok_or_else(|| Error::invalid_request("Bitget level is missing its wire price"))?;
            let wire_amount = row
                .get(1)
                .and_then(|item| item.as_str())
                .ok_or_else(|| Error::invalid_request("Bitget level is missing its wire amount"))?;
            let price = Price::new(Decimal::from_str(wire_price).map_err(|error| {
                Error::invalid_request(format!("Invalid Bitget price: {error}"))
            })?);
            let amount = Amount::new(Decimal::from_str(wire_amount).map_err(|error| {
                Error::invalid_request(format!("Invalid Bitget amount: {error}"))
            })?);
            if amount.as_decimal().is_zero() {
                side.remove(&price);
            } else {
                side.insert(price, BitgetLevel { amount });
            }
        }
        Ok(())
    }

    fn order_book(&self, timestamp: i64, nonce: Option<i64>) -> Result<OrderBook> {
        if self
            .bids
            .last_key_value()
            .zip(self.asks.first_key_value())
            .is_some_and(|((bid, _), (ask, _))| bid >= ask)
        {
            return Err(Error::invalid_request("Crossed Bitget order book"));
        }
        let bids = self
            .bids
            .iter()
            .rev()
            .take(self.maximum_depth)
            .map(|(price, level)| OrderBookEntry::new(*price, level.amount))
            .collect();
        let asks = self
            .asks
            .iter()
            .take(self.maximum_depth)
            .map(|(price, level)| OrderBookEntry::new(*price, level.amount))
            .collect();
        let mut book = OrderBook::new(Symbol::from(self.symbol.as_str()), timestamp);
        book.reset_from_snapshot(bids, asks, timestamp, nonce);
        Ok(book)
    }
}

impl VenueBookAssembler for BitgetBookAssembler {
    fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        BitgetBookAssembler::apply(self, message, epoch)
    }

    fn health_mut(&mut self) -> &mut BookHealth {
        &mut self.health
    }
}

/// Binance Spot/USD-M snapshot+diff assembler.
///
/// Protocol fixture: Binance Spot WebSocket `@depth`, accessed 2026-07-21.
/// Buffered events bridge the REST `lastUpdateId`; a gap requires a new snapshot.
#[allow(dead_code)]
pub(crate) struct BinanceBookAssembler {
    symbol: String,
    is_futures: bool,
    numeric: NumericBook,
    health: BookHealth,
    last_update_id: Option<i64>,
    epoch: Option<u64>,
    maximum_depth: usize,
}

#[allow(dead_code)]
impl BinanceBookAssembler {
    pub(crate) fn new(symbol: String, is_futures: bool, maximum_depth: usize) -> Self {
        Self {
            symbol: symbol.clone(),
            is_futures,
            numeric: NumericBook::default(),
            health: BookHealth::new(&symbol),
            last_update_id: None,
            epoch: None,
            maximum_depth,
        }
    }

    pub(crate) fn apply_snapshot(
        &mut self,
        snapshot: &OrderBook,
        epoch: u64,
    ) -> Result<Option<OrderBook>> {
        if self.epoch.is_some_and(|current| epoch < current) {
            self.health.reject_stale_epoch(epoch, snapshot.timestamp);
            return Err(Error::network("Stale Binance snapshot epoch"));
        }
        self.epoch = Some(epoch);
        self.numeric.replace(&snapshot.bids, &snapshot.asks);
        self.last_update_id = snapshot.nonce;
        let book = self.numeric.order_book(
            &self.symbol,
            snapshot.timestamp,
            snapshot.nonce,
            self.maximum_depth,
        )?;
        self.health.live(epoch, snapshot.timestamp);
        Ok(Some(book))
    }

    pub(crate) fn apply_delta(
        &mut self,
        delta: &OrderBookDelta,
        epoch: u64,
    ) -> Result<Option<OrderBook>> {
        if self.epoch.is_some_and(|current| epoch != current) {
            if epoch < self.epoch.unwrap_or_default() {
                self.health.reject_stale_epoch(epoch, delta.timestamp);
            } else {
                self.health
                    .desynchronize(BookDesyncReason::Reconnect, epoch, delta.timestamp);
            }
            return Err(Error::network("Binance epoch changed; snapshot required"));
        }
        if self.health.state != BookState::Live {
            return Err(Error::network("Binance book is awaiting a snapshot"));
        }
        let last = self
            .last_update_id
            .ok_or_else(|| Error::network("Binance snapshot sequence is absent"))?;
        if delta.final_update_id <= last {
            return Ok(None);
        }
        let expected = last + 1;
        let continuous = if self.is_futures {
            delta.prev_final_update_id == Some(last)
        } else {
            delta.first_update_id <= expected && delta.final_update_id >= expected
        };
        if !continuous {
            self.health
                .desynchronize(BookDesyncReason::SequenceGap, epoch, delta.timestamp);
            return Err(Error::network("Binance order-book sequence gap"));
        }
        self.numeric.apply(&delta.bids, &delta.asks);
        self.last_update_id = Some(delta.final_update_id);
        let book = self.numeric.order_book(
            &self.symbol,
            delta.timestamp,
            Some(delta.final_update_id),
            self.maximum_depth,
        )?;
        Ok(Some(book))
    }
}

/// HyperLiquid `l2Book` assembler.
///
/// Protocol fixture: HyperLiquid WebSocket `l2Book` (perpetual), accessed
/// 2026-07-21. Every push is an authoritative `WsBook` replacement snapshot.
pub(crate) struct HyperliquidBookAssembler {
    symbol: String,
    numeric: NumericBook,
    health: BookHealth,
    epoch: Option<u64>,
    maximum_depth: usize,
}

impl HyperliquidBookAssembler {
    pub(crate) fn new(symbol: String, maximum_depth: usize) -> Self {
        Self {
            symbol: symbol.clone(),
            numeric: NumericBook::default(),
            health: BookHealth::new(&symbol),
            epoch: None,
            maximum_depth,
        }
    }

    fn snapshot_levels(data: &JsonValue, side: usize) -> Result<Vec<OrderBookEntry>> {
        let rows = data
            .get("levels")
            .and_then(|value| value.as_array())
            .and_then(|levels| levels.get(side))
            .and_then(|value| value.as_array())
            .ok_or_else(|| Error::invalid_request("HyperLiquid snapshot is missing levels"))?;
        rows.iter()
            .map(|row| {
                let price = text(row, "px")
                    .ok_or_else(|| Error::invalid_request("HyperLiquid level is missing px"))?;
                let amount = text(row, "sz")
                    .ok_or_else(|| Error::invalid_request("HyperLiquid level is missing sz"))?;
                Ok(OrderBookEntry::new(
                    Price::new(Decimal::from_str(price).map_err(|error| {
                        Error::invalid_request(format!("Invalid HyperLiquid price: {error}"))
                    })?),
                    Amount::new(Decimal::from_str(amount).map_err(|error| {
                        Error::invalid_request(format!("Invalid HyperLiquid amount: {error}"))
                    })?),
                ))
            })
            .collect()
    }

    pub(crate) fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        let data = message.get("data").unwrap_or(message);
        let event_time = integer(data, "time").unwrap_or_default();
        if self.epoch.is_some_and(|current| epoch < current) {
            self.health.reject_stale_epoch(epoch, event_time);
            return Err(Error::network("Stale HyperLiquid connection epoch"));
        }
        if self.epoch.is_some_and(|current| epoch > current) {
            self.health
                .resynchronizing(BookDesyncReason::Reconnect, epoch, event_time);
            self.numeric = NumericBook::default();
        }
        self.epoch = Some(epoch);
        let bids = Self::snapshot_levels(data, 0).inspect_err(|_error| {
            self.health
                .fail(BookDesyncReason::MalformedLevel, epoch, event_time);
        })?;
        let asks = Self::snapshot_levels(data, 1).inspect_err(|_error| {
            self.health
                .fail(BookDesyncReason::MalformedLevel, epoch, event_time);
        })?;
        self.numeric.replace(&bids, &asks);
        let book = self
            .numeric
            .order_book(&self.symbol, event_time, None, self.maximum_depth)?;
        self.health.live(epoch, event_time);
        Ok(Some(book))
    }
}

impl VenueBookAssembler for HyperliquidBookAssembler {
    fn apply(&mut self, message: &JsonValue, epoch: u64) -> Result<Option<OrderBook>> {
        HyperliquidBookAssembler::apply(self, message, epoch)
    }

    fn health_mut(&mut self) -> &mut BookHealth {
        &mut self.health
    }
}

#[cfg(test)]
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0_u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn okx_spot_books_sequence_reset_gap_and_checksum_zero_contract() {
        let mut assembler = OkxBookAssembler::new("BTC/USDT".into(), "books");
        // OKX Spot public `books`: initial snapshot; checksum is deprecated.
        let snapshot = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["2","3"]],"asks":[["4","5"]],"prevSeqId":-1,"seqId":10,
            "checksum":0,"ts":"1"
        }]});
        assert!(assembler.apply(&snapshot, 1).unwrap().is_some());
        // Normal delta and zero-size deletion.
        let update = sonic_rs::json!({"action":"update","data":[{
            "bids":[["2.0","0"],["3","7"]],"asks":[],"prevSeqId":10,"seqId":11,
            "checksum":0,"ts":"2"
        }]});
        let book = assembler.apply(&update, 1).unwrap().unwrap();
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].price, Price::new(Decimal::from(3)));
        // Documented no-change continuity event.
        let no_change = sonic_rs::json!({"action":"update","data":[{
            "bids":[],"asks":[],"prevSeqId":11,"seqId":11,"checksum":0,"ts":"3"
        }]});
        assert!(assembler.apply(&no_change, 1).unwrap().is_none());
        // Valid continuation ignores the fixed-zero deprecated checksum.
        let continuation = sonic_rs::json!({"action":"update","data":[{
            "bids":[],"asks":[["5","6"]],"prevSeqId":11,"seqId":12,
            "checksum":0,"ts":"4"
        }]});
        assert!(assembler.apply(&continuation, 1).unwrap().is_some());
        // OKX permits seqId reset while prevSeqId still bridges the prior message.
        let reset = sonic_rs::json!({"action":"update","data":[{
            "bids":[["1","2"]],"asks":[],"prevSeqId":12,"seqId":1,
            "checksum":0,"ts":"5"
        }]});
        assert!(assembler.apply(&reset, 1).unwrap().is_some());
        let gap = sonic_rs::json!({"action":"update","data":[{
            "bids":[],"asks":[],"prevSeqId":15,"seqId":16,"checksum":0,"ts":"6"
        }]});
        assert!(assembler.apply(&gap, 1).is_err());
        assert_eq!(assembler.health.state, BookState::Desynchronized);

        // A new authoritative snapshot is the only recovery boundary.
        let recovery = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["6","1"]],"asks":[["7","1"]],"prevSeqId":-1,"seqId":20,
            "checksum":0,"ts":"7"
        }]});
        assert!(assembler.apply(&recovery, 1).unwrap().is_some());
        assert_eq!(assembler.health.state, BookState::Live);
    }

    #[test]
    fn okx_books5_replaces_and_epoch_requires_snapshot() {
        let mut assembler = OkxBookAssembler::new("BTC/USDT".into(), "books5");
        let first = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["2","3"]],"asks":[["4","5"]],"seqId":10,"ts":"1"
        }]});
        assembler.apply(&first, 1).unwrap();
        let replacement = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["1","7"]],"asks":[["5","8"]],"seqId":11,"ts":"2"
        }]});
        let book = assembler.apply(&replacement, 1).unwrap().unwrap();
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].price, Price::new(Decimal::ONE));

        let mut incremental = OkxBookAssembler::new("BTC/USDT".into(), "books");
        incremental.apply(&first, 1).unwrap();
        let update = sonic_rs::json!({"action":"update","data":[{
            "bids":[],"asks":[],"prevSeqId":10,"seqId":10,"ts":"3"
        }]});
        assert!(incremental.apply(&update, 2).is_err());
    }

    #[test]
    fn bybit_linear_depth50_delta_delete_restart_and_gap() {
        let mut assembler = BybitBookAssembler::new("BTC/USDT".into(), 50);
        let snapshot = sonic_rs::json!({"type":"snapshot","ts":1,"data":{
            "b":[["2","3"]],"a":[["4","5"]],"u":10,"seq":20
        }});
        assembler.apply(&snapshot, 1).unwrap();
        let delta = sonic_rs::json!({"type":"delta","ts":2,"data":{
            "b":[["3","7"]],"a":[["4","0"]],"u":11,"seq":21
        }});
        let book = assembler.apply(&delta, 1).unwrap().unwrap();
        assert_eq!(book.bids.len(), 2);
        assert!(book.asks.is_empty());
        let stale = sonic_rs::json!({"type":"delta","ts":3,"data":{
            "b":[["9","9"]],"a":[],"u":11,"seq":22
        }});
        assert!(assembler.apply(&stale, 1).unwrap().is_none());
        assert!(
            !assembler
                .numeric
                .bids
                .contains_key(&Price::new(Decimal::from(9)))
        );
        let gap = sonic_rs::json!({"type":"delta","ts":4,"data":{
            "b":[],"a":[],"u":13,"seq":23
        }});
        assert!(assembler.apply(&gap, 1).is_err());
        let restart = sonic_rs::json!({"type":"delta","ts":5,"data":{
            "b":[["1","8"]],"a":[["5","9"]],"u":1,"seq":24
        }});
        let restarted = assembler.apply(&restart, 1).unwrap().unwrap();
        assert_eq!(restarted.bids[0].price, Price::new(Decimal::ONE));
        assert_eq!(assembler.health.state, BookState::Live);
    }

    #[test]
    fn bybit_snapshot_overwrites_and_cross_sequence_regression_desyncs() {
        let mut assembler = BybitBookAssembler::new("BTC/USDT".into(), 50);
        let first = sonic_rs::json!({"type":"snapshot","data":{
            "b":[["2","3"]],"a":[["4","5"]],"u":10,"seq":20
        }});
        assembler.apply(&first, 1).unwrap();
        let second = sonic_rs::json!({"type":"snapshot","data":{
            "b":[["1","7"]],"a":[],"u":11,"seq":30
        }});
        let book = assembler.apply(&second, 1).unwrap().unwrap();
        assert_eq!(book.bids.len(), 1);
        assert!(book.asks.is_empty());
        let regression = sonic_rs::json!({"type":"delta","data":{
            "b":[],"a":[],"u":12,"seq":29
        }});
        assert!(assembler.apply(&regression, 1).is_err());
    }

    #[test]
    fn bybit_linear_depth1_is_snapshot_only_and_replaces_state() {
        let mut assembler = BybitBookAssembler::new("BTC/USDT".into(), 1);
        let first = sonic_rs::json!({"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":1,"data":{
            "b":[["2","3"]],"a":[["4","5"]],"u":10,"seq":20
        }});
        assembler.apply(&first, 1).unwrap();
        let replacement = sonic_rs::json!({"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":2,"data":{
            "b":[["1","7"]],"a":[["5","8"]],"u":10,"seq":21
        }});
        let book = assembler.apply(&replacement, 1).unwrap().unwrap();
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].price, Price::new(Decimal::ONE));
        let impossible_delta = sonic_rs::json!({"topic":"orderbook.1.BTCUSDT","type":"delta","ts":3,"data":{
            "b":[],"a":[],"u":11,"seq":22
        }});
        assert!(assembler.apply(&impossible_delta, 1).is_err());
    }

    #[test]
    fn bitget_current_books_uses_seq_pseq_and_ignores_removed_checksum() {
        let mut assembler = BitgetBookAssembler::new("BTC/USDT".into(), "books");
        let snapshot = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["2.00","3.000"]],"asks":[["4.0","5.00"]],
            "seq":10,"checksum":12345,"ts":"1"
        }]});
        assert!(assembler.apply(&snapshot, 1).unwrap().is_some());
        let update = sonic_rs::json!({"action":"update","data":[{
            "bids":[["3","7"]],"asks":[],"pseq":10,"seq":11,"checksum":-1,"ts":"2"
        }]});
        assert!(assembler.apply(&update, 1).unwrap().is_some());
        let stale = sonic_rs::json!({"action":"update","data":[{
            "bids":[],"asks":[],"pseq":11,"seq":11,"ts":"3"
        }]});
        assert!(assembler.apply(&stale, 1).is_err());
        let recovery = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["1","2"]],"asks":[["5","6"]],"seq":20,"ts":"4"
        }]});
        assert!(assembler.apply(&recovery, 1).unwrap().is_some());
        let gap = sonic_rs::json!({"action":"update","data":[{
            "bids":[],"asks":[],"pseq":19,"seq":21,"ts":"5"
        }]});
        assert!(assembler.apply(&gap, 1).is_err());
    }

    #[test]
    fn bitget_current_snapshot_channels_books1_books5_books50_replace() {
        for (channel, expected_depth) in [("books1", 1), ("books5", 5), ("books50", 50)] {
            let mut assembler = BitgetBookAssembler::new("BTC/USDT".into(), channel);
            assert!(assembler.snapshot_only);
            assert_eq!(assembler.maximum_depth, expected_depth);
            let first = sonic_rs::json!({"action":"snapshot","data":[{
                "bids":[["2","3"]],"asks":[["4","5"]],"seq":10,"ts":"1"
            }]});
            assembler.apply(&first, 1).unwrap();
            let replacement = sonic_rs::json!({"action":"snapshot","data":[{
                "bids":[["1","7"]],"asks":[["5","8"]],"seq":11,"ts":"2"
            }]});
            let book = assembler.apply(&replacement, 1).unwrap().unwrap();
            assert_eq!(book.bids.len(), 1);
            assert_eq!(book.bids[0].price, Price::new(Decimal::ONE));
        }
    }

    #[test]
    fn legacy_bitget_checksum_compatibility_is_explicit_and_not_production_selectable() {
        struct LegacyBitgetChecksum;
        impl LegacyBitgetChecksum {
            fn validate(text: &str, expected: i32) -> bool {
                crc32(text.as_bytes()) as i32 == expected
            }
        }
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        assert!(LegacyBitgetChecksum::validate(
            "43231.1:4:43232.8:9:43231:6:43232.9:8",
            -1_504_501_796,
        ));
    }

    #[test]
    fn stale_epoch_cannot_modify_current_okx_book_and_snapshot_recovers() {
        let mut assembler = OkxBookAssembler::new("BTC/USDT".into(), "books");
        let first = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["2","3"]],"asks":[["4","5"]],"prevSeqId":-1,"seqId":10,"ts":"1"
        }]});
        assembler.apply(&first, 10).unwrap();
        let replacement = sonic_rs::json!({"action":"snapshot","data":[{
            "bids":[["1","7"]],"asks":[["5","8"]],"prevSeqId":-1,"seqId":20,"ts":"2"
        }]});
        let current = assembler.apply(&replacement, 11).unwrap().unwrap();
        let current_bids = assembler.numeric.bids.clone();
        let state = assembler.health.state.clone();
        let reason = assembler.health.reason.clone();
        let transitions = assembler.health.transition_count;
        let stale = sonic_rs::json!({"action":"update","data":[{
            "bids":[["3","9"]],"asks":[],"prevSeqId":10,"seqId":11,"ts":"3"
        }]});
        assert!(assembler.apply(&stale, 10).is_err());
        assert_eq!(assembler.numeric.bids, current_bids);
        assert_eq!(assembler.health.state, state);
        assert_eq!(assembler.health.reason, reason);
        assert_eq!(assembler.health.transition_count, transitions);
        assert_eq!(assembler.health.connection_epoch, 11);
        assert_eq!(assembler.health.stale_epoch_rejections, 1);
        assert_eq!(current.bids[0].price, Price::new(Decimal::ONE));
    }

    #[test]
    fn hyperliquid_snapshot_replaces_trims_and_rejects_malformed() {
        let mut assembler = HyperliquidBookAssembler::new("BTC/USDC:USDC".into(), 1);
        let snapshot = sonic_rs::json!({"channel":"l2Book","data":{
            "coin":"BTC","time":1,"levels":[
                [{"px":"2","sz":"3"},{"px":"1","sz":"4"}],
                [{"px":"4","sz":"5"},{"px":"5","sz":"6"}]
            ]
        }});
        let book = assembler.apply(&snapshot, 1).unwrap().unwrap();
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.asks.len(), 1);
        let malformed = sonic_rs::json!({"channel":"l2Book","data":{
            "coin":"BTC","time":2,"levels":[[{"px":"bad","sz":"3"}],[]]
        }});
        assert!(assembler.apply(&malformed, 1).is_err());
        assert_eq!(assembler.health.state, BookState::Failed);
        assert_eq!(
            assembler.health.reason,
            Some(BookDesyncReason::MalformedLevel)
        );
    }

    #[test]
    fn binance_snapshot_delta_duplicate_gap_and_epoch_gates() {
        let mut assembler = BinanceBookAssembler::new("BTC/USDT".into(), false, 10);
        let mut snapshot = OrderBook::new("BTC/USDT".into(), 1);
        snapshot.reset_from_snapshot(
            vec![OrderBookEntry::new(
                Price::new(Decimal::from(2)),
                Amount::new(Decimal::from(3)),
            )],
            vec![OrderBookEntry::new(
                Price::new(Decimal::from(4)),
                Amount::new(Decimal::from(5)),
            )],
            1,
            Some(10),
        );
        assembler.apply_snapshot(&snapshot, 1).unwrap();
        let delta = OrderBookDelta {
            symbol: "BTC/USDT".into(),
            first_update_id: 11,
            final_update_id: 11,
            prev_final_update_id: None,
            timestamp: 2,
            bids: vec![OrderBookEntry::new(
                Price::new(Decimal::from(3)),
                Amount::new(Decimal::from(7)),
            )],
            asks: vec![],
        };
        assert!(assembler.apply_delta(&delta, 1).unwrap().is_some());
        assert!(assembler.apply_delta(&delta, 1).unwrap().is_none());
        let mut gap = delta.clone();
        gap.first_update_id = 15;
        gap.final_update_id = 15;
        assert!(assembler.apply_delta(&gap, 1).is_err());
        assert!(assembler.apply_delta(&delta, 2).is_err());
    }
}
