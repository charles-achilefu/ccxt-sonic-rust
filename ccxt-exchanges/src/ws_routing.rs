//! Shared venue routing facade and venue-specific message classifiers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ccxt_core::error::{Error, Result};
use ccxt_core::json::JsonValue;
use ccxt_core::ws_client::{AutoReconnectCoordinator, WsClient, WsConnectionState};
use ccxt_core::ws_exchange::MessageStream;
use ccxt_core::ws_router::{
    Classification, InboundKind, ProductType, RouteCategory, RouteKey, RouteReceiver, RoutedEvent,
    RoutedWsClient, Venue,
};
use sonic_rs::JsonValueTrait;
use tokio::sync::Mutex;

use crate::orderbook_assembler::{BookDesyncReason, VenueBookAssembler};

/// Function-pointer classifier type used by exchange clients.
pub(crate) type ClassifierFn = fn(&JsonValue) -> Classification;

/// One physical receiver plus bounded logical route subscriptions.
pub(crate) struct VenueRouteBus {
    router: RoutedWsClient<ClassifierFn>,
    raw_receiver: Mutex<RouteReceiver>,
    started: AtomicBool,
    reconnect: Arc<AutoReconnectCoordinator>,
}

impl std::fmt::Debug for VenueRouteBus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VenueRouteBus")
            .field("started", &self.started.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl VenueRouteBus {
    pub(crate) fn new(client: Arc<WsClient>, classifier: ClassifierFn, venue: Venue) -> Self {
        let router = RoutedWsClient::new(Arc::clone(&client), classifier, 1024)
            .unwrap_or_else(|_| unreachable!("the fixed route capacity is non-zero"));
        let raw_receiver = Mutex::new(router.subscribe_route(RouteKey::raw(venue)));
        let reconnect = Arc::new(client.create_auto_reconnect_coordinator());
        Self {
            router,
            raw_receiver,
            started: AtomicBool::new(false),
            reconnect,
        }
    }

    pub(crate) async fn start(&self) -> Result<()> {
        if self
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            if let Err(error) = self.router.start() {
                self.started.store(false, Ordering::Release);
                return Err(error);
            }
        }
        self.reconnect.start().await;
        Ok(())
    }

    pub(crate) async fn stop(&self) {
        self.reconnect.stop().await;
        self.router.stop();
    }

    pub(crate) fn subscribe(&self, route: RouteKey) -> RouteReceiver {
        self.router.subscribe_route(route)
    }

    pub(crate) async fn receive_raw(&self) -> Option<JsonValue> {
        let mut receiver = self.raw_receiver.lock().await;
        loop {
            match receiver.recv().await {
                Ok(event) => match event.as_ref() {
                    RoutedEvent::Message(envelope) | RoutedEvent::UnknownMessage(envelope) => {
                        return Some((*envelope.payload).clone());
                    }
                    RoutedEvent::State { .. } => {}
                },
                Err(ccxt_core::ws_router::RouteRecvError::Lagged { .. }) => {}
                Err(ccxt_core::ws_router::RouteRecvError::Closed) => return None,
            }
        }
    }

    pub(crate) fn unknown_messages(&self) -> u64 {
        self.router.unknown_messages()
    }
}

fn text<'a>(value: &'a JsonValue, key: &str) -> Option<&'a str> {
    value.get(key).and_then(JsonValueTrait::as_str)
}

fn nested_text<'a>(value: &'a JsonValue, parent: &str, key: &str) -> Option<&'a str> {
    value
        .get(parent)
        .and_then(|nested| nested.get(key))
        .and_then(JsonValueTrait::as_str)
}

fn classification(routes: Vec<RouteKey>, kind: InboundKind) -> Classification {
    Classification { routes, kind }
}

pub(crate) fn market_route(
    venue: Venue,
    product: ProductType,
    channel: impl Into<Arc<str>>,
    instrument: Option<&str>,
    depth: Option<u32>,
) -> RouteKey {
    let instrument = instrument.map(Arc::<str>::from);
    RouteKey::new(
        venue,
        product,
        RouteCategory::MarketData,
        channel,
        instrument.clone(),
        instrument,
        depth,
    )
}

pub(crate) fn control_route(
    venue: Venue,
    category: RouteCategory,
    channel: impl Into<Arc<str>>,
) -> RouteKey {
    RouteKey::new(
        venue,
        ProductType::Private,
        category,
        channel,
        None,
        None,
        None,
    )
}

fn okx_product(instrument: &str, channel: &str) -> ProductType {
    if matches!(channel, "account" | "orders") {
        ProductType::Private
    } else if instrument.ends_with("-SWAP") {
        ProductType::Swap
    } else {
        ProductType::Spot
    }
}

fn bitget_product(value: &str) -> ProductType {
    match value {
        "SPOT" => ProductType::Spot,
        "USDT-FUTURES" | "USDT-FUTURES-DEMO" => ProductType::UsdM,
        "COIN-FUTURES" | "COIN-FUTURES-DEMO" => ProductType::CoinM,
        _ => ProductType::Unknown(Arc::from(value)),
    }
}

fn book_depth(channel: &str) -> Option<u32> {
    channel
        .strip_prefix("books")
        .and_then(|value| value.parse().ok())
}

/// Classifies Binance combined-stream messages by product, channel, and symbol.
pub(crate) fn classify_binance(message: &JsonValue) -> Classification {
    let mut routes = vec![RouteKey::raw(Venue::Binance)];
    let Some(stream) = text(message, "stream") else {
        routes.push(RouteKey::unknown(Venue::Binance));
        return classification(routes, InboundKind::Unknown);
    };
    let Some((instrument, suffix)) = stream.split_once('@') else {
        routes.push(RouteKey::unknown(Venue::Binance));
        return classification(routes, InboundKind::Unknown);
    };
    let (channel, depth) = if suffix.eq_ignore_ascii_case("aggTrade") {
        ("aggTrade", None)
    } else if suffix.eq_ignore_ascii_case("ticker") {
        ("ticker", None)
    } else if let Some(interval) = suffix.strip_prefix("kline_") {
        return classification(
            {
                routes.push(market_route(
                    Venue::Binance,
                    ProductType::Spot,
                    format!("kline_{interval}"),
                    Some(instrument),
                    None,
                ));
                routes
            },
            InboundKind::Data,
        );
    } else if let Some(depth) = suffix
        .strip_prefix("depth")
        .and_then(|value| value.split('@').next())
        .and_then(|value| value.parse::<u32>().ok())
    {
        ("depth", Some(depth))
    } else {
        routes.push(RouteKey::unknown(Venue::Binance));
        return classification(routes, InboundKind::Unknown);
    };
    routes.push(market_route(
        Venue::Binance,
        ProductType::Spot,
        channel,
        Some(instrument),
        depth,
    ));
    classification(routes, InboundKind::Data)
}

/// Classifies OKX public, private, control, and heartbeat messages.
pub(crate) fn classify_okx(message: &JsonValue) -> Classification {
    let mut routes = vec![RouteKey::raw(Venue::Okx)];
    if let Some(event) = text(message, "event") {
        let category = if event == "error" {
            RouteCategory::SubscriptionError
        } else {
            RouteCategory::SubscriptionAck
        };
        routes.push(control_route(Venue::Okx, category, event));
        return classification(routes, InboundKind::Control);
    }
    if let Some(channel) = nested_text(message, "arg", "channel") {
        let instrument = nested_text(message, "arg", "instId").unwrap_or("*");
        let product = okx_product(instrument, channel);
        let identity = (instrument != "*").then_some(instrument);
        routes.push(market_route(
            Venue::Okx,
            product.clone(),
            channel,
            identity,
            book_depth(channel),
        ));
        routes.push(market_route(
            Venue::Okx,
            product,
            channel,
            None,
            book_depth(channel),
        ));
        return classification(routes, InboundKind::Data);
    }
    routes.push(RouteKey::unknown(Venue::Okx));
    classification(routes, InboundKind::Unknown)
}

/// Classifies Bybit messages by their exact official topic.
pub(crate) fn classify_bybit(message: &JsonValue) -> Classification {
    let mut routes = vec![RouteKey::raw(Venue::Bybit)];
    if let Some(topic) = text(message, "topic") {
        let parts: Vec<_> = topic.split('.').collect();
        let (channel, depth, instrument) = if parts.first() == Some(&"orderbook") {
            (
                "orderbook",
                parts.get(1).and_then(|value| value.parse().ok()),
                parts.get(2).copied(),
            )
        } else {
            (
                parts.first().copied().unwrap_or("unknown"),
                None,
                parts.get(1).copied(),
            )
        };
        routes.push(market_route(
            Venue::Bybit,
            ProductType::Linear,
            channel,
            instrument,
            depth,
        ));
        return classification(routes, InboundKind::Data);
    }
    if text(message, "op") == Some("pong") || text(message, "ret_msg") == Some("pong") {
        routes.push(control_route(
            Venue::Bybit,
            RouteCategory::Heartbeat,
            "pong",
        ));
        return classification(routes, InboundKind::Heartbeat);
    }
    if message.get("op").is_some()
        || message.get("success").is_some()
        || message.get("req_id").is_some()
        || message.get("ret_msg").is_some()
    {
        let category = if message.get("success").and_then(JsonValueTrait::as_bool) == Some(false) {
            RouteCategory::SubscriptionError
        } else {
            RouteCategory::SubscriptionAck
        };
        routes.push(control_route(Venue::Bybit, category, "response"));
        return classification(routes, InboundKind::Control);
    }
    routes.push(RouteKey::unknown(Venue::Bybit));
    classification(routes, InboundKind::Unknown)
}

/// Classifies Bitget messages without collapsing spot and derivatives routes.
pub(crate) fn classify_bitget(message: &JsonValue) -> Classification {
    let mut routes = vec![RouteKey::raw(Venue::Bitget)];
    if let Some(event) = text(message, "event") {
        let category = if event == "error" {
            RouteCategory::SubscriptionError
        } else {
            RouteCategory::SubscriptionAck
        };
        routes.push(control_route(Venue::Bitget, category, event));
        return classification(routes, InboundKind::Control);
    }
    if let Some(channel) = nested_text(message, "arg", "channel") {
        let instrument_type = nested_text(message, "arg", "instType").unwrap_or("UNKNOWN");
        let instrument = nested_text(message, "arg", "instId").unwrap_or("*");
        let product = bitget_product(instrument_type);
        routes.push(market_route(
            Venue::Bitget,
            product,
            channel,
            (instrument != "*").then_some(instrument),
            book_depth(channel),
        ));
        if matches!(channel, "account" | "orders") {
            routes.push(market_route(
                Venue::Bitget,
                ProductType::Private,
                channel,
                None,
                None,
            ));
        }
        return classification(routes, InboundKind::Data);
    }
    routes.push(RouteKey::unknown(Venue::Bitget));
    classification(routes, InboundKind::Unknown)
}

/// Classifies HyperLiquid messages by channel and payload identity.
pub(crate) fn classify_hyperliquid(message: &JsonValue) -> Classification {
    let mut routes = vec![RouteKey::raw(Venue::Hyperliquid)];
    let Some(channel) = text(message, "channel") else {
        routes.push(RouteKey::unknown(Venue::Hyperliquid));
        return classification(routes, InboundKind::Unknown);
    };
    if channel == "subscriptionResponse" {
        routes.push(control_route(
            Venue::Hyperliquid,
            RouteCategory::SubscriptionAck,
            "subscriptionResponse",
        ));
        return classification(routes, InboundKind::Control);
    }
    if channel == "pong" {
        routes.push(control_route(
            Venue::Hyperliquid,
            RouteCategory::Heartbeat,
            "pong",
        ));
        return classification(routes, InboundKind::Heartbeat);
    }
    let identity = nested_text(message, "data", "coin")
        .or_else(|| nested_text(message, "data", "user"))
        .unwrap_or("*");
    routes.push(market_route(
        Venue::Hyperliquid,
        ProductType::Perpetual,
        channel,
        (identity != "*").then_some(identity),
        None,
    ));
    if identity != "*" {
        routes.push(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            channel,
            None,
            None,
        ));
    }
    classification(routes, InboundKind::Data)
}

pub(crate) fn route_payload(
    event: Arc<RoutedEvent>,
) -> Result<Option<Arc<ccxt_core::ws_router::InboundEnvelope>>> {
    match event.as_ref() {
        RoutedEvent::Message(envelope) => Ok(Some(Arc::clone(envelope))),
        RoutedEvent::UnknownMessage(_) => Ok(None),
        RoutedEvent::State {
            state,
            connection_epoch,
            ..
        } => Err(Error::network(format!(
            "WebSocket state changed to {state:?} in epoch {connection_epoch}"
        ))),
    }
}

pub(crate) fn routed_stream<T, F>(receiver: RouteReceiver, parser: F) -> MessageStream<T>
where
    T: Send + 'static,
    F: FnMut(&JsonValue) -> Result<Option<T>> + Send + 'static,
{
    Box::pin(futures::stream::unfold(
        (receiver, parser),
        |(mut receiver, mut parser)| async move {
            loop {
                let item = match receiver.recv().await {
                    Ok(event) => match route_payload(event) {
                        Ok(Some(envelope)) => match parser(&envelope.payload) {
                            Ok(Some(value)) => Ok(value),
                            Ok(None) => continue,
                            Err(error) => Err(error),
                        },
                        Ok(None) => continue,
                        Err(error) => Err(error),
                    },
                    Err(ccxt_core::ws_router::RouteRecvError::Lagged { missed }) => Err(
                        Error::network(format!("WebSocket route lagged by {missed} messages")),
                    ),
                    Err(ccxt_core::ws_router::RouteRecvError::Closed) => return None,
                };
                return Some((item, (receiver, parser)));
            }
        },
    ))
}

pub(crate) fn routed_flat_stream<T, F>(receiver: RouteReceiver, parser: F) -> MessageStream<T>
where
    T: Send + 'static,
    F: FnMut(&JsonValue) -> Result<Vec<T>> + Send + 'static,
{
    Box::pin(futures::stream::unfold(
        (receiver, parser, VecDeque::new()),
        |(mut receiver, mut parser, mut pending)| async move {
            loop {
                if let Some(value) = pending.pop_front() {
                    return Some((Ok(value), (receiver, parser, pending)));
                }
                match receiver.recv().await {
                    Ok(event) => match route_payload(event) {
                        Ok(Some(envelope)) => match parser(&envelope.payload) {
                            Ok(values) => pending.extend(values),
                            Err(error) => {
                                return Some((Err(error), (receiver, parser, pending)));
                            }
                        },
                        Ok(None) => {}
                        Err(error) => return Some((Err(error), (receiver, parser, pending))),
                    },
                    Err(ccxt_core::ws_router::RouteRecvError::Lagged { missed }) => {
                        let error =
                            Error::network(format!("WebSocket route lagged by {missed} messages"));
                        return Some((Err(error), (receiver, parser, pending)));
                    }
                    Err(ccxt_core::ws_router::RouteRecvError::Closed) => return None,
                }
            }
        },
    ))
}

pub(crate) fn routed_book_stream<A>(
    receiver: RouteReceiver,
    assembler: A,
) -> MessageStream<ccxt_core::types::OrderBook>
where
    A: VenueBookAssembler,
{
    Box::pin(futures::stream::unfold(
        (receiver, assembler, true),
        |(mut receiver, mut assembler, active)| async move {
            if !active {
                return None;
            }
            loop {
                let now = chrono::Utc::now().timestamp_millis();
                let (item, next_active) = match receiver.recv().await {
                    Ok(event) => match event.as_ref() {
                        RoutedEvent::Message(envelope) => {
                            match assembler.apply(&envelope.payload, envelope.connection_epoch) {
                                Ok(Some(book)) => (Ok(book), true),
                                Ok(None) => continue,
                                Err(error) => (Err(error), false),
                            }
                        }
                        RoutedEvent::UnknownMessage(_) => continue,
                        RoutedEvent::State {
                            state,
                            connection_epoch,
                            ..
                        } => {
                            let reason = if matches!(
                                state,
                                WsConnectionState::Disconnected
                                    | WsConnectionState::Reconnecting
                                    | WsConnectionState::Error
                            ) {
                                BookDesyncReason::Reconnect
                            } else {
                                BookDesyncReason::SubscriptionReset
                            };
                            assembler
                                .health_mut()
                                .desynchronize(reason, *connection_epoch, now);
                            (
                                Err(Error::network(
                                    "WebSocket book invalidated by lifecycle change",
                                )),
                                false,
                            )
                        }
                    },
                    Err(ccxt_core::ws_router::RouteRecvError::Lagged { missed }) => {
                        let epoch = assembler.health_mut().connection_epoch;
                        assembler.health_mut().desynchronize(
                            BookDesyncReason::RouteLag { missed },
                            epoch,
                            now,
                        );
                        (
                            Err(Error::network(format!(
                                "WebSocket order book route lagged by {missed} messages"
                            ))),
                            false,
                        )
                    }
                    Err(ccxt_core::ws_router::RouteRecvError::Closed) => return None,
                };
                return Some((item, (receiver, assembler, next_active)));
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifiers_preserve_venue_route_identity() {
        let okx = classify_okx(&sonic_rs::json!({
            "arg": {"channel": "books", "instId": "BTC-USDT"}, "data": []
        }));
        assert!(okx.routes.iter().any(|route| route
            == &market_route(
                Venue::Okx,
                ProductType::Spot,
                "books",
                Some("BTC-USDT"),
                None,
            )));

        let bybit = classify_bybit(&sonic_rs::json!({
            "topic": "orderbook.50.BTCUSDT", "data": {}
        }));
        assert!(bybit.routes.iter().any(|route| route
            == &market_route(
                Venue::Bybit,
                ProductType::Linear,
                "orderbook",
                Some("BTCUSDT"),
                Some(50),
            )));

        let bitget = classify_bitget(&sonic_rs::json!({
            "arg": {"instType": "SPOT", "channel": "books", "instId": "BTCUSDT"}
        }));
        assert!(bitget.routes.iter().any(|route| route
            == &market_route(
                Venue::Bitget,
                ProductType::Spot,
                "books",
                Some("BTCUSDT"),
                None,
            )));

        let hyperliquid = classify_hyperliquid(&sonic_rs::json!({
            "channel": "l2Book", "data": {"coin": "BTC"}
        }));
        assert!(hyperliquid.routes.iter().any(|route| route
            == &market_route(
                Venue::Hyperliquid,
                ProductType::Perpetual,
                "l2Book",
                Some("BTC"),
                None,
            )));
    }

    #[test]
    fn route_keys_do_not_collide_across_products_depths_or_channels() {
        let routes = [
            market_route(
                Venue::Binance,
                ProductType::Spot,
                "depth",
                Some("BTCUSDT"),
                Some(20),
            ),
            market_route(
                Venue::Binance,
                ProductType::UsdM,
                "depth",
                Some("BTCUSDT"),
                Some(20),
            ),
            market_route(
                Venue::Bybit,
                ProductType::Spot,
                "orderbook",
                Some("BTCUSDT"),
                Some(50),
            ),
            market_route(
                Venue::Bybit,
                ProductType::Linear,
                "orderbook",
                Some("BTCUSDT"),
                Some(50),
            ),
            market_route(
                Venue::Okx,
                ProductType::Spot,
                "books",
                Some("BTC-USDT"),
                None,
            ),
            market_route(
                Venue::Okx,
                ProductType::Swap,
                "books",
                Some("BTC-USDT-SWAP"),
                None,
            ),
            market_route(
                Venue::Bitget,
                ProductType::Spot,
                "books",
                Some("BTCUSDT"),
                None,
            ),
            market_route(
                Venue::Bitget,
                ProductType::UsdM,
                "books",
                Some("BTCUSDT"),
                None,
            ),
            market_route(
                Venue::Binance,
                ProductType::Spot,
                "depth",
                Some("BTCUSDT"),
                Some(5),
            ),
            market_route(
                Venue::Binance,
                ProductType::Spot,
                "trade",
                Some("BTCUSDT"),
                None,
            ),
        ];
        let unique: std::collections::BTreeSet<_> = routes.iter().collect();
        assert_eq!(unique.len(), routes.len());

        let canonical_a = RouteKey::new(
            Venue::Okx,
            ProductType::Spot,
            RouteCategory::MarketData,
            "books",
            Some(Arc::from("BTC/USDT")),
            Some(Arc::from("BTC-USDT")),
            None,
        );
        let canonical_b = RouteKey::new(
            Venue::Okx,
            ProductType::Spot,
            RouteCategory::MarketData,
            "books",
            Some(Arc::from("BTC/USDT")),
            Some(Arc::from("XBT-USDT")),
            None,
        );
        assert_ne!(canonical_a, canonical_b);
    }

    #[test]
    fn venue_watchers_cannot_consume_the_physical_receiver() {
        let sources = [
            ("okx", include_str!("okx/ws.rs")),
            ("bybit", include_str!("bybit/ws.rs")),
            ("bitget", include_str!("bitget/ws.rs")),
            ("hyperliquid", include_str!("hyperliquid/ws.rs")),
            (
                "hyperliquid exchange",
                include_str!("hyperliquid/ws_exchange_impl.rs"),
            ),
            ("binance", include_str!("binance/ws/handlers.rs")),
        ];
        for (name, source) in sources {
            assert!(
                !source.contains(".receive().await") && !source.contains(".client.receive("),
                "{name} reopened direct physical WebSocket receive access"
            );
        }
    }
}
