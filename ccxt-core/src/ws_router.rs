//! Single-reader, bounded route-aware fan-out for WebSocket messages.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::json::JsonValue;
use crate::ws_client::{WsClient, WsConnectionState};
use crate::{Error, Result};

/// Venue owning a physical connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Venue {
    /// Binance.
    Binance,
    /// OKX.
    Okx,
    /// Bybit.
    Bybit,
    /// Bitget.
    Bitget,
    /// HyperLiquid.
    Hyperliquid,
}

/// Product family carried by a route.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ProductType {
    /// Spot market.
    Spot,
    /// USD-margined derivative.
    UsdM,
    /// Coin-margined derivative.
    CoinM,
    /// Linear derivative.
    Linear,
    /// Inverse derivative.
    Inverse,
    /// Swap product.
    Swap,
    /// Perpetual product.
    Perpetual,
    /// Private/account channel.
    Private,
    /// Venue-specific product not mapped above.
    Unknown(Arc<str>),
}

/// Semantic route category.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RouteCategory {
    /// Market data.
    MarketData,
    /// Successful subscription acknowledgement.
    SubscriptionAck,
    /// Subscription error response.
    SubscriptionError,
    /// Heartbeat traffic.
    Heartbeat,
    /// Connection lifecycle traffic.
    Lifecycle,
    /// Unclassified bounded diagnostic traffic.
    Unknown,
    /// Compatibility copy of all parsed messages.
    Raw,
}

/// Strong route identity chosen by a venue-specific classifier.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RouteKey {
    /// Owning venue.
    pub venue: Venue,
    /// Product family.
    pub product: ProductType,
    /// Semantic category.
    pub category: RouteCategory,
    /// Venue channel name.
    pub channel: Arc<str>,
    /// Canonical instrument when available.
    pub canonical_instrument: Option<Arc<str>>,
    /// Exact venue instrument identifier when required.
    pub venue_instrument: Option<Arc<str>>,
    /// Requested or protocol-defined book depth.
    pub depth: Option<u32>,
}

impl RouteKey {
    #[allow(clippy::too_many_arguments)]
    /// Creates an explicit typed route key.
    pub fn new(
        venue: Venue,
        product: ProductType,
        category: RouteCategory,
        channel: impl Into<Arc<str>>,
        canonical_instrument: Option<Arc<str>>,
        venue_instrument: Option<Arc<str>>,
        depth: Option<u32>,
    ) -> Self {
        Self {
            venue,
            product,
            category,
            channel: channel.into(),
            canonical_instrument,
            venue_instrument,
            depth,
        }
    }

    /// Creates the venue's raw compatibility route.
    pub fn raw(venue: Venue) -> Self {
        Self::new(
            venue,
            ProductType::Unknown(Arc::from("connection")),
            RouteCategory::Raw,
            "raw",
            None,
            None,
            None,
        )
    }

    /// Creates the venue's bounded unknown-message route.
    pub fn unknown(venue: Venue) -> Self {
        Self::new(
            venue,
            ProductType::Unknown(Arc::from("unknown")),
            RouteCategory::Unknown,
            "unknown",
            None,
            None,
            None,
        )
    }
}

impl fmt::Display for RouteKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:?}:{:?}:{:?}:{}:{}:{}:{:?}",
            self.venue,
            self.product,
            self.category,
            self.channel,
            self.canonical_instrument.as_deref().unwrap_or("*"),
            self.venue_instrument.as_deref().unwrap_or("*"),
            self.depth
        )
    }
}

/// Broad class assigned to an inbound venue message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundKind {
    /// Subscription acknowledgement or other control traffic.
    Control,
    /// Venue heartbeat traffic.
    Heartbeat,
    /// Market-data payload.
    Data,
    /// Payload that the classifier does not recognize.
    Unknown,
}

/// Result of classifying one inbound message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Classification {
    /// Routes which should receive the message.
    pub routes: Vec<RouteKey>,
    /// Whether the message is control or data traffic.
    pub kind: InboundKind,
}

impl Classification {
    /// Creates a data classification for one route.
    pub fn data(route: RouteKey) -> Self {
        Self {
            routes: vec![route],
            kind: InboundKind::Data,
        }
    }
}

/// Venue-specific, non-consuming classification logic.
pub trait MessageClassifier: Send + Sync + 'static {
    /// Classifies a parsed WebSocket message into zero or more routes.
    fn classify(&self, message: &JsonValue) -> Classification;
}

impl<F> MessageClassifier for F
where
    F: Fn(&JsonValue) -> Classification + Send + Sync + 'static,
{
    fn classify(&self, message: &JsonValue) -> Classification {
        self(message)
    }
}

/// Metadata attached once at physical ingress.
#[derive(Clone, Debug)]
pub struct InboundEnvelope {
    /// Parsed payload shared by all logical subscribers.
    pub payload: Arc<JsonValue>,
    /// Stable identifier of the physical client across reconnects.
    pub connection_id: u64,
    /// Monotonic sequence assigned to accepted physical messages.
    pub ingress_sequence: u64,
    /// Successful physical-connection generation.
    pub connection_epoch: u64,
    /// Local monotonic receive timestamp.
    pub received_at: Instant,
    /// Wall-clock receive timestamp for diagnostics.
    pub received_unix_ms: i64,
    /// Typed route receiving this envelope.
    pub route: RouteKey,
    /// Venue classifier result.
    pub kind: InboundKind,
}

/// Event delivered to a logical route subscriber.
#[derive(Clone, Debug)]
pub enum RoutedEvent {
    /// A classified inbound message.
    Message(Arc<InboundEnvelope>),
    /// An unrecognized physical message, retained for diagnostics.
    UnknownMessage(Arc<InboundEnvelope>),
    /// Physical connection state changed.
    State {
        /// New connection state.
        state: WsConnectionState,
        /// Successful physical-connection generation.
        connection_epoch: u64,
        /// Stable physical client identifier.
        connection_id: u64,
    },
}

/// Explicit receive result for a bounded logical route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteRecvError {
    /// The subscriber fell behind and messages were overwritten.
    Lagged {
        /// Exact number of overwritten route events.
        missed: u64,
    },
    /// The route publisher was closed.
    Closed,
}

/// Receiver for one logical route.
#[derive(Debug)]
pub struct RouteReceiver {
    receiver: broadcast::Receiver<Arc<RoutedEvent>>,
}

impl RouteReceiver {
    /// Receives the next route event with explicit lag reporting.
    pub async fn recv(&mut self) -> std::result::Result<Arc<RoutedEvent>, RouteRecvError> {
        self.receiver.recv().await.map_err(|error| match error {
            broadcast::error::RecvError::Lagged(missed) => RouteRecvError::Lagged { missed },
            broadcast::error::RecvError::Closed => RouteRecvError::Closed,
        })
    }
}

/// Bounded per-route broadcast registry.
#[derive(Debug)]
pub struct RouteHub {
    routes: DashMap<RouteKey, broadcast::Sender<Arc<RoutedEvent>>>,
    capacity: usize,
}

impl RouteHub {
    /// Creates a hub whose route rings have non-zero `capacity`.
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(Error::invalid_request(
                "WebSocket route capacity must be greater than zero",
            ));
        }
        Ok(Self {
            routes: DashMap::new(),
            capacity,
        })
    }

    /// Subscribes independently to one logical route.
    pub fn subscribe(&self, route: RouteKey) -> RouteReceiver {
        let sender = self
            .routes
            .entry(route)
            .or_insert_with(|| broadcast::channel(self.capacity).0);
        RouteReceiver {
            receiver: sender.subscribe(),
        }
    }

    /// Publishes an event to a route. No subscribers is a valid no-op.
    pub fn publish(&self, route: &RouteKey, event: Arc<RoutedEvent>) {
        if let Some(sender) = self.routes.get(route) {
            let _ = sender.send(event);
        }
    }

    /// Publishes a lifecycle event to every registered route.
    pub fn publish_state(
        &self,
        state: WsConnectionState,
        connection_id: u64,
        connection_epoch: u64,
    ) {
        let event = Arc::new(RoutedEvent::State {
            state,
            connection_epoch,
            connection_id,
        });
        for sender in &self.routes {
            let _ = sender.send(Arc::clone(&event));
        }
    }
}

/// Owns the sole physical receiver and fans messages out by logical route.
pub struct RoutedWsClient<C> {
    client: Arc<WsClient>,
    classifier: Arc<C>,
    hub: Arc<RouteHub>,
    unknown_messages: Arc<AtomicU64>,
    unknown_sample: Arc<Mutex<Option<Arc<InboundEnvelope>>>>,
    ingress_sequence: Arc<AtomicU64>,
    shutdown: CancellationToken,
}

impl<C> RoutedWsClient<C>
where
    C: MessageClassifier,
{
    /// Creates a routed facade over a physical client.
    pub fn new(client: Arc<WsClient>, classifier: C, route_capacity: usize) -> Result<Self> {
        Ok(Self {
            client,
            classifier: Arc::new(classifier),
            hub: Arc::new(RouteHub::new(route_capacity)?),
            unknown_messages: Arc::new(AtomicU64::new(0)),
            unknown_sample: Arc::new(Mutex::new(None)),
            ingress_sequence: Arc::new(AtomicU64::new(0)),
            shutdown: CancellationToken::new(),
        })
    }

    /// Subscribes to a logical route.
    pub fn subscribe_route(&self, route: RouteKey) -> RouteReceiver {
        self.hub.subscribe(route)
    }

    /// Returns the number of messages that matched no route.
    pub fn unknown_messages(&self) -> u64 {
        self.unknown_messages.load(Ordering::Relaxed)
    }

    /// Returns the most recently sampled unknown envelope and its route metadata.
    pub fn unknown_sample(&self) -> Option<Arc<InboundEnvelope>> {
        self.unknown_sample.lock().clone()
    }

    /// Starts the only task allowed to consume physical inbound messages.
    pub fn start(&self) -> Result<JoinHandle<()>> {
        let mut inbound = self.client.take_inbound_receiver()?;
        let mut states = self.client.subscribe_state();
        let client = Arc::clone(&self.client);
        let classifier = Arc::clone(&self.classifier);
        let hub = Arc::clone(&self.hub);
        let unknown_messages = Arc::clone(&self.unknown_messages);
        let unknown_sample = Arc::clone(&self.unknown_sample);
        let ingress_sequence = Arc::clone(&self.ingress_sequence);
        let shutdown = self.shutdown.clone();

        Ok(tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    message = inbound.recv() => {
                        let Some(payload) = message else {
                            hub.publish_state(WsConnectionState::Disconnected, client.connection_id(), client.connection_epoch());
                            break;
                        };
                        let classification = classifier.classify(&payload);
                        let is_unknown = classification.kind == InboundKind::Unknown;
                        let payload = Arc::new(payload);
                        let sequence = ingress_sequence.fetch_add(1, Ordering::Relaxed) + 1;
                        let received_at = Instant::now();
                        let received_unix_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map_or(0, |duration| {
                                i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
                            });
                        for route in classification.routes {
                            let envelope = Arc::new(InboundEnvelope {
                                payload: Arc::clone(&payload),
                                connection_id: client.connection_id(),
                                ingress_sequence: sequence,
                                connection_epoch: client.connection_epoch(),
                                received_at,
                                received_unix_ms,
                                route: route.clone(),
                                kind: classification.kind,
                            });
                            if is_unknown {
                                let count = unknown_messages.fetch_add(1, Ordering::Relaxed) + 1;
                                if count == 1 || count.is_multiple_of(100) {
                                    *unknown_sample.lock() = Some(Arc::clone(&envelope));
                                    tracing::warn!(
                                        unknown_count = count,
                                        venue = ?envelope.route.venue,
                                        connection_id = envelope.connection_id,
                                        connection_epoch = envelope.connection_epoch,
                                        "Sampled unclassified WebSocket frame"
                                    );
                                }
                            }
                            let event = Arc::new(if is_unknown {
                                RoutedEvent::UnknownMessage(envelope)
                            } else {
                                RoutedEvent::Message(envelope)
                            });
                            hub.publish(&route, Arc::clone(&event));
                        }
                    }
                    state_change = states.changed() => {
                        if state_change.is_err() {
                            break;
                        }
                        let state = *states.borrow_and_update();
                        hub.publish_state(state, client.connection_id(), client.connection_epoch());
                    }
                }
            }
        }))
    }

    /// Requests bounded shutdown of the central reader/router task.
    pub fn stop(&self) {
        self.shutdown.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::SinkExt;
    use sonic_rs::JsonValueTrait;
    use tokio_tungstenite::tungstenite::Message;

    fn route(channel: &str, instrument: &str) -> RouteKey {
        RouteKey::new(
            Venue::Binance,
            ProductType::Spot,
            RouteCategory::MarketData,
            Arc::<str>::from(channel),
            Some(Arc::from(instrument)),
            Some(Arc::from(instrument)),
            None,
        )
    }

    fn message(sequence: u64, route: RouteKey) -> Arc<RoutedEvent> {
        Arc::new(RoutedEvent::Message(Arc::new(InboundEnvelope {
            payload: Arc::new(sonic_rs::json!({"sequence": sequence})),
            connection_id: 1,
            ingress_sequence: sequence,
            connection_epoch: 1,
            received_at: Instant::now(),
            received_unix_ms: 1,
            route,
            kind: InboundKind::Data,
        })))
    }

    async fn next_message(receiver: &mut RouteReceiver) -> Arc<InboundEnvelope> {
        loop {
            let event = receiver.recv().await.unwrap();
            if let RoutedEvent::Message(envelope) = event.as_ref() {
                return Arc::clone(envelope);
            }
        }
    }

    #[tokio::test]
    async fn duplicate_route_subscribers_each_receive_the_message() {
        let hub = RouteHub::new(4).unwrap();
        let route = route("book", "BTC/USDT");
        let mut first = hub.subscribe(route.clone());
        let mut second = hub.subscribe(route.clone());

        hub.publish(&route, message(1, route.clone()));

        let first_event = first.recv().await.unwrap();
        let second_event = second.recv().await.unwrap();
        assert!(Arc::ptr_eq(&first_event, &second_event));
    }

    #[tokio::test]
    async fn unrelated_routes_are_isolated() {
        let hub = RouteHub::new(4).unwrap();
        let btc = route("book", "BTC/USDT");
        let eth = route("book", "ETH/USDT");
        let mut btc_rx = hub.subscribe(btc.clone());
        let mut eth_rx = hub.subscribe(eth);

        hub.publish(&btc, message(1, btc.clone()));

        assert!(btc_rx.recv().await.is_ok());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), eth_rx.recv())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn slow_subscriber_gets_exact_lag_count() {
        let hub = RouteHub::new(2).unwrap();
        let route = route("trades", "BTC/USDT");
        let mut receiver = hub.subscribe(route.clone());

        for sequence in 0..5 {
            hub.publish(&route, message(sequence, route.clone()));
        }

        assert!(matches!(
            receiver.recv().await,
            Err(RouteRecvError::Lagged { missed: 3 })
        ));
    }

    #[tokio::test]
    async fn saturated_route_does_not_block_two_unrelated_routes() {
        let hub = RouteHub::new(2).unwrap();
        let slow = route("book", "BTC/USDT");
        let trades = route("trades", "ETH/USDT");
        let ticker = route("ticker", "SOL/USDT");
        let mut slow_rx = hub.subscribe(slow.clone());
        let mut trades_rx = hub.subscribe(trades.clone());
        let mut ticker_rx = hub.subscribe(ticker.clone());

        for sequence in 1..=8 {
            hub.publish(&slow, message(sequence, slow.clone()));
            hub.publish(&trades, message(sequence, trades.clone()));
            hub.publish(&ticker, message(sequence, ticker.clone()));
            assert_eq!(
                next_message(&mut trades_rx).await.ingress_sequence,
                sequence
            );
            assert_eq!(
                next_message(&mut ticker_rx).await.ingress_sequence,
                sequence
            );
        }

        assert!(matches!(
            slow_rx.recv().await,
            Err(RouteRecvError::Lagged { missed: 6 })
        ));
    }

    #[tokio::test]
    async fn one_physical_reader_isolates_stalled_data_and_control_routes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (ack_tx, mut ack_rx) = tokio::sync::mpsc::channel::<()>(1);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            ack_rx.recv().await.unwrap();
            for sequence in 1..=8 {
                websocket
                    .send(Message::Text(
                        format!(r#"{{"route":"a","sequence":{sequence}}}"#).into(),
                    ))
                    .await
                    .unwrap();
                websocket
                    .send(Message::Text(
                        format!(r#"{{"route":"b","sequence":{sequence}}}"#).into(),
                    ))
                    .await
                    .unwrap();
                ack_rx.recv().await.unwrap();
            }
            websocket
                .send(Message::Text(r#"{"route":"control","sequence":9}"#.into()))
                .await
                .unwrap();
            ack_rx.recv().await.unwrap();
            websocket.close(None).await.unwrap();
        });

        let client = Arc::new(WsClient::new(crate::ws_client::WsConfig {
            url: format!("ws://{address}"),
            ping_interval: 0,
            ..crate::ws_client::WsConfig::default()
        }));
        let slow_route = route("book", "A");
        let active_route = route("trades", "B");
        let control_route = RouteKey::new(
            Venue::Binance,
            ProductType::Private,
            RouteCategory::SubscriptionAck,
            "ack",
            None,
            None,
            None,
        );
        let classifier = {
            let slow_route = slow_route.clone();
            let active_route = active_route.clone();
            let control_route = control_route.clone();
            move |message: &JsonValue| match message.get("route").and_then(JsonValueTrait::as_str) {
                Some("a") => Classification::data(slow_route.clone()),
                Some("b") => Classification::data(active_route.clone()),
                Some("control") => Classification {
                    routes: vec![control_route.clone()],
                    kind: InboundKind::Control,
                },
                _ => Classification {
                    routes: vec![RouteKey::unknown(Venue::Binance)],
                    kind: InboundKind::Unknown,
                },
            }
        };
        let router = RoutedWsClient::new(Arc::clone(&client), classifier, 2).unwrap();
        let lifecycle_route = RouteKey::new(
            Venue::Binance,
            ProductType::Private,
            RouteCategory::Lifecycle,
            "connection",
            None,
            None,
            None,
        );
        let mut lifecycle_probe = router.subscribe_route(lifecycle_route);
        let router_task = router.start().unwrap();
        client.connect().await.unwrap();
        loop {
            if matches!(
                lifecycle_probe.recv().await.unwrap().as_ref(),
                RoutedEvent::State {
                    state: WsConnectionState::Connected,
                    ..
                }
            ) {
                break;
            }
        }
        let mut slow = router.subscribe_route(slow_route);
        let mut active = router.subscribe_route(active_route);
        let mut control = router.subscribe_route(control_route);
        ack_tx.send(()).await.unwrap();

        for expected in 1..=8 {
            assert_eq!(
                next_message(&mut active).await.ingress_sequence,
                expected * 2
            );
            ack_tx.send(()).await.unwrap();
        }
        let control_envelope = next_message(&mut control).await;
        assert_eq!(control_envelope.payload["sequence"], 9);
        assert!(matches!(
            slow.recv().await,
            Err(RouteRecvError::Lagged { missed: 6 })
        ));
        ack_tx.send(()).await.unwrap();

        server.await.unwrap();
        let lifecycle = tokio::time::timeout(std::time::Duration::from_secs(1), control.recv())
            .await
            .expect("control route must receive lifecycle state")
            .unwrap();
        assert!(matches!(
            lifecycle.as_ref(),
            RoutedEvent::State {
                state: WsConnectionState::Disconnected,
                ..
            }
        ));
        router.stop();
        tokio::time::timeout(std::time::Duration::from_secs(1), router_task)
            .await
            .expect("router shutdown must be bounded")
            .unwrap();
    }

    #[test]
    fn zero_route_capacity_is_rejected() {
        assert!(RouteHub::new(0).is_err());
    }

    #[tokio::test]
    async fn one_physical_reader_fans_out_without_message_stealing() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            for payload in [
                r#"{"route":"a","sequence":1}"#,
                r#"{"route":"b","sequence":2}"#,
                r#"{"route":"a","sequence":3}"#,
            ] {
                websocket.send(Message::Text(payload.into())).await.unwrap();
            }
        });
        let client = Arc::new(WsClient::new(crate::ws_client::WsConfig {
            url: format!("ws://{address}"),
            ping_interval: 0,
            ..crate::ws_client::WsConfig::default()
        }));
        let classifier = |message: &JsonValue| {
            let identity = message
                .get("route")
                .and_then(JsonValueTrait::as_str)
                .unwrap_or("unknown");
            Classification::data(route("test", identity))
        };
        let router = RoutedWsClient::new(Arc::clone(&client), classifier, 8).unwrap();
        let mut first_a = router.subscribe_route(route("test", "a"));
        let mut second_a = router.subscribe_route(route("test", "a"));
        let mut only_b = router.subscribe_route(route("test", "b"));
        let task = router.start().unwrap();
        client.connect().await.unwrap();

        for expected in [1, 3] {
            for receiver in [&mut first_a, &mut second_a] {
                let envelope = next_message(receiver).await;
                assert_eq!(envelope.payload["sequence"], expected);
            }
        }
        let envelope = next_message(&mut only_b).await;
        assert_eq!(envelope.payload["sequence"], 2);

        server.await.unwrap();
        task.abort();
    }

    #[tokio::test]
    async fn unknown_frames_are_bounded_counted_sampled_and_observable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            websocket
                .send(Message::Text(r#"{"mystery":true}"#.into()))
                .await
                .unwrap();
        });
        let client = Arc::new(WsClient::new(crate::ws_client::WsConfig {
            url: format!("ws://{address}"),
            ping_interval: 0,
            ..crate::ws_client::WsConfig::default()
        }));
        let classifier = |_message: &JsonValue| Classification {
            routes: vec![RouteKey::unknown(Venue::Binance)],
            kind: InboundKind::Unknown,
        };
        let router = RoutedWsClient::new(Arc::clone(&client), classifier, 8).unwrap();
        let mut unknown = router.subscribe_route(RouteKey::unknown(Venue::Binance));
        let task = router.start().unwrap();
        client.connect().await.unwrap();

        loop {
            let event = unknown.recv().await.unwrap();
            if matches!(event.as_ref(), RoutedEvent::UnknownMessage(_)) {
                break;
            }
        }
        assert_eq!(router.unknown_messages(), 1);
        let sample = router.unknown_sample().unwrap();
        assert_eq!(sample.payload["mystery"], true);
        assert_eq!(sample.route.venue, Venue::Binance);
        assert_eq!(sample.connection_id, client.connection_id());
        assert_eq!(sample.connection_epoch, client.connection_epoch());
        server.await.unwrap();
        task.abort();
    }
}
