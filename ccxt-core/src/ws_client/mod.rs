//! WebSocket client module.
//!
//! Provides asynchronous WebSocket connection management, subscription handling,
//! and heartbeat maintenance for cryptocurrency exchange streaming APIs.

mod config;
mod error;
mod event;
mod inbound_queue;
mod message;
mod reconnect;
mod startup;
mod state;
mod subscription;

pub use config::{
    BackoffConfig, BackoffStrategy, BackpressureStrategy, DEFAULT_MAX_SUBSCRIPTIONS,
    DEFAULT_MESSAGE_CHANNEL_CAPACITY, DEFAULT_SHUTDOWN_TIMEOUT, DEFAULT_WRITE_CHANNEL_CAPACITY,
    WsConfig,
};
pub use error::{WsError, WsErrorKind};
pub use event::{WsEvent, WsEventCallback};
pub use inbound_queue::{BoundedInboundQueue, InboundReceiver, PushOutcome};
pub use message::WsMessage;
pub use reconnect::AutoReconnectCoordinator;
pub use startup::{ConnectionReadiness, WsStartupError};
pub use state::{WsConnectionState, WsStats, WsStatsSnapshot};
pub use subscription::{
    Subscription, SubscriptionDiagnostic, SubscriptionManager, SubscriptionStatus,
};

use crate::error::{Error, Result};
use crate::json::{JsonValue, LegacyJsonValue};
use async_trait::async_trait;
use ccxt_connectivity::{
    BoxedIo, ConnectError as ConnectivityError, ConnectionEngine, ConnectionMetadata, FailureClass,
    ProtocolReadinessHandle, ProtocolSessionFactory, global_engine,
};
use derive_more::Debug;
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tokio::time::{Duration, interval};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_with_config, connect_async_with_config,
    tungstenite::protocol::{Message, WebSocketConfig},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, warn};

struct ManagedWsSession {
    stream: WebSocketStream<BoxedIo>,
    status: u16,
}

#[derive(Debug, Clone)]
struct ManagedWsFactory {
    url: String,
    websocket_config: WebSocketConfig,
}

#[async_trait]
impl ProtocolSessionFactory for ManagedWsFactory {
    type Session = ManagedWsSession;

    async fn open(
        &self,
        _endpoint: &ccxt_connectivity::EndpointConfig,
        io: BoxedIo,
        _metadata: &ConnectionMetadata,
    ) -> std::result::Result<Self::Session, ConnectivityError> {
        let (stream, response) =
            client_async_with_config(self.url.as_str(), io, Some(self.websocket_config))
                .await
                .map_err(|error| {
                    let class = match &error {
                        tokio_tungstenite::tungstenite::Error::Http(response)
                            if matches!(response.status().as_u16(), 403 | 451) =>
                        {
                            FailureClass::HttpBlocked
                        }
                        tokio_tungstenite::tungstenite::Error::Http(_) => {
                            FailureClass::ProtocolHandshake
                        }
                        _ => FailureClass::ProtocolHandshake,
                    };
                    ConnectivityError::new(class, format!("WebSocket upgrade failed: {error}"))
                })?;
        Ok(ManagedWsSession {
            stream,
            status: response.status().as_u16(),
        })
    }
}

enum WsTransport {
    Managed {
        session: Box<ManagedWsSession>,
        readiness: Box<ProtocolReadinessHandle>,
        engine: Arc<ConnectionEngine>,
        metadata: Box<ConnectionMetadata>,
    },
    Legacy(Box<WebSocketStream<MaybeTlsStream<TcpStream>>>),
}

// Preserve serde_json's effective default recursion ceiling while protecting
// sonic-rs from deeply nested inputs on the WebSocket runtime thread.
const MAX_INGRESS_JSON_DEPTH: usize = 127;
const INBOUND_STALL_TIMEOUT: Duration = Duration::from_millis(25);
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, thiserror::Error)]
/// Error returned when an inbound WebSocket JSON frame is rejected.
pub enum IngressJsonError {
    /// The payload exceeds the fork's defensive nesting limit.
    #[error("JSON nesting exceeds the {MAX_INGRESS_JSON_DEPTH}-level ingress limit")]
    NestingLimitExceeded,
    #[error(transparent)]
    /// sonic-rs rejected the payload.
    ParseSonic(#[from] sonic_rs::Error),
}

/// Async WebSocket client for exchange streaming APIs.
///
/// # Backpressure Handling
///
/// This client uses bounded channels to prevent memory exhaustion in high-frequency
/// trading scenarios. When the message channel is full, the configured
/// `BackpressureStrategy` determines how to handle new messages:
///
/// - `DropOldest`: Removes the oldest message to make room
/// - `DropNewest`: Discards the incoming message
/// - `Block`: Waits until space is available (default; may stall the read loop)
#[derive(Debug)]
pub struct WsClient {
    config: WsConfig,
    state: Arc<AtomicU8>,
    state_tx: watch::Sender<WsConnectionState>,
    connection_epoch: Arc<AtomicU64>,
    connection_id: u64,
    subscription_manager: SubscriptionManager,
    inbound_queue: Arc<BoundedInboundQueue<JsonValue>>,
    inbound_receiver_taken: AtomicBool,
    #[cfg(test)]
    legacy_receiver: Mutex<Option<InboundReceiver<JsonValue>>>,
    write_tx: Arc<RwLock<Option<mpsc::Sender<Message>>>>,
    pub(crate) reconnect_count: AtomicU32,
    shutdown_tx: Arc<Mutex<Option<mpsc::UnboundedSender<()>>>>,
    stats: Arc<WsStats>,
    cancel_token: Arc<Mutex<Option<CancellationToken>>>,
    #[debug(skip)]
    event_callback: Arc<Mutex<Option<WsEventCallback>>>,
    /// Counter for dropped messages due to backpressure
    dropped_messages: Arc<AtomicU32>,
    /// Counter for inbound payloads rejected by the JSON parser.
    ingress_parse_errors: Arc<AtomicU64>,
    /// Counter for finite ingress stalls caused by a saturated central queue.
    ingress_saturation_events: Arc<AtomicU64>,
}

impl WsClient {
    /// Creates a new WebSocket client instance.
    ///
    /// The client uses bounded channels for message passing to prevent memory
    /// exhaustion. Channel capacities are configured via `WsConfig`.
    pub fn new(config: WsConfig) -> Self {
        let inbound_queue = Arc::new(BoundedInboundQueue::with_capacity(
            config.message_channel_capacity.max(1),
        ));
        let (state_tx, _) = watch::channel(WsConnectionState::Disconnected);
        let max_subscriptions = config.max_subscriptions;

        Self {
            config,
            state: Arc::new(AtomicU8::new(WsConnectionState::Disconnected.as_u8())),
            state_tx,
            connection_epoch: Arc::new(AtomicU64::new(0)),
            connection_id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed),
            subscription_manager: SubscriptionManager::new(max_subscriptions),
            inbound_queue,
            inbound_receiver_taken: AtomicBool::new(false),
            #[cfg(test)]
            legacy_receiver: Mutex::new(None),
            write_tx: Arc::new(RwLock::new(None)),
            reconnect_count: AtomicU32::new(0),
            shutdown_tx: Arc::new(Mutex::new(None)),
            stats: Arc::new(WsStats::new()),
            cancel_token: Arc::new(Mutex::new(None)),
            event_callback: Arc::new(Mutex::new(None)),
            dropped_messages: Arc::new(AtomicU32::new(0)),
            ingress_parse_errors: Arc::new(AtomicU64::new(0)),
            ingress_saturation_events: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Sets the event callback for connection lifecycle events.
    pub async fn set_event_callback(&self, callback: WsEventCallback) {
        *self.event_callback.lock().await = Some(callback);
        debug!("Event callback set");
    }

    /// Clears the event callback.
    pub async fn clear_event_callback(&self) {
        *self.event_callback.lock().await = None;
        debug!("Event callback cleared");
    }

    async fn emit_event(&self, event: WsEvent) {
        let callback = self.event_callback.lock().await;
        if let Some(ref cb) = *callback {
            let cb = Arc::clone(cb);
            drop(callback);
            tokio::spawn(async move {
                cb(event);
            });
        }
    }

    /// Sets the cancellation token for this client.
    pub async fn set_cancel_token(&self, token: CancellationToken) {
        *self.cancel_token.lock().await = Some(token);
        debug!("Cancellation token set");
    }

    /// Clears the cancellation token.
    pub async fn clear_cancel_token(&self) {
        *self.cancel_token.lock().await = None;
        debug!("Cancellation token cleared");
    }

    /// Returns a clone of the current cancellation token, if set.
    pub async fn get_cancel_token(&self) -> Option<CancellationToken> {
        self.cancel_token.lock().await.clone()
    }

    fn websocket_config(&self) -> WebSocketConfig {
        let mut websocket_config = WebSocketConfig::default();
        if let Some(limit) = self.config.max_message_size {
            websocket_config.max_message_size = Some(limit);
        }
        if let Some(limit) = self.config.max_frame_size {
            websocket_config.max_frame_size = Some(limit);
        }
        websocket_config
    }

    async fn establish_transport(
        &self,
        url: &str,
        websocket_config: WebSocketConfig,
    ) -> Result<WsTransport> {
        let parsed = url::Url::parse(url).map_err(|error| {
            Error::network(WsStartupError::EndpointParse(error.to_string()).to_string())
        })?;
        let host = parsed.host_str().ok_or_else(|| {
            Error::network(WsStartupError::EndpointParse("URL has no host".into()).to_string())
        })?;
        let port = parsed.port_or_known_default().ok_or_else(|| {
            Error::network(WsStartupError::EndpointParse("URL has no port".into()).to_string())
        })?;

        if let Some(engine) = global_engine()
            .await
            .map_err(|error| Error::network(error.to_string()))?
            && let Some(connector_id) = engine.connector_for_endpoint(host, port)
        {
            let connector_id = connector_id.to_owned();
            let factory = ManagedWsFactory {
                url: url.to_owned(),
                websocket_config,
            };
            let ready = engine
                .connect(&connector_id, &factory)
                .await
                .map_err(|error| Error::network(error.to_string()))?;
            return Ok(WsTransport::Managed {
                session: Box::new(ready.session),
                readiness: Box::new(ready.readiness),
                engine,
                metadata: Box::new(ready.metadata),
            });
        }

        let connected = tokio::time::timeout(
            Duration::from_millis(self.config.connect_timeout),
            connect_async_with_config(url, Some(websocket_config), false),
        )
        .await
        .map_err(|_| {
            Error::timeout(
                WsStartupError::WebSocketUpgradeTimeout(format!(
                    "connector pipeline exceeded {} ms",
                    self.config.connect_timeout
                ))
                .to_string(),
            )
        })?
        .map_err(|error| Error::network(WsStartupError::from_tungstenite(&error).to_string()))?;
        Ok(WsTransport::Legacy(Box::new(connected.0)))
    }

    async fn activate_transport(&self, transport: WsTransport) -> Result<()> {
        self.connection_epoch.fetch_add(1, Ordering::AcqRel);
        self.set_state(WsConnectionState::Connected);
        self.reconnect_count.store(0, Ordering::Release);
        self.stats.record_connected();
        match transport {
            WsTransport::Managed {
                session,
                readiness,
                engine,
                metadata,
            } => {
                let session = *session;
                let readiness = *readiness;
                let metadata = *metadata;
                info!(
                    connector_id = %metadata.connector_id,
                    stage_id = %metadata.stage_id,
                    remote_ip = %metadata.remote_ip,
                    resolver = ?metadata.resolution_source,
                    status = session.status,
                    "Managed WebSocket transport established"
                );
                self.start_message_loop(session.stream, Some(readiness), Some((engine, metadata)))
                    .await;
            }
            WsTransport::Legacy(stream) => {
                info!("Legacy WebSocket transport established");
                self.start_message_loop(*stream, None, None).await;
            }
        }
        self.resubscribe_all().await
    }

    /// Establishes connection to the WebSocket server.
    #[instrument(
        name = "ws_connect",
        skip(self),
        fields(url = %self.config.url, timeout_ms = self.config.connect_timeout)
    )]
    pub async fn connect(&self) -> Result<()> {
        if self.state() == WsConnectionState::Connected {
            info!("WebSocket already connected");
            return Ok(());
        }

        self.set_state(WsConnectionState::Connecting);

        let url = self.config.url.clone();
        info!("Initiating WebSocket connection");
        match self
            .establish_transport(&url, self.websocket_config())
            .await
        {
            Ok(transport) => self.activate_transport(transport).await,
            Err(error) => {
                error!(error = %error, "WebSocket connection failed");
                self.set_state(WsConnectionState::Error);
                Err(error)
            }
        }
    }

    /// Establishes connection with cancellation support.
    #[instrument(
        name = "ws_connect_with_cancel",
        skip(self, cancel_token),
        fields(url = %self.config.url)
    )]
    pub async fn connect_with_cancel(&self, cancel_token: Option<CancellationToken>) -> Result<()> {
        let token = if let Some(t) = cancel_token {
            t
        } else {
            let internal_token = self.cancel_token.lock().await;
            internal_token
                .clone()
                .unwrap_or_else(CancellationToken::new)
        };

        if self.state() == WsConnectionState::Connected {
            info!("WebSocket already connected");
            return Ok(());
        }

        self.set_state(WsConnectionState::Connecting);
        let url = self.config.url.clone();

        tokio::select! {
            biased;
            () = token.cancelled() => {
                warn!("WebSocket connection cancelled");
                self.set_state(WsConnectionState::Disconnected);
                Err(Error::cancelled("WebSocket connection cancelled"))
            }
            result = self.establish_transport(&url, self.websocket_config()) => {
                match result {
                    Ok(transport) => self.activate_transport(transport).await,
                    Err(error) => {
                        error!(error = %error, "WebSocket connection failed");
                        self.set_state(WsConnectionState::Error);
                        Err(error)
                    }
                }
            }
        }
    }

    /// Closes the WebSocket connection gracefully.
    #[instrument(name = "ws_disconnect", skip(self))]
    pub async fn disconnect(&self) -> Result<()> {
        info!("Initiating WebSocket disconnect");

        if let Some(tx) = self.shutdown_tx.lock().await.as_ref() {
            let _ = tx.send(());
        }

        *self.write_tx.write().await = None;
        self.set_state(WsConnectionState::Disconnected);

        info!("WebSocket disconnected");
        Ok(())
    }

    /// Gracefully shuts down the WebSocket client.
    #[instrument(name = "ws_shutdown", skip(self))]
    pub async fn shutdown(&self) {
        info!("Initiating graceful shutdown");

        {
            let token_guard = self.cancel_token.lock().await;
            if let Some(ref token) = *token_guard {
                token.cancel();
            }
        }

        self.set_state(WsConnectionState::Disconnected);

        {
            let write_tx_guard = self.write_tx.read().await;
            if let Some(ref tx) = *write_tx_guard {
                // Ignore send result - we're shutting down anyway
                drop(tx.send(Message::Close(None)).await);
            }
        }

        let shutdown_timeout = Duration::from_millis(self.config.shutdown_timeout);
        let _ = tokio::time::timeout(shutdown_timeout, async {
            if let Some(tx) = self.shutdown_tx.lock().await.as_ref() {
                let _ = tx.send(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        })
        .await;

        {
            *self.write_tx.write().await = None;
            *self.shutdown_tx.lock().await = None;
            self.subscription_manager.clear();
            self.reconnect_count.store(0, Ordering::Release);
            self.dropped_messages.store(0, Ordering::Relaxed);
            self.ingress_parse_errors.store(0, Ordering::Relaxed);
            self.stats.reset();
        }

        self.inbound_queue.close();

        self.emit_event(WsEvent::Shutdown).await;
        info!("Graceful shutdown completed");
    }

    /// Attempts to reconnect to the WebSocket server.
    #[instrument(name = "ws_reconnect", skip(self))]
    pub async fn reconnect(&self) -> Result<()> {
        let count = self.reconnect_count.fetch_add(1, Ordering::AcqRel) + 1;

        if count > self.config.max_reconnect_attempts {
            error!(attempts = count, "Max reconnect attempts reached");
            return Err(Error::network("Max reconnect attempts reached"));
        }

        warn!(attempt = count, "Attempting WebSocket reconnection");
        self.set_state(WsConnectionState::Reconnecting);

        tokio::time::sleep(Duration::from_millis(self.config.reconnect_interval)).await;
        self.connect().await
    }

    /// Attempts to reconnect with cancellation support.
    #[instrument(name = "ws_reconnect_with_cancel", skip(self, cancel_token))]
    pub async fn reconnect_with_cancel(
        &self,
        cancel_token: Option<CancellationToken>,
    ) -> Result<()> {
        let token = if let Some(t) = cancel_token {
            t
        } else {
            let internal_token = self.cancel_token.lock().await;
            internal_token
                .clone()
                .unwrap_or_else(CancellationToken::new)
        };

        let backoff = BackoffStrategy::new(self.config.backoff_config.clone());
        self.set_state(WsConnectionState::Reconnecting);

        loop {
            if token.is_cancelled() {
                self.set_state(WsConnectionState::Disconnected);
                return Err(Error::cancelled("Reconnection cancelled"));
            }

            let attempt = self.reconnect_count.fetch_add(1, Ordering::AcqRel);

            if attempt >= self.config.max_reconnect_attempts {
                self.set_state(WsConnectionState::Error);
                return Err(Error::network(format!(
                    "Max reconnect attempts ({}) reached",
                    self.config.max_reconnect_attempts
                )));
            }

            let delay = backoff.calculate_delay(attempt);

            tokio::select! {
                biased;
                () = token.cancelled() => {
                    self.set_state(WsConnectionState::Disconnected);
                    return Err(Error::cancelled("Reconnection cancelled during backoff"));
                }
                () = tokio::time::sleep(delay) => {}
            }

            match self.connect_with_cancel(Some(token.clone())).await {
                Ok(()) => {
                    self.reconnect_count.store(0, Ordering::Release);
                    return Ok(());
                }
                Err(e) => {
                    if e.as_cancelled().is_some() {
                        self.set_state(WsConnectionState::Disconnected);
                        return Err(e);
                    }

                    let ws_error = WsError::from_error(&e);
                    if ws_error.is_permanent() {
                        self.set_state(WsConnectionState::Error);
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Returns the current reconnection attempt count.
    #[inline]
    pub fn reconnect_count(&self) -> u32 {
        self.reconnect_count.load(Ordering::Acquire)
    }

    /// Resets the reconnection attempt counter.
    pub fn reset_reconnect_count(&self) {
        self.reconnect_count.store(0, Ordering::Release);
    }

    /// Increments the reconnection attempt counter.
    pub(crate) fn increment_reconnect_count(&self) {
        self.reconnect_count.fetch_add(1, Ordering::AcqRel);
    }

    /// Returns a snapshot of connection statistics.
    pub fn stats(&self) -> WsStatsSnapshot {
        self.stats.snapshot()
    }

    /// Resets all connection statistics.
    pub fn reset_stats(&self) {
        self.stats.reset();
    }

    /// Calculates current connection latency in milliseconds.
    pub fn latency(&self) -> Option<i64> {
        let last_pong = self.stats.last_pong_time();
        let last_ping = self.stats.last_ping_time();
        if last_pong > 0 && last_ping > 0 {
            Some(last_pong - last_ping)
        } else {
            None
        }
    }

    /// Returns the number of messages dropped due to backpressure.
    ///
    /// This counter is incremented when the message channel is full and
    /// messages are dropped according to the configured backpressure strategy.
    pub fn dropped_messages(&self) -> u32 {
        self.dropped_messages.load(Ordering::Relaxed)
    }

    /// Resets the dropped messages counter.
    pub fn reset_dropped_messages(&self) {
        self.dropped_messages.store(0, Ordering::Relaxed);
    }

    /// Returns the number of inbound WebSocket payloads rejected as invalid JSON.
    pub fn ingress_parse_errors(&self) -> u64 {
        self.ingress_parse_errors.load(Ordering::Relaxed)
    }

    /// Resets the ingress JSON parse error counter.
    pub fn reset_ingress_parse_errors(&self) {
        self.ingress_parse_errors.store(0, Ordering::Relaxed);
    }

    /// Creates an automatic reconnection coordinator.
    pub fn create_auto_reconnect_coordinator(self: Arc<Self>) -> AutoReconnectCoordinator {
        AutoReconnectCoordinator::new(self)
    }

    /// Subscribes to a WebSocket channel.
    #[instrument(name = "ws_subscribe", skip(self, params), fields(channel = %channel))]
    pub async fn subscribe(
        &self,
        channel: String,
        symbol: Option<String>,
        params: Option<HashMap<String, LegacyJsonValue>>,
    ) -> Result<()> {
        let sub_key = Self::subscription_key(&channel, symbol.as_ref());
        let subscribe_message = serde_json::to_value(&WsMessage::Subscribe {
            channel: channel.clone(),
            symbol: symbol.clone(),
            params: params.clone(),
        })
        .map_err(Error::from)?;
        let unsubscribe_message = serde_json::to_value(&WsMessage::Unsubscribe {
            channel: channel.clone(),
            symbol: symbol.clone(),
        })
        .map_err(Error::from)?;
        let subscription = Subscription::raw(
            channel,
            symbol,
            subscribe_message,
            Some(unsubscribe_message),
        );
        self.acquire_subscription_record(sub_key, subscription)
            .await
    }

    /// Unsubscribes from a WebSocket channel.
    #[instrument(name = "ws_unsubscribe", skip(self), fields(channel = %channel))]
    pub async fn unsubscribe(&self, channel: String, symbol: Option<String>) -> Result<()> {
        let sub_key = Self::subscription_key(&channel, symbol.as_ref());
        self.release_subscription(&sub_key).await
    }

    /// Registers a venue-native subscription frame in the canonical replay registry.
    pub async fn acquire_raw_subscription(
        &self,
        key: String,
        subscribe_message: LegacyJsonValue,
        unsubscribe_message: Option<LegacyJsonValue>,
    ) -> Result<()> {
        let subscription =
            Subscription::raw(key.clone(), None, subscribe_message, unsubscribe_message);
        self.acquire_subscription_record(key, subscription).await
    }

    async fn acquire_subscription_record(
        &self,
        key: String,
        subscription: Subscription,
    ) -> Result<()> {
        let epoch = if self.state() == WsConnectionState::Connected {
            self.connection_epoch()
        } else {
            0
        };
        let Some(message) = self
            .subscription_manager
            .acquire(key.clone(), subscription, epoch)?
        else {
            return Ok(());
        };
        let result = self.send_json(&message).await;
        self.subscription_manager
            .record_send_result(&key, epoch, result.is_ok());
        result
    }

    /// Releases one logical reference and sends unsubscribe only at zero references.
    pub async fn release_subscription(&self, key: &str) -> Result<()> {
        let Some(subscription) = self.subscription_manager.release(key) else {
            return Ok(());
        };
        if self.state() == WsConnectionState::Connected
            && let Some(message) = subscription.unsubscribe_message
        {
            self.send_json(&message).await?;
        }
        Ok(())
    }

    /// Correlates a subscription acknowledgement with its connection epoch.
    pub fn acknowledge_subscription(&self, key: &str, epoch: u64, succeeded: bool) -> bool {
        self.subscription_manager.acknowledge(key, epoch, succeeded)
    }

    /// Returns stable diagnostics for later UI/operational reporting.
    pub fn subscription_diagnostics(&self) -> Vec<SubscriptionDiagnostic> {
        self.subscription_manager.diagnostics()
    }

    /// Claims the sole inbound receiver for this physical WebSocket.
    pub(crate) fn take_inbound_receiver(&self) -> Result<InboundReceiver<JsonValue>> {
        if self
            .inbound_receiver_taken
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Error::invalid_request(
                "Inbound WebSocket receiver has already been claimed",
            ));
        }

        Ok(InboundReceiver::new(Arc::clone(&self.inbound_queue)))
    }

    /// Installs the single centralized physical-reader dispatcher.
    ///
    /// The raw receiver remains crate-private; exchange crates can only register
    /// one dispatch callback, and a second dispatcher is rejected by the lease.
    pub fn spawn_single_reader_dispatch<F, Fut>(
        &self,
        mut handler: F,
    ) -> Result<tokio::task::JoinHandle<()>>
    where
        F: FnMut(JsonValue) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut inbound = self.take_inbound_receiver()?;
        let mut states = self.subscribe_state();
        Ok(tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    state_change = states.changed() => {
                        if state_change.is_err()
                            || matches!(
                                *states.borrow_and_update(),
                                WsConnectionState::Disconnected | WsConnectionState::Error
                            )
                        {
                            break;
                        }
                    }
                    message = inbound.recv() => match message {
                        Some(message) => handler(message).await,
                        None => break,
                    }
                }
            }
        }))
    }

    /// Test-only compatibility receiver used to exercise physical ingress.
    #[cfg(test)]
    pub(crate) async fn receive(&self) -> Option<JsonValue> {
        let mut receiver = self.legacy_receiver.lock().await;
        if receiver.is_none() {
            *receiver = self.take_inbound_receiver().ok();
        }
        match receiver.as_mut() {
            Some(receiver) => receiver.recv().await,
            None => None,
        }
    }

    /// Receives the next message and converts it at the legacy/public boundary.
    #[cfg(test)]
    pub(crate) async fn receive_legacy(&self) -> Result<Option<LegacyJsonValue>> {
        let Some(value) = self.receive().await else {
            return Ok(None);
        };

        crate::json::to_legacy(&value).map(Some)
    }

    /// Returns the current connection state.
    #[inline]
    pub fn state(&self) -> WsConnectionState {
        WsConnectionState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Observes connection-state transitions without consuming inbound messages.
    pub fn subscribe_state(&self) -> watch::Receiver<WsConnectionState> {
        self.state_tx.subscribe()
    }

    /// Returns the successful-connection generation, incremented on every connect.
    pub fn connection_epoch(&self) -> u64 {
        self.connection_epoch.load(Ordering::Acquire)
    }

    /// Stable identifier for this physical WebSocket client.
    pub const fn connection_id(&self) -> u64 {
        self.connection_id
    }

    /// Number of times ingress exceeded its finite central-queue stall budget.
    pub fn ingress_saturation_events(&self) -> u64 {
        self.ingress_saturation_events.load(Ordering::Relaxed)
    }

    /// Returns a reference to the WebSocket configuration.
    #[inline]
    pub fn config(&self) -> &WsConfig {
        &self.config
    }

    /// Sets the connection state.
    #[inline]
    pub fn set_state(&self, state: WsConnectionState) {
        self.state.store(state.as_u8(), Ordering::Release);
        self.state_tx.send_replace(state);
    }

    /// Checks whether the WebSocket is currently connected.
    #[inline]
    pub fn is_connected(&self) -> bool {
        self.state() == WsConnectionState::Connected
    }

    /// Checks if subscribed to a specific channel.
    pub fn is_subscribed(&self, channel: &str, symbol: Option<&String>) -> bool {
        let sub_key = Self::subscription_key(channel, symbol);
        self.subscription_manager.contains(&sub_key)
    }

    /// Returns the number of active subscriptions.
    pub fn subscription_count(&self) -> usize {
        self.subscription_manager.count()
    }

    /// Returns the remaining capacity for new subscriptions.
    pub fn remaining_capacity(&self) -> usize {
        self.subscription_manager.remaining_capacity()
    }

    /// Returns a list of all active subscription channel names.
    ///
    /// Each subscription is identified by its channel name, optionally combined
    /// with a symbol in the format "channel:symbol" or just "channel".
    pub fn subscriptions(&self) -> Vec<String> {
        self.subscription_manager
            .iter()
            .map(|entry| {
                let sub = entry.value();
                match &sub.symbol {
                    Some(sym) => format!("{}:{}", sub.channel, sym),
                    None => sub.channel.clone(),
                }
            })
            .collect()
    }

    /// Sends a raw WebSocket message.
    ///
    /// This method uses a bounded channel for sending. If the write channel is full,
    /// it will wait until space is available.
    #[instrument(name = "ws_send", skip(self, message))]
    pub async fn send(&self, message: Message) -> Result<()> {
        let tx = self.write_tx.read().await;

        if let Some(sender) = tx.as_ref() {
            sender
                .send(message)
                .await
                .map_err(|e| Error::network(format!("Failed to send message: {e}")))?;
            Ok(())
        } else {
            Err(Error::network("WebSocket not connected"))
        }
    }

    /// Tries to send a raw WebSocket message without blocking.
    ///
    /// Returns an error if the channel is full or closed.
    #[instrument(name = "ws_try_send", skip(self, message))]
    pub fn try_send(&self, message: Message) -> Result<()> {
        // Note: This is a sync method, so we can't use async lock
        // We use try_read to avoid blocking
        if let Ok(tx) = self.write_tx.try_read() {
            if let Some(sender) = tx.as_ref() {
                sender.try_send(message).map_err(|e| match e {
                    mpsc::error::TrySendError::Full(_) => {
                        Error::network("Write channel full (backpressure)")
                    }
                    mpsc::error::TrySendError::Closed(_) => {
                        Error::network("WebSocket channel closed")
                    }
                })?;
                Ok(())
            } else {
                Err(Error::network("WebSocket not connected"))
            }
        } else {
            Err(Error::network("Write channel busy"))
        }
    }

    /// Sends a text message.
    #[instrument(name = "ws_send_text", skip(self, text))]
    pub async fn send_text(&self, text: String) -> Result<()> {
        self.send(Message::Text(text.into())).await
    }

    /// Sends a JSON-encoded message.
    #[instrument(name = "ws_send_json", skip(self, json))]
    pub async fn send_json(&self, json: &LegacyJsonValue) -> Result<()> {
        let text = serde_json::to_string(json).map_err(Error::from)?;
        self.send_text(text).await
    }

    fn subscription_key(channel: &str, symbol: Option<&String>) -> String {
        match symbol {
            Some(s) => format!("{channel}:{s}"),
            None => channel.to_string(),
        }
    }

    fn promote_protocol_readiness(readiness: &mut Option<ProtocolReadinessHandle>) {
        if let Some(readiness) = readiness.take() {
            tokio::spawn(async move {
                if let Err(error) = readiness.mark_ready().await {
                    warn!(error = %error, "Failed to promote connectivity address after readiness");
                }
            });
        }
    }

    fn report_connectivity_failure(
        connectivity: Option<&(Arc<ConnectionEngine>, ConnectionMetadata)>,
        class: FailureClass,
    ) {
        if let Some((engine, metadata)) = connectivity {
            let engine = Arc::clone(engine);
            let metadata = metadata.clone();
            tokio::spawn(async move {
                if let Err(error) = engine.record_runtime_failure(&metadata, class).await {
                    warn!(error = %error, "Failed to record connectivity runtime failure");
                }
            });
        }
    }

    async fn start_message_loop<S>(
        &self,
        ws_stream: WebSocketStream<S>,
        protocol_readiness: Option<ProtocolReadinessHandle>,
        connectivity: Option<(Arc<ConnectionEngine>, ConnectionMetadata)>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (write, mut read) = ws_stream.split();

        // Use bounded channel for write operations to prevent memory exhaustion
        let (write_tx, mut write_rx) = mpsc::channel::<Message>(self.config.write_channel_capacity);
        *self.write_tx.write().await = Some(write_tx.clone());

        // Shutdown channel remains unbounded as it's only used for signaling
        let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel::<()>();
        *self.shutdown_tx.lock().await = Some(shutdown_tx);

        let state = Arc::clone(&self.state);
        let state_tx = self.state_tx.clone();
        let inbound_queue = Arc::clone(&self.inbound_queue);
        let ping_interval_ms = self.config.ping_interval;
        let backpressure_strategy = self.config.backpressure_strategy;
        let dropped_messages = Arc::clone(&self.dropped_messages);
        let ingress_parse_errors = Arc::clone(&self.ingress_parse_errors);
        let ingress_saturation_events = Arc::clone(&self.ingress_saturation_events);

        let write_handle = tokio::spawn(async move {
            let mut write = write;
            loop {
                tokio::select! {
                    Some(msg) = write_rx.recv() => {
                        if let Err(e) = write.send(msg).await {
                            error!(error = %e, "Failed to write message");
                            break;
                        }
                    }
                    _ = shutdown_rx.recv() => {
                        let _ = write.send(Message::Close(None)).await;
                        break;
                    }
                }
            }
        });

        let state_clone = Arc::clone(&state);
        let ws_stats = Arc::clone(&self.stats);
        let read_handle = tokio::spawn(async move {
            let mut protocol_readiness = protocol_readiness;
            while let Some(msg_result) = read.next().await {
                match msg_result {
                    Ok(Message::Text(text)) => {
                        ws_stats.record_received(text.len() as u64);
                        match Self::parse_ingress_json(text.as_bytes()) {
                            Ok(json) => {
                                Self::promote_protocol_readiness(&mut protocol_readiness);
                                Self::send_with_backpressure(
                                    &inbound_queue,
                                    json,
                                    backpressure_strategy,
                                    &dropped_messages,
                                    &ingress_saturation_events,
                                )
                                .await;
                            }
                            Err(parse_error) => Self::record_ingress_parse_error(
                                &ingress_parse_errors,
                                "text",
                                text.len(),
                                &parse_error,
                            ),
                        }
                    }
                    Ok(Message::Binary(data)) => {
                        ws_stats.record_received(data.len() as u64);
                        match Self::parse_ingress_json(data.as_ref()) {
                            Ok(json) => {
                                Self::promote_protocol_readiness(&mut protocol_readiness);
                                Self::send_with_backpressure(
                                    &inbound_queue,
                                    json,
                                    backpressure_strategy,
                                    &dropped_messages,
                                    &ingress_saturation_events,
                                )
                                .await;
                            }
                            Err(parse_error) => Self::record_ingress_parse_error(
                                &ingress_parse_errors,
                                "binary",
                                data.len(),
                                &parse_error,
                            ),
                        }
                    }
                    Ok(Message::Pong(_)) => {
                        ws_stats.record_pong();
                        Self::promote_protocol_readiness(&mut protocol_readiness);
                    }
                    Ok(Message::Close(_)) => {
                        if WsConnectionState::from_u8(state_clone.load(Ordering::Acquire))
                            != WsConnectionState::Disconnected
                        {
                            Self::report_connectivity_failure(
                                connectivity.as_ref(),
                                FailureClass::ApplicationUnavailable,
                            );
                        }
                        Self::set_shared_state(
                            &state_clone,
                            &state_tx,
                            WsConnectionState::Disconnected,
                        );
                        break;
                    }
                    Err(error) => {
                        warn!(error = %error, "WebSocket reader failed");
                        Self::report_connectivity_failure(
                            connectivity.as_ref(),
                            FailureClass::ApplicationUnavailable,
                        );
                        Self::set_shared_state(&state_clone, &state_tx, WsConnectionState::Error);
                        break;
                    }
                    _ => {}
                }
            }
        });

        if ping_interval_ms > 0 {
            let write_tx_clone = write_tx.clone();
            let ping_stats = Arc::clone(&self.stats);
            let ping_state = Arc::clone(&state);
            let ping_state_tx = self.state_tx.clone();
            let pong_timeout_ms = self.config.pong_timeout;

            tokio::spawn(async move {
                let mut interval = interval(Duration::from_millis(ping_interval_ms));

                loop {
                    interval.tick().await;

                    let now = chrono::Utc::now().timestamp_millis();
                    let last_pong = ping_stats.last_pong_time();

                    if last_pong > 0 {
                        let elapsed = now - last_pong;
                        #[allow(clippy::cast_possible_wrap)]
                        if elapsed > pong_timeout_ms as i64 {
                            // Pong timeout detected - log detailed diagnostics
                            error!(
                                pong_timeout_ms = pong_timeout_ms,
                                elapsed_ms = elapsed,
                                last_pong_time = last_pong,
                                current_time = now,
                                "WebSocket pong timeout detected - connection appears unresponsive (zombie connection)"
                            );
                            Self::set_shared_state(
                                &ping_state,
                                &ping_state_tx,
                                WsConnectionState::Error,
                            );
                            debug!(
                                "WebSocket state set to Error due to pong timeout - AutoReconnectCoordinator will trigger reconnection if enabled"
                            );
                            break;
                        }
                    }

                    ping_stats.record_ping();

                    // Use try_send for ping to avoid blocking
                    if write_tx_clone
                        .try_send(Message::Ping(vec![].into()))
                        .is_err()
                    {
                        debug!("WebSocket write channel closed, stopping ping loop");
                        break;
                    }
                }
            });
        }

        tokio::spawn(async move {
            let _ = tokio::join!(write_handle, read_handle);
        });
    }

    /// Parses an inbound WebSocket payload into the canonical Sonic DOM.
    #[inline]
    pub fn parse_ingress_json(payload: &[u8]) -> std::result::Result<JsonValue, IngressJsonError> {
        Self::validate_ingress_json_depth(payload)?;
        Ok(sonic_rs::from_slice(payload)?)
    }

    #[inline]
    fn validate_ingress_json_depth(payload: &[u8]) -> std::result::Result<(), IngressJsonError> {
        let mut depth = 0_usize;
        let mut in_string = false;
        let mut escaped = false;

        for &byte in payload {
            if in_string {
                if escaped {
                    escaped = false;
                } else {
                    match byte {
                        b'\\' => escaped = true,
                        b'"' => in_string = false,
                        _ => {}
                    }
                }
                continue;
            }

            match byte {
                b'"' => in_string = true,
                b'{' | b'[' => {
                    depth += 1;
                    if depth > MAX_INGRESS_JSON_DEPTH {
                        return Err(IngressJsonError::NestingLimitExceeded);
                    }
                }
                b'}' | b']' => depth = depth.saturating_sub(1),
                _ => {}
            }
        }

        Ok(())
    }

    fn record_ingress_parse_error(
        counter: &AtomicU64,
        frame_type: &'static str,
        payload_bytes: usize,
        parse_error: &IngressJsonError,
    ) {
        let count = counter.fetch_add(1, Ordering::Relaxed) + 1;
        if count % 100 == 1 {
            warn!(
                error = %parse_error,
                frame_type,
                payload_bytes,
                parse_error_count = count,
                "Rejected invalid WebSocket JSON payload"
            );
        }
    }

    /// Sends a message with backpressure handling.
    ///
    /// This method implements the configured backpressure strategy when the
    /// message channel is full.
    async fn send_with_backpressure(
        queue: &BoundedInboundQueue<JsonValue>,
        message: JsonValue,
        strategy: BackpressureStrategy,
        dropped_counter: &Arc<AtomicU32>,
        saturation_counter: &Arc<AtomicU64>,
    ) {
        let outcome = if strategy == BackpressureStrategy::Block {
            if let Ok(outcome) = tokio::time::timeout(
                INBOUND_STALL_TIMEOUT,
                queue.push(message, BackpressureStrategy::Block),
            )
            .await
            {
                outcome
            } else {
                let saturation = saturation_counter.fetch_add(1, Ordering::Relaxed) + 1;
                let dropped = dropped_counter.fetch_add(1, Ordering::Relaxed) + 1;
                warn!(
                    saturation_count = saturation,
                    dropped_count = dropped,
                    stall_timeout_ms = INBOUND_STALL_TIMEOUT.as_millis(),
                    "Inbound queue saturation exceeded finite stall budget"
                );
                return;
            }
        } else {
            queue.push(message, strategy).await
        };

        match outcome {
            PushOutcome::Enqueued => {}
            PushOutcome::DroppedOldest { dropped } | PushOutcome::DroppedNewest { dropped } => {
                let increment = u32::try_from(dropped).unwrap_or(u32::MAX);
                let count = dropped_counter.fetch_add(increment, Ordering::Relaxed) + increment;
                if count % 100 == 1 {
                    warn!(dropped_count = count, ?strategy, "Inbound message dropped");
                }
            }
            PushOutcome::Closed => warn!("Inbound message queue closed"),
        }
    }

    fn set_shared_state(
        state: &AtomicU8,
        state_tx: &watch::Sender<WsConnectionState>,
        next: WsConnectionState,
    ) {
        state.store(next.as_u8(), Ordering::Release);
        state_tx.send_replace(next);
    }

    pub(crate) async fn resubscribe_all(&self) -> Result<()> {
        let epoch = self.connection_epoch();
        let replay = self.subscription_manager.prepare_replay(epoch);
        let mut failures = Vec::new();
        for (key, message) in replay {
            let result = self.send_json(&message).await;
            self.subscription_manager
                .record_send_result(&key, epoch, result.is_ok());
            if let Err(error) = result {
                failures.push(format!("{key}: {error}"));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(Error::network(format!(
                "Failed to replay {} subscription(s): {}",
                failures.len(),
                failures.join("; ")
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backoff_config_default() {
        let config = BackoffConfig::default();
        assert_eq!(config.base_delay, Duration::from_secs(1));
        assert_eq!(config.max_delay, Duration::from_secs(60));
    }

    #[test]
    fn test_backoff_strategy_exponential_growth_no_jitter() {
        let config = BackoffConfig {
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            jitter_factor: 0.0,
            multiplier: 2.0,
        };
        let strategy = BackoffStrategy::new(config);

        assert_eq!(strategy.calculate_delay(0), Duration::from_secs(1));
        assert_eq!(strategy.calculate_delay(1), Duration::from_secs(2));
        assert_eq!(strategy.calculate_delay(2), Duration::from_secs(4));
        assert_eq!(strategy.calculate_delay(6), Duration::from_secs(60));
    }

    #[test]
    fn test_ws_config_default() {
        let config = WsConfig::default();
        assert_eq!(config.connect_timeout, 10000);
        assert_eq!(config.max_subscriptions, DEFAULT_MAX_SUBSCRIPTIONS);
        assert_eq!(config.backpressure_strategy, BackpressureStrategy::Block);
    }

    #[test]
    fn test_inbound_receiver_can_only_be_claimed_once() {
        let client = WsClient::new(WsConfig::default());
        assert!(client.take_inbound_receiver().is_ok());
        assert!(client.take_inbound_receiver().is_err());
    }

    #[tokio::test]
    async fn test_central_ingress_stall_is_finite_and_observable() {
        let queue = BoundedInboundQueue::new(1).unwrap();
        queue
            .push(
                sonic_rs::json!({"sequence": 1}),
                BackpressureStrategy::Block,
            )
            .await;
        let dropped = Arc::new(AtomicU32::new(0));
        let saturation = Arc::new(AtomicU64::new(0));
        let started = std::time::Instant::now();

        WsClient::send_with_backpressure(
            &queue,
            sonic_rs::json!({"sequence": 2}),
            BackpressureStrategy::Block,
            &dropped,
            &saturation,
        )
        .await;

        assert!(started.elapsed() < Duration::from_millis(250));
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
        assert_eq!(saturation.load(Ordering::Relaxed), 1);
        assert_eq!(queue.pop().await, Some(sonic_rs::json!({"sequence": 1})));
    }

    #[tokio::test]
    async fn test_state_transitions_are_observable() {
        let client = WsClient::new(WsConfig::default());
        let mut state = client.subscribe_state();

        client.set_state(WsConnectionState::Connecting);

        state.changed().await.unwrap();
        assert_eq!(*state.borrow_and_update(), WsConnectionState::Connecting);
        assert_eq!(client.connection_epoch(), 0);
    }

    #[tokio::test]
    async fn test_connection_epoch_increments_per_successful_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for sequence in 1..=2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
                websocket
                    .send(Message::Text(
                        format!(r#"{{"sequence":{sequence}}}"#).into(),
                    ))
                    .await
                    .unwrap();
                websocket.close(None).await.unwrap();
            }
        });

        let client = WsClient::new(WsConfig {
            url: format!("ws://{address}"),
            ping_interval: 0,
            ..WsConfig::default()
        });
        let mut inbound = client.take_inbound_receiver().unwrap();

        client.connect().await.unwrap();
        assert!(inbound.recv().await.is_some());
        assert_eq!(client.connection_epoch(), 1);
        client.disconnect().await.unwrap();

        client.connect().await.unwrap();
        assert!(inbound.recv().await.is_some());
        assert_eq!(client.connection_epoch(), 2);
        client.disconnect().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_failed_connect_does_not_increment_epoch() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let client = WsClient::new(WsConfig {
            url: format!("ws://{address}"),
            connect_timeout: 100,
            ..WsConfig::default()
        });

        assert!(client.connect().await.is_err());
        assert_eq!(client.connection_epoch(), 0);
    }

    #[test]
    fn test_subscription_key() {
        let key1 = WsClient::subscription_key("ticker", Some(&"BTC/USDT".to_string()));
        assert_eq!(key1, "ticker:BTC/USDT");

        let key2 = WsClient::subscription_key("trades", None);
        assert_eq!(key2, "trades");
    }

    #[test]
    fn test_parse_ingress_json() {
        let payload = br#"{
            "stream":"btcusdt@trade",
            "data":{"price":"64123.45","quantity":2,"active":true,"note":"\u4ea4\u6613"}
        }"#;

        let value = WsClient::parse_ingress_json(payload).expect("valid JSON should be parsed");

        assert_eq!(value["stream"], "btcusdt@trade");
        assert_eq!(value["data"]["price"], "64123.45");
        assert_eq!(value["data"]["quantity"], 2);
        assert_eq!(value["data"]["active"], true);
        assert_eq!(value["data"]["note"], "交易");

        fn assert_native(_: &JsonValue) {}
        assert_native(&value);
    }

    #[test]
    fn test_parse_ingress_json_rejects_invalid_payloads() {
        assert!(WsClient::parse_ingress_json(br#"{"incomplete":true"#).is_err());
        assert!(WsClient::parse_ingress_json(&[0xff, 0xfe, 0xfd]).is_err());

        let within_limit = format!("{}0{}", "[".repeat(127), "]".repeat(127));
        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(move || assert!(WsClient::parse_ingress_json(within_limit.as_bytes()).is_ok()))
            .unwrap()
            .join()
            .unwrap();

        let deeply_nested = format!("{}0{}", "[".repeat(128), "]".repeat(128));
        assert!(matches!(
            WsClient::parse_ingress_json(deeply_nested.as_bytes()),
            Err(IngressJsonError::NestingLimitExceeded)
        ));

        let brackets_in_string = format!(r#"{{"text":"{}"}}"#, "[".repeat(256));
        assert!(WsClient::parse_ingress_json(brackets_in_string.as_bytes()).is_ok());
    }

    #[test]
    fn test_ingress_parse_error_counter() {
        let client = WsClient::new(WsConfig::default());

        WsClient::record_ingress_parse_error(
            &client.ingress_parse_errors,
            "text",
            1,
            &WsClient::parse_ingress_json(b"{").unwrap_err(),
        );

        assert_eq!(client.ingress_parse_errors(), 1);
        client.reset_ingress_parse_errors();
        assert_eq!(client.ingress_parse_errors(), 0);
    }

    #[tokio::test]
    async fn test_message_loop_recovers_after_invalid_text_and_binary_json() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();

            websocket
                .send(Message::Text(r#"{"broken":true"#.into()))
                .await
                .unwrap();
            websocket
                .send(Message::Binary(vec![0xff, 0xfe, 0xfd].into()))
                .await
                .unwrap();
            websocket
                .send(Message::Text(r#"{"kind":"text","sequence":1}"#.into()))
                .await
                .unwrap();
            websocket
                .send(Message::Binary(
                    br#"{"kind":"binary","sequence":2}"#.to_vec().into(),
                ))
                .await
                .unwrap();
        });

        let client = WsClient::new(WsConfig {
            url: format!("ws://{address}"),
            ping_interval: 0,
            ..WsConfig::default()
        });
        client.connect().await.unwrap();

        let text = tokio::time::timeout(Duration::from_secs(1), client.receive())
            .await
            .unwrap()
            .unwrap();
        let binary = tokio::time::timeout(Duration::from_secs(1), client.receive())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(text, sonic_rs::json!({"kind": "text", "sequence": 1}));
        assert_eq!(binary, sonic_rs::json!({"kind": "binary", "sequence": 2}));
        assert_eq!(client.ingress_parse_errors(), 2);

        client.disconnect().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    #[allow(clippy::disallowed_methods)]
    async fn test_receive_legacy_converts_after_native_dequeue() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
            websocket
                .send(Message::Text(r#"{"kind":"legacy"}"#.into()))
                .await
                .unwrap();
        });

        let client = WsClient::new(WsConfig {
            url: format!("ws://{address}"),
            ping_interval: 0,
            ..WsConfig::default()
        });
        client.connect().await.unwrap();

        let value = tokio::time::timeout(Duration::from_secs(1), client.receive_legacy())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(value, serde_json::json!({"kind": "legacy"}));

        client.disconnect().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_ws_client_creation() {
        let config = WsConfig {
            url: "wss://example.com/ws".to_string(),
            ..Default::default()
        };

        let client = WsClient::new(config);
        assert_eq!(client.state(), WsConnectionState::Disconnected);
        assert!(!client.is_connected());
    }

    #[tokio::test]
    async fn test_subscribe_adds_subscription() {
        let config = WsConfig {
            url: "wss://example.com/ws".to_string(),
            ..Default::default()
        };

        let client = WsClient::new(config);
        let result = client
            .subscribe("ticker".to_string(), Some("BTC/USDT".to_string()), None)
            .await;
        assert!(result.is_ok());
        assert_eq!(client.subscription_count(), 1);
        assert!(client.is_subscribed("ticker", Some(&"BTC/USDT".to_string())));
    }

    #[test]
    fn test_ws_connection_state_from_u8() {
        assert_eq!(
            WsConnectionState::from_u8(0),
            WsConnectionState::Disconnected
        );
        assert_eq!(WsConnectionState::from_u8(1), WsConnectionState::Connecting);
        assert_eq!(WsConnectionState::from_u8(2), WsConnectionState::Connected);
        assert_eq!(WsConnectionState::from_u8(255), WsConnectionState::Error);
    }

    #[test]
    fn test_ws_error_kind() {
        assert!(WsErrorKind::Transient.is_transient());
        assert!(WsErrorKind::Permanent.is_permanent());
    }

    #[test]
    fn test_ws_error_creation() {
        let err = WsError::transient("Connection timeout");
        assert!(err.is_transient());
        assert_eq!(err.message(), "Connection timeout");

        let err = WsError::permanent("Invalid API key");
        assert!(err.is_permanent());
    }

    #[test]
    fn test_subscription_manager() {
        let manager = SubscriptionManager::new(2);
        assert_eq!(manager.max_subscriptions(), 2);
        assert_eq!(manager.count(), 0);
        assert!(!manager.is_full());

        let sub = Subscription::raw(
            "ticker".to_string(),
            Some("BTC/USDT".to_string()),
            serde_json::json!({"op":"subscribe"}),
            Some(serde_json::json!({"op":"unsubscribe"})),
        );
        assert!(manager.try_add("ticker:BTC/USDT".to_string(), sub).is_ok());
        assert_eq!(manager.count(), 1);
    }
}
