//! Binance connection backed by the shared physical reader and typed router.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use ccxt_core::error::{Error, Result};
use ccxt_core::json::JsonValue;
use ccxt_core::ws_client::{ConnectionReadiness, WsClient, WsConfig};
use ccxt_core::ws_exchange::MessageStream;
use ccxt_core::ws_router::{ProductType, Venue};
use sonic_rs::JsonValueTrait;

use crate::ws_routing::{VenueRouteBus, classify_binance, market_route, routed_stream};

/// Explicit Binance ingress path selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinanceIngressMode {
    /// Production-capable path through the shared client and central router.
    SharedRouted,
    /// Direct connector used only for parser/transport diagnostics.
    RawParserBaseline,
}

impl fmt::Display for BinanceIngressMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SharedRouted => formatter.write_str("shared-routed"),
            Self::RawParserBaseline => formatter.write_str("raw-parser-baseline"),
        }
    }
}

/// Binance physical endpoint family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinanceEndpointProfile {
    /// Compatibility alias for the original Spot public WebSocket endpoint.
    VisionPublicMarketData,
    /// Primary Binance Spot endpoint.
    SpotPrimary,
    /// USD-margined futures endpoint.
    UsdMarginedFutures,
    /// Coin-margined futures endpoint.
    CoinMarginedFutures,
}

impl BinanceEndpointProfile {
    /// Base URI for the endpoint family.
    pub const fn base_uri(self) -> &'static str {
        match self {
            Self::VisionPublicMarketData | Self::SpotPrimary => "wss://stream.binance.com:9443",
            Self::UsdMarginedFutures => "wss://fstream.binance.com",
            Self::CoinMarginedFutures => "wss://dstream.binance.com",
        }
    }
}

/// Shared-routed Binance connection whose subscriptions are encoded in one URI.
pub struct BinanceRoutedWs {
    client: Arc<WsClient>,
    routes: Arc<VenueRouteBus>,
    profile: BinanceEndpointProfile,
    uri: String,
    streams: HashSet<String>,
    readiness: AtomicU8,
}

impl BinanceRoutedWs {
    /// Constructs a shared-routed connection for exact combined-stream names.
    pub fn new(profile: BinanceEndpointProfile, streams: Vec<String>) -> Result<Self> {
        if streams.is_empty() {
            return Err(Error::invalid_request("Binance stream set cannot be empty"));
        }
        let uri = Self::render_uri(profile, &streams)?;
        let client = Arc::new(WsClient::new(WsConfig {
            url: uri.clone(),
            connect_timeout: 20_000,
            auto_reconnect: true,
            ..WsConfig::default()
        }));
        let routes = Arc::new(VenueRouteBus::new(
            Arc::clone(&client),
            classify_binance,
            Venue::Binance,
        ));
        Ok(Self {
            client,
            routes,
            profile,
            uri,
            streams: streams
                .into_iter()
                .map(|value| value.to_ascii_lowercase())
                .collect(),
            readiness: AtomicU8::new(0),
        })
    }

    /// Renders the exact URI used by both direct and shared A/B cases.
    pub fn render_uri(profile: BinanceEndpointProfile, streams: &[String]) -> Result<String> {
        if streams.is_empty()
            || streams
                .iter()
                .any(|stream| stream.is_empty() || stream.contains('/'))
        {
            return Err(Error::invalid_request("Invalid Binance combined stream"));
        }
        Ok(format!(
            "{}/stream?streams={}",
            profile.base_uri().trim_end_matches('/'),
            streams.join("/")
        ))
    }

    /// Connects transport first, then installs the central router and supervisor.
    pub async fn connect(&self) -> Result<()> {
        self.client.connect().await?;
        self.set_readiness(ConnectionReadiness::TransportConnected);
        self.routes.start().await?;
        self.set_readiness(ConnectionReadiness::RouterReady);
        // Combined-stream subscriptions are installed by the successful HTTP upgrade URI.
        self.set_readiness(ConnectionReadiness::SubscriptionsInstalled);
        Ok(())
    }

    /// Returns a validated normalized stream for one configured combined stream.
    pub fn watch(&self, stream: &str) -> Result<MessageStream<JsonValue>> {
        let normalized = stream.to_ascii_lowercase();
        if !self.streams.contains(&normalized) {
            return Err(Error::invalid_request(format!(
                "Binance stream was not installed in the connection URI: {stream}"
            )));
        }
        let route = route_for_stream(stream)?;
        let channel = stream
            .split_once('@')
            .map_or("", |(_, channel)| channel)
            .to_string();
        let stream_name = stream.to_string();
        let receiver = self.routes.subscribe(route);
        Ok(routed_stream(receiver, move |message| {
            let payload = message.get("data").unwrap_or(message);
            if channel.eq_ignore_ascii_case("aggTrade") {
                crate::binance::parser::parse_ws_trade(payload, None)?;
            } else if channel.eq_ignore_ascii_case("ticker") {
                crate::binance::parser::parse_ws_ticker(payload, None)?;
            } else if channel.starts_with("kline_") {
                crate::binance::parser::parse_ws_ohlcv(payload)?;
            } else if channel.starts_with("depth") {
                let symbol = stream_name.split_once('@').map_or("", |(symbol, _)| symbol);
                crate::binance::parser::parse_ws_orderbook(payload, symbol.to_ascii_uppercase())?;
            }
            Ok(Some(payload.clone()))
        }))
    }

    /// Receives the compatibility raw route without acquiring another physical reader.
    pub async fn receive_raw(&self) -> Option<JsonValue> {
        self.routes.receive_raw().await
    }

    /// Marks that a valid classified protocol payload was observed.
    pub fn mark_protocol_ready(&self) {
        self.set_readiness(ConnectionReadiness::ProtocolReady);
    }

    /// Marks that typed market data reached a logical consumer.
    pub fn mark_market_data_flowing(&self) {
        self.set_readiness(ConnectionReadiness::MarketDataFlowing);
    }

    /// Bounded shared shutdown.
    pub async fn shutdown(&self) {
        self.routes.stop().await;
        self.client.shutdown().await;
    }

    /// Exact rendered connection URI.
    pub fn uri(&self) -> &str {
        &self.uri
    }
    /// Selected endpoint family.
    pub const fn endpoint_profile(&self) -> BinanceEndpointProfile {
        self.profile
    }
    /// Stable physical connection identifier.
    pub fn connection_id(&self) -> u64 {
        self.client.connection_id()
    }
    /// Successful physical connection generation.
    pub fn connection_epoch(&self) -> u64 {
        self.client.connection_epoch()
    }
    /// Current readiness level.
    pub fn readiness(&self) -> Option<ConnectionReadiness> {
        match self.readiness.load(Ordering::Acquire) {
            1 => Some(ConnectionReadiness::TransportConnected),
            2 => Some(ConnectionReadiness::RouterReady),
            3 => Some(ConnectionReadiness::SubscriptionsInstalled),
            4 => Some(ConnectionReadiness::ProtocolReady),
            5 => Some(ConnectionReadiness::MarketDataFlowing),
            _ => None,
        }
    }
    /// Number of unclassified physical messages.
    pub fn unknown_messages(&self) -> u64 {
        self.routes.unknown_messages()
    }
    /// Central inbound saturation count.
    pub fn ingress_saturation_events(&self) -> u64 {
        self.client.ingress_saturation_events()
    }
    /// Explicit mode marker for logs and artifacts.
    pub const fn mode(&self) -> BinanceIngressMode {
        BinanceIngressMode::SharedRouted
    }

    fn set_readiness(&self, readiness: ConnectionReadiness) {
        self.readiness.store(readiness as u8 + 1, Ordering::Release);
    }
}

fn route_for_stream(stream: &str) -> Result<ccxt_core::ws_router::RouteKey> {
    let (symbol, suffix) = stream
        .split_once('@')
        .ok_or_else(|| Error::invalid_request("Binance stream must contain @"))?;
    let (channel, depth) = if suffix.eq_ignore_ascii_case("aggTrade") {
        ("aggTrade", None)
    } else if suffix.eq_ignore_ascii_case("ticker") {
        ("ticker", None)
    } else if suffix.starts_with("kline_") {
        (suffix, None)
    } else if let Some(depth) = suffix
        .strip_prefix("depth")
        .and_then(|value| value.split('@').next())
        .and_then(|value| value.parse().ok())
    {
        ("depth", Some(depth))
    } else {
        return Err(Error::invalid_request("Unsupported Binance stream"));
    };
    Ok(market_route(
        Venue::Binance,
        ProductType::Spot,
        channel,
        Some(&symbol.to_ascii_lowercase()),
        depth,
    ))
}
