//! Stage-specific WebSocket startup diagnostics.

/// A startup stage that failed before market data became usable.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WsStartupError {
    /// Endpoint URI could not be parsed.
    #[error("EndpointParse: {0}")]
    EndpointParse(String),
    /// DNS lookup exceeded its deadline.
    #[error("DnsTimeout: {0}")]
    DnsTimeout(String),
    /// DNS lookup failed.
    #[error("DnsFailure: {0}")]
    DnsFailure(String),
    /// TCP connection exceeded its deadline.
    #[error("TcpTimeout: {0}")]
    TcpTimeout(String),
    /// TCP connection failed.
    #[error("TcpFailure: {0}")]
    TcpFailure(String),
    /// TLS handshake exceeded its deadline.
    #[error("TlsTimeout: {0}")]
    TlsTimeout(String),
    /// TLS handshake failed.
    #[error("TlsFailure: {0}")]
    TlsFailure(String),
    /// HTTP WebSocket upgrade exceeded its deadline.
    #[error("WebSocketUpgradeTimeout: {0}")]
    WebSocketUpgradeTimeout(String),
    /// Server or protocol rejected the WebSocket upgrade.
    #[error("WebSocketUpgradeRejected: {0}")]
    WebSocketUpgradeRejected(String),
    /// The unique physical-reader lease was not acquired in time.
    #[error("ReaderLeaseTimeout: {0}")]
    ReaderLeaseTimeout(String),
    /// Physical reader task did not start in time.
    #[error("ReaderStartupTimeout: {0}")]
    ReaderStartupTimeout(String),
    /// Router task did not start in time.
    #[error("RouterStartupTimeout: {0}")]
    RouterStartupTimeout(String),
    /// Connected state was not observed in time.
    #[error("ConnectedStateTimeout: {0}")]
    ConnectedStateTimeout(String),
    /// Subscription installation exceeded its deadline.
    #[error("SubscriptionSendTimeout: {0}")]
    SubscriptionSendTimeout(String),
    /// Subscription acknowledgement exceeded its deadline.
    #[error("SubscriptionAckTimeout: {0}")]
    SubscriptionAckTimeout(String),
    /// No physical payload arrived before the deadline.
    #[error("FirstRawFrameTimeout: {0}")]
    FirstRawFrameTimeout(String),
    /// No classified routed payload arrived before the deadline.
    #[error("FirstRoutedFrameTimeout: {0}")]
    FirstRoutedFrameTimeout(String),
}

impl WsStartupError {
    pub(crate) fn from_tungstenite(error: &tokio_tungstenite::tungstenite::Error) -> Self {
        use tokio_tungstenite::tungstenite::Error as TungsteniteError;
        match error {
            TungsteniteError::Url(_) => Self::EndpointParse(error.to_string()),
            TungsteniteError::Tls(_) => Self::TlsFailure(error.to_string()),
            TungsteniteError::Io(_) => Self::TcpFailure(error.to_string()),
            TungsteniteError::Http(response) => {
                Self::WebSocketUpgradeRejected(format!("HTTP {}", response.status().as_u16()))
            }
            _ => Self::WebSocketUpgradeRejected(error.to_string()),
        }
    }
}

/// Increasing readiness levels; transport connection never waits for later levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConnectionReadiness {
    /// TCP/TLS/WebSocket upgrade completed.
    TransportConnected,
    /// Single reader and central router are installed.
    RouterReady,
    /// Venue subscriptions were installed or encoded in the URI.
    SubscriptionsInstalled,
    /// Venue protocol acknowledged readiness or yielded a valid payload.
    ProtocolReady,
    /// At least one typed market-data route is flowing.
    MarketDataFlowing,
}
