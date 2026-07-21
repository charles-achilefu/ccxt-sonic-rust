use serde::{Deserialize, Serialize};
use std::{fmt, io};

/// Stable failure taxonomy used by retry, fallback, circuit-breaker and telemetry policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    Disabled,
    Configuration,
    CacheMiss,
    DnsTimeout,
    DnsNoRecords,
    DnsNxDomain,
    DnsRefused,
    DnsOther,
    TcpTimeout,
    TcpRefused,
    NetworkUnreachable,
    TcpReset,
    TlsCertificate,
    TlsHandshake,
    ProxyAuthentication,
    ProxyUnavailable,
    HttpBlocked,
    RateLimited,
    Authentication,
    ProtocolHandshake,
    SubscriptionRejected,
    HeartbeatTimeout,
    ApplicationUnavailable,
    DataGap,
    Cancelled,
    Unsupported,
    Internal,
}

impl FailureClass {
    /// Failures that must never cause TLS verification to be weakened or credentials to be retried
    /// indiscriminately across routes.
    #[must_use]
    pub const fn is_security_terminal(self) -> bool {
        matches!(
            self,
            Self::Configuration | Self::TlsCertificate | Self::Authentication
        )
    }

    /// Failures which normally describe a network path rather than an application semantic error.
    #[must_use]
    pub const fn is_path_failure(self) -> bool {
        matches!(
            self,
            Self::CacheMiss
                | Self::DnsTimeout
                | Self::DnsNoRecords
                | Self::DnsNxDomain
                | Self::DnsRefused
                | Self::DnsOther
                | Self::TcpTimeout
                | Self::TcpRefused
                | Self::NetworkUnreachable
                | Self::TcpReset
                | Self::TlsHandshake
                | Self::ProxyAuthentication
                | Self::ProxyUnavailable
                | Self::HttpBlocked
                | Self::HeartbeatTimeout
                | Self::ApplicationUnavailable
        )
    }
}

/// Error carrying a machine-actionable failure class and human-readable context.
#[derive(Debug, Clone)]
pub struct ConnectError {
    pub class: FailureClass,
    pub stage_id: Option<String>,
    pub message: String,
}

impl ConnectError {
    #[must_use]
    pub fn new(class: FailureClass, message: impl Into<String>) -> Self {
        Self {
            class,
            stage_id: None,
            message: message.into(),
        }
    }

    #[must_use]
    pub fn at_stage(mut self, stage_id: impl Into<String>) -> Self {
        self.stage_id = Some(stage_id.into());
        self
    }

    #[must_use]
    pub fn from_io(error: &io::Error, timeout: bool) -> Self {
        if timeout {
            return Self::new(FailureClass::TcpTimeout, error.to_string());
        }

        let class = match error.kind() {
            io::ErrorKind::ConnectionRefused => FailureClass::TcpRefused,
            io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe => FailureClass::TcpReset,
            io::ErrorKind::TimedOut => FailureClass::TcpTimeout,
            io::ErrorKind::NotConnected | io::ErrorKind::AddrNotAvailable => {
                FailureClass::NetworkUnreachable
            }
            _ => FailureClass::Internal,
        };
        Self::new(class, error.to_string())
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.stage_id {
            Some(stage) => write!(
                formatter,
                "{:?} at stage {stage}: {}",
                self.class, self.message
            ),
            None => write!(formatter, "{:?}: {}", self.class, self.message),
        }
    }
}

impl std::error::Error for ConnectError {}
