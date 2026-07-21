#![forbid(unsafe_code)]

//! Shared, policy-driven connectivity for Axiora venue connectors.
//!
//! This crate deliberately separates endpoint selection, name resolution,
//! address ranking/caching, network routing, TCP/TLS establishment and the
//! venue-specific application handshake. A connection is promoted as
//! "successful" only after the venue connector reports protocol readiness.

pub mod breaker;
pub mod cache;
pub mod config;
pub mod dial;
pub mod engine;
pub mod error;
pub mod resolver;
pub mod runtime;
pub mod telemetry;
pub mod tls;

pub use breaker::{BreakerPhase, CircuitBreaker, CircuitRegistry};
pub use cache::{AddressBook, AddressCandidate, CacheFreshness, CacheKey};
pub use config::{
    ConnectionPolicy, ConnectionStage, ConnectivityConfig, ConnectorBinding, EndpointConfig,
    ResolverProfile, RouteProfile,
};
pub use engine::{
    ConnectedSession, ConnectionEngine, ConnectionMetadata, ProtocolReadinessHandle,
    ProtocolSessionFactory, ReadyConnection,
};
pub use error::{ConnectError, FailureClass};
pub use resolver::{ResolvedAddress, ResolvedSet, ResolverBackend, ResolverRegistry};
pub use runtime::global_engine;
pub use telemetry::{NoopTelemetry, TelemetryEvent, TelemetrySink, TracingTelemetry};
pub use tls::{BoxedIo, IoStream, TlsClient};
