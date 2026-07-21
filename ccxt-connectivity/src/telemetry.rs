use crate::{cache::CacheFreshness, error::FailureClass, resolver::ResolutionSource};
use std::{net::IpAddr, time::Duration};

#[derive(Debug, Clone)]
pub enum TelemetryEvent {
    StageStarted {
        connector_id: String,
        stage_id: String,
    },
    StageSkippedCircuitOpen {
        connector_id: String,
        stage_id: String,
    },
    ResolutionSucceeded {
        connector_id: String,
        stage_id: String,
        resolver_id: String,
        address_count: usize,
        elapsed: Duration,
    },
    ResolutionFailed {
        connector_id: String,
        stage_id: String,
        resolver_id: String,
        class: FailureClass,
    },
    CachedCandidatesUsed {
        connector_id: String,
        stage_id: String,
        count: usize,
        best_freshness: CacheFreshness,
    },
    TcpConnected {
        connector_id: String,
        stage_id: String,
        ip: IpAddr,
        source: ResolutionSource,
        elapsed: Duration,
    },
    TlsConnected {
        connector_id: String,
        stage_id: String,
        ip: IpAddr,
        elapsed: Duration,
    },
    ProtocolReady {
        connector_id: String,
        stage_id: String,
        ip: IpAddr,
        elapsed: Duration,
    },
    AttemptFailed {
        connector_id: String,
        stage_id: String,
        ip: Option<IpAddr>,
        class: FailureClass,
        message: String,
    },
    FallbackActivated {
        connector_id: String,
        from_stage: String,
        class: FailureClass,
    },
    ConnectionExhausted {
        connector_id: String,
        attempts: u32,
        last_class: FailureClass,
    },
}

pub trait TelemetrySink: Send + Sync {
    fn emit(&self, event: TelemetryEvent);
}

#[derive(Debug, Default)]
pub struct NoopTelemetry;

impl TelemetrySink for NoopTelemetry {
    fn emit(&self, _event: TelemetryEvent) {}
}

/// Structured tracing sink used by the default CCXT connectivity runtime.
#[derive(Debug, Default)]
pub struct TracingTelemetry;

impl TelemetrySink for TracingTelemetry {
    fn emit(&self, event: TelemetryEvent) {
        tracing::info!(target: "ccxt_connectivity", event = ?event, "connectivity event");
    }
}
