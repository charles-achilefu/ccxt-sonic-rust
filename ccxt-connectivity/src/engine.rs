use crate::{
    breaker::CircuitRegistry,
    cache::{AddressBook, AddressCandidate, CacheFreshness, CacheKey},
    config::{BreakerConfig, ConnectionStage, ConnectivityConfig, EndpointConfig, RouteProfile},
    dial::dial_direct,
    error::{ConnectError, FailureClass},
    resolver::{ResolutionSource, ResolvedAddress, ResolverBackend, ResolverRegistry},
    telemetry::{NoopTelemetry, TelemetryEvent, TelemetrySink},
    tls::{BoxedIo, TlsClient},
};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    net::IpAddr,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{OnceCell, Semaphore};
use tokio::time::Instant;

/// Venue-specific adapter. It receives an already resolved, connected and TLS-authenticated byte
/// stream and must complete the application handshake (WebSocket/HTTP/private-stream auth),
/// subscription and initial readiness checks.
#[async_trait]
pub trait ProtocolSessionFactory: Send + Sync {
    type Session: Send;

    async fn open(
        &self,
        endpoint: &EndpointConfig,
        io: BoxedIo,
        metadata: &ConnectionMetadata,
    ) -> Result<Self::Session, ConnectError>;
}

/// Marker trait for connector session types.
pub trait ConnectedSession: Send {}
impl<T: Send> ConnectedSession for T {}

#[derive(Debug, Clone)]
pub struct ConnectionMetadata {
    pub connector_id: String,
    pub stage_id: String,
    pub endpoint_id: String,
    pub host: String,
    pub port: u16,
    pub remote_ip: IpAddr,
    pub route_id: String,
    pub resolution_source: ResolutionSource,
    pub cache_freshness: CacheFreshness,
    pub tcp_elapsed: Duration,
    pub tls_elapsed: Duration,
    pub protocol_elapsed: Duration,
}

#[derive(Debug)]
pub struct ReadyConnection<S> {
    pub session: S,
    pub metadata: ConnectionMetadata,
    /// One-shot promotion handle. Call after the first valid venue frame/ack.
    pub readiness: ProtocolReadinessHandle,
}

/// Defers last-known-good promotion until the venue protocol is genuinely flowing.
#[derive(Clone)]
pub struct ProtocolReadinessHandle {
    address_book: Arc<AddressBook>,
    key: CacheKey,
    metadata: ConnectionMetadata,
    telemetry: Arc<dyn TelemetrySink>,
    started: Instant,
    promoted: Arc<AtomicBool>,
}

impl std::fmt::Debug for ProtocolReadinessHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProtocolReadinessHandle")
            .field("connector_id", &self.metadata.connector_id)
            .field("stage_id", &self.metadata.stage_id)
            .field("remote_ip", &self.metadata.remote_ip)
            .field("promoted", &self.promoted.load(Ordering::Acquire))
            .finish()
    }
}

impl ProtocolReadinessHandle {
    /// Promotes the selected address once, after a validated frame or subscription ack.
    pub async fn mark_ready(&self) -> Result<(), ConnectError> {
        if self
            .promoted
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let elapsed = self.started.elapsed();
        if let Err(error) = self
            .address_book
            .record_protocol_ready(&self.key, self.metadata.remote_ip, elapsed)
            .await
        {
            self.promoted.store(false, Ordering::Release);
            return Err(error);
        }
        self.telemetry.emit(TelemetryEvent::ProtocolReady {
            connector_id: self.metadata.connector_id.clone(),
            stage_id: self.metadata.stage_id.clone(),
            ip: self.metadata.remote_ip,
            elapsed,
        });
        Ok(())
    }
}

/// Shared connectivity engine. One instance should be constructed in the Axiora composition root
/// and injected into all public/private WebSocket and REST venue adapters.
pub struct ConnectionEngine {
    config: Arc<ConnectivityConfig>,
    address_books: BTreeMap<String, AddressBookSlot>,
    resolvers: Arc<ResolverRegistry>,
    circuits: Arc<CircuitRegistry>,
    tls: TlsClient,
    telemetry: Arc<dyn TelemetrySink>,
    connect_budget: Arc<Semaphore>,
}

#[derive(Debug)]
struct AddressBookSlot {
    path: PathBuf,
    book: OnceCell<Arc<AddressBook>>,
}

impl std::fmt::Debug for ConnectionEngine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionEngine")
            .field(
                "connectors",
                &self.config.connectors.keys().collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl ConnectionEngine {
    pub async fn new(
        config: ConnectivityConfig,
        telemetry: Option<Arc<dyn TelemetrySink>>,
    ) -> Result<Self, ConnectError> {
        config.validate()?;
        let resolvers = ResolverRegistry::from_profiles(&config.resolvers)?;
        let mut address_books = BTreeMap::new();
        for (connector_id, binding) in &config.connectors {
            let path = binding.cache_file.as_ref().map_or_else(
                || scoped_cache_path(&config.global.cache_file, connector_id),
                PathBuf::from,
            );
            address_books.insert(
                connector_id.clone(),
                AddressBookSlot {
                    path,
                    book: OnceCell::new(),
                },
            );
        }
        let max_concurrent_connects = config.global.max_concurrent_connects;
        Ok(Self {
            config: Arc::new(config),
            address_books,
            resolvers: Arc::new(resolvers),
            circuits: Arc::new(CircuitRegistry::default()),
            tls: TlsClient::default(),
            telemetry: telemetry.unwrap_or_else(|| Arc::new(NoopTelemetry)),
            connect_budget: Arc::new(Semaphore::new(max_concurrent_connects)),
        })
    }

    #[must_use]
    pub fn config(&self) -> &ConnectivityConfig {
        &self.config
    }

    /// Resolves a URL endpoint to its independently configured connector binding.
    #[must_use]
    pub fn connector_for_endpoint(&self, host: &str, port: u16) -> Option<&str> {
        self.config
            .connector_for_endpoint(host, port)
            .map(|(connector_id, _)| connector_id)
    }

    /// Returns the effective on/off state, including a connector-specific env override.
    #[must_use]
    pub fn connector_is_enabled(&self, connector_id: &str) -> Option<bool> {
        self.config
            .connectors
            .get(connector_id)
            .map(|binding| connector_enabled(connector_id, binding.enabled))
    }

    /// Returns the connector-private persistent address-book path.
    #[must_use]
    pub fn connector_cache_path(&self, connector_id: &str) -> Option<PathBuf> {
        self.address_books
            .get(connector_id)
            .map(|slot| slot.path.clone())
    }

    async fn address_book(&self, connector_id: &str) -> Result<Arc<AddressBook>, ConnectError> {
        let slot = self.address_books.get(connector_id).ok_or_else(|| {
            ConnectError::new(
                FailureClass::Configuration,
                format!("connector {connector_id} has no address book"),
            )
        })?;
        let cache_config = self.config.global.cache.clone();
        let path = slot.path.clone();
        let book = slot
            .book
            .get_or_try_init(|| async { AddressBook::load(path, cache_config).await.map(Arc::new) })
            .await?;
        Ok(Arc::clone(book))
    }

    /// Execute the connector's ordered connection chain until one stage reaches full protocol
    /// readiness or policy is exhausted.
    pub async fn connect<F>(
        &self,
        connector_id: &str,
        factory: &F,
    ) -> Result<ReadyConnection<F::Session>, ConnectError>
    where
        F: ProtocolSessionFactory,
    {
        let binding = self.config.connectors.get(connector_id).ok_or_else(|| {
            ConnectError::new(
                FailureClass::Configuration,
                format!("unknown connector binding {connector_id}"),
            )
        })?;
        if !connector_enabled(connector_id, binding.enabled) {
            return Err(ConnectError::new(
                FailureClass::Disabled,
                format!("connector {connector_id} is disabled"),
            ));
        }
        let address_book = self.address_book(connector_id).await?;
        let policy = self.config.policies.get(&binding.policy).ok_or_else(|| {
            ConnectError::new(
                FailureClass::Configuration,
                format!("missing connection policy {}", binding.policy),
            )
        })?;

        let mut total_attempts = 0_u32;
        let mut last_error = ConnectError::new(
            FailureClass::Internal,
            format!("connection policy {} did not execute", binding.policy),
        );
        let mut previous_backoff = self.config.global.reconnect.base_backoff_ms;

        for stage in &policy.stages {
            let endpoint = binding.endpoints.get(&stage.endpoint).ok_or_else(|| {
                ConnectError::new(
                    FailureClass::Configuration,
                    format!(
                        "connector {connector_id} missing endpoint {}",
                        stage.endpoint
                    ),
                )
            })?;
            let circuit_key = format!("{connector_id}:{}", stage.id);
            let breaker_config = BreakerConfig {
                failure_threshold: stage.failure_threshold,
                cooldown_ms: stage.cooldown_ms,
                half_open_max_probes: self.config.global.breaker.half_open_max_probes,
            };
            let breaker = self
                .circuits
                .get_or_create(circuit_key, breaker_config)
                .await;
            if !breaker.lock().await.allow(crate::cache::epoch_ms()) {
                self.telemetry
                    .emit(TelemetryEvent::StageSkippedCircuitOpen {
                        connector_id: connector_id.to_owned(),
                        stage_id: stage.id.clone(),
                    });
                continue;
            }

            self.telemetry.emit(TelemetryEvent::StageStarted {
                connector_id: connector_id.to_owned(),
                stage_id: stage.id.clone(),
            });

            let mut stage_last_error = None;
            let mut stage_failures = 0_u32;
            for local_attempt in 0..stage.max_attempts {
                if total_attempts >= self.config.global.reconnect.max_total_attempts_per_cycle {
                    break;
                }
                total_attempts = total_attempts.saturating_add(1);
                let _budget = self.connect_budget.acquire().await.map_err(|_| {
                    ConnectError::new(FailureClass::Cancelled, "connection budget closed")
                })?;

                match self
                    .attempt_stage(
                        connector_id,
                        effective_network_scope(&binding.network_scope).as_str(),
                        stage,
                        endpoint,
                        factory,
                        &address_book,
                    )
                    .await
                {
                    Ok(ready) => {
                        breaker.lock().await.record_success();
                        return Ok(ready);
                    }
                    Err(error) => {
                        let error = error.at_stage(stage.id.clone());
                        self.telemetry.emit(TelemetryEvent::AttemptFailed {
                            connector_id: connector_id.to_owned(),
                            stage_id: stage.id.clone(),
                            ip: None,
                            class: error.class,
                            message: error.message.clone(),
                        });
                        breaker
                            .lock()
                            .await
                            .record_failure(crate::cache::epoch_ms());
                        if error.class.is_security_terminal() {
                            return Err(error);
                        }
                        stage_failures = stage_failures.saturating_add(1);
                        stage_last_error = Some(error);
                        if stage_failures >= stage.failure_threshold {
                            break;
                        }
                    }
                }

                if local_attempt + 1 < stage.max_attempts
                    && stage_failures < stage.failure_threshold
                {
                    let delay = reconnect_delay(
                        &self.config.global.reconnect,
                        previous_backoff,
                        connector_id,
                        &stage.id,
                        total_attempts,
                    );
                    previous_backoff = delay.as_millis().try_into().unwrap_or(u64::MAX);
                    tokio::time::sleep(delay).await;
                }
            }

            if let Some(error) = stage_last_error {
                let should_fallback = stage.should_fallback(error.class);
                last_error = error;
                if should_fallback {
                    self.telemetry.emit(TelemetryEvent::FallbackActivated {
                        connector_id: connector_id.to_owned(),
                        from_stage: stage.id.clone(),
                        class: last_error.class,
                    });
                    continue;
                }
                return Err(last_error);
            }
        }

        self.telemetry.emit(TelemetryEvent::ConnectionExhausted {
            connector_id: connector_id.to_owned(),
            attempts: total_attempts,
            last_class: last_error.class,
        });
        Err(last_error)
    }

    async fn attempt_stage<F>(
        &self,
        connector_id: &str,
        network_scope: &str,
        stage: &ConnectionStage,
        endpoint: &EndpointConfig,
        factory: &F,
        address_book: &Arc<AddressBook>,
    ) -> Result<ReadyConnection<F::Session>, ConnectError>
    where
        F: ProtocolSessionFactory,
    {
        let route = self.config.routes.get(&stage.route).ok_or_else(|| {
            ConnectError::new(
                FailureClass::Configuration,
                format!("unknown route {}", stage.route),
            )
        })?;
        if !matches!(route, RouteProfile::Direct) {
            return Err(ConnectError::new(
                FailureClass::Unsupported,
                format!(
                    "route {} is configured but this reference package only implements direct dialing",
                    stage.route
                ),
            ));
        }
        let resolver = self.resolvers.get(&stage.resolver)?;
        let key = CacheKey {
            network_scope: network_scope.to_owned(),
            connector_id: connector_id.to_owned(),
            endpoint_id: stage.endpoint.clone(),
            host: endpoint.host.clone(),
            port: endpoint.port,
            route_id: stage.route.clone(),
        };

        let mut attempted = HashSet::<IpAddr>::new();
        let cached = if stage.use_success_cache {
            address_book.candidates(&key, false).await
        } else {
            Vec::new()
        };

        if !cached.is_empty() {
            self.telemetry.emit(TelemetryEvent::CachedCandidatesUsed {
                connector_id: connector_id.to_owned(),
                stage_id: stage.id.clone(),
                count: cached.len(),
                best_freshness: cached[0].freshness,
            });
            let refresh = self.spawn_refresh(
                connector_id.to_owned(),
                stage.id.clone(),
                stage.resolver.clone(),
                endpoint.host.clone(),
                Arc::clone(&resolver),
                key.clone(),
                Arc::clone(address_book),
            );
            match self
                .connect_candidates(
                    connector_id,
                    stage,
                    endpoint,
                    factory,
                    &key,
                    cached.clone(),
                    true,
                )
                .await
            {
                Ok(ready) => return Ok(ready),
                Err(error) => {
                    attempted.extend(cached.iter().map(|candidate| candidate.socket_addr.ip()));
                    match refresh.await {
                        Ok(Ok(resolved)) => {
                            let fresh = resolved_candidates(&resolved, endpoint.port)
                                .into_iter()
                                .filter(|candidate| {
                                    !attempted.contains(&candidate.socket_addr.ip())
                                })
                                .collect::<Vec<_>>();
                            if !fresh.is_empty() {
                                return self
                                    .connect_candidates(
                                        connector_id,
                                        stage,
                                        endpoint,
                                        factory,
                                        &key,
                                        fresh,
                                        false,
                                    )
                                    .await;
                            }
                            return Err(error);
                        }
                        Ok(Err(resolve_error)) => {
                            let stale = address_book
                                .candidates(&key, true)
                                .await
                                .into_iter()
                                .filter(|candidate| {
                                    !attempted.contains(&candidate.socket_addr.ip())
                                        && candidate.freshness == CacheFreshness::StaleIfError
                                })
                                .collect::<Vec<_>>();
                            if !stale.is_empty() {
                                return self
                                    .connect_candidates(
                                        connector_id,
                                        stage,
                                        endpoint,
                                        factory,
                                        &key,
                                        stale,
                                        true,
                                    )
                                    .await;
                            }
                            return Err(resolve_error);
                        }
                        Err(join_error) => {
                            return Err(ConnectError::new(
                                FailureClass::Internal,
                                format!("DNS refresh task failed: {join_error}"),
                            ));
                        }
                    }
                }
            }
        }

        match self
            .resolve_and_record(
                connector_id,
                &stage.id,
                &stage.resolver,
                &endpoint.host,
                resolver,
                &key,
                address_book,
            )
            .await
        {
            Ok(resolved) => {
                let candidates = resolved_candidates(&resolved, endpoint.port);
                self.connect_candidates(
                    connector_id,
                    stage,
                    endpoint,
                    factory,
                    &key,
                    candidates,
                    false,
                )
                .await
            }
            Err(resolve_error) => {
                let stale = if stage.use_success_cache {
                    address_book
                        .candidates(&key, true)
                        .await
                        .into_iter()
                        .filter(|candidate| candidate.freshness == CacheFreshness::StaleIfError)
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                if stale.is_empty() {
                    Err(resolve_error)
                } else {
                    self.connect_candidates(
                        connector_id,
                        stage,
                        endpoint,
                        factory,
                        &key,
                        stale,
                        true,
                    )
                    .await
                }
            }
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "explicit stage identity and isolated address book are part of the telemetry contract"
    )]
    fn spawn_refresh(
        &self,
        connector_id: String,
        stage_id: String,
        resolver_id: String,
        host: String,
        resolver: Arc<dyn ResolverBackend>,
        key: CacheKey,
        address_book: Arc<AddressBook>,
    ) -> tokio::task::JoinHandle<Result<Vec<ResolvedAddress>, ConnectError>> {
        let telemetry = Arc::clone(&self.telemetry);
        tokio::spawn(async move {
            let result = resolver.resolve(&host).await;
            match result {
                Ok(resolved) => {
                    address_book
                        .record_resolution(&key, &resolved.addresses)
                        .await?;
                    telemetry.emit(TelemetryEvent::ResolutionSucceeded {
                        connector_id,
                        stage_id,
                        resolver_id,
                        address_count: resolved.addresses.len(),
                        elapsed: resolved.elapsed,
                    });
                    Ok(resolved.addresses)
                }
                Err(error) => {
                    telemetry.emit(TelemetryEvent::ResolutionFailed {
                        connector_id,
                        stage_id,
                        resolver_id,
                        class: error.class,
                    });
                    Err(error)
                }
            }
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "explicit stage identity and isolated address book are part of the telemetry contract"
    )]
    async fn resolve_and_record(
        &self,
        connector_id: &str,
        stage_id: &str,
        resolver_id: &str,
        host: &str,
        resolver: Arc<dyn ResolverBackend>,
        key: &CacheKey,
        address_book: &AddressBook,
    ) -> Result<Vec<ResolvedAddress>, ConnectError> {
        match resolver.resolve(host).await {
            Ok(resolved) => {
                address_book
                    .record_resolution(key, &resolved.addresses)
                    .await?;
                self.telemetry.emit(TelemetryEvent::ResolutionSucceeded {
                    connector_id: connector_id.to_owned(),
                    stage_id: stage_id.to_owned(),
                    resolver_id: resolver_id.to_owned(),
                    address_count: resolved.addresses.len(),
                    elapsed: resolved.elapsed,
                });
                Ok(resolved.addresses)
            }
            Err(error) => {
                self.telemetry.emit(TelemetryEvent::ResolutionFailed {
                    connector_id: connector_id.to_owned(),
                    stage_id: stage_id.to_owned(),
                    resolver_id: resolver_id.to_owned(),
                    class: error.class,
                });
                Err(error)
            }
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "dial policy, venue factory, cache key, and reconnect state must stay explicit"
    )]
    async fn connect_candidates<F>(
        &self,
        connector_id: &str,
        stage: &ConnectionStage,
        endpoint: &EndpointConfig,
        factory: &F,
        key: &CacheKey,
        candidates: Vec<AddressCandidate>,
        reconnect: bool,
    ) -> Result<ReadyConnection<F::Session>, ConnectError>
    where
        F: ProtocolSessionFactory,
    {
        let address_book = self.address_book(connector_id).await?;
        let candidate_ips = candidates
            .iter()
            .map(|candidate| candidate.socket_addr.ip())
            .collect::<BTreeSet<_>>();
        let tcp = match dial_direct(
            candidates,
            &self.config.global.happy_eyeballs,
            Duration::from_millis(stage.connect_timeout_ms),
            reconnect,
        )
        .await
        {
            Ok(tcp) => tcp,
            Err(error) => {
                for ip in candidate_ips {
                    let _ = address_book
                        .record_failure(key, ip, error.class, Duration::from_secs(5))
                        .await;
                }
                return Err(error);
            }
        };
        let remote_ip = tcp.candidate.socket_addr.ip();
        address_book
            .record_tcp_success(key, remote_ip, tcp.elapsed)
            .await?;
        self.telemetry.emit(TelemetryEvent::TcpConnected {
            connector_id: connector_id.to_owned(),
            stage_id: stage.id.clone(),
            ip: remote_ip,
            source: tcp.candidate.source.clone(),
            elapsed: tcp.elapsed,
        });

        let (io, tls_elapsed) = match self
            .tls
            .connect(
                endpoint,
                tcp.stream,
                Duration::from_millis(stage.tls_timeout_ms),
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                address_book
                    .record_failure(key, remote_ip, error.class, Duration::from_secs(30))
                    .await?;
                return Err(error);
            }
        };
        address_book
            .record_tls_success(key, remote_ip, tls_elapsed)
            .await?;
        self.telemetry.emit(TelemetryEvent::TlsConnected {
            connector_id: connector_id.to_owned(),
            stage_id: stage.id.clone(),
            ip: remote_ip,
            elapsed: tls_elapsed,
        });

        let mut metadata = ConnectionMetadata {
            connector_id: connector_id.to_owned(),
            stage_id: stage.id.clone(),
            endpoint_id: stage.endpoint.clone(),
            host: endpoint.host.clone(),
            port: endpoint.port,
            remote_ip,
            route_id: stage.route.clone(),
            resolution_source: tcp.candidate.source,
            cache_freshness: tcp.candidate.freshness,
            tcp_elapsed: tcp.elapsed,
            tls_elapsed,
            protocol_elapsed: Duration::ZERO,
        };
        let protocol_started = Instant::now();
        let session = match tokio::time::timeout(
            Duration::from_millis(stage.protocol_timeout_ms),
            factory.open(endpoint, io, &metadata),
        )
        .await
        {
            Ok(Ok(session)) => session,
            Ok(Err(error)) => {
                address_book
                    .record_failure(key, remote_ip, error.class, Duration::from_secs(30))
                    .await?;
                return Err(error);
            }
            Err(_) => {
                let error = ConnectError::new(
                    FailureClass::ProtocolHandshake,
                    format!("protocol readiness timed out for connector {connector_id}"),
                );
                address_book
                    .record_failure(key, remote_ip, error.class, Duration::from_secs(30))
                    .await?;
                return Err(error);
            }
        };
        metadata.protocol_elapsed = protocol_started.elapsed();
        let readiness = ProtocolReadinessHandle {
            address_book,
            key: key.clone(),
            metadata: metadata.clone(),
            telemetry: Arc::clone(&self.telemetry),
            started: protocol_started,
            promoted: Arc::new(AtomicBool::new(false)),
        };
        Ok(ReadyConnection {
            session,
            metadata,
            readiness,
        })
    }

    /// Feed runtime failures back into the connectivity substrate. The venue supervisor should call
    /// this for connection drops, heartbeat expiry and protocol-unavailable errors. Data gaps should
    /// be reported separately and trigger venue resynchronization rather than DNS hopping.
    pub async fn record_runtime_failure(
        &self,
        metadata: &ConnectionMetadata,
        class: FailureClass,
    ) -> Result<(), ConnectError> {
        let binding = self
            .config
            .connectors
            .get(&metadata.connector_id)
            .ok_or_else(|| {
                ConnectError::new(FailureClass::Configuration, "connector binding disappeared")
            })?;
        let key = CacheKey {
            network_scope: effective_network_scope(&binding.network_scope),
            connector_id: metadata.connector_id.clone(),
            endpoint_id: metadata.endpoint_id.clone(),
            host: metadata.host.clone(),
            port: metadata.port,
            route_id: metadata.route_id.clone(),
        };
        let address_book = self.address_book(&metadata.connector_id).await?;
        address_book
            .record_failure(&key, metadata.remote_ip, class, Duration::from_secs(30))
            .await
    }
}

fn scoped_cache_path(base: &str, connector_id: &str) -> PathBuf {
    let base = PathBuf::from(base);
    let parent = base.parent().unwrap_or_else(|| std::path::Path::new("."));
    let stem = base
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("address-book");
    let extension = base
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or("json");
    let connector = connector_id
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    parent.join(format!("{stem}-{connector}.{extension}"))
}

fn effective_network_scope(configured: &str) -> String {
    std::env::var("CCXT_NETWORK_SCOPE").unwrap_or_else(|_| configured.to_owned())
}

fn connector_enabled(connector_id: &str, configured: bool) -> bool {
    let suffix = connector_id
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect::<String>();
    let key = format!("CCXT_CONNECTOR_{suffix}");
    std::env::var(key).map_or(configured, |value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes" | "enabled"
        )
    })
}

fn resolved_candidates(addresses: &[ResolvedAddress], port: u16) -> Vec<AddressCandidate> {
    addresses
        .iter()
        .enumerate()
        .map(|(index, resolved)| AddressCandidate {
            socket_addr: std::net::SocketAddr::new(resolved.ip, port),
            source: resolved.source.clone(),
            freshness: CacheFreshness::Fresh,
            score: 100.0 - index as f64,
            last_protocol_success_ms: None,
        })
        .collect()
}

fn reconnect_delay(
    config: &crate::config::ReconnectConfig,
    previous_ms: u64,
    connector_id: &str,
    stage_id: &str,
    attempt: u32,
) -> Duration {
    let base = config.base_backoff_ms.max(1);
    let ceiling = config.max_backoff_ms.max(base);
    if !config.decorrelated_jitter {
        let exponent = attempt.saturating_sub(1).min(16);
        return Duration::from_millis(base.saturating_mul(1_u64 << exponent).min(ceiling));
    }
    let upper = previous_ms.saturating_mul(3).max(base).min(ceiling);
    let span = upper.saturating_sub(base).saturating_add(1);
    let seed = stable_seed(connector_id, stage_id, attempt);
    Duration::from_millis(base.saturating_add(seed % span))
}

fn stable_seed(connector_id: &str, stage_id: &str, attempt: u32) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in connector_id
        .bytes()
        .chain(stage_id.bytes())
        .chain(attempt.to_le_bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^ crate::cache::epoch_ms().rotate_left(17)
}
