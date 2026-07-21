use crate::{
    config::CacheConfig,
    error::{ConnectError, FailureClass},
    resolver::{ResolutionSource, ResolvedAddress},
};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Ordering,
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::RwLock;

const CACHE_SCHEMA_VERSION: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CacheKey {
    pub network_scope: String,
    pub connector_id: String,
    pub endpoint_id: String,
    pub host: String,
    pub port: u16,
    pub route_id: String,
}

impl CacheKey {
    #[must_use]
    pub fn stable_key(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.network_scope,
            self.connector_id,
            self.endpoint_id,
            self.host,
            self.port,
            self.route_id
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheFreshness {
    Fresh,
    StaleWhileRevalidate,
    StaleIfError,
}

#[derive(Debug, Clone)]
pub struct AddressCandidate {
    pub socket_addr: SocketAddr,
    pub source: ResolutionSource,
    pub freshness: CacheFreshness,
    pub score: f64,
    pub last_protocol_success_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AddressRecord {
    ip: IpAddr,
    source: ResolutionSource,
    resolved_at_ms: u64,
    fresh_until_ms: u64,
    stale_revalidate_until_ms: u64,
    stale_if_error_until_ms: u64,
    hard_expire_ms: u64,
    last_tcp_success_ms: Option<u64>,
    last_tls_success_ms: Option<u64>,
    last_protocol_success_ms: Option<u64>,
    last_failure_ms: Option<u64>,
    protocol_successes: u64,
    consecutive_failures: u32,
    ewma_tcp_ms: Option<f64>,
    ewma_tls_ms: Option<f64>,
    ewma_protocol_ms: Option<f64>,
    quarantined_until_ms: Option<u64>,
}

impl AddressRecord {
    fn freshness(&self, now_ms: u64, include_stale_if_error: bool) -> Option<CacheFreshness> {
        if now_ms > self.hard_expire_ms {
            return None;
        }
        if now_ms <= self.fresh_until_ms {
            return Some(CacheFreshness::Fresh);
        }
        if now_ms <= self.stale_revalidate_until_ms {
            return Some(CacheFreshness::StaleWhileRevalidate);
        }
        if include_stale_if_error && now_ms <= self.stale_if_error_until_ms {
            return Some(CacheFreshness::StaleIfError);
        }
        None
    }

    fn score(&self, now_ms: u64, freshness: CacheFreshness) -> f64 {
        let freshness_bonus = match freshness {
            CacheFreshness::Fresh => 120.0,
            CacheFreshness::StaleWhileRevalidate => 60.0,
            CacheFreshness::StaleIfError => 10.0,
        };
        let recent_success_bonus = self.last_protocol_success_ms.map_or(0.0, |timestamp| {
            let age_seconds = now_ms.saturating_sub(timestamp) as f64 / 1_000.0;
            200.0 / (1.0 + age_seconds / 300.0)
        });
        let success_bonus = (self.protocol_successes.min(100) as f64) * 4.0;
        let failure_penalty = f64::from(self.consecutive_failures) * 75.0;
        let latency_penalty = self.ewma_tcp_ms.unwrap_or(500.0)
            + self.ewma_tls_ms.unwrap_or(500.0)
            + self.ewma_protocol_ms.unwrap_or(500.0);
        freshness_bonus + recent_success_bonus + success_bonus
            - failure_penalty
            - latency_penalty / 10.0
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct CacheState {
    schema_version: u16,
    records: BTreeMap<String, Vec<AddressRecord>>,
}

/// Persistent, route-scoped address book. It is a performance and resilience cache, not a source
/// of identity: TLS continues to authenticate the configured DNS name.
#[derive(Debug)]
pub struct AddressBook {
    path: PathBuf,
    config: CacheConfig,
    state: RwLock<CacheState>,
}

impl AddressBook {
    pub async fn load(path: impl Into<PathBuf>, config: CacheConfig) -> Result<Self, ConnectError> {
        let path = path.into();
        let state = match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let parsed: CacheState = serde_json::from_slice(&bytes).map_err(|error| {
                    ConnectError::new(
                        FailureClass::Configuration,
                        format!("invalid address cache {}: {error}", path.display()),
                    )
                })?;
                if parsed.schema_version != CACHE_SCHEMA_VERSION {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!(
                            "unsupported address cache schema {} in {}",
                            parsed.schema_version,
                            path.display()
                        ),
                    ));
                }
                parsed
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => CacheState {
                schema_version: CACHE_SCHEMA_VERSION,
                records: BTreeMap::new(),
            },
            Err(error) => {
                return Err(ConnectError::new(FailureClass::Internal, error.to_string()));
            }
        };
        Ok(Self {
            path,
            config,
            state: RwLock::new(state),
        })
    }

    #[must_use]
    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    pub async fn candidates(
        &self,
        key: &CacheKey,
        include_stale_if_error: bool,
    ) -> Vec<AddressCandidate> {
        if !self.config.enabled {
            return Vec::new();
        }
        let now_ms = epoch_ms();
        let state = self.state.read().await;
        let mut candidates = state
            .records
            .get(&key.stable_key())
            .into_iter()
            .flatten()
            .filter(|record| {
                record
                    .quarantined_until_ms
                    .is_none_or(|until| until <= now_ms)
            })
            .filter_map(|record| {
                let freshness = record.freshness(now_ms, include_stale_if_error)?;
                Some(AddressCandidate {
                    socket_addr: SocketAddr::new(record.ip, key.port),
                    source: record.source.clone(),
                    freshness,
                    score: record.score(now_ms, freshness),
                    last_protocol_success_ms: record.last_protocol_success_ms,
                })
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| {
            right
                .score
                .partial_cmp(&left.score)
                .unwrap_or(Ordering::Equal)
                .then_with(|| left.socket_addr.cmp(&right.socket_addr))
        });
        candidates
    }

    pub async fn record_resolution(
        &self,
        key: &CacheKey,
        addresses: &[ResolvedAddress],
    ) -> Result<(), ConnectError> {
        if !self.config.enabled {
            return Ok(());
        }
        let now_ms = epoch_ms();
        let mut state = self.state.write().await;
        let records = state.records.entry(key.stable_key()).or_default();
        for resolved in addresses {
            let ttl_ms = resolved.ttl.as_millis().try_into().unwrap_or(u64::MAX);
            let fresh_until_ms = now_ms.saturating_add(ttl_ms);
            if let Some(record) = records.iter_mut().find(|record| record.ip == resolved.ip) {
                record.source = resolved.source.clone();
                record.resolved_at_ms = now_ms;
                record.fresh_until_ms = fresh_until_ms;
                record.stale_revalidate_until_ms =
                    fresh_until_ms.saturating_add(self.config.stale_while_revalidate_ms);
                record.stale_if_error_until_ms =
                    fresh_until_ms.saturating_add(self.config.stale_if_error_ms);
                record.hard_expire_ms = now_ms.saturating_add(self.config.hard_expiry_ms);
            } else {
                records.push(AddressRecord {
                    ip: resolved.ip,
                    source: resolved.source.clone(),
                    resolved_at_ms: now_ms,
                    fresh_until_ms,
                    stale_revalidate_until_ms: fresh_until_ms
                        .saturating_add(self.config.stale_while_revalidate_ms),
                    stale_if_error_until_ms: fresh_until_ms
                        .saturating_add(self.config.stale_if_error_ms),
                    hard_expire_ms: now_ms.saturating_add(self.config.hard_expiry_ms),
                    last_tcp_success_ms: None,
                    last_tls_success_ms: None,
                    last_protocol_success_ms: None,
                    last_failure_ms: None,
                    protocol_successes: 0,
                    consecutive_failures: 0,
                    ewma_tcp_ms: None,
                    ewma_tls_ms: None,
                    ewma_protocol_ms: None,
                    quarantined_until_ms: None,
                });
            }
        }
        records.retain(|record| record.hard_expire_ms >= now_ms);
        records.sort_by(|left, right| {
            right
                .last_protocol_success_ms
                .cmp(&left.last_protocol_success_ms)
                .then_with(|| left.ip.cmp(&right.ip))
        });
        records.truncate(self.config.max_addresses_per_key);
        drop(state);
        self.persist_if_enabled().await
    }

    pub async fn record_tcp_success(
        &self,
        key: &CacheKey,
        ip: IpAddr,
        elapsed: Duration,
    ) -> Result<(), ConnectError> {
        self.update(key, ip, |record, now_ms| {
            record.last_tcp_success_ms = Some(now_ms);
            update_ewma(&mut record.ewma_tcp_ms, elapsed.as_secs_f64() * 1_000.0);
        })
        .await
    }

    pub async fn record_tls_success(
        &self,
        key: &CacheKey,
        ip: IpAddr,
        elapsed: Duration,
    ) -> Result<(), ConnectError> {
        self.update(key, ip, |record, now_ms| {
            record.last_tls_success_ms = Some(now_ms);
            update_ewma(&mut record.ewma_tls_ms, elapsed.as_secs_f64() * 1_000.0);
        })
        .await
    }

    /// Promote only after a complete venue protocol handshake/subscription succeeds.
    pub async fn record_protocol_ready(
        &self,
        key: &CacheKey,
        ip: IpAddr,
        elapsed: Duration,
    ) -> Result<(), ConnectError> {
        self.update(key, ip, |record, now_ms| {
            record.last_protocol_success_ms = Some(now_ms);
            record.protocol_successes = record.protocol_successes.saturating_add(1);
            record.consecutive_failures = 0;
            record.quarantined_until_ms = None;
            update_ewma(
                &mut record.ewma_protocol_ms,
                elapsed.as_secs_f64() * 1_000.0,
            );
        })
        .await
    }

    pub async fn record_failure(
        &self,
        key: &CacheKey,
        ip: IpAddr,
        class: FailureClass,
        quarantine: Duration,
    ) -> Result<(), ConnectError> {
        self.update(key, ip, |record, now_ms| {
            record.last_failure_ms = Some(now_ms);
            record.consecutive_failures = record.consecutive_failures.saturating_add(1);
            if matches!(
                class,
                FailureClass::TcpTimeout
                    | FailureClass::TcpRefused
                    | FailureClass::NetworkUnreachable
                    | FailureClass::TcpReset
                    | FailureClass::TlsHandshake
                    | FailureClass::ProtocolHandshake
                    | FailureClass::ApplicationUnavailable
            ) {
                record.quarantined_until_ms = Some(
                    now_ms.saturating_add(quarantine.as_millis().try_into().unwrap_or(u64::MAX)),
                );
            }
        })
        .await
    }

    async fn update(
        &self,
        key: &CacheKey,
        ip: IpAddr,
        update: impl FnOnce(&mut AddressRecord, u64),
    ) -> Result<(), ConnectError> {
        if !self.config.enabled {
            return Ok(());
        }
        let now_ms = epoch_ms();
        let mut state = self.state.write().await;
        if let Some(record) = state
            .records
            .get_mut(&key.stable_key())
            .and_then(|records| records.iter_mut().find(|record| record.ip == ip))
        {
            update(record, now_ms);
        }
        drop(state);
        self.persist_if_enabled().await
    }

    async fn persist_if_enabled(&self) -> Result<(), ConnectError> {
        if self.config.persist {
            self.persist().await
        } else {
            Ok(())
        }
    }

    pub async fn persist(&self) -> Result<(), ConnectError> {
        let state = self.state.read().await;
        let bytes = serde_json::to_vec_pretty(&*state)
            .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
        atomic_write(&self.path, &bytes).await
    }
}

fn update_ewma(current: &mut Option<f64>, sample: f64) {
    const ALPHA: f64 = 0.25;
    *current = Some(current.map_or(sample, |value| value.mul_add(1.0 - ALPHA, sample * ALPHA)));
}

async fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), ConnectError> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
    }
    let temporary = path.with_extension("tmp");
    let mut file = tokio::fs::File::create(&temporary)
        .await
        .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
    use tokio::io::AsyncWriteExt;
    file.write_all(bytes)
        .await
        .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
    file.flush()
        .await
        .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
    file.sync_all()
        .await
        .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
    drop(file);
    tokio::fs::rename(&temporary, path)
        .await
        .map_err(|error| ConnectError::new(FailureClass::Internal, error.to_string()))?;
    Ok(())
}

#[must_use]
pub fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resolver::ResolutionSource;

    #[tokio::test]
    async fn protocol_success_promotes_address() {
        let directory = tempfile::tempdir().expect("tempdir");
        let book = AddressBook::load(directory.path().join("cache.json"), CacheConfig::default())
            .await
            .expect("book");
        let key = CacheKey {
            network_scope: "test-network".into(),
            connector_id: "binance.public".into(),
            endpoint_id: "public_ws".into(),
            host: "stream.binance.com".into(),
            port: 9443,
            route_id: "direct".into(),
        };
        let addresses = vec![ResolvedAddress {
            ip: "1.2.3.4".parse().expect("ip"),
            ttl: Duration::from_secs(60),
            source: ResolutionSource::System,
        }];
        book.record_resolution(&key, &addresses)
            .await
            .expect("record");
        book.record_protocol_ready(
            &key,
            "1.2.3.4".parse().expect("ip"),
            Duration::from_millis(10),
        )
        .await
        .expect("success");
        let candidates = book.candidates(&key, false).await;
        assert_eq!(candidates.len(), 1);
        assert!(candidates[0].last_protocol_success_ms.is_some());
    }
}
