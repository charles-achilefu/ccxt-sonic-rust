use crate::{
    config::ResolverProfile,
    error::{ConnectError, FailureClass},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "profile")]
pub enum ResolutionSource {
    System,
    Static(String),
    Doh(String),
    Dot(String),
    Doq(String),
    Doh3(String),
}

#[derive(Debug, Clone)]
pub struct ResolvedAddress {
    pub ip: IpAddr,
    pub ttl: Duration,
    pub source: ResolutionSource,
}

#[derive(Debug, Clone)]
pub struct ResolvedSet {
    pub addresses: Vec<ResolvedAddress>,
    pub elapsed: Duration,
}

#[async_trait]
pub trait ResolverBackend: Send + Sync {
    fn profile_id(&self) -> &str;
    async fn resolve(&self, host: &str) -> Result<ResolvedSet, ConnectError>;
}

#[derive(Debug)]
struct SystemResolver {
    id: String,
    timeout: Duration,
    assumed_ttl: Duration,
}

#[async_trait]
impl ResolverBackend for SystemResolver {
    fn profile_id(&self) -> &str {
        &self.id
    }

    async fn resolve(&self, host: &str) -> Result<ResolvedSet, ConnectError> {
        let started = Instant::now();
        let lookup = tokio::time::timeout(self.timeout, tokio::net::lookup_host((host, 0)))
            .await
            .map_err(|_| {
                ConnectError::new(
                    FailureClass::DnsTimeout,
                    format!("system DNS timed out resolving {host}"),
                )
            })?
            .map_err(|error| {
                ConnectError::new(
                    FailureClass::DnsOther,
                    format!("system DNS failed resolving {host}: {error}"),
                )
            })?;
        let unique = lookup.map(|address| address.ip()).collect::<BTreeSet<_>>();
        if unique.is_empty() {
            return Err(ConnectError::new(
                FailureClass::DnsNoRecords,
                format!("system DNS returned no addresses for {host}"),
            ));
        }
        Ok(ResolvedSet {
            addresses: unique
                .into_iter()
                .map(|ip| ResolvedAddress {
                    ip,
                    ttl: self.assumed_ttl,
                    source: ResolutionSource::System,
                })
                .collect(),
            elapsed: started.elapsed(),
        })
    }
}

#[derive(Debug)]
struct StaticResolver {
    id: String,
    addresses: Vec<IpAddr>,
    ttl: Duration,
}

#[async_trait]
impl ResolverBackend for StaticResolver {
    fn profile_id(&self) -> &str {
        &self.id
    }

    async fn resolve(&self, host: &str) -> Result<ResolvedSet, ConnectError> {
        if self.addresses.is_empty() {
            return Err(ConnectError::new(
                FailureClass::DnsNoRecords,
                format!("static resolver {} has no address for {host}", self.id),
            ));
        }
        Ok(ResolvedSet {
            addresses: self
                .addresses
                .iter()
                .copied()
                .map(|ip| ResolvedAddress {
                    ip,
                    ttl: self.ttl,
                    source: ResolutionSource::Static(self.id.clone()),
                })
                .collect(),
            elapsed: Duration::ZERO,
        })
    }
}

#[cfg(feature = "hickory-dns")]
mod hickory_backend {
    use super::*;
    use hickory_resolver::{
        config::{NameServerConfig, ResolverConfig, ResolverOpts},
        net::runtime::TokioRuntimeProvider,
        Resolver, TokioResolver,
    };

    #[derive(Debug)]
    pub(super) struct HickoryResolver {
        id: String,
        source: ResolutionSource,
        timeout: Duration,
        resolver: TokioResolver,
    }

    impl HickoryResolver {
        pub(super) fn build(id: &str, profile: &ResolverProfile) -> Result<Self, ConnectError> {
            let (name_servers, source, timeout, dnssec) = match profile {
                ResolverProfile::Doh {
                    bootstrap_ips,
                    server_name,
                    path,
                    timeout_ms,
                    dnssec,
                } => {
                    let server_name: Arc<str> = Arc::from(server_name.as_str());
                    let path: Arc<str> = Arc::from(path.as_str());
                    (
                        bootstrap_ips
                            .iter()
                            .copied()
                            .map(|ip| {
                                NameServerConfig::https(
                                    ip,
                                    Arc::clone(&server_name),
                                    Some(Arc::clone(&path)),
                                )
                            })
                            .collect::<Vec<_>>(),
                        ResolutionSource::Doh(id.to_owned()),
                        Duration::from_millis(*timeout_ms),
                        *dnssec,
                    )
                }
                ResolverProfile::Dot {
                    bootstrap_ips,
                    server_name,
                    timeout_ms,
                    dnssec,
                } => {
                    let server_name: Arc<str> = Arc::from(server_name.as_str());
                    (
                        bootstrap_ips
                            .iter()
                            .copied()
                            .map(|ip| NameServerConfig::tls(ip, Arc::clone(&server_name)))
                            .collect::<Vec<_>>(),
                        ResolutionSource::Dot(id.to_owned()),
                        Duration::from_millis(*timeout_ms),
                        *dnssec,
                    )
                }
                ResolverProfile::Doq {
                    bootstrap_ips,
                    server_name,
                    timeout_ms,
                    dnssec,
                } => {
                    let server_name: Arc<str> = Arc::from(server_name.as_str());
                    (
                        bootstrap_ips
                            .iter()
                            .copied()
                            .map(|ip| NameServerConfig::quic(ip, Arc::clone(&server_name)))
                            .collect::<Vec<_>>(),
                        ResolutionSource::Doq(id.to_owned()),
                        Duration::from_millis(*timeout_ms),
                        *dnssec,
                    )
                }
                ResolverProfile::Doh3 {
                    bootstrap_ips,
                    server_name,
                    path,
                    timeout_ms,
                    dnssec,
                } => {
                    #[cfg(feature = "doh3")]
                    {
                        let server_name: Arc<str> = Arc::from(server_name.as_str());
                        let path: Arc<str> = Arc::from(path.as_str());
                        (
                            bootstrap_ips
                                .iter()
                                .copied()
                                .map(|ip| {
                                    NameServerConfig::h3(
                                        ip,
                                        Arc::clone(&server_name),
                                        Some(Arc::clone(&path)),
                                    )
                                })
                                .collect::<Vec<_>>(),
                            ResolutionSource::Doh3(id.to_owned()),
                            Duration::from_millis(*timeout_ms),
                            *dnssec,
                        )
                    }
                    #[cfg(not(feature = "doh3"))]
                    {
                        let _ = (bootstrap_ips, server_name, path, timeout_ms, dnssec);
                        return Err(ConnectError::new(
                            FailureClass::Unsupported,
                            format!("resolver {id} requires the axiora-connectivity doh3 feature"),
                        ));
                    }
                }
                _ => {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!("resolver {id} is not an encrypted Hickory profile"),
                    ));
                }
            };

            if dnssec {
                return Err(ConnectError::new(
                    FailureClass::Unsupported,
                    format!(
                        "resolver {id} requests DNSSEC; enable and wire the Hickory DNSSEC feature before production use"
                    ),
                ));
            }

            let config = ResolverConfig::from_parts(None, Vec::new(), name_servers);
            let mut options = ResolverOpts::default();
            options.timeout = timeout;
            options.attempts = 2;
            options.num_concurrent_reqs = 2;
            options.cache_size = 256;
            let resolver = Resolver::builder_with_config(config, TokioRuntimeProvider::default())
                .with_options(options)
                .build()
                .map_err(|error| {
                    ConnectError::new(
                        FailureClass::Configuration,
                        format!("cannot build resolver {id}: {error}"),
                    )
                })?;
            Ok(Self {
                id: id.to_owned(),
                source,
                timeout,
                resolver,
            })
        }
    }

    #[async_trait]
    impl ResolverBackend for HickoryResolver {
        fn profile_id(&self) -> &str {
            &self.id
        }

        async fn resolve(&self, host: &str) -> Result<ResolvedSet, ConnectError> {
            let started = Instant::now();
            let lookup = tokio::time::timeout(self.timeout, self.resolver.lookup_ip(host))
                .await
                .map_err(|_| {
                    ConnectError::new(
                        FailureClass::DnsTimeout,
                        format!("resolver {} timed out resolving {host}", self.id),
                    )
                })?
                .map_err(|error| {
                    let message = error.to_string();
                    let lower = message.to_ascii_lowercase();
                    let class = if lower.contains("nxdomain") || lower.contains("no records") {
                        FailureClass::DnsNxDomain
                    } else if lower.contains("refused") {
                        FailureClass::DnsRefused
                    } else {
                        FailureClass::DnsOther
                    };
                    ConnectError::new(
                        class,
                        format!("resolver {} failed resolving {host}: {message}", self.id),
                    )
                })?;
            let ttl = lookup
                .valid_until()
                .saturating_duration_since(Instant::now());
            let unique = lookup.iter().collect::<BTreeSet<_>>();
            if unique.is_empty() {
                return Err(ConnectError::new(
                    FailureClass::DnsNoRecords,
                    format!("resolver {} returned no addresses for {host}", self.id),
                ));
            }
            Ok(ResolvedSet {
                addresses: unique
                    .into_iter()
                    .map(|ip| ResolvedAddress {
                        ip,
                        ttl,
                        source: self.source.clone(),
                    })
                    .collect(),
                elapsed: started.elapsed(),
            })
        }
    }
}

#[derive(Default)]
pub struct ResolverRegistry {
    resolvers: BTreeMap<String, Arc<dyn ResolverBackend>>,
}

impl std::fmt::Debug for ResolverRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResolverRegistry")
            .field("resolver_ids", &self.resolvers.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ResolverRegistry {
    pub fn from_profiles(
        profiles: &BTreeMap<String, ResolverProfile>,
    ) -> Result<Self, ConnectError> {
        let mut registry = Self::default();
        for (id, profile) in profiles {
            let resolver: Arc<dyn ResolverBackend> = match profile {
                ResolverProfile::System {
                    timeout_ms,
                    assumed_ttl_ms,
                } => Arc::new(SystemResolver {
                    id: id.clone(),
                    timeout: Duration::from_millis(*timeout_ms),
                    assumed_ttl: Duration::from_millis(*assumed_ttl_ms),
                }),
                ResolverProfile::Static { addresses, ttl_ms } => Arc::new(StaticResolver {
                    id: id.clone(),
                    addresses: addresses.clone(),
                    ttl: Duration::from_millis(*ttl_ms),
                }),
                ResolverProfile::Doh { .. }
                | ResolverProfile::Dot { .. }
                | ResolverProfile::Doq { .. }
                | ResolverProfile::Doh3 { .. } => {
                    #[cfg(feature = "hickory-dns")]
                    {
                        Arc::new(hickory_backend::HickoryResolver::build(id, profile)?)
                    }
                    #[cfg(not(feature = "hickory-dns"))]
                    {
                        return Err(ConnectError::new(
                            FailureClass::Unsupported,
                            format!("resolver {id} requires the hickory-dns feature"),
                        ));
                    }
                }
            };
            registry.resolvers.insert(id.clone(), resolver);
        }
        Ok(registry)
    }

    pub fn get(&self, id: &str) -> Result<Arc<dyn ResolverBackend>, ConnectError> {
        self.resolvers.get(id).cloned().ok_or_else(|| {
            ConnectError::new(
                FailureClass::Configuration,
                format!("unknown resolver profile {id}"),
            )
        })
    }
}
