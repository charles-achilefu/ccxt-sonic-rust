use crate::error::{ConnectError, FailureClass};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    net::IpAddr,
    path::Path,
};

fn default_true() -> bool {
    true
}
fn default_schema_version() -> u16 {
    1
}
fn default_connect_timeout_ms() -> u64 {
    5_000
}
fn default_tls_timeout_ms() -> u64 {
    5_000
}
fn default_protocol_timeout_ms() -> u64 {
    8_000
}
fn default_attempts() -> u32 {
    2
}
fn default_failure_threshold() -> u32 {
    3
}
fn default_cooldown_ms() -> u64 {
    15_000
}
fn default_dns_timeout_ms() -> u64 {
    2_500
}
fn default_dns_ttl_ms() -> u64 {
    60_000
}
fn default_stale_revalidate_ms() -> u64 {
    10 * 60_000
}
fn default_stale_if_error_ms() -> u64 {
    60 * 60_000
}
fn default_hard_expiry_ms() -> u64 {
    24 * 60 * 60_000
}
fn default_max_addresses() -> usize {
    16
}
fn default_stagger_ms() -> u64 {
    200
}
fn default_reconnect_stagger_ms() -> u64 {
    50
}
fn default_max_parallel_attempts() -> usize {
    3
}
fn default_max_total_attempts() -> u32 {
    12
}
fn default_base_backoff_ms() -> u64 {
    250
}
fn default_max_backoff_ms() -> u64 {
    30_000
}
fn default_stable_success_ms() -> u64 {
    30_000
}
fn default_half_open_probes() -> u32 {
    1
}
fn default_max_concurrent_connects() -> usize {
    32
}
fn default_cache_file() -> String {
    "state/connectivity/address-book-v1.json".to_owned()
}
fn default_doh_path() -> String {
    "/dns-query".to_owned()
}

/// Root configuration. Named profiles are shared; each connector selects and can override a policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectivityConfig {
    #[serde(default = "default_schema_version")]
    pub schema_version: u16,
    #[serde(default)]
    pub global: GlobalConfig,
    #[serde(default)]
    pub resolvers: BTreeMap<String, ResolverProfile>,
    #[serde(default)]
    pub routes: BTreeMap<String, RouteProfile>,
    #[serde(default)]
    pub policies: BTreeMap<String, ConnectionPolicy>,
    #[serde(default)]
    pub connectors: BTreeMap<String, ConnectorBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalConfig {
    #[serde(default = "default_max_concurrent_connects")]
    pub max_concurrent_connects: usize,
    #[serde(default = "default_cache_file")]
    pub cache_file: String,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub happy_eyeballs: HappyEyeballsConfig,
    #[serde(default)]
    pub reconnect: ReconnectConfig,
    #[serde(default)]
    pub breaker: BreakerConfig,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            max_concurrent_connects: default_max_concurrent_connects(),
            cache_file: default_cache_file(),
            cache: CacheConfig::default(),
            happy_eyeballs: HappyEyeballsConfig::default(),
            reconnect: ReconnectConfig::default(),
            breaker: BreakerConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_stale_revalidate_ms")]
    pub stale_while_revalidate_ms: u64,
    #[serde(default = "default_stale_if_error_ms")]
    pub stale_if_error_ms: u64,
    #[serde(default = "default_hard_expiry_ms")]
    pub hard_expiry_ms: u64,
    #[serde(default = "default_max_addresses")]
    pub max_addresses_per_key: usize,
    #[serde(default = "default_true")]
    pub persist: bool,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            stale_while_revalidate_ms: default_stale_revalidate_ms(),
            stale_if_error_ms: default_stale_if_error_ms(),
            hard_expiry_ms: default_hard_expiry_ms(),
            max_addresses_per_key: default_max_addresses(),
            persist: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HappyEyeballsConfig {
    #[serde(default = "default_stagger_ms")]
    pub cold_stagger_ms: u64,
    #[serde(default = "default_reconnect_stagger_ms")]
    pub reconnect_stagger_ms: u64,
    #[serde(default = "default_max_parallel_attempts")]
    pub max_parallel_attempts: usize,
    #[serde(default = "default_true")]
    pub prefer_last_successful_family: bool,
}

impl Default for HappyEyeballsConfig {
    fn default() -> Self {
        Self {
            cold_stagger_ms: default_stagger_ms(),
            reconnect_stagger_ms: default_reconnect_stagger_ms(),
            max_parallel_attempts: default_max_parallel_attempts(),
            prefer_last_successful_family: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconnectConfig {
    #[serde(default = "default_max_total_attempts")]
    pub max_total_attempts_per_cycle: u32,
    #[serde(default = "default_base_backoff_ms")]
    pub base_backoff_ms: u64,
    #[serde(default = "default_max_backoff_ms")]
    pub max_backoff_ms: u64,
    #[serde(default = "default_true")]
    pub decorrelated_jitter: bool,
    #[serde(default = "default_stable_success_ms")]
    pub stable_success_ms: u64,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            max_total_attempts_per_cycle: default_max_total_attempts(),
            base_backoff_ms: default_base_backoff_ms(),
            max_backoff_ms: default_max_backoff_ms(),
            decorrelated_jitter: true,
            stable_success_ms: default_stable_success_ms(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BreakerConfig {
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_cooldown_ms")]
    pub cooldown_ms: u64,
    #[serde(default = "default_half_open_probes")]
    pub half_open_max_probes: u32,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: default_failure_threshold(),
            cooldown_ms: default_cooldown_ms(),
            half_open_max_probes: default_half_open_probes(),
        }
    }
}

/// A logical exchange endpoint. TLS always uses `tls_server_name`, never the cached IP.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointConfig {
    pub host: String,
    pub port: u16,
    #[serde(default = "default_true")]
    pub tls: bool,
    #[serde(default)]
    pub tls_server_name: Option<String>,
    #[serde(default)]
    pub alpn: Vec<String>,
}

impl EndpointConfig {
    #[must_use]
    pub fn server_name(&self) -> &str {
        self.tls_server_name.as_deref().unwrap_or(&self.host)
    }
}

/// DNS backend. Encrypted DNS profiles use configured bootstrap IPs to avoid relying on the
/// potentially blocked system resolver to discover the resolver itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResolverProfile {
    System {
        #[serde(default = "default_dns_timeout_ms")]
        timeout_ms: u64,
        #[serde(default = "default_dns_ttl_ms")]
        assumed_ttl_ms: u64,
    },
    Static {
        addresses: Vec<IpAddr>,
        #[serde(default = "default_dns_ttl_ms")]
        ttl_ms: u64,
    },
    Doh {
        bootstrap_ips: Vec<IpAddr>,
        server_name: String,
        #[serde(default = "default_doh_path")]
        path: String,
        #[serde(default = "default_dns_timeout_ms")]
        timeout_ms: u64,
        #[serde(default)]
        dnssec: bool,
    },
    Dot {
        bootstrap_ips: Vec<IpAddr>,
        server_name: String,
        #[serde(default = "default_dns_timeout_ms")]
        timeout_ms: u64,
        #[serde(default)]
        dnssec: bool,
    },
    Doq {
        bootstrap_ips: Vec<IpAddr>,
        server_name: String,
        #[serde(default = "default_dns_timeout_ms")]
        timeout_ms: u64,
        #[serde(default)]
        dnssec: bool,
    },
    Doh3 {
        bootstrap_ips: Vec<IpAddr>,
        server_name: String,
        #[serde(default = "default_doh_path")]
        path: String,
        #[serde(default = "default_dns_timeout_ms")]
        timeout_ms: u64,
        #[serde(default)]
        dnssec: bool,
    },
}

impl ResolverProfile {
    #[must_use]
    pub const fn timeout_ms(&self) -> u64 {
        match self {
            Self::System { timeout_ms, .. }
            | Self::Doh { timeout_ms, .. }
            | Self::Dot { timeout_ms, .. }
            | Self::Doq { timeout_ms, .. }
            | Self::Doh3 { timeout_ms, .. } => *timeout_ms,
            Self::Static { .. } => 1,
        }
    }
}

/// Network egress route. The core package implements `direct`; proxies are first-class policy
/// values and extension points so they cannot be accidentally treated as direct connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RouteProfile {
    Direct,
    HttpConnect {
        proxy_host: String,
        proxy_port: u16,
        #[serde(default)]
        credential_env: Option<String>,
    },
    Socks5 {
        proxy_host: String,
        proxy_port: u16,
        #[serde(default)]
        credential_env: Option<String>,
        #[serde(default = "default_true")]
        remote_dns: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionPolicy {
    pub stages: Vec<ConnectionStage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionStage {
    pub id: String,
    pub endpoint: String,
    pub route: String,
    pub resolver: String,
    #[serde(default = "default_true")]
    pub use_success_cache: bool,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_cooldown_ms")]
    pub cooldown_ms: u64,
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "default_tls_timeout_ms")]
    pub tls_timeout_ms: u64,
    #[serde(default = "default_protocol_timeout_ms")]
    pub protocol_timeout_ms: u64,
    #[serde(default)]
    pub fallback_on: BTreeSet<FailureClass>,
}

impl ConnectionStage {
    #[must_use]
    pub fn should_fallback(&self, class: FailureClass) -> bool {
        !class.is_security_terminal()
            && (self.fallback_on.is_empty() || self.fallback_on.contains(&class))
    }
}

/// Per-venue/per-feed binding. Multiple connector IDs for the same venue can select different
/// policies (for example public market data, private user stream and REST execution).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorBinding {
    /// Whether this connector is allowed to establish new connections.
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub policy: String,
    pub network_scope: String,
    /// Optional connector-private address-book path.
    #[serde(default)]
    pub cache_file: Option<String>,
    pub endpoints: BTreeMap<String, EndpointConfig>,
}

impl ConnectivityConfig {
    pub async fn from_path(path: impl AsRef<Path>) -> Result<Self, ConnectError> {
        let text = tokio::fs::read_to_string(path.as_ref())
            .await
            .map_err(|error| ConnectError::new(FailureClass::Configuration, error.to_string()))?;
        let parsed = toml::from_str::<Self>(&text)
            .map_err(|error| ConnectError::new(FailureClass::Configuration, error.to_string()))?;
        parsed.validate()?;
        Ok(parsed)
    }

    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.schema_version != 1 {
            return Err(ConnectError::new(
                FailureClass::Configuration,
                format!(
                    "unsupported connectivity schema_version {}",
                    self.schema_version
                ),
            ));
        }
        if self.global.cache.hard_expiry_ms < self.global.cache.stale_if_error_ms {
            return Err(ConnectError::new(
                FailureClass::Configuration,
                "cache hard_expiry_ms must be >= stale_if_error_ms",
            ));
        }
        if self.global.max_concurrent_connects == 0 {
            return Err(ConnectError::new(
                FailureClass::Configuration,
                "global.max_concurrent_connects must be > 0",
            ));
        }
        if self.global.happy_eyeballs.max_parallel_attempts == 0 {
            return Err(ConnectError::new(
                FailureClass::Configuration,
                "happy_eyeballs.max_parallel_attempts must be > 0",
            ));
        }

        for (name, resolver) in &self.resolvers {
            match resolver {
                ResolverProfile::Static { addresses, .. } if addresses.is_empty() => {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!("static resolver {name} has no addresses"),
                    ));
                }
                ResolverProfile::Doh { bootstrap_ips, .. }
                | ResolverProfile::Dot { bootstrap_ips, .. }
                | ResolverProfile::Doq { bootstrap_ips, .. }
                | ResolverProfile::Doh3 { bootstrap_ips, .. }
                    if bootstrap_ips.is_empty() =>
                {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!("encrypted resolver {name} has no bootstrap_ips"),
                    ));
                }
                _ => {}
            }
        }

        for (policy_name, policy) in &self.policies {
            if policy.stages.is_empty() {
                return Err(ConnectError::new(
                    FailureClass::Configuration,
                    format!("policy {policy_name} has no stages"),
                ));
            }
            let mut stage_ids = HashSet::new();
            for stage in &policy.stages {
                if !stage_ids.insert(stage.id.as_str()) {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!("policy {policy_name} has duplicate stage id {}", stage.id),
                    ));
                }
                if !self.routes.contains_key(&stage.route) {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!(
                            "stage {} references missing route {}",
                            stage.id, stage.route
                        ),
                    ));
                }
                if !self.resolvers.contains_key(&stage.resolver) {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!(
                            "stage {} references missing resolver {}",
                            stage.id, stage.resolver
                        ),
                    ));
                }
                if stage.max_attempts == 0 || stage.failure_threshold == 0 {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!("stage {} attempts/threshold must be > 0", stage.id),
                    ));
                }
            }
        }

        for (connector_id, binding) in &self.connectors {
            let policy = self.policies.get(&binding.policy).ok_or_else(|| {
                ConnectError::new(
                    FailureClass::Configuration,
                    format!(
                        "connector {connector_id} references missing policy {}",
                        binding.policy
                    ),
                )
            })?;
            for stage in &policy.stages {
                let endpoint = binding.endpoints.get(&stage.endpoint).ok_or_else(|| {
                    ConnectError::new(
                        FailureClass::Configuration,
                        format!(
                            "connector {connector_id} lacks endpoint {} required by stage {}",
                            stage.endpoint, stage.id
                        ),
                    )
                })?;
                if endpoint.host.trim().is_empty() || endpoint.port == 0 {
                    return Err(ConnectError::new(
                        FailureClass::Configuration,
                        format!(
                            "connector {connector_id} has invalid endpoint {}",
                            stage.endpoint
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Finds the connector whose configured endpoint owns `host:port`.
    #[must_use]
    pub fn connector_for_endpoint(
        &self,
        host: &str,
        port: u16,
    ) -> Option<(&str, &ConnectorBinding)> {
        self.connectors.iter().find_map(|(connector_id, binding)| {
            binding
                .endpoints
                .values()
                .any(|endpoint| endpoint.host.eq_ignore_ascii_case(host) && endpoint.port == port)
                .then_some((connector_id.as_str(), binding))
        })
    }
}
