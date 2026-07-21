use async_trait::async_trait;
use ccxt_connectivity::{
    BoxedIo, ConnectError, ConnectionEngine, ConnectionMetadata, ConnectivityConfig,
    EndpointConfig, FailureClass, ProtocolSessionFactory,
};
use std::collections::BTreeSet;

fn config() -> ConnectivityConfig {
    toml::from_str(include_str!("../../config/connectivity.toml")).expect("CCXT connectivity TOML")
}

#[test]
fn five_public_venues_are_independently_bound() {
    let config = config();
    config.validate().expect("valid connectivity config");
    let expected = [
        "binance.spot.public",
        "bitget.public",
        "bybit.public",
        "hyperliquid.public",
        "okx.public",
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    let actual = config
        .connectors
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
    assert!(config.connectors.values().all(|binding| binding.enabled));
}

#[test]
fn every_venue_has_a_private_cache_file() {
    let config = config();
    let cache_files = config
        .connectors
        .values()
        .map(|binding| binding.cache_file.as_deref().expect("explicit cache file"))
        .collect::<BTreeSet<_>>();
    assert_eq!(cache_files.len(), config.connectors.len());
}

#[test]
fn binance_uses_original_public_spot_websocket() {
    let config = config();
    let endpoint = &config.connectors["binance.spot.public"].endpoints["primary"];
    assert_eq!(endpoint.host, "stream.binance.com");
    assert_eq!(endpoint.port, 9443);
    assert_eq!(endpoint.server_name(), "stream.binance.com");
}

struct NeverOpen;

#[async_trait]
impl ProtocolSessionFactory for NeverOpen {
    type Session = ();

    async fn open(
        &self,
        _endpoint: &EndpointConfig,
        _io: BoxedIo,
        _metadata: &ConnectionMetadata,
    ) -> Result<Self::Session, ConnectError> {
        panic!("disabled connector must not open transport")
    }
}

#[tokio::test]
async fn disabled_connector_does_not_load_its_private_cache() {
    let directory = tempfile::tempdir().expect("tempdir");
    let corrupt = directory.path().join("corrupt.json");
    std::fs::write(&corrupt, b"not-json").expect("corrupt cache fixture");
    let mut config = config();
    let binance = config
        .connectors
        .get_mut("binance.spot.public")
        .expect("Binance binding");
    binance.enabled = false;
    binance.cache_file = Some(corrupt.display().to_string());

    let engine = ConnectionEngine::new(config, None)
        .await
        .expect("other venue caches remain independent");
    let error = engine
        .connect("binance.spot.public", &NeverOpen)
        .await
        .expect_err("disabled connector");
    assert_eq!(error.class, FailureClass::Disabled);
}
