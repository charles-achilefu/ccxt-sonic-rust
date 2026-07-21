use ccxt_connectivity::{ConnectionEngine, ConnectivityConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config/connectivity.toml".to_owned());
    let config = ConnectivityConfig::from_path(&path).await?;
    let engine = ConnectionEngine::new(config, None).await?;
    println!("CONNECTIVITY_CONFIG={path}");
    println!(
        "NETWORK_SCOPE_OVERRIDE={}",
        std::env::var("CCXT_NETWORK_SCOPE").unwrap_or_else(|_| "<configured>".to_owned())
    );
    for (connector_id, binding) in &engine.config().connectors {
        let enabled = engine.connector_is_enabled(connector_id).unwrap_or(false);
        let cache = engine
            .connector_cache_path(connector_id)
            .map_or_else(|| "<none>".to_owned(), |path| path.display().to_string());
        for (endpoint_id, endpoint) in &binding.endpoints {
            println!(
                "CONNECTOR={connector_id} ENABLED={enabled} POLICY={} NETWORK_SCOPE={} ENDPOINT={endpoint_id} HOST={} PORT={} CACHE={cache}",
                binding.policy,
                binding.network_scope,
                endpoint.host,
                endpoint.port,
            );
        }
    }
    Ok(())
}
