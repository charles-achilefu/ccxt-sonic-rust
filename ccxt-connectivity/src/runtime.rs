//! Process-wide connectivity runtime used by the common WebSocket transport seam.

use crate::{ConnectError, ConnectionEngine, ConnectivityConfig, FailureClass, TracingTelemetry};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::OnceCell;

static ENGINE: OnceCell<Arc<ConnectionEngine>> = OnceCell::const_new();

/// Returns the managed engine when configured, or `None` for explicit legacy mode.
pub async fn global_engine() -> Result<Option<Arc<ConnectionEngine>>, ConnectError> {
    if matches!(
        std::env::var("CCXT_CONNECTIVITY_MODE")
            .unwrap_or_else(|_| "managed".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "legacy" | "off" | "disabled"
    ) {
        return Ok(None);
    }

    let explicit_path = std::env::var_os("CCXT_CONNECTIVITY_CONFIG").map(PathBuf::from);
    let path = explicit_path
        .clone()
        .unwrap_or_else(|| PathBuf::from("config/connectivity.toml"));
    if !tokio::fs::try_exists(&path)
        .await
        .map_err(|error| ConnectError::new(FailureClass::Configuration, error.to_string()))?
    {
        if explicit_path.is_some() {
            return Err(ConnectError::new(
                FailureClass::Configuration,
                format!("connectivity config does not exist: {}", path.display()),
            ));
        }
        return Ok(None);
    }

    let engine = ENGINE
        .get_or_try_init(|| async {
            let config = ConnectivityConfig::from_path(&path).await?;
            ConnectionEngine::new(config, Some(Arc::new(TracingTelemetry)))
                .await
                .map(Arc::new)
        })
        .await?;
    Ok(Some(Arc::clone(engine)))
}
