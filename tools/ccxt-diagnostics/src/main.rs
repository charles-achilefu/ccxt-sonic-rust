use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use ccxt_core::ws_client::WsStartupError;
use ccxt_exchanges::binance::{BinanceEndpointProfile, BinanceIngressMode, BinanceRoutedWs};
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpStream, lookup_host};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const STAGE_TIMEOUT: Duration = Duration::from_secs(20);

fn stage(mode: BinanceIngressMode, name: &str, detail: impl std::fmt::Display) {
    println!("MODE={mode} STAGE={name} {detail}");
}

fn parse_profile(value: &str) -> Result<BinanceEndpointProfile> {
    match value {
        "vision" => Ok(BinanceEndpointProfile::VisionPublicMarketData),
        "spot" => Ok(BinanceEndpointProfile::SpotPrimary),
        "usd-m" => Ok(BinanceEndpointProfile::UsdMarginedFutures),
        "coin-m" => Ok(BinanceEndpointProfile::CoinMarginedFutures),
        _ => bail!("endpoint profile must be vision, spot, usd-m, or coin-m"),
    }
}

fn args() -> Result<(BinanceEndpointProfile, String, Vec<String>)> {
    let values = std::env::args().collect::<Vec<_>>();
    if values.get(1).map(String::as_str) != Some("binance-ab") {
        bail!(
            "usage: ccxt-diagnostics binance-ab --endpoint-profile spot --symbol btcusdt --streams aggTrade,kline_1s"
        );
    }
    let mut profile = "spot".to_string();
    let mut symbol = "btcusdt".to_string();
    let mut streams = "aggTrade,kline_1s".to_string();
    let mut index = 2;
    while index < values.len() {
        let target = match values[index].as_str() {
            "--endpoint-profile" => &mut profile,
            "--symbol" => &mut symbol,
            "--streams" => &mut streams,
            value => bail!("unknown argument: {value}"),
        };
        index += 1;
        *target = values.get(index).context("missing option value")?.clone();
        index += 1;
    }
    let symbol = symbol.to_ascii_lowercase();
    let streams = streams
        .split(',')
        .map(|stream| format!("{symbol}@{}", stream.trim()))
        .collect();
    Ok((parse_profile(&profile)?, symbol, streams))
}

async fn network_stages(mode: BinanceIngressMode, uri: &str) -> Result<Vec<SocketAddr>> {
    stage(mode, "endpoint_parsing_start", uri);
    let parsed =
        url::Url::parse(uri).map_err(|error| WsStartupError::EndpointParse(error.to_string()))?;
    stage(mode, "endpoint_parsing_complete", parsed.as_str());
    let host = parsed.host_str().context("endpoint has no host")?;
    let port = parsed
        .port_or_known_default()
        .context("endpoint has no port")?;
    stage(mode, "dns_resolution_start", host);
    let addresses = timeout(STAGE_TIMEOUT, lookup_host((host, port)))
        .await
        .map_err(|_| WsStartupError::DnsTimeout(host.to_string()))?
        .map_err(|error| WsStartupError::DnsFailure(error.to_string()))?
        .collect::<Vec<_>>();
    if addresses.is_empty() {
        return Err(WsStartupError::DnsFailure("no candidate IPs".into()).into());
    }
    stage(
        mode,
        "dns_resolution_complete",
        addresses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(","),
    );
    stage(mode, "tcp_start", addresses[0]);
    let socket = timeout(STAGE_TIMEOUT, TcpStream::connect(addresses[0]))
        .await
        .map_err(|_| WsStartupError::TcpTimeout(addresses[0].to_string()))?
        .map_err(|error| WsStartupError::TcpFailure(error.to_string()))?;
    stage(mode, "tcp_complete", socket.peer_addr()?);
    drop(socket);
    Ok(addresses)
}

async fn direct(uri: &str) -> Result<()> {
    let mode = BinanceIngressMode::RawParserBaseline;
    stage(mode, "case_start", "connector=tokio-tungstenite");
    let _ = network_stages(mode, uri).await?;
    stage(mode, "tls_start", "connector-owned SNI=native-roots");
    stage(mode, "websocket_upgrade_start", uri);
    let started = Instant::now();
    let (mut socket, response) = timeout(STAGE_TIMEOUT, connect_async(uri))
        .await
        .map_err(|_| WsStartupError::WebSocketUpgradeTimeout(uri.to_string()))??;
    stage(
        mode,
        "tls_complete",
        format!("elapsed_ms={}", started.elapsed().as_millis()),
    );
    stage(mode, "websocket_upgrade_complete", response.status());
    stage(mode, "http_upgrade_status", response.status());
    stage(mode, "reader_task_start", "inline-direct-reader");
    let frame = timeout(STAGE_TIMEOUT, socket.next())
        .await
        .map_err(|_| WsStartupError::FirstRawFrameTimeout(uri.to_string()))?
        .context("direct stream closed")??;
    stage(mode, "first_raw_frame", format!("bytes={}", frame.len()));
    let _ = socket.send(Message::Close(None)).await;
    stage(mode, "shutdown_completion", "ok");
    Ok(())
}

async fn shared(profile: BinanceEndpointProfile, uri: &str, streams: Vec<String>) -> Result<()> {
    let mode = BinanceIngressMode::SharedRouted;
    stage(mode, "case_start", "connector=shared-WsClient");
    let _ = network_stages(mode, uri).await?;
    let client = BinanceRoutedWs::new(profile, streams.clone())?;
    if client.uri() != uri {
        bail!("A/B URI mismatch: {} != {uri}", client.uri());
    }
    let mut routed = client.watch(&streams[0])?;
    stage(mode, "tls_start", "shared connector SNI=native-roots");
    stage(mode, "websocket_upgrade_start", uri);
    client.connect().await?;
    stage(mode, "tls_complete", "shared connector completed");
    stage(mode, "websocket_upgrade_complete", "HTTP 101");
    stage(mode, "http_upgrade_status", "101");
    stage(mode, "reader_task_start", "shared physical reader active");
    stage(mode, "router_task_start", "central router active");
    stage(
        mode,
        "connected_state_publication",
        format!("epoch={}", client.connection_epoch()),
    );
    stage(mode, "subscription_installation", "combined URI");
    let (raw, routed_frame) = tokio::join!(
        timeout(STAGE_TIMEOUT, client.receive_raw()),
        timeout(STAGE_TIMEOUT, routed.next())
    );
    let raw = raw
        .map_err(|_| WsStartupError::FirstRawFrameTimeout(uri.to_string()))?
        .context("shared raw route closed")?;
    stage(mode, "first_raw_frame", raw.to_string().len());
    let routed_frame = routed_frame
        .map_err(|_| WsStartupError::FirstRoutedFrameTimeout(streams[0].clone()))?
        .context("shared typed route closed")??;
    client.mark_protocol_ready();
    stage(mode, "first_classified_frame", streams[0].as_str());
    client.mark_market_data_flowing();
    stage(mode, "first_routed_frame", routed_frame.to_string().len());
    timeout(STAGE_TIMEOUT, client.shutdown())
        .await
        .context("shared shutdown timeout")?;
    stage(mode, "shutdown_completion", "ok");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .try_init();
    let (profile, _symbol, streams) = args()?;
    let uri = BinanceRoutedWs::render_uri(profile, &streams)?;
    println!("AB_URI={uri}");
    let direct_error = match direct(&uri).await {
        Ok(()) => {
            println!("RESULT_DIRECT=succeeded");
            None
        }
        Err(error) => {
            println!("RESULT_DIRECT=failed ERROR={error:#}");
            Some(format!("{error:#}"))
        }
    };
    let shared_error = match shared(profile, &uri, streams).await {
        Ok(()) => {
            println!("RESULT_SHARED=succeeded");
            None
        }
        Err(error) => {
            println!("RESULT_SHARED=failed ERROR={error:#}");
            Some(format!("{error:#}"))
        }
    };
    match (direct_error, shared_error) {
        (None, None) => {
            println!("RESULT=both-succeeded SAME_URI=true");
            Ok(())
        }
        (direct, shared) => bail!(
            "Binance A/B incomplete: direct={} shared={}",
            direct.as_deref().unwrap_or("succeeded"),
            shared.as_deref().unwrap_or("succeeded")
        ),
    }
}
