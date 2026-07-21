//! Live public WebSocket smoke for the routed OKX, Bybit, and Bitget pipeline.
//!
//! This intentionally exercises two instruments, ticker/trades/order-book routes,
//! duplicate logical ticker subscribers, parsing, and order-book assembly.

#![allow(clippy::disallowed_methods)] // `tokio::try_join!` expands to an internal unwrap.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use ccxt_core::{ExchangeConfig, ws_exchange::MessageStream, ws_exchange::WsExchange};
use ccxt_exchanges::{
    binance::{BinanceEndpointProfile, BinanceRoutedWs},
    bitget::ws::BitgetWs,
    bybit::ws::BybitWs,
    hyperliquid::{HyperLiquid, HyperLiquidOptions},
    okx::ws::OkxWs,
};
use futures_util::StreamExt;
use tokio::time::timeout;

const ITEM_TIMEOUT: Duration = Duration::from_secs(30);

async fn sample<T>(
    venue: &'static str,
    route: &'static str,
    symbol: &'static str,
    mut stream: MessageStream<T>,
) -> Result<()> {
    let item = timeout(ITEM_TIMEOUT, stream.next())
        .await
        .with_context(|| format!("{venue} {route} {symbol}: timed out"))?
        .with_context(|| format!("{venue} {route} {symbol}: stream closed"))?
        .with_context(|| format!("{venue} {route} {symbol}: routed item failed"))?;
    println!("PASS venue={venue} route={route} symbol={symbol}");
    drop(item);
    Ok(())
}

async fn smoke_okx() -> Result<()> {
    let ws = OkxWs::new(
        std::env::var("OKX_WS_URL").unwrap_or_else(|_| "wss://ws.okx.com:8443/ws/v5/public".into()),
    );
    ws.connect().await.context("OKX connect")?;
    let result = async {
        let ticker_btc = ws.watch_ticker("BTC-USDT", None).await?;
        let ticker_btc_duplicate = ws.watch_ticker("BTC-USDT", None).await?;
        let ticker_eth = ws.watch_ticker("ETH-USDT", None).await?;
        let trades_btc = ws.watch_trades("BTC-USDT", None).await?;
        let trades_eth = ws.watch_trades("ETH-USDT", None).await?;
        let book_btc = ws.watch_order_book("BTC-USDT", Some(5)).await?;
        let book_eth = ws.watch_order_book("ETH-USDT", Some(5)).await?;
        tokio::try_join!(
            sample("okx", "ticker", "BTC-USDT", ticker_btc),
            sample("okx", "ticker-duplicate", "BTC-USDT", ticker_btc_duplicate),
            sample("okx", "ticker", "ETH-USDT", ticker_eth),
            sample("okx", "trades", "BTC-USDT", trades_btc),
            sample("okx", "trades", "ETH-USDT", trades_eth),
            sample("okx", "book5", "BTC-USDT", book_btc),
            sample("okx", "book5", "ETH-USDT", book_eth),
        )?;
        Result::<()>::Ok(())
    }
    .await;
    ws.disconnect().await.context("OKX disconnect")?;
    result
}

async fn smoke_binance() -> Result<()> {
    let streams = [
        "btcusdt@aggTrade",
        "ethusdt@aggTrade",
        "btcusdt@ticker",
        "ethusdt@ticker",
        "btcusdt@kline_1s",
        "ethusdt@kline_1s",
        "btcusdt@depth20@100ms",
    ]
    .map(str::to_string)
    .to_vec();
    let ws = BinanceRoutedWs::new(BinanceEndpointProfile::VisionPublicMarketData, streams)?;
    let trades_btc = ws.watch("btcusdt@aggTrade")?;
    let trades_eth = ws.watch("ethusdt@aggTrade")?;
    let ticker_btc = ws.watch("btcusdt@ticker")?;
    let ticker_btc_duplicate = ws.watch("btcusdt@ticker")?;
    let ticker_eth = ws.watch("ethusdt@ticker")?;
    let kline_btc = ws.watch("btcusdt@kline_1s")?;
    let kline_eth = ws.watch("ethusdt@kline_1s")?;
    let book_btc = ws.watch("btcusdt@depth20@100ms")?;
    println!("MODE={} uri={}", ws.mode(), ws.uri());
    ws.connect()
        .await
        .context("Binance shared-routed connect")?;
    println!(
        "MODE={} connection_id={} connection_epoch={} readiness={:?}",
        ws.mode(),
        ws.connection_id(),
        ws.connection_epoch(),
        ws.readiness()
    );
    let result = tokio::try_join!(
        sample("binance", "aggTrade", "BTCUSDT", trades_btc),
        sample("binance", "aggTrade", "ETHUSDT", trades_eth),
        sample("binance", "ticker", "BTCUSDT", ticker_btc),
        sample(
            "binance",
            "ticker-duplicate",
            "BTCUSDT",
            ticker_btc_duplicate
        ),
        sample("binance", "ticker", "ETHUSDT", ticker_eth),
        sample("binance", "kline_1s", "BTCUSDT", kline_btc),
        sample("binance", "kline_1s", "ETHUSDT", kline_eth),
        sample("binance", "depth20", "BTCUSDT", book_btc),
    );
    if result.is_ok() {
        ws.mark_protocol_ready();
        ws.mark_market_data_flowing();
    }
    println!(
        "MODE={} unknown_frames={} ingress_saturation={} readiness={:?}",
        ws.mode(),
        ws.unknown_messages(),
        ws.ingress_saturation_events(),
        ws.readiness()
    );
    timeout(Duration::from_secs(5), ws.shutdown())
        .await
        .context("Binance shared-routed bounded shutdown")?;
    result?;
    Ok(())
}

async fn smoke_bybit() -> Result<()> {
    let ws = BybitWs::new(
        std::env::var("BYBIT_WS_URL")
            .unwrap_or_else(|_| "wss://stream.bybit.com/v5/public/spot".into()),
    );
    ws.connect().await.context("Bybit connect")?;
    let result = async {
        let ticker_btc = ws.watch_ticker("BTCUSDT", None).await?;
        let ticker_btc_duplicate = ws.watch_ticker("BTCUSDT", None).await?;
        let ticker_eth = ws.watch_ticker("ETHUSDT", None).await?;
        let trades_btc = ws.watch_trades("BTCUSDT", None).await?;
        let trades_eth = ws.watch_trades("ETHUSDT", None).await?;
        let book_btc = ws.watch_order_book("BTCUSDT", Some(1)).await?;
        let book_eth = ws.watch_order_book("ETHUSDT", Some(50)).await?;
        tokio::try_join!(
            sample("bybit", "ticker", "BTCUSDT", ticker_btc),
            sample("bybit", "ticker-duplicate", "BTCUSDT", ticker_btc_duplicate),
            sample("bybit", "ticker", "ETHUSDT", ticker_eth),
            sample("bybit", "trades", "BTCUSDT", trades_btc),
            sample("bybit", "trades", "ETHUSDT", trades_eth),
            sample("bybit", "book1", "BTCUSDT", book_btc),
            sample("bybit", "book50", "ETHUSDT", book_eth),
        )?;
        Result::<()>::Ok(())
    }
    .await;
    ws.disconnect().await.context("Bybit disconnect")?;
    result
}

async fn smoke_bitget() -> Result<()> {
    let ws = BitgetWs::new(
        std::env::var("BITGET_WS_URL")
            .unwrap_or_else(|_| "wss://ws.bitget.com/v2/ws/public".into()),
    );
    ws.connect().await.context("Bitget connect")?;
    let result = async {
        let ticker_btc = ws.watch_ticker("BTCUSDT", None).await?;
        let ticker_btc_duplicate = ws.watch_ticker("BTCUSDT", None).await?;
        let ticker_eth = ws.watch_ticker("ETHUSDT", None).await?;
        let trades_btc = ws.watch_trades("BTCUSDT", None).await?;
        let trades_eth = ws.watch_trades("ETHUSDT", None).await?;
        let book_btc = ws.watch_order_book("BTCUSDT", Some(5)).await?;
        let book_eth = ws.watch_order_book("ETHUSDT", Some(50)).await?;
        tokio::try_join!(
            sample("bitget", "ticker", "BTCUSDT", ticker_btc),
            sample(
                "bitget",
                "ticker-duplicate",
                "BTCUSDT",
                ticker_btc_duplicate
            ),
            sample("bitget", "ticker", "ETHUSDT", ticker_eth),
            sample("bitget", "trades", "BTCUSDT", trades_btc),
            sample("bitget", "trades", "ETHUSDT", trades_eth),
            sample("bitget", "books5", "BTCUSDT", book_btc),
            sample("bitget", "books50", "ETHUSDT", book_eth),
        )?;
        Result::<()>::Ok(())
    }
    .await;
    ws.disconnect().await.context("Bitget disconnect")?;
    result
}

async fn smoke_hyperliquid() -> Result<()> {
    let exchange = HyperLiquid::new_with_options(
        ExchangeConfig::default(),
        HyperLiquidOptions::default(),
        None,
    )?;
    exchange.ws_connect().await.context("HyperLiquid connect")?;
    let result = async {
        let ticker_btc = exchange.watch_ticker("BTC").await?;
        let ticker_btc_duplicate = exchange.watch_ticker("BTC").await?;
        let ticker_eth = exchange.watch_ticker("ETH").await?;
        let trades_btc = exchange.watch_trades("BTC").await?;
        let trades_eth = exchange.watch_trades("ETH").await?;
        let book_btc = exchange.watch_order_book("BTC", Some(20)).await?;
        let book_eth = exchange.watch_order_book("ETH", Some(20)).await?;
        tokio::try_join!(
            sample("hyperliquid", "ticker", "BTC", ticker_btc),
            sample(
                "hyperliquid",
                "ticker-duplicate",
                "BTC",
                ticker_btc_duplicate
            ),
            sample("hyperliquid", "ticker", "ETH", ticker_eth),
            sample("hyperliquid", "trades", "BTC", trades_btc),
            sample("hyperliquid", "trades", "ETH", trades_eth),
            sample("hyperliquid", "book20", "BTC", book_btc),
            sample("hyperliquid", "book20", "ETH", book_eth),
        )?;
        Result::<()>::Ok(())
    }
    .await;
    exchange
        .ws_disconnect()
        .await
        .context("HyperLiquid disconnect")?;
    result
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .try_init();
    let venue = std::env::args().nth(1).unwrap_or_else(|| "all".into());
    match venue.as_str() {
        "binance" => smoke_binance().await,
        "okx" => smoke_okx().await,
        "bybit" => smoke_bybit().await,
        "bitget" => smoke_bitget().await,
        "hyperliquid" => smoke_hyperliquid().await,
        "all" => {
            let (binance, okx, bybit, bitget, hyperliquid) = tokio::join!(
                smoke_binance(),
                smoke_okx(),
                smoke_bybit(),
                smoke_bitget(),
                smoke_hyperliquid()
            );
            let mut failures = Vec::new();
            for (name, result) in [
                ("binance", binance),
                ("okx", okx),
                ("bybit", bybit),
                ("bitget", bitget),
                ("hyperliquid", hyperliquid),
            ] {
                match result {
                    Ok(()) => println!("PASS venue={name}"),
                    Err(error) => {
                        eprintln!("FAIL venue={name} error={error:#}");
                        failures.push(name);
                    }
                }
            }
            if failures.is_empty() {
                Ok(())
            } else {
                bail!("routed venue failures: {}", failures.join(","))
            }
        }
        _ => bail!("venue must be one of: all, binance, okx, bybit, bitget, hyperliquid"),
    }
}
