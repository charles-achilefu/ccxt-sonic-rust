//! WsExchange trait implementation for HyperLiquid
//!
//! This module implements the unified `WsExchange` trait from `ccxt-core` for HyperLiquid.

use crate::orderbook_assembler::HyperliquidBookAssembler;
use crate::ws_routing::{market_route, routed_book_stream, routed_flat_stream, routed_stream};
use async_trait::async_trait;
use ccxt_core::{
    Error, Result,
    types::financial::Price,
    types::{Balance, Market, Ohlcv, Order, OrderBook, Ticker, Timeframe, Trade},
    ws_client::WsConnectionState,
    ws_exchange::{MessageStream, WsExchange},
    ws_router::{ProductType, Venue},
};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromStr;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};
use std::sync::Arc;

use super::{HyperLiquid, parser};

async fn get_ws(exchange: &HyperLiquid) -> Result<super::ws::HyperLiquidWs> {
    let mut guard = exchange.ws_connection.write().await;
    if let Some(ws) = guard.as_ref() {
        return Ok(ws.clone());
    }
    let ws = exchange.create_ws();
    ws.connect().await?;
    let ws_clone = ws.clone();
    *guard = Some(ws);
    Ok(ws_clone)
}

async fn resolve_market(
    exchange: &HyperLiquid,
    symbol: &str,
) -> Result<(String, String, Option<Arc<Market>>)> {
    if !symbol.contains('/') && !symbol.contains(':') {
        let normalized = format!("{}/USDC:USDC", symbol);
        return Ok((symbol.to_string(), normalized, None));
    }
    exchange.load_markets(false).await?;
    if let Ok(market) = exchange.base().market(symbol).await {
        return Ok((market.base.clone(), market.symbol.clone(), Some(market)));
    }
    let normalized = format!("{}/USDC:USDC", symbol);
    if let Ok(market) = exchange.base().market(&normalized).await {
        return Ok((market.base.clone(), market.symbol.clone(), Some(market)));
    }
    Ok((symbol.to_string(), normalized, None))
}

#[async_trait]
impl WsExchange for HyperLiquid {
    // ==================== Connection Management ====================

    async fn ws_connect(&self) -> Result<()> {
        let _ = get_ws(self).await?;
        Ok(())
    }

    async fn ws_disconnect(&self) -> Result<()> {
        let mut guard = self.ws_connection.write().await;
        if let Some(ws) = guard.take() {
            ws.disconnect().await?;
        }
        Ok(())
    }

    fn ws_is_connected(&self) -> bool {
        if let Ok(guard) = self.ws_connection.try_read() {
            if let Some(ws) = guard.as_ref() {
                return ws.is_connected();
            }
        }
        false
    }

    fn ws_state(&self) -> WsConnectionState {
        if let Ok(guard) = self.ws_connection.try_read() {
            if let Some(ws) = guard.as_ref() {
                return ws.state();
            }
        }
        WsConnectionState::Disconnected
    }

    fn subscriptions(&self) -> Vec<String> {
        if let Ok(guard) = self.ws_connection.try_read() {
            if let Some(ws) = guard.as_ref() {
                if let Ok(subs) = ws.subscriptions().try_read() {
                    return subs.iter().map(|s| format!("{:?}", s.sub_type)).collect();
                }
            }
        }
        Vec::new()
    }

    // ==================== Data Streams ====================
    async fn watch_ticker(&self, symbol: &str) -> Result<MessageStream<Ticker>> {
        let (base, symbol_name, market) = resolve_market(self, symbol).await?;

        let ws = get_ws(self).await?;
        let all_mids = ws.subscribe_route(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            "allMids",
            None,
            None,
        ));
        let l2_book = ws.subscribe_route(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            "l2Book",
            Some(&base),
            None,
        ));
        ws.subscribe_all_mids().await?;
        ws.subscribe_l2_book(&base).await?;
        let mids_base = base.clone();
        let mids_symbol = symbol_name.clone();
        let mids_market = market.clone();
        let mids_stream = routed_stream(all_mids, move |message| {
            let data = message
                .get("data")
                .and_then(|data| data.get("mids"))
                .or_else(|| message.get("data"))
                .unwrap_or(message);
            let Some(mid) = data
                .as_object()
                .and_then(|object| object.get(&mids_base))
                .and_then(JsonValueTrait::as_str)
            else {
                return Ok(None);
            };
            let price = Decimal::from_str(mid)
                .map_err(|error| Error::invalid_request(format!("Invalid mid price: {error}")))?;
            parser::parse_ticker(&mids_symbol, price, mids_market.as_deref()).map(Some)
        });
        let book_stream = routed_stream(l2_book, move |message| {
            let data = message.get("data").unwrap_or(message);
            let book = parser::parse_orderbook(data, symbol_name.clone())?;
            let (Some(best_bid), Some(best_ask)) = (book.bids.first(), book.asks.first()) else {
                return Ok(None);
            };
            let mid =
                (best_bid.price.as_decimal() + best_ask.price.as_decimal()) / Decimal::from(2);
            let timestamp = chrono::Utc::now().timestamp_millis();
            Ok(Some(Ticker {
                symbol: symbol_name.clone(),
                timestamp,
                datetime: parser::timestamp_to_datetime(timestamp),
                high: None,
                low: None,
                bid: Some(best_bid.price),
                bid_volume: Some(best_bid.amount),
                ask: Some(best_ask.price),
                ask_volume: Some(best_ask.amount),
                vwap: None,
                open: None,
                close: Some(Price::new(mid)),
                last: Some(Price::new(mid)),
                previous_close: None,
                change: None,
                percentage: None,
                average: None,
                base_volume: None,
                quote_volume: None,
                funding_rate: None,
                open_interest: None,
                index_price: None,
                mark_price: None,
                info: std::collections::HashMap::new(),
            }))
        });
        Ok(Box::pin(futures::stream::select(mids_stream, book_stream)))
    }

    async fn watch_tickers(&self, _symbols: &[String]) -> Result<MessageStream<Vec<Ticker>>> {
        Err(Error::not_implemented("watch_tickers"))
    }

    async fn watch_order_book(
        &self,
        symbol: &str,
        _limit: Option<u32>,
    ) -> Result<MessageStream<OrderBook>> {
        let (base, symbol_name, _market) = resolve_market(self, symbol).await?;

        let ws = get_ws(self).await?;
        let receiver = ws.subscribe_route(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            "l2Book",
            Some(&base),
            None,
        ));
        ws.subscribe_l2_book(&base).await?;
        Ok(routed_book_stream(
            receiver,
            HyperliquidBookAssembler::new(symbol_name, 20),
        ))
    }

    async fn watch_trades(&self, symbol: &str) -> Result<MessageStream<Vec<Trade>>> {
        let (base, _symbol_name, market) = resolve_market(self, symbol).await?;

        let ws = get_ws(self).await?;
        let receiver = ws.subscribe_route(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            "trades",
            Some(&base),
            None,
        ));
        ws.subscribe_trades(&base).await?;
        Ok(routed_stream(receiver, move |message| {
            let data = message.get("data").unwrap_or(message);
            let mut trades = Vec::new();
            if let Some(items) = data.as_array() {
                for item in items {
                    trades.push(parser::parse_trade(item, market.as_deref())?);
                }
            } else {
                trades.push(parser::parse_trade(data, market.as_deref())?);
            }
            Ok((!trades.is_empty()).then_some(trades))
        }))
    }

    async fn watch_ohlcv(
        &self,
        _symbol: &str,
        _timeframe: Timeframe,
    ) -> Result<MessageStream<Ohlcv>> {
        Err(Error::not_implemented("watch_ohlcv"))
    }

    async fn watch_balance(&self) -> Result<MessageStream<Balance>> {
        Err(Error::not_implemented("watch_balance"))
    }

    async fn watch_orders(&self, _symbol: Option<&str>) -> Result<MessageStream<Order>> {
        let address = self.wallet_address().ok_or_else(|| {
            Error::authentication("watch_orders requires authentication (wallet address)")
        })?;

        let ws = get_ws(self).await?;
        let receiver = ws.subscribe_route(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            "orderUpdates",
            None,
            None,
        ));
        ws.subscribe_order_updates(address).await?;
        let symbol_filter = _symbol.map(ToString::to_string);
        Ok(routed_flat_stream(receiver, move |message| {
            let data = message.get("data").unwrap_or(message);
            let items: Vec<_> = if let Some(array) = data.as_array() {
                array.iter().collect()
            } else if let Some(inner) = data.get("data") {
                inner
                    .as_array()
                    .map_or_else(|| vec![inner], |array| array.iter().collect())
            } else {
                vec![data]
            };
            let mut orders = Vec::new();
            for item in items {
                let order = parser::parse_order(item, None)?;
                if symbol_filter
                    .as_ref()
                    .is_some_and(|filter| order.symbol != *filter)
                {
                    continue;
                }
                orders.push(order);
            }
            Ok(orders)
        }))
    }

    async fn watch_my_trades(&self, _symbol: Option<&str>) -> Result<MessageStream<Trade>> {
        let address = self.wallet_address().ok_or_else(|| {
            Error::authentication("watch_my_trades requires authentication (wallet address)")
        })?;

        let ws = get_ws(self).await?;
        let receiver = ws.subscribe_route(market_route(
            Venue::Hyperliquid,
            ProductType::Perpetual,
            "userFills",
            None,
            None,
        ));
        ws.subscribe_user_fills(address).await?;
        let symbol_filter = _symbol.map(ToString::to_string);
        Ok(routed_flat_stream(receiver, move |message| {
            let data = message.get("data").unwrap_or(message);
            let inner = data
                .get("fills")
                .or_else(|| data.get("data"))
                .unwrap_or(data);
            let items: Vec<_> = inner
                .as_array()
                .map_or_else(|| vec![inner], |array| array.iter().collect());
            let mut trades = Vec::new();
            for item in items {
                let trade = parser::parse_trade(item, None)?;
                if symbol_filter
                    .as_ref()
                    .is_some_and(|filter| trade.symbol != *filter)
                {
                    continue;
                }
                trades.push(trade);
            }
            Ok(trades)
        }))
    }

    async fn subscribe(&self, _channel: &str, _symbol: Option<&str>) -> Result<()> {
        Err(Error::not_implemented("subscribe"))
    }

    async fn unsubscribe(&self, _channel: &str, _symbol: Option<&str>) -> Result<()> {
        Err(Error::not_implemented("unsubscribe"))
    }
}
