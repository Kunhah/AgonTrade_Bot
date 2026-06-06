//! Bitget execution broker (v2 API, USDT-M perpetual futures / "mix").
//!
//! Built primarily to execute the real copy-trading mirror engine into a user's
//! own Bitget account (the follower mirrors Bitget lead traders). REST is fully
//! implemented for market data, order placement, positions, balances, klines,
//! cancel/leverage. Kline websocket streaming is not wired yet (Bitget is
//! execution-only for copy trading today), so the bot engine should not be
//! pointed at Bitget for streaming strategies until that lands.
//!
//! Signing (Bitget v2): ACCESS-SIGN = base64(hmac_sha256(
//!   timestamp_ms + METHOD + requestPath(+query) + body, secretKey)).
//! Headers: ACCESS-KEY, ACCESS-SIGN, ACCESS-TIMESTAMP, ACCESS-PASSPHRASE,
//! Content-Type: application/json, locale: en-US.

use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::str::FromStr;
use tokio::sync::broadcast;
use uuid::Uuid;

const PRODUCT_TYPE: &str = "USDT-FUTURES";
const MARGIN_COIN: &str = "USDT";

pub struct BitgetBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
}

impl BitgetBroker {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: std::env::var("BITGET_BASE_URL")
                .unwrap_or_else(|_| "https://api.bitget.com".to_string()),
        }
    }

    fn sign(&self, timestamp: &str, method: &str, request_path: &str, body: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let prehash = format!("{timestamp}{method}{request_path}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(prehash.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    fn now_millis() -> String {
        chrono::Utc::now().timestamp_millis().to_string()
    }

    /// Public (unsigned) GET. `path` includes any query string.
    async fn public_get(&self, path: &str) -> BrokerResult<Value> {
        let resp: Value = self
            .client
            .get(format!("{}{}", self.base_url, path))
            .header("locale", "en-US")
            .send()
            .await?
            .json()
            .await?;
        Self::check_code(&resp)?;
        Ok(resp)
    }

    /// Signed GET. `path` includes any query string (it is part of the prehash).
    async fn signed_get(&self, path: &str) -> BrokerResult<Value> {
        let ts = Self::now_millis();
        let sign = self.sign(&ts, "GET", path, "");
        let resp: Value = self
            .client
            .get(format!("{}{}", self.base_url, path))
            .header("ACCESS-KEY", &self.api_key)
            .header("ACCESS-SIGN", sign)
            .header("ACCESS-TIMESTAMP", ts)
            .header("ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .header("locale", "en-US")
            .send()
            .await?
            .json()
            .await?;
        Self::check_code(&resp)?;
        Ok(resp)
    }

    /// Signed POST with a JSON body.
    async fn signed_post(&self, path: &str, body: &Value) -> BrokerResult<Value> {
        let ts = Self::now_millis();
        let body_str = body.to_string();
        let sign = self.sign(&ts, "POST", path, &body_str);
        let resp: Value = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .header("ACCESS-KEY", &self.api_key)
            .header("ACCESS-SIGN", sign)
            .header("ACCESS-TIMESTAMP", ts)
            .header("ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .header("locale", "en-US")
            .body(body_str)
            .send()
            .await?
            .json()
            .await?;
        Self::check_code(&resp)?;
        Ok(resp)
    }

    fn check_code(resp: &Value) -> BrokerResult<()> {
        match resp.get("code").and_then(|c| c.as_str()) {
            Some("00000") => Ok(()),
            other => {
                let msg = resp.get("msg").and_then(|m| m.as_str()).unwrap_or("unknown");
                Err(format!("Bitget error {}: {}", other.unwrap_or("?"), msg).into())
            }
        }
    }

    fn dec(v: &Value, key: &str) -> Decimal {
        v.get(key)
            .and_then(|x| x.as_str())
            .and_then(|s| Decimal::from_str(s.trim()).ok())
            .unwrap_or(Decimal::ZERO)
    }

    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1m",
            "3m" => "3m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1H",
            "2h" => "2H",
            "4h" => "4H",
            "6h" => "6H",
            "12h" => "12H",
            "1d" => "1D",
            "1w" => "1W",
            _ => "1m",
        }
    }
}

#[async_trait]
impl Broker for BitgetBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Bitget
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let resp = self
            .public_get(&format!("/api/v2/mix/market/contracts?productType={PRODUCT_TYPE}"))
            .await?;
        let out = resp
            .get("data")
            .and_then(|d| d.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|c| c.get("symbol").and_then(|s| s.as_str()).map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        Ok(out)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let resp = self
            .public_get(&format!(
                "/api/v2/mix/market/ticker?symbol={symbol}&productType={PRODUCT_TYPE}"
            ))
            .await?;
        let t = resp
            .get("data")
            .and_then(|d| d.as_array())
            .and_then(|a| a.first())
            .ok_or("Bitget ticker: missing data")?;
        let last = Self::dec(t, "lastPr");
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: last,
            bid_price: {
                let b = Self::dec(t, "bidPr");
                if b > Decimal::ZERO { b } else { last }
            },
            ask_price: {
                let a = Self::dec(t, "askPr");
                if a > Decimal::ZERO { a } else { last }
            },
            volume: Self::dec(t, "baseVolume"),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let margin_mode = match order.margin_mode {
            Some(MarginMode::Isolated) => "isolated",
            _ => "crossed",
        };
        let mut body = json!({
            "symbol": order.symbol,
            "productType": PRODUCT_TYPE,
            "marginMode": margin_mode,
            "marginCoin": MARGIN_COIN,
            "size": order.quantity.to_string(),
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "orderType": match order.order_type { OrderType::Market => "market", _ => "limit" },
        });
        if order.order_type.requires_price() {
            if let Some(px) = order.price {
                body["price"] = json!(px.to_string());
                body["force"] = json!("gtc");
            }
        }
        let resp = self.signed_post("/api/v2/mix/order/place-order", &body).await?;
        let order_id = resp["data"]["orderId"].as_str().unwrap_or_default().to_string();
        if order_id.is_empty() {
            return Err("Bitget place_order ack had empty orderId".into());
        }
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            quoted_price: None,
            execution_fee_cost: None,
            network_cost: None,
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let body = json!({
            "symbol": symbol,
            "productType": PRODUCT_TYPE,
            "orderId": order_id,
        });
        self.signed_post("/api/v2/mix/order/cancel-order", &body).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let resp = self
            .signed_get(&format!(
                "/api/v2/mix/order/detail?symbol={symbol}&productType={PRODUCT_TYPE}&orderId={order_id}"
            ))
            .await?;
        let d = resp.get("data").ok_or("Bitget order detail: missing data")?;
        let side = match d.get("side").and_then(|s| s.as_str()) {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let status = match d.get("state").and_then(|s| s.as_str()) {
            Some("filled") => OrderStatus::Filled,
            Some("partially_filled") => OrderStatus::PartiallyFilled,
            Some("canceled") | Some("cancelled") => OrderStatus::Canceled,
            _ => OrderStatus::New,
        };
        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side,
            quantity: Self::dec(d, "size"),
            filled_quantity: Self::dec(d, "baseVolume"),
            price: Self::dec(d, "priceAvg"),
            quoted_price: None,
            execution_fee_cost: None,
            network_cost: None,
            status,
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let resp = self
            .signed_get(&format!("/api/v2/mix/account/accounts?productType={PRODUCT_TYPE}"))
            .await?;
        let out = resp
            .get("data")
            .and_then(|d| d.as_array())
            .map(|arr| {
                arr.iter()
                    .map(|a| AccountBalance {
                        asset: a.get("marginCoin").and_then(|s| s.as_str()).unwrap_or("USDT").to_string(),
                        free: Self::dec(a, "available"),
                        locked: Self::dec(a, "locked"),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(out)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        let resp = self
            .signed_get(&format!(
                "/api/v2/mix/position/all-position?productType={PRODUCT_TYPE}&marginCoin={MARGIN_COIN}"
            ))
            .await?;
        let out = resp
            .get("data")
            .and_then(|d| d.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|p| {
                        let size = Self::dec(p, "total");
                        if size <= Decimal::ZERO {
                            return None;
                        }
                        let side = match p.get("holdSide").and_then(|s| s.as_str()) {
                            Some("short") => OrderSide::Sell,
                            _ => OrderSide::Buy,
                        };
                        Some(Position {
                            symbol: p.get("symbol").and_then(|s| s.as_str()).unwrap_or_default().to_string(),
                            side,
                            size,
                            entry_price: Self::dec(p, "openPriceAvg"),
                            mark_price: Self::dec(p, "markPrice"),
                            unrealized_pnl: Self::dec(p, "unrealizedPL"),
                            leverage: p
                                .get("leverage")
                                .and_then(|s| s.as_str())
                                .and_then(|s| s.parse::<u32>().ok()),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(out)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let body = json!({
            "symbol": symbol,
            "productType": PRODUCT_TYPE,
            "marginCoin": MARGIN_COIN,
            "leverage": leverage.to_string(),
        });
        self.signed_post("/api/v2/mix/account/set-leverage", &body).await?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, margin_mode: MarginMode) -> BrokerResult<()> {
        let body = json!({
            "symbol": symbol,
            "productType": PRODUCT_TYPE,
            "marginCoin": MARGIN_COIN,
            "marginMode": match margin_mode { MarginMode::Isolated => "isolated", MarginMode::Cross => "crossed" },
        });
        self.signed_post("/api/v2/mix/account/set-margin-mode", &body).await?;
        Ok(())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let gran = Self::map_interval(interval);
        let lim = limit.unwrap_or(100).min(1000);
        let resp = self
            .public_get(&format!(
                "/api/v2/mix/market/candles?symbol={symbol}&productType={PRODUCT_TYPE}&granularity={gran}&limit={lim}"
            ))
            .await?;
        // Bitget candles: data is an array of arrays
        // [ ts, open, high, low, close, baseVolume, quoteVolume ] (strings).
        let out = resp
            .get("data")
            .and_then(|d| d.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|c| {
                        let row = c.as_array()?;
                        let g = |i: usize| row.get(i).and_then(|v| v.as_str()).and_then(|s| Decimal::from_str(s).ok());
                        let ts = row.first().and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok())?;
                        Some(Kline {
                            open_time: ts,
                            open: g(1)?,
                            high: g(2)?,
                            low: g(3)?,
                            close: g(4)?,
                            volume: g(5).unwrap_or(Decimal::ZERO),
                            close_time: ts,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(out)
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        Err("Bitget kline websocket not implemented yet (execution-only for copy trading)".into())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
