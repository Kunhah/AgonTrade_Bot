use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// Bybit V5 unified-account broker. Routes between `category=spot` and
/// `category=linear` (USDT-margined perpetuals / futures) based on the order's
/// `contract_type`. `inverse` markets are not currently supported.
pub struct BybitBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl BybitBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.bybit.com".to_string(),
        }
    }

    pub fn new_testnet(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api-testnet.bybit.com".to_string(),
        }
    }

    fn sign(&self, payload: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    fn category_for(contract_type: ContractType) -> &'static str {
        match contract_type {
            ContractType::Spot => "spot",
            ContractType::LinearPerpetual | ContractType::LinearFutures => "linear",
        }
    }

    async fn signed_post(&self, path: &str, body: Value) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let recv_window = "5000";
        let body_str = body.to_string();
        let sign_payload = format!("{}{}{}{}", timestamp, self.api_key, recv_window, body_str);
        let signature = self.sign(&sign_payload);
        let url = format!("{}{}", self.base_url, path);
        let response: Value = self
            .client
            .post(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", timestamp)
            .header("X-BAPI-RECV-WINDOW", recv_window)
            .header("X-BAPI-SIGN", signature)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?
            .json()
            .await?;
        Ok(response)
    }

    async fn signed_get(&self, path: &str, query: &str) -> BrokerResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let recv_window = "5000";
        let sign_payload = format!("{}{}{}{}", timestamp, self.api_key, recv_window, query);
        let signature = self.sign(&sign_payload);
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let response: Value = self
            .client
            .get(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", timestamp)
            .header("X-BAPI-RECV-WINDOW", recv_window)
            .header("X-BAPI-SIGN", signature)
            .send()
            .await?
            .json()
            .await?;
        Ok(response)
    }

    fn check_ret_code(response: &Value) -> Result<(), String> {
        let code = response["retCode"].as_i64().unwrap_or(-1);
        if code == 0 {
            return Ok(());
        }
        let msg = response["retMsg"].as_str().unwrap_or("unknown error");
        // Common idempotent codes Bybit returns when leverage/margin already match.
        // 110043 = leverage not modified; 34036 = margin mode not modified.
        if matches!(code, 110043 | 34036) || msg.to_lowercase().contains("not modified") {
            return Ok(());
        }
        Err(format!("Bybit error {}: {}", code, msg))
    }
}

#[async_trait]
impl Broker for BybitBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Bybit
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/v5/market/instruments-info?category=linear", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["result"]["list"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/v5/market/tickers?category=linear&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = response
            .get("result")
            .and_then(|r| r.get("list"))
            .and_then(Value::as_array)
            .and_then(|list| list.first())
            .ok_or_else(|| {
                let msg = response
                    .get("retMsg")
                    .and_then(Value::as_str)
                    .unwrap_or("missing result.list[0]");
                format!("Bybit tickers: {msg} (symbol={symbol})")
            })?;

        let price = ticker
            .get("lastPrice")
            .and_then(Value::as_str)
            .ok_or("Bybit tickers: missing lastPrice")?
            .parse()?;
        let bid_price = ticker
            .get("bid1Price")
            .and_then(Value::as_str)
            .ok_or("Bybit tickers: missing bid1Price")?
            .parse()?;
        let ask_price = ticker
            .get("ask1Price")
            .and_then(Value::as_str)
            .ok_or("Bybit tickers: missing ask1Price")?
            .parse()?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price,
            ask_price,
            volume: ticker
                .get("volume24h")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let category = Self::category_for(order.contract_type);
        let mut body = json!({
            "category": category,
            "symbol": order.symbol,
            "side": match order.side {
                OrderSide::Buy => "Buy",
                OrderSide::Sell => "Sell",
            },
            "orderType": match order.order_type {
                OrderType::Market => "Market",
                _ => "Limit",
            },
            "qty": order.quantity.to_string(),
        });
        if let Some(price) = order.price {
            body["price"] = json!(price.to_string());
        }
        // Default to GTC: an unset TIF on a resting limit (e.g. grid) should
        // sit on the book, not silently IOC-cancel.
        let tif = match order.time_in_force.unwrap_or(TimeInForce::GTC) {
            TimeInForce::GTC => "GTC",
            TimeInForce::IOC => "IOC",
            TimeInForce::FOK => "FOK",
        };
        body["timeInForce"] = json!(tif);

        let response = self.signed_post("/v5/order/create", body).await?;
        Self::check_ret_code(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

        let order_id = response["result"]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("Bybit place_order ack had empty orderId".into());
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
            "category": "linear",
            "symbol": symbol,
            "orderId": order_id,
        });
        let response = self.signed_post("/v5/order/cancel", body).await?;
        Self::check_ret_code(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        // V5 history covers both fully-filled and cancelled orders, while /v5/order/realtime
        // only returns active orders. Try realtime first, then fall back to history so the
        // caller can poll both states without juggling URLs.
        let mut response = Value::Null;
        let mut list = Vec::new();
        for category in ["linear", "spot"] {
            let query = format!("category={category}&symbol={symbol}&orderId={order_id}");
            response = self.signed_get("/v5/order/realtime", &query).await?;
            list = response["result"]["list"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if list.is_empty() {
                response = self.signed_get("/v5/order/history", &query).await?;
                list = response["result"]["list"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
            }
            if !list.is_empty() {
                break;
            }
        }
        Self::check_ret_code(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        let order = list.first().ok_or("Bybit order not found")?;

        let side = match order["side"].as_str().unwrap_or("Buy") {
            "Sell" => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let parse_dec = |v: &Value| -> Decimal {
            v.as_str().and_then(|s| s.parse().ok()).unwrap_or(Decimal::ZERO)
        };
        let status = match order["orderStatus"].as_str().unwrap_or("") {
            "New" | "Created" | "Untriggered" => OrderStatus::New,
            "PartiallyFilled" => OrderStatus::PartiallyFilled,
            "Filled" => OrderStatus::Filled,
            "Cancelled" | "PartiallyFilledCanceled" | "Deactivated" => OrderStatus::Canceled,
            "Rejected" => OrderStatus::Rejected,
            _ => OrderStatus::New,
        };
        let created_at = order["createdTime"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(chrono::DateTime::from_timestamp_millis)
            .unwrap_or_else(chrono::Utc::now);

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: order["symbol"].as_str().unwrap_or(symbol).to_string(),
            side,
            quantity: parse_dec(&order["qty"]),
            filled_quantity: parse_dec(&order["cumExecQty"]),
            price: parse_dec(&order["price"]),
            quoted_price: None,
            execution_fee_cost: Some(parse_dec(&order["cumExecFee"])),
            network_cost: None,
            status,
            created_at,
        })
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        // Unified-account wallet balance. Each row has a list of `coin` entries.
        let response = self
            .signed_get("/v5/account/wallet-balance", "accountType=UNIFIED")
            .await?;
        Self::check_ret_code(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

        let mut balances = Vec::new();
        for account in response["result"]["list"]
            .as_array()
            .cloned()
            .unwrap_or_default()
        {
            for coin in account["coin"].as_array().cloned().unwrap_or_default() {
                let asset = coin["coin"].as_str().unwrap_or_default().to_string();
                if asset.is_empty() {
                    continue;
                }
                let parse_dec = |v: &Value| -> Decimal {
                    v.as_str().and_then(|s| s.parse().ok()).unwrap_or(Decimal::ZERO)
                };
                // Bybit reports `walletBalance` (total) and `locked` separately;
                // free = walletBalance - locked.
                let total = parse_dec(&coin["walletBalance"]);
                let locked = parse_dec(&coin["locked"]);
                let free = (total - locked).max(Decimal::ZERO);
                balances.push(AccountBalance { asset, free, locked });
            }
        }
        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        let body = json!({
            "category": "linear",
            "symbol": symbol,
            "buyLeverage": leverage.to_string(),
            "sellLeverage": leverage.to_string(),
        });
        let response = self.signed_post("/v5/position/set-leverage", body).await?;
        Self::check_ret_code(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        Ok(())
    }

    async fn set_margin_mode(&self, symbol: &str, margin_mode: MarginMode) -> BrokerResult<()> {
        // Bybit V5: tradeMode 0 = cross-margin, 1 = isolated-margin.
        // Setting margin mode also requires (re-)specifying leverage on the position.
        // We default both legs to 1x here; the trading layer will follow up with
        // set_leverage() to apply the actually requested multiplier.
        let body = json!({
            "category": "linear",
            "symbol": symbol,
            "tradeMode": match margin_mode {
                MarginMode::Cross => 0,
                MarginMode::Isolated => 1,
            },
            "buyLeverage": "1",
            "sellLeverage": "1",
        });
        let response = self
            .signed_post("/v5/position/switch-isolated", body)
            .await?;
        Self::check_ret_code(&response).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        Ok(())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let limit = limit.unwrap_or(200);
        let url = format!(
            "{}/v5/market/kline?category=linear&symbol={}&interval={}&limit={}",
            self.base_url, symbol, interval, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let list = response["result"]["list"].as_array().cloned().unwrap_or_default();
        let mut klines = Vec::with_capacity(list.len());
        for row in list {
            let r = row.as_array().cloned().unwrap_or_default();
            if r.len() < 7 {
                continue;
            }
            let open_time = r[0].as_str().unwrap_or("0").parse::<i64>().unwrap_or(0);
            klines.push(Kline {
                open_time,
                open: r[1].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO),
                high: r[2].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO),
                low: r[3].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO),
                close: r[4].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO),
                volume: r[5].as_str().unwrap_or("0").parse().unwrap_or(Decimal::ZERO),
                close_time: open_time,
            });
        }
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        Err("Bybit kline websocket not implemented yet".into())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> BrokerResult<()> {
        let ws_url = "wss://stream.bybit.com/v5/public/linear";
        let topic = format!("tickers.{}", symbol);
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                match tokio_tungstenite::connect_async(ws_url).await {
                    Ok((stream, _)) => {
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[topic]});
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }
                        while let Some(message) = read.next().await {
                            match message {
                                Ok(Message::Text(text)) => {
                                    if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                        let Some(data) = json_msg.get("data") else { continue };
                                        let bid =
                                            data["bid1Price"].as_str().and_then(|v| v.parse().ok());
                                        let ask =
                                            data["ask1Price"].as_str().and_then(|v| v.parse().ok());
                                        let bid_size = data["bid1Size"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        let ask_size = data["ask1Size"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                            let _ = signal_sender.send(QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size,
                                                ask_size,
                                                timestamp: chrono::Utc::now(),
                                                broker_type: BrokerType::Bybit,
                                            });
                                        }
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
                                _ => {}
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(tokio::time::Duration::from_secs(2)).await,
                }
            }
        });
        Ok(())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
