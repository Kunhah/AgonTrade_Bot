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

pub struct OkxBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
}

impl OkxBroker {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://www.okx.com".to_string(),
        }
    }

    fn sign(&self, timestamp: &str, method: &str, request_path: &str, body: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let payload = format!("{timestamp}{method}{request_path}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }
}

#[async_trait]
impl Broker for OkxBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::OKX
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v5/public/instruments?instType=SPOT", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["instId"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/api/v5/market/ticker?instId={}", self.base_url, symbol);
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = &response["data"][0];
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["last"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["bidPx"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["askPx"].as_str().unwrap_or("0").parse()?,
            volume: ticker["vol24h"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let request_path = "/api/v5/trade/order";
        let body = json!({
            "instId": order.symbol,
            "tdMode": "cash",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "ordType": match order.order_type { OrderType::Market => "market", _ => "limit" },
            "sz": order.quantity.to_string(),
            "px": order.price.map(|value| value.to_string()),
        })
        .to_string();
        let signature = self.sign(&timestamp, "POST", request_path, &body);
        let url = format!("{}{}", self.base_url, request_path);
        let response: Value = self
            .client
            .post(url)
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await?
            .json()
            .await?;
        Ok(OrderResponse {
            id: response["data"][0]["ordId"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<()> {
        Err("OKX cancel order not implemented yet".into())
    }
    async fn get_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<OrderResponse> {
        Err("OKX get order not implemented yet".into())
    }
    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        Err("OKX balances not implemented yet".into())
    }
    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("OKX leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        Err("OKX klines not implemented yet".into())
    }
    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        Err("OKX kline websocket not implemented yet".into())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> BrokerResult<()> {
        let ws_url = "wss://ws.okx.com:8443/ws/v5/public";
        let symbol = symbol.to_string();
        tokio::spawn(async move {
            loop {
                match tokio_tungstenite::connect_async(ws_url).await {
                    Ok((stream, _)) => {
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[{"channel":"tickers","instId":symbol}]});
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
                                        let Some(data) = json_msg
                                            .get("data")
                                            .and_then(|v| v.as_array())
                                            .and_then(|v| v.first())
                                        else {
                                            continue;
                                        };
                                        let bid =
                                            data["bidPx"].as_str().and_then(|v| v.parse().ok());
                                        let ask =
                                            data["askPx"].as_str().and_then(|v| v.parse().ok());
                                        let bid_size = data["bidSz"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        let ask_size = data["askSz"]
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
                                                broker_type: BrokerType::OKX,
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
