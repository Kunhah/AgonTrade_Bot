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

    fn sign(&self, payload: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }
}

#[async_trait]
impl Broker for BybitBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::Bybit
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/v5/market/instruments-info?category=spot", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["result"]["list"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/v5/market/tickers?category=spot&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = &response["result"]["list"][0];
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["lastPrice"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["bid1Price"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["ask1Price"].as_str().unwrap_or("0").parse()?,
            volume: ticker["volume24h"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let recv_window = "1000";
        let body = json!({
            "category": "spot",
            "symbol": order.symbol,
            "side": match order.side { OrderSide::Buy => "Buy", OrderSide::Sell => "Sell" },
            "orderType": match order.order_type { OrderType::Market => "Market", _ => "Limit" },
            "timeInForce": match order.time_in_force.unwrap_or(TimeInForce::IOC) { TimeInForce::GTC => "GTC", TimeInForce::IOC => "IOC", TimeInForce::FOK => "FOK" },
            "qty": order.quantity.to_string(),
            "price": order.price.map(|value| value.to_string()),
        })
        .to_string();
        let sign_payload = format!("{}{}{}{}", timestamp, self.api_key, recv_window, body);
        let signature = self.sign(&sign_payload);

        let url = format!("{}/v5/order/create", self.base_url);
        let response: Value = self
            .client
            .post(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", timestamp)
            .header("X-BAPI-RECV-WINDOW", recv_window)
            .header("X-BAPI-SIGN", signature)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await?
            .json()
            .await?;

        Ok(OrderResponse {
            id: response["result"]["orderId"]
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
        Err("Bybit cancel order not implemented yet".into())
    }

    async fn get_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<OrderResponse> {
        Err("Bybit get order not implemented yet".into())
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        Err("Bybit balances not implemented yet".into())
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("Bybit leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        Err("Bybit klines not implemented yet".into())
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
        let ws_url = "wss://stream.bybit.com/v5/public/spot";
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
                                        let Some(data) = json_msg.get("data") else {
                                            continue;
                                        };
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
