use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::broadcast;
use uuid::Uuid;

pub struct MexcBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl MexcBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.mexc.com".to_string(),
        }
    }

    fn generate_signature(&self, query: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(query.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        mut params: HashMap<String, String>,
    ) -> BrokerResult<Value> {
        params.insert(
            "timestamp".to_string(),
            chrono::Utc::now().timestamp_millis().to_string(),
        );
        let query = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let signature = self.generate_signature(&query);
        let url = format!(
            "{}/{}?{}&signature={}",
            self.base_url, endpoint, query, signature
        );
        let response = self
            .client
            .request(method, url)
            .header("X-MEXC-APIKEY", &self.api_key)
            .send()
            .await?;
        Ok(response.json().await?)
    }
}

#[async_trait]
impl Broker for MexcBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::MEXC
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v3/exchangeInfo", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["symbols"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!(
            "{}/api/v3/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: response["bidPrice"].as_str().unwrap_or("0").parse()?,
            bid_price: response["bidPrice"].as_str().unwrap_or("0").parse()?,
            ask_price: response["askPrice"].as_str().unwrap_or("0").parse()?,
            volume: response["bidQty"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), order.symbol.clone());
        params.insert(
            "side".to_string(),
            match order.side {
                OrderSide::Buy => "BUY".to_string(),
                OrderSide::Sell => "SELL".to_string(),
            },
        );
        params.insert(
            "type".to_string(),
            match order.order_type {
                OrderType::Market => "MARKET".to_string(),
                _ => "LIMIT".to_string(),
            },
        );
        params.insert("timeInForce".to_string(), "IOC".to_string());
        params.insert("quantity".to_string(), order.quantity.to_string());
        if let Some(price) = order.price {
            params.insert("price".to_string(), price.to_string());
        }
        let response = self
            .signed_request(reqwest::Method::POST, "api/v3/order", params)
            .await?;
        Ok(OrderResponse {
            id: response["orderId"].to_string(),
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
        Err("MEXC cancel order not implemented yet".into())
    }
    async fn get_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<OrderResponse> {
        Err("MEXC get order not implemented yet".into())
    }
    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        Err("MEXC balances not implemented yet".into())
    }
    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("MEXC leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        Err("MEXC klines not implemented yet".into())
    }
    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        Err("MEXC kline websocket not implemented yet".into())
    }
    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
