use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::broadcast;
use uuid::Uuid;

pub struct CoinWBroker {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl CoinWBroker {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.coinw.com".to_string(),
        }
    }

    fn sign(&self, params: &HashMap<String, String>) -> String {
        let mut sorted = params.iter().collect::<Vec<_>>();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        let mut payload = String::new();
        for (key, value) in sorted {
            payload.push_str(key);
            payload.push('=');
            payload.push_str(value);
            payload.push('&');
        }
        payload.push_str("secret_key=");
        payload.push_str(&self.secret_key);
        let digest = md5::compute(payload.as_bytes());
        format!("{:x}", digest).to_uppercase()
    }
}

#[async_trait]
impl Broker for CoinWBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::CoinW
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        let url = format!("{}/api/v1/public?command=returnSymbol", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        let mut out = Vec::new();
        if let Some(map) = response["data"].as_object() {
            out.extend(map.keys().cloned());
        }
        Ok(out)
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let url = format!("{}/api/v1/public?command=returnTicker", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = &response["data"][symbol];
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["last"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["highestBid"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["lowestAsk"].as_str().unwrap_or("0").parse()?,
            volume: ticker["baseVolume"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let endpoint = "/api/v1/private?command=doTrade";
        let mut params = HashMap::new();
        params.insert("api_key".to_string(), self.api_key.clone());
        params.insert("symbol".to_string(), order.symbol.clone());
        params.insert(
            "type".to_string(),
            match order.side {
                OrderSide::Buy => "0".to_string(),
                OrderSide::Sell => "1".to_string(),
            },
        );
        params.insert("amount".to_string(), order.quantity.to_string());
        params.insert(
            "rate".to_string(),
            order.price.unwrap_or(Decimal::ZERO).to_string(),
        );
        params.insert("isMarket".to_string(), "false".to_string());
        params.insert("out_trade_no".to_string(), Uuid::new_v4().to_string());
        let sign = self.sign(&params);
        let query = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let url = format!("{}{}&sign={}&{}", self.base_url, endpoint, sign, query);
        let response: Value = self
            .client
            .post(url)
            .header("Content-type", "application/json")
            .send()
            .await?
            .json()
            .await?;
        Ok(OrderResponse {
            id: response["data"]["orderNumber"].to_string(),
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
        Err("CoinW cancel order not implemented yet".into())
    }
    async fn get_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<OrderResponse> {
        Err("CoinW get order not implemented yet".into())
    }
    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        Err("CoinW balances not implemented yet".into())
    }
    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("CoinW leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        Err("CoinW klines not implemented yet".into())
    }
    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        Err("CoinW kline websocket not implemented yet".into())
    }
    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
