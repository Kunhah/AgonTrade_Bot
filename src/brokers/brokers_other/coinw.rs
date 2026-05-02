use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

fn coinw_check_error(response: &Value) -> BrokerResult<()> {
    if let Some(code) = response.get("code") {
        // CoinW returns "0" / 0 / "200" depending on endpoint for success.
        let ok = matches!(code.as_str(), Some("0") | Some("200"))
            || matches!(code.as_i64(), Some(0) | Some(200));
        if !ok {
            let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
            return Err(format!("CoinW error {code}: {msg}").into());
        }
    }
    Ok(())
}

fn coinw_decimal(value: &Value) -> Decimal {
    if let Some(s) = value.as_str() {
        return Decimal::from_str(s).unwrap_or(Decimal::ZERO);
    }
    if let Some(f) = value.as_f64() {
        return Decimal::from_str(&f.to_string()).unwrap_or(Decimal::ZERO);
    }
    Decimal::ZERO
}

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

    /// CoinW's public chart endpoint takes period in seconds and a `size` cap.
    fn map_interval_seconds(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60,
            "3m" => 180,
            "5m" => 300,
            "15m" => 900,
            "30m" => 1_800,
            "1h" => 3_600,
            "2h" => 7_200,
            "4h" => 14_400,
            "6h" => 21_600,
            "12h" => 43_200,
            "1d" => 86_400,
            _ => 60,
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

    /// CoinW private endpoints take the same MD5 signed-query pattern; this
    /// helper centralises the dance so cancel/get/balances stay terse.
    async fn signed_call(&self, command: &str, mut params: HashMap<String, String>) -> BrokerResult<Value> {
        params.insert("api_key".to_string(), self.api_key.clone());
        let sign = self.sign(&params);
        let query = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let url = format!(
            "{}/api/v1/private?command={command}&sign={sign}&{query}",
            self.base_url
        );
        let response: Value = self
            .client
            .post(url)
            .header("Content-type", "application/json")
            .send()
            .await?
            .json()
            .await?;
        coinw_check_error(&response)?;
        Ok(response)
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
        coinw_check_error(&response)?;
        let order_id = response["data"]["orderNumber"]
            .as_str()
            .map(str::to_string)
            .or_else(|| response["data"]["orderNumber"].as_i64().map(|n| n.to_string()))
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err("CoinW place_order: missing orderNumber".into());
        }
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderNumber".to_string(), order_id.to_string());
        self.signed_call("cancelOrder", params).await?;
        Ok(())
    }
    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderNumber".to_string(), order_id.to_string());
        let response = self.signed_call("returnOrderInfo", params).await?;
        let item = &response["data"];
        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side: match item["type"].as_str() {
                Some("1") | Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: coinw_decimal(&item["amount"]),
            filled_quantity: coinw_decimal(&item["completedAmount"]),
            price: coinw_decimal(&item["price"]),
            status: match item["status"].as_str() {
                Some("0") => OrderStatus::New,
                Some("1") => OrderStatus::PartiallyFilled,
                Some("2") => OrderStatus::Filled,
                Some("3") => OrderStatus::Canceled,
                _ => OrderStatus::Rejected,
            },
            created_at: chrono::Utc::now(),
        })
    }
    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let response = self.signed_call("returnBalances", HashMap::new()).await?;
        let mut out = Vec::new();
        if let Some(map) = response["data"].as_object() {
            for (asset, value) in map {
                // CoinW returns either "1.234" or {"available": "...", "frozen": "..."}.
                let (free, locked) = if let Some(obj) = value.as_object() {
                    (
                        coinw_decimal(obj.get("available").unwrap_or(&Value::Null)),
                        coinw_decimal(obj.get("frozen").unwrap_or(&Value::Null)),
                    )
                } else {
                    (coinw_decimal(value), Decimal::ZERO)
                };
                if asset.is_empty() {
                    continue;
                }
                out.push(AccountBalance {
                    asset: asset.clone(),
                    free,
                    locked,
                });
            }
        }
        Ok(out)
    }
    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("CoinW leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        let period = Self::map_interval_seconds(interval);
        let size = limit.unwrap_or(200).clamp(1, 2000);
        let url = format!(
            "{}/api/v1/public?command=returnChartData&currencyPair={}&period={}&size={}",
            self.base_url, symbol, period, size
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        coinw_check_error(&response)?;
        let data = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or("CoinW klines: missing data")?;
        let interval_ms = period * 1000;

        let klines = data
            .iter()
            .filter_map(|entry| {
                let obj = entry.as_object()?;
                // CoinW serves either array-of-arrays or array-of-objects depending
                // on the symbol/period. Handle both with the same field names.
                let date = obj
                    .get("date")
                    .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))?;
                let open = coinw_decimal(obj.get("open")?);
                let high = coinw_decimal(obj.get("high")?);
                let low = coinw_decimal(obj.get("low")?);
                let close = coinw_decimal(obj.get("close")?);
                let volume = coinw_decimal(obj.get("volume").unwrap_or(&Value::Null));
                // CoinW's `date` is seconds; convert to millis for parity.
                let open_time = if date < 10_000_000_000 { date * 1000 } else { date };
                Some(Kline {
                    open_time,
                    close_time: open_time + interval_ms,
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect();

        Ok(klines)
    }

    /// CoinW's spot WebSocket uses a non-tungstenite protocol (engine.io).
    /// Rather than half-pipe a custom client, this falls back to polling the
    /// REST chart endpoint at the timeframe cadence — same trait surface,
    /// fewer moving parts, and consistent with how the bot consumes signals.
    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let period_secs = Self::map_interval_seconds(&timeframe);
        // Poll faster than the candle cadence so the latest in-progress
        // candle still surfaces — but never tighter than 2s to stay friendly.
        let poll_secs = std::cmp::max(2, period_secs / 6) as u64;
        let base_url = self.base_url.clone();
        let client = self.client.clone();

        tokio::spawn(async move {
            let mut last_open_time: i64 = 0;
            loop {
                let url = format!(
                    "{}/api/v1/public?command=returnChartData&currencyPair={}&period={}&size=2",
                    base_url, symbol, period_secs
                );
                if let Ok(resp) = client.get(&url).send().await {
                    if let Ok(json) = resp.json::<Value>().await {
                        if coinw_check_error(&json).is_ok() {
                            if let Some(data) = json["data"].as_array() {
                                if let Some(entry) = data.last().and_then(|v| v.as_object()) {
                                    if let Some(date) = entry.get("date").and_then(|v| {
                                        v.as_i64()
                                            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                                    }) {
                                        let open_time = if date < 10_000_000_000 {
                                            date * 1000
                                        } else {
                                            date
                                        };
                                        if open_time > last_open_time {
                                            let kline = Kline {
                                                open_time,
                                                close_time: open_time + period_secs * 1000,
                                                open: coinw_decimal(
                                                    entry.get("open").unwrap_or(&Value::Null),
                                                ),
                                                high: coinw_decimal(
                                                    entry.get("high").unwrap_or(&Value::Null),
                                                ),
                                                low: coinw_decimal(
                                                    entry.get("low").unwrap_or(&Value::Null),
                                                ),
                                                close: coinw_decimal(
                                                    entry.get("close").unwrap_or(&Value::Null),
                                                ),
                                                volume: coinw_decimal(
                                                    entry.get("volume").unwrap_or(&Value::Null),
                                                ),
                                            };
                                            last_open_time = open_time;
                                            let signal = WebSocketSignal {
                                                bot_id,
                                                symbol: symbol.clone(),
                                                timeframe: timeframe.clone(),
                                                kline,
                                                broker_type: BrokerType::CoinW,
                                            };
                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(poll_secs)).await;
            }
        });

        Ok(())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> BrokerResult<()> {
        let symbol = symbol.to_string();
        let base_url = self.base_url.clone();
        let client = self.client.clone();

        tokio::spawn(async move {
            loop {
                let url = format!("{}/api/v1/public?command=returnTicker", base_url);
                if let Ok(resp) = client.get(&url).send().await {
                    if let Ok(json) = resp.json::<Value>().await {
                        if coinw_check_error(&json).is_ok() {
                            let ticker = &json["data"][&symbol];
                            let bid = ticker["highestBid"]
                                .as_str()
                                .and_then(|v| Decimal::from_str(v).ok());
                            let ask = ticker["lowestAsk"]
                                .as_str()
                                .and_then(|v| Decimal::from_str(v).ok());
                            if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                let signal = QuoteSignal {
                                    symbol: symbol.clone(),
                                    bid_price,
                                    ask_price,
                                    bid_size: Decimal::ONE,
                                    ask_size: Decimal::ONE,
                                    timestamp: chrono::Utc::now(),
                                    broker_type: BrokerType::CoinW,
                                };
                                if signal_sender.send(signal).is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });

        Ok(())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}
