use crate::brokers::onchain::{OnChainConfig, OnChainDexBroker};
use crate::brokers::traits::*;
use async_trait::async_trait;
use tokio::sync::broadcast;
use uuid::Uuid;

pub struct PancakeSwapBroker {
    inner: OnChainDexBroker,
}

impl PancakeSwapBroker {
    pub fn new(config: OnChainConfig) -> BrokerResult<Self> {
        Ok(Self {
            inner: OnChainDexBroker::new("PancakeSwap", BrokerType::PancakeSwap, config)?,
        })
    }
}

#[async_trait]
impl Broker for PancakeSwapBroker {
    fn get_type(&self) -> BrokerType {
        self.inner.get_type()
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        self.inner.get_symbols().await
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        self.inner.get_market_data(symbol).await
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        self.inner.place_order(order).await
    }

    async fn place_order_fast(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        self.inner.place_order_fast(order).await
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> BrokerResult<()> {
        self.inner.cancel_order(symbol, order_id).await
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        self.inner.get_order(symbol, order_id).await
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        self.inner.get_balances().await
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        self.inner.get_positions().await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> BrokerResult<()> {
        self.inner.set_leverage(symbol, leverage).await
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        self.inner.get_klines(symbol, interval, limit).await
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        self.inner
            .start_kline_websocket(symbol, timeframe, bot_id, signal_sender)
            .await
    }

    async fn stop_kline_websocket(&self, bot_id: Uuid) -> BrokerResult<()> {
        self.inner.stop_kline_websocket(bot_id).await
    }
}
