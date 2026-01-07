use crate::brokers::traits::*;
use async_trait::async_trait;
use tokio::sync::broadcast;
use uuid::Uuid;

/// Placeholder SushiSwap broker. Trading and streaming are not wired yet.
pub struct SushiSwapBroker;

impl SushiSwapBroker {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl Broker for SushiSwapBroker {
    fn get_type(&self) -> BrokerType {
        BrokerType::SushiSwap
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        Ok(vec![])
    }

    async fn get_market_data(&self, _symbol: &str) -> BrokerResult<MarketData> {
        Err("SushiSwap market data not implemented yet".into())
    }

    async fn place_order(&self, _order: OrderRequest) -> BrokerResult<OrderResponse> {
        Err("On-chain trading is not implemented for SushiSwap".into())
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<()> {
        Err("On-chain trading is not implemented for SushiSwap".into())
    }

    async fn get_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<OrderResponse> {
        Err("On-chain trading is not implemented for SushiSwap".into())
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        Err("Wallet balance lookup not implemented for SushiSwap".into())
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err("Leverage not supported on SushiSwap".into())
    }

    async fn get_klines(&self, _symbol: &str, _interval: &str, _limit: Option<u32>) -> BrokerResult<Vec<Kline>> {
        Err("SushiSwap historical data not implemented yet".into())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        println!("SushiSwap WebSocket streaming not implemented; bot {} will rely on HTTP polling when available", bot_id);
        Ok(())
    }

    async fn stop_kline_websocket(&self, bot_id: Uuid) -> BrokerResult<()> {
        println!("Stopping SushiSwap stream for bot {}", bot_id);
        Ok(())
    }
}
