use anyhow::{anyhow, Result};
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use uuid::Uuid;
use rust_decimal::Decimal;

use crate::brokers::factory::{BrokerFactory, BrokerConfig};
use crate::brokers::traits::{BrokerType, OrderRequest, OrderResponse, OrderSide, OrderType, TimeInForce};
use crate::database::cassandra::CassandraClient;
use crate::security::crypto::decrypt_api_key;

#[derive(Debug, DeserializeRow)]
struct BotExecRow {
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
    pub simulation_mode: bool,
    pub is_active: bool,
    pub api_key_encrypted: Option<String>,
    pub secret_key_encrypted: Option<String>,
    pub passphrase_encrypted: Option<String>,
    pub leverage: Option<i32>,
}

fn broker_type_from_str(broker: &str) -> Option<BrokerType> {
    match broker.to_lowercase().as_str() {
        "binance_spot" => Some(BrokerType::BinanceSpot),
        "binance_futures" => Some(BrokerType::BinanceFutures),
        "coinbase" => Some(BrokerType::Coinbase),
        "kraken" => Some(BrokerType::Kraken),
        "kraken_futures" => Some(BrokerType::KrakenFutures),
        "kucoin" => Some(BrokerType::KuCoin),
        "coinex" => Some(BrokerType::CoinEx),
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        "onchain" => Some(BrokerType::OnChain),
        _ => None,
    }
}

fn decrypt_credentials(bot: &BotExecRow) -> Result<(String, String, Option<String>)> {
    if matches!(
        broker_type_from_str(&bot.broker),
        Some(BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain)
    ) {
        return Ok((String::new(), String::new(), None));
    }

    let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
        .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

    let api_key = bot.api_key_encrypted
        .as_ref()
        .and_then(|enc| decrypt_api_key(enc, &master_key).ok())
        .ok_or_else(|| anyhow!("Missing API key"))?;

    let secret_key = bot.secret_key_encrypted
        .as_ref()
        .and_then(|enc| decrypt_api_key(enc, &master_key).ok())
        .ok_or_else(|| anyhow!("Missing secret key"))?;

    let passphrase = bot.passphrase_encrypted
        .as_ref()
        .and_then(|enc| decrypt_api_key(enc, &master_key).ok());

    Ok((api_key, secret_key, passphrase))
}

pub async fn execute_market_order(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot_id: Uuid,
    side: OrderSide,
    quantity: Decimal,
) -> Result<OrderResponse> {
    let query = r#"
        SELECT user_id, bot_id, broker, symbol, simulation_mode, is_active,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, leverage
        FROM trading_bots WHERE user_id = ? AND bot_id = ?
    "#;

    let rows: Vec<BotExecRow> = cassandra
        .execute_typed(query, (user_id, bot_id), Consistency::One)
        .await
        .map_err(|e| anyhow!("Failed to load bot: {}", e))?;

    let bot = rows.into_iter().next().ok_or_else(|| anyhow!("Bot not found"))?;
    if !bot.is_active {
        return Err(anyhow!("Bot is inactive"));
    }

    let broker_type = broker_type_from_str(&bot.broker)
        .ok_or_else(|| anyhow!("Unsupported broker {}", bot.broker))?;

    let (api_key, secret_key, passphrase) = decrypt_credentials(&bot)?;
    let broker = BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key,
        secret_key,
        passphrase,
        is_testnet: false,
    })
    .map_err(|e| anyhow!(e.to_string()))?;

    if bot.simulation_mode {
        let market_data = broker
            .get_market_data(&bot.symbol)
            .await
            .map_err(|e| anyhow!(e.to_string()))?;
        return Ok(OrderResponse {
            id: "simulation".to_string(),
            symbol: bot.symbol,
            side,
            quantity,
            filled_quantity: quantity,
            price: market_data.price,
            status: crate::brokers::traits::OrderStatus::Filled,
            created_at: chrono::Utc::now(),
        });
    }

    let order = OrderRequest {
        symbol: bot.symbol,
        side,
        order_type: OrderType::Market,
        quantity,
        price: None,
        stop_price: None,
        time_in_force: Some(TimeInForce::GTC),
        leverage: bot.leverage.map(|l| l as u32),
    };

    let response = broker
        .place_order(order)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    Ok(response)
}
