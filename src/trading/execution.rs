use anyhow::{anyhow, Result};
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use uuid::Uuid;
use rust_decimal::Decimal;
use serde_json::json;

use crate::brokers::factory::{BrokerFactory, BrokerConfig};
use crate::brokers::traits::{BrokerType, OrderRequest, OrderResponse, OrderSide, OrderType, TimeInForce};
use crate::database::cassandra::CassandraClient;
use crate::security::crypto::decrypt_api_key;
use crate::security::vault::VaultService;
use crate::risk::{RiskDecision, RiskService};
use crate::observability::OrderLifecycleService;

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
    pub margin_type: Option<String>,
    pub strategy_id: Option<Uuid>,
    pub credential_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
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

async fn load_credentials(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot: &BotExecRow,
) -> Result<(String, String, Option<String>)> {
    if matches!(
        broker_type_from_str(&bot.broker),
        Some(BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain)
    ) {
        return Ok((String::new(), String::new(), None));
    }

    if let Some(credential_id) = bot.credential_id {
        let vault = VaultService::new(std::sync::Arc::new(cassandra.clone()));
        let creds = vault
            .load_credentials(user_id, bot.org_id, credential_id, None)
            .await?;
        return Ok((creds.api_key, creds.secret_key, creds.passphrase));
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
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, leverage, margin_type, strategy_id, credential_id, org_id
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

    let (api_key, secret_key, passphrase) = load_credentials(cassandra, user_id, &bot).await?;
    let broker = BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key,
        secret_key,
        passphrase,
        is_testnet: false,
    })
    .map_err(|e| anyhow!(e.to_string()))?;

    let market_data = broker
        .get_market_data(&bot.symbol)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;

    let notional = quantity * market_data.price;
    let risk_service = RiskService::new(std::sync::Arc::new(cassandra.clone()));
    match risk_service
        .check_pre_trade(
            bot.org_id,
            user_id,
            Some(bot_id),
            bot.strategy_id,
            quantity,
            Some(notional),
            bot.leverage,
            bot.margin_type.as_deref(),
        )
        .await?
    {
        RiskDecision::Allow => {}
        RiskDecision::Deny { reason } => {
            let lifecycle = OrderLifecycleService::new(std::sync::Arc::new(cassandra.clone()));
            let _ = lifecycle
                .record_event(
                    user_id,
                    bot.org_id,
                    "pre_trade",
                    "rejected",
                    Some(&reason),
                    json!({ "bot_id": bot_id.to_string(), "symbol": bot.symbol }),
                )
                .await;
            return Err(anyhow!("Risk check failed: {}", reason));
        }
    }

    if bot.simulation_mode {
        let lifecycle = OrderLifecycleService::new(std::sync::Arc::new(cassandra.clone()));
        let _ = lifecycle
            .record_event(
                user_id,
                bot.org_id,
                "simulation",
                "filled",
                Some("simulation_mode"),
                serde_json::json!({ "bot_id": bot_id.to_string() }),
            )
            .await;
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

    let lifecycle = OrderLifecycleService::new(std::sync::Arc::new(cassandra.clone()));
    let _ = lifecycle
        .record_event(
            user_id,
            bot.org_id,
            &response.id,
            &format!("{:?}", response.status).to_lowercase(),
            None,
            serde_json::json!({
                "bot_id": bot_id.to_string(),
                "symbol": response.symbol,
                "side": format!("{:?}", response.side).to_lowercase(),
                "quantity": response.quantity.to_string(),
                "filled_quantity": response.filled_quantity.to_string()
            }),
        )
        .await;

    Ok(response)
}
