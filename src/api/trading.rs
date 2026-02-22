use axum::{
    extract::{Extension, Path, Query as AxumQuery},
    http::StatusCode as AxumStatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;
use rust_decimal::Decimal;
use std::str::FromStr;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use std::sync::Arc;
use std::env;

use scylla::statement::Consistency;
use scylla::DeserializeRow;

use crate::models::{CreateTradeOrder, TradeOrderResponse, TradingHistory};
use crate::utils::validation::*;
use crate::brokers::{
    factory::{BrokerFactory, BrokerConfig},
    traits::{Broker, OrderRequest, OrderSide, OrderType, BrokerType},
};
use crate::security::auth::{Claims, UserInfo, is_admin_tier};
use crate::security::crypto::decrypt_api_key;
use crate::security::vault::VaultService;
use crate::api::{lead_scoring, AppState};
use crate::database::cassandra_helpers::to_cassandra_decimal;
use crate::risk::{RiskDecision, RiskService};
use crate::observability::OrderLifecycleService;

/// Typed representation of a trading_bots row (used by both buy & sell)
#[derive(Debug, DeserializeRow)]
struct BotRow {
    id: Uuid,
    symbol: String,
    simulation_mode: bool,
    is_active: bool,
    broker: String,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    user_id: Uuid,
    credential_id: Option<Uuid>,
    strategy_id: Option<Uuid>,
    leverage: Option<i32>,
    margin_type: Option<String>,
    org_id: Option<Uuid>,
}

/// Typed representation for metrics row (from bot_performance_metrics)
#[derive(Debug, DeserializeRow)]
struct MetricsRow {
    max_profit: Option<String>,
    max_loss: Option<String>,
    total_profit_loss: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct CassandraTradingHistoryRow {
    bot_id: Uuid,
    timestamp: i64,
    trade_id: Uuid,
    order_type: String,
    quantity: String,
    price: String,
    total_amount: String,
    profit_loss: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct BotOwnerOnlyRow {
    user_id: Uuid,
}

// Default fee/slippage assumptions (BPS = basis points)
const DEFAULT_VOLUME_TAX_BPS: i64 = 97; // 0.97% platform/volume tax
const DEFAULT_CEX_SWAP_TAX_BPS: i64 = 10; // 0.10% CEX swap tax
const DEFAULT_SLIPPAGE_BPS: i64 = 50; // 0.50% slippage buffer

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

async fn load_bot_credentials(
    cassandra: Arc<crate::database::cassandra::CassandraClient>,
    bot: &BotRow,
) -> Result<(String, String, Option<String>), AxumStatusCode> {
    if let Some(credential_id) = bot.credential_id {
        let vault = VaultService::new();
        let creds = vault
            .load_credentials(bot.user_id, bot.org_id, credential_id, Some(bot.user_id))
            .await
            .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
        return Ok((creds.api_key, creds.secret_key, creds.passphrase));
    }

    let master_key = env::var("MASTER_ENCRYPTION_KEY")
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let api_key = bot
        .api_key_encrypted
        .as_ref()
        .and_then(|enc| decrypt_api_key(enc, &master_key).ok())
        .ok_or(AxumStatusCode::BAD_REQUEST)?;
    let secret_key = bot
        .secret_key_encrypted
        .as_ref()
        .and_then(|enc| decrypt_api_key(enc, &master_key).ok())
        .ok_or(AxumStatusCode::BAD_REQUEST)?;
    let passphrase = bot
        .passphrase_encrypted
        .as_ref()
        .and_then(|enc| decrypt_api_key(enc, &master_key).ok());

    Ok((api_key, secret_key, passphrase))
}

fn decimal_from_bps(bps: i64) -> Decimal {
    Decimal::from_i64(bps).unwrap_or(Decimal::ZERO) / Decimal::from_i64(10_000).unwrap()
}

fn rate_from_env(key: &str, default_bps: i64) -> Decimal {
    env::var(key)
        .ok()
        .and_then(|raw| raw.parse::<i64>().ok())
        .map(decimal_from_bps)
        .unwrap_or_else(|| decimal_from_bps(default_bps))
}

fn fee_profile_for_broker(broker_type: &BrokerType) -> (Decimal, Decimal) {
    match broker_type {
        BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain => (
            rate_from_env("VOLUME_TAX_BPS", DEFAULT_VOLUME_TAX_BPS),
            rate_from_env("ONCHAIN_SLIPPAGE_BPS", DEFAULT_SLIPPAGE_BPS),
        ),
        _ => (
            rate_from_env("CEX_SWAP_TAX_BPS", DEFAULT_CEX_SWAP_TAX_BPS),
            rate_from_env("CEX_SLIPPAGE_BPS", DEFAULT_SLIPPAGE_BPS),
        ),
    }
}

/// BUY ORDER
#[axum::debug_handler]
pub async fn buy_order(
    axum::extract::State(app_state): axum::extract::State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateTradeOrder>,
) -> Result<Json<TradeOrderResponse>, AxumStatusCode> {
    // Validate inputs
    if !validate_order_type(&request.order_type) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Invalid order type. Must be BUY or SELL".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    if !validate_order_side(&request.order_side) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Invalid order side. Must be MARKET or LIMIT".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    // Fetch bot from Cassandra using execute_typed
    let select_bot_q = r#"
        SELECT id, symbol, simulation_mode, is_active, broker,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, user_id, credential_id,
               strategy_id, leverage, margin_type, org_id
        FROM trading_bots WHERE id = ?
    "#;

    let bot_rows: Vec<BotRow> = app_state.cassandra
        .execute_typed(select_bot_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_row = bot_rows.into_iter().next()
        .ok_or(AxumStatusCode::NOT_FOUND)?;

    // Verify ownership
    if bot_row.user_id.to_string() != user.id {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Trading bot not found or access denied".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    if !bot_row.is_active {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Trading bot is not active".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    let symbol = bot_row.symbol.clone();
    let simulation_mode = bot_row.simulation_mode;
    let broker_str = bot_row.broker.clone();
    let broker_type = match broker_type_from_str(&broker_str) {
        Some(bt) => bt,
        None => {
            return Ok(Json(TradeOrderResponse {
                success: false,
                message: format!("Unsupported broker: {}", broker_str),
                trade_id: None,
                executed_price: None,
                executed_quantity: None,
            }))
        }
    };

    let trade_id = Uuid::new_v4();
    let mut executed_price = Decimal::ZERO;
    let mut executed_quantity = Decimal::ZERO;

    // Execute trade (or simulation)
    if !simulation_mode {
        let (api_key, secret_key, passphrase) = if matches!(broker_type, BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain) {
            (String::new(), String::new(), None)
        } else {
            load_bot_credentials(app_state.cassandra.clone(), &bot_row).await?
        };

        let broker_config = BrokerConfig {
            broker_type: broker_type.clone(),
            api_key,
            secret_key,
            passphrase,
            is_testnet: false,
        };

        if let Err(e) = BrokerFactory::validate_config(&broker_config) {
            return Ok(Json(TradeOrderResponse {
                success: false,
                message: format!("Invalid broker configuration: {}", e),
                trade_id: None,
                executed_price: None,
                executed_quantity: None,
            }));
        }

        match BrokerFactory::create_broker(broker_config) {
            Ok(broker) => {
                let market_data = broker
                    .get_market_data(&symbol)
                    .await
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
                let notional = request.quantity * market_data.price;
                let risk_service = RiskService::new(app_state.cassandra.clone());
                match risk_service
                    .check_pre_trade(
                        bot_row.org_id,
                        bot_row.user_id,
                        Some(bot_row.id),
                        bot_row.strategy_id,
                        request.quantity,
                        Some(notional),
                        bot_row.leverage,
                        bot_row.margin_type.as_deref(),
                    )
                    .await
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?
                {
                    RiskDecision::Allow => {}
                    RiskDecision::Deny { reason } => {
                        return Ok(Json(TradeOrderResponse {
                            success: false,
                            message: format!("Risk check failed: {}", reason),
                            trade_id: None,
                            executed_price: None,
                            executed_quantity: None,
                        }));
                    }
                }

                let order_request = OrderRequest {
                    symbol: symbol.clone(),
                    side: OrderSide::Buy,
                    order_type: OrderType::Market,
                    quantity: request.quantity,
                    price: None,
                    stop_price: None,
                    time_in_force: None,
                    leverage: None,
                };

                match broker.place_order(order_request).await {
                    Ok(order_response) => {
                        executed_price = order_response.price;
                        executed_quantity = order_response.filled_quantity;
                        let lifecycle = OrderLifecycleService::new();
                        let _ = lifecycle
                            .record_event(
                                bot_row.user_id,
                                bot_row.org_id,
                                &order_response.id,
                                &format!("{:?}", order_response.status).to_lowercase(),
                                None,
                                json!({ "bot_id": bot_row.id.to_string(), "symbol": symbol }),
                            )
                            .await;
                    }
                    Err(e) => {
                        let lifecycle = OrderLifecycleService::new();
                        let _ = lifecycle
                            .record_event(
                                bot_row.user_id,
                                bot_row.org_id,
                                "unknown",
                                "rejected",
                                Some(&e.to_string()),
                                json!({ "bot_id": bot_row.id.to_string(), "symbol": symbol }),
                            )
                            .await;
                        return Ok(Json(TradeOrderResponse {
                            success: false,
                            message: format!("Failed to execute buy order: {}", e),
                            trade_id: None,
                            executed_price: None,
                            executed_quantity: None,
                        }));
                    }
                }
            }
            Err(e) => {
                return Ok(Json(TradeOrderResponse {
                    success: false,
                    message: format!("Failed to create broker: {}", e),
                    trade_id: None,
                    executed_price: None,
                    executed_quantity: None,
                }));
            }
        }
    } else {
        executed_price = get_current_market_price(&symbol)
            .await
            .unwrap_or(Decimal::new(50000, 0));
        executed_quantity = request.quantity;
    }

    let total_amount = executed_quantity * executed_price;

    let insert_trade_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    app_state.cassandra
        .execute_rows(
            insert_trade_q,
            (
                request.bot_id,
                Utc::now().timestamp_millis(),
                trade_id,
                "BUY",
                to_cassandra_decimal(&executed_quantity).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&executed_price).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&total_amount).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&Decimal::ZERO).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let risk_service = RiskService::new(app_state.cassandra.clone());
    let _ = risk_service
        .record_daily_trade(bot_row.org_id, bot_row.user_id, "user", bot_row.user_id, total_amount, Decimal::ZERO)
        .await;
    let _ = risk_service
        .record_daily_trade(bot_row.org_id, bot_row.user_id, "bot", bot_row.id, total_amount, Decimal::ZERO)
        .await;
    if let Some(strategy_id) = bot_row.strategy_id {
        let _ = risk_service
            .record_daily_trade(bot_row.org_id, bot_row.user_id, "strategy", strategy_id, total_amount, Decimal::ZERO)
            .await;
    }

    // Increment counters
    let inc_counters_q = r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1 WHERE bot_id = ?"#;
    app_state.cassandra
        .execute_rows(inc_counters_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        bot_row.user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "trade_executed",
    )
    .await;

    Ok(Json(TradeOrderResponse {
        success: true,
        message: if simulation_mode {
            "Simulated buy order executed successfully".to_string()
        } else {
            "Buy order executed successfully".to_string()
        },
        trade_id: Some(trade_id),
        executed_price: Some(executed_price),
        executed_quantity: Some(executed_quantity),
    }))
}

/// SELL ORDER
#[axum::debug_handler]
pub async fn sell_order(
    axum::extract::State(app_state): axum::extract::State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateTradeOrder>,
) -> Result<Json<TradeOrderResponse>, AxumStatusCode> {
    // Validate inputs
    if !validate_order_type(&request.order_type) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Invalid order type. Must be BUY or SELL".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }
    if !validate_order_side(&request.order_side) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Invalid order side. Must be MARKET or LIMIT".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    // Fetch bot using execute_typed
    let select_bot_q = r#"
        SELECT id, symbol, simulation_mode, is_active, broker,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, user_id, credential_id,
               strategy_id, leverage, margin_type, org_id
        FROM trading_bots WHERE id = ?
    "#;

    let bot_rows: Vec<BotRow> = app_state.cassandra
        .execute_typed(select_bot_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_row = bot_rows.into_iter().next()
        .ok_or(AxumStatusCode::NOT_FOUND)?;

    if bot_row.user_id.to_string() != user.id {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Trading bot not found or access denied".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    if !bot_row.is_active {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Trading bot is not active".to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }

    let symbol = bot_row.symbol.clone();
    let simulation_mode = bot_row.simulation_mode;
    let broker_str = bot_row.broker.clone();
    let broker_type = match broker_type_from_str(&broker_str) {
        Some(bt) => bt,
        None => return Ok(Json(TradeOrderResponse {
            success: false,
            message: format!("Unsupported broker: {}", broker_str),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        })),
    };

    let trade_id = Uuid::new_v4();
    let mut executed_price = Decimal::ZERO;
    let mut executed_quantity = Decimal::ZERO;

    // Execute or simulate
    if !simulation_mode {
        let (api_key, secret_key, passphrase) = if matches!(broker_type, BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain) {
            (String::new(), String::new(), None)
        } else {
            load_bot_credentials(app_state.cassandra.clone(), &bot_row).await?
        };

        let broker_config = BrokerConfig { broker_type: broker_type.clone(), api_key, secret_key, passphrase, is_testnet: false };
        if let Err(e) = BrokerFactory::validate_config(&broker_config) {
            return Ok(Json(TradeOrderResponse {
                success: false,
                message: format!("Invalid broker configuration: {}", e),
                trade_id: None,
                executed_price: None,
                executed_quantity: None,
            }));
        }

        match BrokerFactory::create_broker(broker_config) {
            Ok(broker) => {
                let market_data = broker
                    .get_market_data(&symbol)
                    .await
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
                let notional = request.quantity * market_data.price;
                let risk_service = RiskService::new(app_state.cassandra.clone());
                match risk_service
                    .check_pre_trade(
                        bot_row.org_id,
                        bot_row.user_id,
                        Some(bot_row.id),
                        bot_row.strategy_id,
                        request.quantity,
                        Some(notional),
                        bot_row.leverage,
                        bot_row.margin_type.as_deref(),
                    )
                    .await
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?
                {
                    RiskDecision::Allow => {}
                    RiskDecision::Deny { reason } => {
                        return Ok(Json(TradeOrderResponse {
                            success: false,
                            message: format!("Risk check failed: {}", reason),
                            trade_id: None,
                            executed_price: None,
                            executed_quantity: None,
                        }));
                    }
                }

                let order_request = OrderRequest {
                    symbol: symbol.clone(),
                    side: OrderSide::Sell,
                    order_type: OrderType::Market,
                    quantity: request.quantity,
                    price: None,
                    stop_price: None,
                    time_in_force: None,
                    leverage: None,
                };
                match broker.place_order(order_request).await {
                    Ok(order_response) => {
                        executed_price = order_response.price;
                        executed_quantity = order_response.filled_quantity;
                        let lifecycle = OrderLifecycleService::new();
                        let _ = lifecycle
                            .record_event(
                                bot_row.user_id,
                                bot_row.org_id,
                                &order_response.id,
                                &format!("{:?}", order_response.status).to_lowercase(),
                                None,
                                json!({ "bot_id": bot_row.id.to_string(), "symbol": symbol }),
                            )
                            .await;
                    },
                    Err(e) => {
                        let lifecycle = OrderLifecycleService::new();
                        let _ = lifecycle
                            .record_event(
                                bot_row.user_id,
                                bot_row.org_id,
                                "unknown",
                                "rejected",
                                Some(&e.to_string()),
                                json!({ "bot_id": bot_row.id.to_string(), "symbol": symbol }),
                            )
                            .await;
                        return Ok(Json(TradeOrderResponse {
                            success: false,
                            message: format!("Failed to execute sell order: {}", e),
                            trade_id: None,
                            executed_price: None,
                            executed_quantity: None,
                        }));
                    }
                }
            },
            Err(e) => return Ok(Json(TradeOrderResponse {
                success: false,
                message: format!("Failed to create broker: {}", e),
                trade_id: None,
                executed_price: None,
                executed_quantity: None,
            })),
        }
    } else {
        executed_price = get_current_market_price(&symbol).await.unwrap_or(Decimal::new(50000, 0));
        executed_quantity = request.quantity;
    }

    let total_amount = executed_price * executed_quantity;

    // Compute P&L using metrics table
    let select_avg_q = r#"SELECT max_profit, max_loss, total_profit_loss FROM bot_performance_metrics WHERE bot_id = ?"#;
    let avg_rows: Vec<MetricsRow> = app_state.cassandra
        .execute_typed(select_avg_q, (request.bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    let avg_buy_price = if let Some(mrow) = avg_rows.into_iter().next() {
        let total_profit_loss = mrow.total_profit_loss.unwrap_or_else(|| "0".to_string());
        let total_trades = 1_i64; // fallback

        let total_profit = Decimal::from_str(&total_profit_loss).unwrap_or(Decimal::ZERO);
        if total_trades == 0 {
            executed_price
        } else {
            total_profit / Decimal::from_i64(total_trades).unwrap_or(Decimal::ONE)
        }
    } else {
        executed_price
    };

    let gross_profit_loss = (executed_price - avg_buy_price) * executed_quantity;
    let (fee_rate, slippage_rate) = fee_profile_for_broker(&broker_type);
    let fee_cost = total_amount * fee_rate;
    let slippage_cost = total_amount * slippage_rate;
    let profit_loss = gross_profit_loss - fee_cost - slippage_cost;

    let insert_trade_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    app_state.cassandra
        .execute_rows(
            insert_trade_q,
            (
                request.bot_id,
                Utc::now().timestamp_millis(),
                trade_id,
                "SELL",
                to_cassandra_decimal(&executed_quantity).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&executed_price).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&total_amount).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&profit_loss).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let risk_service = RiskService::new(app_state.cassandra.clone());
    let _ = risk_service
        .record_daily_trade(bot_row.org_id, bot_row.user_id, "user", bot_row.user_id, total_amount, profit_loss)
        .await;
    let _ = risk_service
        .record_daily_trade(bot_row.org_id, bot_row.user_id, "bot", bot_row.id, total_amount, profit_loss)
        .await;
    if let Some(strategy_id) = bot_row.strategy_id {
        let _ = risk_service
            .record_daily_trade(bot_row.org_id, bot_row.user_id, "strategy", strategy_id, total_amount, profit_loss)
            .await;
    }

    // Update counters
    let is_winning_trade = profit_loss > Decimal::ZERO;
    let update_counters_q = r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1, winning_trades = winning_trades + ? WHERE bot_id = ?"#;
    app_state.cassandra
        .execute_rows(update_counters_q, (if is_winning_trade {1_i64} else {0_i64}, request.bot_id), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    // Update metrics (read-modify-write)
    let select_metrics_q = r#"SELECT max_profit, max_loss, total_profit_loss FROM bot_performance_metrics WHERE bot_id = ?"#;
    let metrics_rows: Vec<MetricsRow> = app_state.cassandra
        .execute_typed(select_metrics_q, (request.bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    if let Some(mrow) = metrics_rows.into_iter().next() {
        let prev_max = Decimal::from_str(mrow.max_profit.as_deref().unwrap_or("0")).unwrap_or(Decimal::ZERO);
        let prev_min = Decimal::from_str(mrow.max_loss.as_deref().unwrap_or("0")).unwrap_or(Decimal::ZERO);
        let total_profit = Decimal::from_str(mrow.total_profit_loss.as_deref().unwrap_or("0")).unwrap_or(Decimal::ZERO);

        let max_profit_new = prev_max.max(profit_loss);
        let max_loss_new = prev_min.min(profit_loss);
        let total_profit_new = total_profit + profit_loss;

        let update_metrics_q = r#"UPDATE bot_performance_metrics SET total_profit_loss = ?, max_profit = ?, max_loss = ? WHERE bot_id = ?"#;
        app_state.cassandra
            .execute_rows(
                update_metrics_q,
                (
                    to_cassandra_decimal(&total_profit_new).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                    to_cassandra_decimal(&max_profit_new).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                    to_cassandra_decimal(&max_loss_new).map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                    request.bot_id,
                ),
                Consistency::Quorum,
            )
            .await
            .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
    }

    lead_scoring::track_user_event_best_effort(
        &app_state,
        bot_row.user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "trade_executed",
    )
    .await;

    Ok(Json(TradeOrderResponse {
        success: true,
        message: if simulation_mode {
            format!("Simulated sell order executed. Net P&L after fees/slippage: {:.4}", profit_loss)
        } else {
            format!("Sell order executed successfully. Net P&L after fees/slippage: {:.4}", profit_loss)
        },
        trade_id: Some(trade_id),
        executed_price: Some(executed_price),
        executed_quantity: Some(executed_quantity),
    }))
}

#[derive(Deserialize)]
pub struct HistoryQuery {
    pub limit: Option<i64>,
}

pub async fn get_trading_history(
    axum::extract::State(app_state): axum::extract::State<AppState>,
    Extension(claims): Extension<Claims>,
    Path(bot_id): Path<Uuid>,
    AxumQuery(params): AxumQuery<HistoryQuery>,
) -> Result<Json<Vec<TradingHistory>>, AxumStatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| AxumStatusCode::UNAUTHORIZED)?;
    let owner_rows: Vec<BotOwnerOnlyRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
    let owner = owner_rows
        .into_iter()
        .next()
        .ok_or(AxumStatusCode::NOT_FOUND)?;
    if owner.user_id != requester_id && !is_admin_tier(&claims.tier) {
        return Err(AxumStatusCode::FORBIDDEN);
    }

    let limit = params.limit.unwrap_or(100).min(1000);

    let query = r#"
        SELECT bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss
        FROM trading_history
        WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<CassandraTradingHistoryRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id, limit), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let history = rows
        .into_iter()
        .map(|row| TradingHistory {
            id: row.trade_id,
            bot_id: row.bot_id,
            order_type: row.order_type,
            quantity: Decimal::from_str(&row.quantity).unwrap_or(Decimal::ZERO),
            price: Decimal::from_str(&row.price).unwrap_or(Decimal::ZERO),
            total_amount: Decimal::from_str(&row.total_amount).unwrap_or(Decimal::ZERO),
            profit_loss: row
                .profit_loss
                .as_deref()
                .and_then(|v| Decimal::from_str(v).ok()),
            timestamp: DateTime::from_timestamp_millis(row.timestamp).unwrap_or_else(Utc::now),
        })
        .collect();

    Ok(Json(history))
}

// Mock price
async fn get_current_market_price(symbol: &str) -> Result<Decimal, Box<dyn std::error::Error>> {
    let price = match symbol {
        "BTCUSDT" => 45000.0 + (rand::random::<f64>() - 0.5) * 1000.0,
        "ETHUSDT" => 3000.0 + (rand::random::<f64>() - 0.5) * 200.0,
        "SOLUSDT" => 100.0 + (rand::random::<f64>() - 0.5) * 10.0,
        "DOGEUSDT" => 0.08 + (rand::random::<f64>() - 0.5) * 0.01,
        _ => 1.0,
    };
    Ok(Decimal::from_str(&price.to_string()).unwrap_or(Decimal::ONE))
}

fn dec_to_f64(d: &rust_decimal::Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}
fn dec_to_string(d: &rust_decimal::Decimal) -> String {
    d.to_string()
}
