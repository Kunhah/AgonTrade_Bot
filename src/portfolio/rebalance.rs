//! Dynamic portfolio rebalance engine.
//!
//! Plans hold target weights across multiple symbols on a single broker. The
//! scheduler (or a manual API trigger) values the user's holdings, computes
//! drift versus targets, and emits market orders through the bot's broker
//! credentials when any leg has drifted past `drift_threshold`. Spot brokers
//! only — futures/perp rebalancing is intentionally out of scope for v1.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use serde_json::json;
use uuid::Uuid;

use crate::brokers::factory::{BrokerConfig, BrokerFactory};
use crate::brokers::traits::{
    AccountBalance, Broker, BrokerType, ContractType, OrderRequest, OrderResponse, OrderSide,
    OrderType, TimeInForce,
};
use crate::database::cassandra::CassandraClient;
use crate::database::cassandra_helpers::{
    from_cassandra_decimal, to_cassandra_decimal, RebalancePlanRow,
};
use crate::models::{
    RebalanceDriftEntry, RebalanceOrderOutcome, RebalanceOutcome, RebalancePlan, RebalanceTarget,
};
use crate::observability::OrderLifecycleService;
use crate::risk::{RiskDecision, RiskService};
use crate::security::crypto::decrypt_api_key;
use crate::security::vault::VaultService;

/// Tolerance applied when validating that a target weight set sums to 1.0.
pub const WEIGHT_SUM_TOLERANCE: Decimal = Decimal::from_parts(1, 0, 0, false, 4); // 0.0001

/// Decode `RebalancePlanRow` into the strongly-typed `RebalancePlan`.
pub fn plan_from_row(row: RebalancePlanRow) -> Result<RebalancePlan> {
    let targets: Vec<RebalanceTarget> = serde_json::from_str(&row.targets)
        .map_err(|e| anyhow!("invalid targets JSON in rebalance plan {}: {}", row.plan_id, e))?;
    Ok(RebalancePlan {
        user_id: row.user_id,
        plan_id: row.plan_id,
        bot_id: row.bot_id,
        name: row.name,
        quote_asset: row.quote_asset,
        targets,
        drift_threshold: from_cassandra_decimal(row.drift_threshold)?,
        min_trade_value: from_cassandra_decimal(row.min_trade_value)?,
        cooldown_seconds: row.cooldown_seconds,
        is_active: row.is_active,
        last_rebalanced_at: row
            .last_rebalanced_at
            .map(|t| t.0)
            .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis),
        last_check_at: row
            .last_check_at
            .map(|t| t.0)
            .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis),
        last_error: row.last_error,
        created_at: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(row.created_at.0)
            .ok_or_else(|| anyhow!("invalid created_at on rebalance plan"))?,
        updated_at: row
            .updated_at
            .map(|t| t.0)
            .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis),
    })
}

/// Validate target weight set: each weight in [0,1], sum ≈ 1.0, no duplicate
/// symbols, no empty list, and every non-cash symbol must pair with the plan's
/// quote asset (or use one of the standard `BASE/QUOTE`, `BASE-QUOTE`,
/// `BASE_QUOTE` separators).
pub fn validate_targets(targets: &[RebalanceTarget], quote_asset: &str) -> Result<()> {
    if targets.is_empty() {
        return Err(anyhow!("targets must contain at least one entry"));
    }
    let mut seen = std::collections::HashSet::new();
    let mut sum = Decimal::ZERO;
    for t in targets {
        let upper = t.symbol.trim().to_uppercase();
        if upper.is_empty() {
            return Err(anyhow!("target symbol cannot be empty"));
        }
        if !seen.insert(upper.clone()) {
            return Err(anyhow!("duplicate target symbol: {}", t.symbol));
        }
        if t.weight < Decimal::ZERO || t.weight > Decimal::ONE {
            return Err(anyhow!(
                "target {} weight {} out of [0,1]",
                t.symbol,
                t.weight
            ));
        }
        if upper != quote_asset.to_uppercase() && base_for_symbol(&upper, quote_asset).is_none() {
            return Err(anyhow!(
                "symbol {} does not pair with quote asset {}",
                t.symbol,
                quote_asset
            ));
        }
        sum += t.weight;
    }
    let diff = (sum - Decimal::ONE).abs();
    if diff > WEIGHT_SUM_TOLERANCE {
        return Err(anyhow!("target weights sum to {}, expected ~1.0", sum));
    }
    Ok(())
}

/// Strip the quote-asset suffix (or split on a delimiter) to get the base
/// asset for `symbol`. Returns `None` when the symbol doesn't pair with the
/// configured quote asset.
fn base_for_symbol(symbol: &str, quote_asset: &str) -> Option<String> {
    let upper = symbol.trim().to_uppercase();
    let quote_upper = quote_asset.trim().to_uppercase();
    for delimiter in ['-', '/', '_'] {
        if let Some((base, quote)) = upper.split_once(delimiter) {
            if quote == quote_upper {
                return Some(base.to_string());
            } else {
                return None;
            }
        }
    }
    if upper.len() > quote_upper.len() && upper.ends_with(quote_upper.as_str()) {
        Some(upper[..upper.len() - quote_upper.len()].to_string())
    } else {
        None
    }
}

fn balance_free_for_asset(balances: &[AccountBalance], asset: &str) -> Decimal {
    balances
        .iter()
        .find(|b| b.asset.eq_ignore_ascii_case(asset))
        .map(|b| b.free.max(Decimal::ZERO))
        .unwrap_or(Decimal::ZERO)
}

/// Per-symbol input to the pure planning function.
#[derive(Debug, Clone)]
pub struct LegSnapshot {
    pub symbol: String,
    /// Free quantity of the base asset (or quote balance for the cash leg).
    pub quantity: Decimal,
    /// Latest price in quote asset. `Decimal::ONE` for the cash leg.
    pub price: Decimal,
    /// `true` when this leg represents the cash/quote bucket (no trades).
    pub is_cash: bool,
}

#[derive(Debug, Clone)]
pub struct PlannedOrder {
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub notional: Decimal,
    pub price: Decimal,
}

#[derive(Debug)]
pub struct RebalancePlanResult {
    pub total_value: Decimal,
    pub drift: Vec<RebalanceDriftEntry>,
    pub max_abs_drift: Decimal,
    pub orders: Vec<PlannedOrder>,
}

/// Pure: compute drift entries and the orders needed to rebalance.
///
/// `force` skips the drift-threshold gate so manual API triggers can rebalance
/// even when no leg has drifted past the threshold (still respects
/// `min_trade_value`).
pub fn plan_rebalance(
    targets: &[RebalanceTarget],
    legs: &[LegSnapshot],
    drift_threshold: Decimal,
    min_trade_value: Decimal,
    force: bool,
) -> RebalancePlanResult {
    let total_value: Decimal = legs.iter().map(|l| l.quantity * l.price).sum();
    if total_value <= Decimal::ZERO {
        return RebalancePlanResult {
            total_value,
            drift: Vec::new(),
            max_abs_drift: Decimal::ZERO,
            orders: Vec::new(),
        };
    }

    let leg_by_symbol: HashMap<String, &LegSnapshot> = legs
        .iter()
        .map(|l| (l.symbol.to_uppercase(), l))
        .collect();

    let mut drift_entries = Vec::with_capacity(targets.len());
    let mut max_abs = Decimal::ZERO;
    for t in targets {
        let key = t.symbol.to_uppercase();
        let leg = leg_by_symbol.get(&key);
        let current_value = leg.map(|l| l.quantity * l.price).unwrap_or(Decimal::ZERO);
        let current_weight = current_value / total_value;
        let drift = current_weight - t.weight;
        if drift.abs() > max_abs {
            max_abs = drift.abs();
        }
        drift_entries.push(RebalanceDriftEntry {
            symbol: t.symbol.clone(),
            current_weight,
            target_weight: t.weight,
            drift,
        });
    }

    let mut orders = Vec::new();
    if force || max_abs >= drift_threshold {
        for t in targets {
            let key = t.symbol.to_uppercase();
            let Some(leg) = leg_by_symbol.get(&key) else {
                continue;
            };
            if leg.is_cash {
                continue;
            }
            if leg.price <= Decimal::ZERO {
                continue;
            }
            let target_value = total_value * t.weight;
            let current_value = leg.quantity * leg.price;
            let delta_value = target_value - current_value;
            if delta_value.abs() < min_trade_value {
                continue;
            }
            let (side, notional) = if delta_value > Decimal::ZERO {
                (OrderSide::Buy, delta_value)
            } else {
                (OrderSide::Sell, -delta_value)
            };
            let mut quantity = notional / leg.price;
            if matches!(side, OrderSide::Sell) {
                quantity = quantity.min(leg.quantity);
            }
            if quantity <= Decimal::ZERO {
                continue;
            }
            orders.push(PlannedOrder {
                symbol: t.symbol.clone(),
                side,
                quantity,
                notional,
                price: leg.price,
            });
        }
    }

    RebalancePlanResult {
        total_value,
        drift: drift_entries,
        max_abs_drift: max_abs,
        orders,
    }
}

#[derive(Debug, DeserializeRow)]
struct BotCredsRow {
    // user_id is selected for symmetry with `WHERE user_id = ? AND bot_id = ?`
    // but only ever used to assert ownership, hence the allow(dead_code).
    #[allow(dead_code)]
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub simulation_mode: bool,
    pub api_key_encrypted: Option<String>,
    pub secret_key_encrypted: Option<String>,
    pub passphrase_encrypted: Option<String>,
    pub credential_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
}

fn broker_type_from_str(broker: &str) -> Option<BrokerType> {
    match broker.to_lowercase().as_str() {
        "binance_spot" => Some(BrokerType::BinanceSpot),
        "coinbase" => Some(BrokerType::Coinbase),
        "kraken" => Some(BrokerType::Kraken),
        "kucoin" => Some(BrokerType::KuCoin),
        "coinex" => Some(BrokerType::CoinEx),
        "coinw" => Some(BrokerType::CoinW),
        "mexc" => Some(BrokerType::MEXC),
        "okx" => Some(BrokerType::OKX),
        _ => None,
    }
}

async fn load_bot_creds(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot_id: Uuid,
) -> Result<BotCredsRow> {
    let query = r#"
        SELECT user_id, bot_id, broker, simulation_mode,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
               credential_id, org_id, strategy_id
        FROM trading_bots WHERE user_id = ? AND bot_id = ?
    "#;
    let rows: Vec<BotCredsRow> = cassandra
        .execute_typed(query, (user_id, bot_id), Consistency::One)
        .await
        .map_err(|e| anyhow!("failed to load bot {}: {}", bot_id, e))?;
    rows.into_iter()
        .next()
        .ok_or_else(|| anyhow!("rebalance plan references unknown bot {}", bot_id))
}

async fn load_credentials(
    user_id: Uuid,
    bot: &BotCredsRow,
) -> Result<(String, String, Option<String>)> {
    if let Some(credential_id) = bot.credential_id {
        let vault = VaultService::new();
        let creds = vault
            .load_credentials(user_id, bot.org_id, credential_id, None)
            .await?;
        return Ok((creds.api_key, creds.secret_key, creds.passphrase));
    }

    // Inline keys: decrypt under the owner's per-tenant DEK (legacy fallback inside).
    let scope = crate::security::tenant_keys::KeyScope::for_owner(user_id, bot.org_id);
    let api_key = match bot.api_key_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc).await?,
        None => return Err(anyhow!("missing API key on bot {}", bot.bot_id)),
    };
    let secret_key = match bot.secret_key_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc).await?,
        None => return Err(anyhow!("missing secret key on bot {}", bot.bot_id)),
    };
    let passphrase = match bot.passphrase_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc).await.ok(),
        None => None,
    };
    Ok((api_key, secret_key, passphrase))
}

/// Result of attempting to rebalance one plan once.
#[derive(Debug)]
pub struct ExecutionReport {
    pub outcome: RebalanceOutcome,
    /// `true` when at least one order (real or simulated) was placed. Used by
    /// the scheduler to bump `last_rebalanced_at`.
    pub orders_attempted: bool,
}

/// End-to-end: load broker, snapshot balances/prices, plan, execute, and
/// return a structured outcome. Caller is responsible for persisting the
/// outcome to `rebalance_events` and updating plan timestamps.
pub async fn execute_rebalance(
    cassandra: Arc<CassandraClient>,
    plan: &RebalancePlan,
    force: bool,
) -> Result<ExecutionReport> {
    let bot = load_bot_creds(cassandra.as_ref(), plan.user_id, plan.bot_id).await?;
    let broker_type = broker_type_from_str(&bot.broker).ok_or_else(|| {
        anyhow!(
            "rebalance only supports spot brokers; bot {} uses {}",
            bot.bot_id,
            bot.broker
        )
    })?;
    let (api_key, secret_key, passphrase) = load_credentials(plan.user_id, &bot).await?;
    let broker = BrokerFactory::create_broker(BrokerConfig {
        broker_type: broker_type.clone(),
        api_key,
        secret_key,
        passphrase,
        is_testnet: false,
        onchain: None,
        gmx_chain_id: None,
    })
    .map_err(|e| anyhow!(e.to_string()))?;

    let balances = broker
        .get_balances()
        .await
        .map_err(|e| anyhow!("failed to load balances: {}", e))?;

    let mut legs = Vec::with_capacity(plan.targets.len());
    for t in &plan.targets {
        let upper = t.symbol.to_uppercase();
        if upper == plan.quote_asset.to_uppercase() {
            legs.push(LegSnapshot {
                symbol: upper,
                quantity: balance_free_for_asset(&balances, &plan.quote_asset),
                price: Decimal::ONE,
                is_cash: true,
            });
            continue;
        }
        let base = base_for_symbol(&upper, &plan.quote_asset).ok_or_else(|| {
            anyhow!(
                "symbol {} does not pair with quote {}",
                t.symbol,
                plan.quote_asset
            )
        })?;
        let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &t.symbol);
        let market = broker
            .get_market_data(&venue_symbol)
            .await
            .map_err(|e| anyhow!("failed to load price for {}: {}", t.symbol, e))?;
        legs.push(LegSnapshot {
            symbol: upper,
            quantity: balance_free_for_asset(&balances, &base),
            price: market.price,
            is_cash: false,
        });
    }

    let plan_result = plan_rebalance(
        &plan.targets,
        &legs,
        plan.drift_threshold,
        plan.min_trade_value,
        force,
    );

    let mut order_outcomes = Vec::with_capacity(plan_result.orders.len());
    let mut event_type = if plan_result.orders.is_empty() {
        if plan_result.total_value <= Decimal::ZERO {
            "skip_no_value"
        } else {
            "skip_no_drift"
        }
    } else if force {
        "manual"
    } else {
        "executed"
    };

    let risk_service = RiskService::new(cassandra.clone());
    let lifecycle = OrderLifecycleService::new();

    for order in &plan_result.orders {
        match place_order_with_guards(
            &risk_service,
            &lifecycle,
            &broker,
            &bot,
            plan.user_id,
            order,
            bot.simulation_mode,
        )
        .await
        {
            Ok(response) => {
                order_outcomes.push(RebalanceOrderOutcome {
                    symbol: order.symbol.clone(),
                    side: order_side_str(order.side).to_string(),
                    quantity: order.quantity,
                    price: response.price,
                    status: format!("{:?}", response.status).to_lowercase(),
                    broker_order_id: Some(response.id),
                    error: None,
                });
            }
            Err(err) => {
                event_type = "failed";
                order_outcomes.push(RebalanceOrderOutcome {
                    symbol: order.symbol.clone(),
                    side: order_side_str(order.side).to_string(),
                    quantity: order.quantity,
                    price: order.price,
                    status: "failed".to_string(),
                    broker_order_id: None,
                    error: Some(err.to_string()),
                });
            }
        }
    }

    Ok(ExecutionReport {
        orders_attempted: !plan_result.orders.is_empty(),
        outcome: RebalanceOutcome {
            plan_id: plan.plan_id,
            event_type: event_type.to_string(),
            total_value: plan_result.total_value,
            drift: plan_result.drift,
            orders: order_outcomes,
            error: None,
        },
    })
}

fn order_side_str(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

async fn place_order_with_guards(
    risk_service: &RiskService,
    lifecycle: &OrderLifecycleService,
    broker: &Arc<dyn Broker>,
    bot: &BotCredsRow,
    user_id: Uuid,
    order: &PlannedOrder,
    simulation_mode: bool,
) -> Result<OrderResponse> {
    match risk_service
        .check_pre_trade(
            bot.org_id,
            user_id,
            Some(bot.bot_id),
            bot.strategy_id,
            order.quantity,
            Some(order.notional),
            None,
            None,
        )
        .await?
    {
        RiskDecision::Allow => {}
        RiskDecision::Deny { reason } => {
            let _ = lifecycle
                .record_event(
                    user_id,
                    bot.org_id,
                    "pre_trade",
                    "rejected",
                    Some(&reason),
                    json!({
                        "bot_id": bot.bot_id.to_string(),
                        "symbol": order.symbol,
                        "source": "rebalance",
                    }),
                )
                .await;
            return Err(anyhow!("risk check failed: {}", reason));
        }
    }

    if simulation_mode {
        let _ = lifecycle
            .record_event(
                user_id,
                bot.org_id,
                "simulation",
                "filled",
                Some("simulation_mode"),
                json!({
                    "bot_id": bot.bot_id.to_string(),
                    "symbol": order.symbol,
                    "source": "rebalance",
                }),
            )
            .await;
        return Ok(OrderResponse {
            id: format!("simulation-{}", Uuid::new_v4()),
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: order.quantity,
            filled_quantity: order.quantity,
            price: order.price,
            quoted_price: Some(order.price),
            execution_fee_cost: None,
            network_cost: None,
            status: crate::brokers::traits::OrderStatus::Filled,
            created_at: chrono::Utc::now(),
        });
    }

    let request = OrderRequest {
        symbol: crate::brokers::canonical_broker_symbol(broker.get_type(), &order.symbol),
        side: order.side,
        order_type: OrderType::Market,
        quantity: order.quantity,
        price: None,
        stop_price: None,
        time_in_force: Some(TimeInForce::GTC),
        leverage: None,
        contract_type: ContractType::Spot,
        margin_mode: None,
        collateral: None,
        client_order_id: None,
        maker_first: false,
    };
    let response = broker
        .place_order(request)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;

    let _ = lifecycle
        .record_event(
            user_id,
            bot.org_id,
            &response.id,
            &format!("{:?}", response.status).to_lowercase(),
            None,
            json!({
                "bot_id": bot.bot_id.to_string(),
                "symbol": response.symbol,
                "side": format!("{:?}", response.side).to_lowercase(),
                "quantity": response.quantity.to_string(),
                "filled_quantity": response.filled_quantity.to_string(),
                "source": "rebalance",
            }),
        )
        .await;

    Ok(response)
}

/// Persist the outcome of a rebalance attempt and update the plan's
/// last_check_at / last_rebalanced_at / last_error fields.
pub async fn persist_outcome(
    cassandra: &CassandraClient,
    plan: &RebalancePlan,
    report: &ExecutionReport,
) -> Result<()> {
    let now = chrono::Utc::now().timestamp_millis();
    let event_id = Uuid::new_v4();
    let drift_json = serde_json::to_string(&report.outcome.drift)
        .map_err(|e| anyhow!("failed to serialize drift: {}", e))?;
    let orders_json = serde_json::to_string(&report.outcome.orders)
        .map_err(|e| anyhow!("failed to serialize orders: {}", e))?;
    let total_value_dec = to_cassandra_decimal(&report.outcome.total_value)
        .map_err(|e| anyhow!("failed to encode total_value: {}", e))?;

    let insert_event = r#"
        INSERT INTO rebalance_events (
            plan_id, created_at, event_id, user_id, event_type,
            total_value, drift, orders, error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    cassandra
        .execute_void(
            insert_event,
            (
                plan.plan_id,
                now,
                event_id,
                plan.user_id,
                report.outcome.event_type.as_str(),
                total_value_dec,
                drift_json,
                orders_json,
                report.outcome.error.clone(),
            ),
            Consistency::One,
        )
        .await
        .map_err(|e| anyhow!("failed to insert rebalance event: {}", e))?;

    let any_failed = report
        .outcome
        .orders
        .iter()
        .any(|o| o.status == "failed");
    let last_error = if any_failed {
        report
            .outcome
            .orders
            .iter()
            .find_map(|o| o.error.clone())
    } else {
        None
    };

    let last_rebalanced_at = if report.orders_attempted {
        Some(now)
    } else {
        plan.last_rebalanced_at.map(|dt| dt.timestamp_millis())
    };

    let update_plan = r#"
        UPDATE rebalance_plans SET
            last_check_at = ?,
            last_rebalanced_at = ?,
            last_error = ?,
            updated_at = ?
        WHERE user_id = ? AND plan_id = ?
    "#;
    cassandra
        .execute_void(
            update_plan,
            (
                now,
                last_rebalanced_at,
                last_error,
                now,
                plan.user_id,
                plan.plan_id,
            ),
            Consistency::One,
        )
        .await
        .map_err(|e| anyhow!("failed to update rebalance plan timestamps: {}", e))?;
    Ok(())
}

/// Record a pre-execution failure (e.g. broker unreachable) without an event.
pub async fn record_plan_error(
    cassandra: &CassandraClient,
    plan: &RebalancePlan,
    error: &str,
) -> Result<()> {
    let now = chrono::Utc::now().timestamp_millis();
    let event_id = Uuid::new_v4();
    let zero =
        to_cassandra_decimal(&Decimal::ZERO).map_err(|e| anyhow!("encode zero: {}", e))?;
    let insert_event = r#"
        INSERT INTO rebalance_events (
            plan_id, created_at, event_id, user_id, event_type,
            total_value, drift, orders, error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    let _ = cassandra
        .execute_void(
            insert_event,
            (
                plan.plan_id,
                now,
                event_id,
                plan.user_id,
                "failed",
                zero,
                "[]".to_string(),
                "[]".to_string(),
                Some(error.to_string()),
            ),
            Consistency::One,
        )
        .await;
    let update_plan = r#"
        UPDATE rebalance_plans SET
            last_check_at = ?,
            last_error = ?,
            updated_at = ?
        WHERE user_id = ? AND plan_id = ?
    "#;
    let _ = cassandra
        .execute_void(
            update_plan,
            (
                now,
                Some(error.to_string()),
                now,
                plan.user_id,
                plan.plan_id,
            ),
            Consistency::One,
        )
        .await;
    Ok(())
}

/// Whether the plan can be auto-rebalanced now (cooldown elapsed).
pub fn cooldown_elapsed(plan: &RebalancePlan, now_ms: i64) -> bool {
    let cooldown_ms = (plan.cooldown_seconds.max(0) as i64) * 1_000;
    match plan.last_rebalanced_at {
        Some(last) => now_ms - last.timestamp_millis() >= cooldown_ms,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn target(symbol: &str, weight: &str) -> RebalanceTarget {
        RebalanceTarget {
            symbol: symbol.to_string(),
            weight: Decimal::from_str(weight).unwrap(),
        }
    }

    fn leg(symbol: &str, qty: &str, price: &str, is_cash: bool) -> LegSnapshot {
        LegSnapshot {
            symbol: symbol.to_string(),
            quantity: Decimal::from_str(qty).unwrap(),
            price: Decimal::from_str(price).unwrap(),
            is_cash,
        }
    }

    fn dec(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn validate_targets_sum_to_one() {
        let ok = vec![target("BTCUSDT", "0.5"), target("ETHUSDT", "0.5")];
        assert!(validate_targets(&ok, "USDT").is_ok());

        let bad = vec![target("BTCUSDT", "0.6"), target("ETHUSDT", "0.5")];
        assert!(validate_targets(&bad, "USDT").is_err());
    }

    #[test]
    fn validate_targets_rejects_duplicates_and_bad_pairs() {
        let dup = vec![target("BTCUSDT", "0.5"), target("BTCUSDT", "0.5")];
        assert!(validate_targets(&dup, "USDT").is_err());

        let mismatch = vec![target("BTCEUR", "0.5"), target("ETHUSDT", "0.5")];
        assert!(validate_targets(&mismatch, "USDT").is_err());
    }

    #[test]
    fn validate_targets_accepts_cash_leg() {
        let ok = vec![
            target("BTCUSDT", "0.5"),
            target("ETHUSDT", "0.3"),
            target("USDT", "0.2"),
        ];
        assert!(validate_targets(&ok, "USDT").is_ok());
    }

    #[test]
    fn validate_targets_supports_separators() {
        let ok = vec![target("BTC-USDT", "0.5"), target("ETH/USDT", "0.5")];
        assert!(validate_targets(&ok, "USDT").is_ok());
    }

    #[test]
    fn drift_below_threshold_emits_no_orders() {
        let targets = vec![target("BTCUSDT", "0.5"), target("ETHUSDT", "0.5")];
        // 50/50 holdings priced 1:1 → drift = 0.
        let legs = vec![
            leg("BTCUSDT", "10", "1", false),
            leg("ETHUSDT", "10", "1", false),
        ];
        let plan = plan_rebalance(&targets, &legs, dec("0.05"), dec("1"), false);
        assert!(plan.orders.is_empty());
        assert_eq!(plan.total_value, dec("20"));
    }

    #[test]
    fn drift_above_threshold_emits_buy_and_sell() {
        let targets = vec![target("BTCUSDT", "0.5"), target("ETHUSDT", "0.5")];
        // BTC drifted up to 80%, ETH down to 20%. Total value = 100.
        let legs = vec![
            leg("BTCUSDT", "80", "1", false),
            leg("ETHUSDT", "20", "1", false),
        ];
        let plan = plan_rebalance(&targets, &legs, dec("0.05"), dec("1"), false);
        assert_eq!(plan.orders.len(), 2);

        let btc = plan
            .orders
            .iter()
            .find(|o| o.symbol == "BTCUSDT")
            .expect("btc order");
        assert!(matches!(btc.side, OrderSide::Sell));
        assert_eq!(btc.quantity, dec("30"));

        let eth = plan
            .orders
            .iter()
            .find(|o| o.symbol == "ETHUSDT")
            .expect("eth order");
        assert!(matches!(eth.side, OrderSide::Buy));
        assert_eq!(eth.quantity, dec("30"));
    }

    #[test]
    fn min_trade_value_skips_small_orders() {
        let targets = vec![target("BTCUSDT", "0.5"), target("ETHUSDT", "0.5")];
        // Tiny drift: 51/49 of total 100. Delta = 1 USDT per leg.
        let legs = vec![
            leg("BTCUSDT", "51", "1", false),
            leg("ETHUSDT", "49", "1", false),
        ];
        // drift_threshold low enough to trigger, but min_trade_value 5 skips.
        let plan = plan_rebalance(&targets, &legs, dec("0.005"), dec("5"), false);
        assert!(plan.orders.is_empty());
    }

    #[test]
    fn force_bypasses_drift_threshold() {
        let targets = vec![target("BTCUSDT", "0.5"), target("ETHUSDT", "0.5")];
        // Tiny drift below threshold.
        let legs = vec![
            leg("BTCUSDT", "51", "1", false),
            leg("ETHUSDT", "49", "1", false),
        ];
        let unforced = plan_rebalance(&targets, &legs, dec("0.05"), dec("0.5"), false);
        assert!(unforced.orders.is_empty());

        let forced = plan_rebalance(&targets, &legs, dec("0.05"), dec("0.5"), true);
        assert_eq!(forced.orders.len(), 2);
    }

    #[test]
    fn cash_leg_is_never_traded() {
        let targets = vec![
            target("BTCUSDT", "0.6"),
            target("USDT", "0.4"),
        ];
        // BTC 80%, cash 20% → BTC overweight 20pp, cash underweight 20pp.
        let legs = vec![
            leg("BTCUSDT", "80", "1", false),
            leg("USDT", "20", "1", true),
        ];
        let plan = plan_rebalance(&targets, &legs, dec("0.05"), dec("1"), false);
        assert_eq!(plan.orders.len(), 1);
        let btc = &plan.orders[0];
        assert_eq!(btc.symbol, "BTCUSDT");
        assert!(matches!(btc.side, OrderSide::Sell));
        // Sell 20 BTC to bring it from 80 → 60.
        assert_eq!(btc.quantity, dec("20"));
    }

    #[test]
    fn empty_portfolio_emits_nothing() {
        let targets = vec![target("BTCUSDT", "1.0")];
        let legs = vec![leg("BTCUSDT", "0", "30000", false)];
        let plan = plan_rebalance(&targets, &legs, dec("0.05"), dec("1"), true);
        assert!(plan.orders.is_empty());
        assert_eq!(plan.total_value, Decimal::ZERO);
    }

    #[test]
    fn cooldown_elapsed_when_no_prior_rebalance() {
        let plan = RebalancePlan {
            user_id: Uuid::nil(),
            plan_id: Uuid::nil(),
            bot_id: Uuid::nil(),
            name: "test".into(),
            quote_asset: "USDT".into(),
            targets: vec![],
            drift_threshold: dec("0.05"),
            min_trade_value: dec("1"),
            cooldown_seconds: 300,
            is_active: true,
            last_rebalanced_at: None,
            last_check_at: None,
            last_error: None,
            created_at: chrono::Utc::now(),
            updated_at: None,
        };
        assert!(cooldown_elapsed(&plan, chrono::Utc::now().timestamp_millis()));
    }
}
