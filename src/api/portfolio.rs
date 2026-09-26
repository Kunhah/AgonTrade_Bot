use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;
use serde_json::{json, Value};
use uuid::Uuid;

use std::collections::{HashMap, HashSet};

use crate::api::AppState;
use crate::brokers::{
    factory::{BrokerConfig, BrokerFactory},
    fee_schedules::parse_broker_type,
    traits::BrokerType,
};
use crate::database::cassandra_helpers::{
    from_cassandra_decimal, to_cassandra_decimal, PortfolioHoldingOverrideRow, PortfolioHoldingRow,
    PortfolioOnChainInvestmentRow, PortfolioSourceRow,
};
use crate::models::{
    AddPortfolioSource, CloseOnChainInvestment, CreateOnChainInvestment, OnChainInvestment,
    OnChainInvestmentMetrics, OnChainInvestmentRiskSummary, OnChainInvestmentSummary,
    OnChainInvestmentsByChain, OnChainInvestmentsByProtocol, OnChainInvestmentsByType,
    PortfolioBySourceType, PortfolioHolding, PortfolioResponse, PortfolioSummary,
    SimulatePortfolioOpportunity, SyncResponse, UpdateHoldingOverride, UpdateOnChainInvestment,
    UpdatePortfolioSource,
};
use crate::portfolio::fetch_positions_from_source;
use crate::security::auth::UserInfo;

#[derive(scylla::SerializeRow)]
struct InsertOnChainInvestmentParams<'a> {
    user_id: Uuid,
    investment_id: Uuid,
    chain: &'a str,
    protocol_name: &'a str,
    investment_type: &'a str,
    protocol_position_id: Option<&'a str>,
    asset_symbol: &'a str,
    token_address: Option<&'a str>,
    amount: scylla::value::CqlDecimal,
    amount_usd: scylla::value::CqlDecimal,
    current_value_usd: Option<scylla::value::CqlDecimal>,
    rewards_earned_usd: Option<scylla::value::CqlDecimal>,
    estimated_apy: Option<scylla::value::CqlDecimal>,
    collateral_usd: Option<scylla::value::CqlDecimal>,
    debt_usd: Option<scylla::value::CqlDecimal>,
    liquidation_threshold: Option<scylla::value::CqlDecimal>,
    liquidation_price_usd: Option<scylla::value::CqlDecimal>,
    health_factor: Option<scylla::value::CqlDecimal>,
    status: &'a str,
    wallet_address: Option<&'a str>,
    tx_hash: Option<&'a str>,
    notes: Option<&'a str>,
    created_at: CqlTimestamp,
    updated_at: Option<CqlTimestamp>,
}

#[derive(scylla::SerializeRow)]
struct InsertHoldingParams<'a> {
    user_id: Uuid,
    holding_id: Uuid,
    source_type: &'a str,
    source_id: &'a str,
    chain: &'a str,
    symbol: &'a str,
    token_address: Option<&'a str>,
    quantity: scylla::value::CqlDecimal,
    average_buy_price: scylla::value::CqlDecimal,
    current_price: scylla::value::CqlDecimal,
    total_value_usd: scylla::value::CqlDecimal,
    unrealized_pnl: scylla::value::CqlDecimal,
    unrealized_pnl_percentage: scylla::value::CqlDecimal,
    realized_pnl: scylla::value::CqlDecimal,
    wallet_address: Option<&'a str>,
    exchange_name: Option<&'a str>,
    protocol_name: Option<&'a str>,
    last_synced_at: CqlTimestamp,
    created_at: CqlTimestamp,
    updated_at: Option<CqlTimestamp>,
}

fn holding_key(source_type: &str, source_id: &str, symbol: &str) -> String {
    format!(
        "{}|{}|{}",
        source_type.to_lowercase(),
        source_id.to_lowercase(),
        symbol.to_uppercase()
    )
}

fn is_cex_broker_type(bt: &BrokerType) -> bool {
    matches!(
        bt,
        BrokerType::BinanceSpot
            | BrokerType::BinanceFutures
            | BrokerType::Coinbase
            | BrokerType::Kraken
            | BrokerType::KuCoin
            | BrokerType::CoinEx
            | BrokerType::CoinW
            | BrokerType::MEXC
            | BrokerType::OKX
            | BrokerType::Bybit
    )
}

fn requires_passphrase(bt: &BrokerType) -> bool {
    matches!(
        bt,
        BrokerType::Coinbase | BrokerType::KuCoin | BrokerType::OKX
    )
}

fn stablecoin_price_usd(symbol: &str) -> Option<Decimal> {
    let s = symbol.to_uppercase();
    matches!(
        s.as_str(),
        "USDT" | "USDC" | "BUSD" | "DAI" | "TUSD" | "USD" | "USDP" | "FDUSD"
    )
    .then_some(Decimal::ONE)
}

/// Portfolio-source credentials must never be stored as plaintext.  We keep
/// the existing Cassandra columns for backwards compatibility, but new values
/// are envelope-encrypted under the owner's tenant DEK (the same KMS path used
/// for inline bot credentials).
async fn encrypt_source_secret(user_id: Uuid, value: &str) -> Result<String, StatusCode> {
    crate::security::tenant_keys::tenant_encrypt_default(
        crate::security::tenant_keys::KeyScope::for_owner(user_id, None),
        value,
    )
    .await
    .map_err(|err| {
        tracing::error!(%user_id, error = ?err, "failed to encrypt portfolio source credential");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

async fn decrypt_source_secret(user_id: Uuid, value: &str) -> Result<String, anyhow::Error> {
    crate::security::tenant_keys::tenant_decrypt_default(
        crate::security::tenant_keys::KeyScope::for_owner(user_id, None),
        value,
    )
    .await
}

fn ratio_percentage(numerator: Decimal, denominator: Decimal) -> Option<Decimal> {
    if denominator > Decimal::ZERO {
        Some((numerator / denominator) * Decimal::new(100, 0))
    } else {
        None
    }
}

fn onchain_position_key(
    chain: &str,
    protocol: &str,
    position_id: &str,
    asset_symbol: &str,
) -> String {
    format!(
        "{}|{}|{}|{}",
        chain.to_lowercase(),
        protocol.to_lowercase(),
        position_id.to_lowercase(),
        asset_symbol.to_lowercase()
    )
}

fn compute_onchain_metrics(
    amount_usd: Decimal,
    current_value_usd: Decimal,
    rewards_earned_usd: Decimal,
    estimated_apy: Option<Decimal>,
    collateral_usd: Option<Decimal>,
    debt_usd: Option<Decimal>,
    liquidation_threshold: Option<Decimal>,
    health_factor: Option<Decimal>,
) -> OnChainInvestmentMetrics {
    let net_value_usd = current_value_usd + rewards_earned_usd;
    let yield_usd = net_value_usd - amount_usd;
    let yield_percentage = ratio_percentage(yield_usd, amount_usd).unwrap_or(Decimal::ZERO);

    let current_ltv_percentage = match (debt_usd, collateral_usd) {
        (Some(debt), Some(collateral)) if collateral > Decimal::ZERO => {
            ratio_percentage(debt, collateral)
        }
        _ => None,
    };

    let liquidation_proximity_percentage = match (current_ltv_percentage, liquidation_threshold) {
        (Some(current_ltv), Some(threshold)) if threshold > Decimal::ZERO => {
            ratio_percentage(current_ltv, threshold)
        }
        _ => None,
    };

    let liquidation_distance_percentage = match (liquidation_threshold, current_ltv_percentage) {
        (Some(threshold), Some(current_ltv)) => Some(threshold - current_ltv),
        _ => None,
    };

    let leverage_ratio = match (debt_usd, collateral_usd) {
        (Some(debt), Some(collateral)) if collateral > Decimal::ZERO => Some(debt / collateral),
        _ => None,
    };

    let liquidation_risk_component = liquidation_proximity_percentage
        .unwrap_or(Decimal::ZERO)
        .min(Decimal::new(100, 0));
    let health_factor_risk_component = health_factor
        .map(|hf| (Decimal::new(2, 0) - hf).max(Decimal::ZERO) * Decimal::new(50, 0))
        .unwrap_or(Decimal::ZERO)
        .min(Decimal::new(100, 0));
    let leverage_risk_component = leverage_ratio
        .map(|ratio| (ratio * Decimal::new(80, 0)).min(Decimal::new(100, 0)))
        .unwrap_or(Decimal::ZERO);
    let apy_risk_component = estimated_apy
        .map(|apy| (apy / Decimal::new(2, 0)).min(Decimal::new(100, 0)))
        .unwrap_or(Decimal::ZERO);

    let risk_score = ((liquidation_risk_component
        + health_factor_risk_component
        + leverage_risk_component
        + apy_risk_component)
        / Decimal::new(4, 0))
    .min(Decimal::new(100, 0));

    let is_near_liquidation = liquidation_proximity_percentage
        .map(|p| p >= Decimal::new(85, 0))
        .unwrap_or(false)
        || health_factor
            .map(|hf| hf <= Decimal::new(11, 1))
            .unwrap_or(false);

    let risk_level = if risk_score >= Decimal::new(80, 0) {
        "critical"
    } else if risk_score >= Decimal::new(60, 0) {
        "high"
    } else if risk_score >= Decimal::new(35, 0) {
        "medium"
    } else {
        "low"
    }
    .to_string();

    OnChainInvestmentMetrics {
        net_value_usd,
        yield_usd,
        yield_percentage,
        current_ltv_percentage,
        liquidation_distance_percentage,
        liquidation_proximity_percentage,
        leverage_ratio,
        risk_score,
        risk_level,
        is_near_liquidation,
    }
}

pub async fn get_portfolio_summary(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<PortfolioSummary>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";

    let holdings: Vec<PortfolioHoldingRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let sources_query = "SELECT * FROM portfolio_sources WHERE user_id = ?";
    let sources: Vec<PortfolioSourceRow> = app_state
        .cassandra
        .execute_typed(sources_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let onchain_query = "SELECT * FROM portfolio_onchain_investments WHERE user_id = ?";
    let onchain_investments: Vec<PortfolioOnChainInvestmentRow> = app_state
        .cassandra
        .execute_typed(onchain_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut total_value = Decimal::ZERO;
    let mut total_unrealized_pnl = Decimal::ZERO;
    let mut total_realized_pnl = Decimal::ZERO;
    let mut latest_synced_at = None;
    let mut by_source: HashMap<String, (Decimal, Decimal, i32)> = HashMap::new();
    let mut holding_models = Vec::with_capacity(holdings.len());
    let holdings_count = holdings.len() as i32;

    for row in holdings {
        let value = from_cassandra_decimal(row.total_value_usd)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let unrealized = from_cassandra_decimal(row.unrealized_pnl)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let realized = from_cassandra_decimal(row.realized_pnl)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        total_value += value;
        total_unrealized_pnl += unrealized;
        total_realized_pnl += realized;

        let entry =
            by_source
                .entry(row.source_type.clone())
                .or_insert((Decimal::ZERO, Decimal::ZERO, 0));
        entry.0 += value;
        entry.1 += unrealized + realized;
        entry.2 += 1;

        if latest_synced_at.map_or(true, |ts: i64| row.last_synced_at.0 > ts) {
            latest_synced_at = Some(row.last_synced_at.0);
        }

        let quantity =
            from_cassandra_decimal(row.quantity).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let avg_price = from_cassandra_decimal(row.average_buy_price)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let current_price = from_cassandra_decimal(row.current_price)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let pnl_pct = from_cassandra_decimal(row.unrealized_pnl_percentage)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        holding_models.push(PortfolioHolding {
            user_id: row.user_id,
            source_type: row.source_type,
            source_id: row.source_id,
            token_symbol: row.symbol,
            chain: row.chain,
            quantity,
            average_buy_price: avg_price,
            current_price,
            value_usd: value,
            unrealized_pnl: unrealized,
            unrealized_pnl_percentage: pnl_pct,
            realized_pnl: realized,
            wallet_address: row.wallet_address,
            exchange_name: row.exchange_name,
            protocol_name: row.protocol_name,
            last_synced_at: DateTime::<Utc>::from_timestamp_millis(row.last_synced_at.0)
                .unwrap_or_else(Utc::now),
            updated_at: row
                .updated_at
                .map(|t| t.0)
                .and_then(DateTime::<Utc>::from_timestamp_millis)
                .unwrap_or_else(Utc::now),
        });
    }

    let mut onchain_total_invested_usd = Decimal::ZERO;
    let mut onchain_total_current_value_usd = Decimal::ZERO;
    let mut onchain_total_rewards_earned_usd = Decimal::ZERO;
    let mut onchain_total_yield_usd = Decimal::ZERO;
    let mut onchain_total_collateral_usd = Decimal::ZERO;
    let mut onchain_total_debt_usd = Decimal::ZERO;
    let mut onchain_total_apy_weighted = Decimal::ZERO;
    let mut onchain_total_apy_weight = Decimal::ZERO;
    let mut onchain_risk_score_sum = Decimal::ZERO;
    let mut onchain_high_risk_positions = 0;
    let mut onchain_near_liquidation_positions = 0;

    let mut onchain_by_chain: HashMap<String, (Decimal, i32)> = HashMap::new();
    let mut onchain_by_protocol: HashMap<String, (Decimal, Decimal, Decimal, Decimal, i32, i32)> =
        HashMap::new();
    let mut onchain_by_type: HashMap<String, (Decimal, Decimal, Decimal, i32)> = HashMap::new();

    for row in &onchain_investments {
        let amount_usd = from_cassandra_decimal(row.amount_usd.clone())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let current_value_usd = row
            .current_value_usd
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .unwrap_or(amount_usd);
        let rewards_earned_usd = row
            .rewards_earned_usd
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .unwrap_or(Decimal::ZERO);
        let estimated_apy = row
            .estimated_apy
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let collateral_usd = row
            .collateral_usd
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let debt_usd = row
            .debt_usd
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let liquidation_threshold = row
            .liquidation_threshold
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let health_factor = row
            .health_factor
            .clone()
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let metrics = compute_onchain_metrics(
            amount_usd,
            current_value_usd,
            rewards_earned_usd,
            estimated_apy,
            collateral_usd,
            debt_usd,
            liquidation_threshold,
            health_factor,
        );

        onchain_total_invested_usd += amount_usd;
        onchain_total_current_value_usd += current_value_usd;
        onchain_total_rewards_earned_usd += rewards_earned_usd;
        onchain_total_yield_usd += metrics.yield_usd;
        onchain_risk_score_sum += metrics.risk_score;

        if metrics.risk_score >= Decimal::new(60, 0) {
            onchain_high_risk_positions += 1;
        }
        if metrics.is_near_liquidation {
            onchain_near_liquidation_positions += 1;
        }

        if let Some(collateral) = collateral_usd {
            onchain_total_collateral_usd += collateral;
        }
        if let Some(debt) = debt_usd {
            onchain_total_debt_usd += debt;
        }
        if let Some(apy) = estimated_apy {
            onchain_total_apy_weighted += apy * amount_usd;
            onchain_total_apy_weight += amount_usd;
        }

        let chain_entry = onchain_by_chain
            .entry(row.chain.clone())
            .or_insert((Decimal::ZERO, 0));
        chain_entry.0 += amount_usd;
        chain_entry.1 += 1;

        let protocol_entry = onchain_by_protocol
            .entry(row.protocol_name.clone())
            .or_insert((
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
                Decimal::ZERO,
                0,
                0,
            ));
        protocol_entry.0 += amount_usd;
        protocol_entry.1 += current_value_usd;
        protocol_entry.2 += metrics.yield_usd;
        protocol_entry.3 += metrics.risk_score;
        protocol_entry.4 += 1;
        if metrics.is_near_liquidation {
            protocol_entry.5 += 1;
        }

        let type_entry = onchain_by_type
            .entry(row.investment_type.clone())
            .or_insert((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO, 0));
        type_entry.0 += amount_usd;
        type_entry.1 += current_value_usd;
        type_entry.2 += metrics.yield_usd;
        type_entry.3 += 1;
    }

    let onchain_by_chain_vec = onchain_by_chain
        .into_iter()
        .map(|(chain, (total, count))| OnChainInvestmentsByChain {
            chain,
            total_invested_usd: total,
            investments_count: count,
        })
        .collect();

    let onchain_by_protocol_vec = onchain_by_protocol
        .into_iter()
        .map(
            |(
                protocol_name,
                (total_invested, total_current, total_yield, risk_score_sum, count, near_liq),
            )| OnChainInvestmentsByProtocol {
                protocol_name,
                total_invested_usd: total_invested,
                total_current_value_usd: total_current,
                total_yield_usd: total_yield,
                average_risk_score: if count > 0 {
                    risk_score_sum / Decimal::from(count)
                } else {
                    Decimal::ZERO
                },
                near_liquidation_positions: near_liq,
                investments_count: count,
            },
        )
        .collect();

    let onchain_by_type_vec = onchain_by_type
        .into_iter()
        .map(
            |(investment_type, (total_invested, total_current, total_yield, count))| {
                OnChainInvestmentsByType {
                    investment_type,
                    total_invested_usd: total_invested,
                    total_current_value_usd: total_current,
                    total_yield_usd: total_yield,
                    investments_count: count,
                }
            },
        )
        .collect();

    holding_models.sort_by(|a, b| {
        b.value_usd
            .partial_cmp(&a.value_usd)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let top_holdings: Vec<PortfolioHolding> = holding_models.into_iter().take(5).collect();

    // The headline is deliberately a *unified* value: CEX holdings plus the
    // current value of DeFi positions.  The original implementation exposed
    // the two values side-by-side but excluded on-chain value from the total,
    // which made the dashboard materially misleading for multi-source users.
    total_value += onchain_total_current_value_usd;
    total_unrealized_pnl += onchain_total_yield_usd;
    if !onchain_investments.is_empty() {
        let entry =
            by_source
                .entry("onchain".to_string())
                .or_insert((Decimal::ZERO, Decimal::ZERO, 0));
        entry.0 += onchain_total_current_value_usd;
        entry.1 += onchain_total_yield_usd;
        entry.2 += onchain_investments.len() as i32;
    }
    let mut by_source_type = Vec::with_capacity(by_source.len());
    for (source_type, (value, pnl, count)) in by_source {
        by_source_type.push(PortfolioBySourceType {
            source_type,
            total_value_usd: value,
            total_pnl: pnl,
            holdings_count: count,
        });
    }
    let total_pnl = total_unrealized_pnl + total_realized_pnl;
    let total_pnl_percentage = if total_value > Decimal::ZERO {
        (total_pnl / total_value) * Decimal::new(100, 0)
    } else {
        Decimal::ZERO
    };

    let sources_count = sources.len() as i32;
    let last_synced_at = latest_synced_at
        .or_else(|| {
            sources
                .iter()
                .filter_map(|s| s.last_synced_at.map(|t| t.0))
                .max()
        })
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .unwrap_or_else(Utc::now);

    Ok(Json(PortfolioSummary {
        user_id,
        total_value_usd: total_value,
        total_unrealized_pnl,
        total_realized_pnl,
        total_pnl_percentage,
        pnl_is_complete: holdings_count == 0,
        holdings_count,
        sources_count,
        by_source_type,
        top_holdings,
        on_chain_investments: OnChainInvestmentSummary {
            total_invested_usd: onchain_total_invested_usd,
            total_current_value_usd: onchain_total_current_value_usd,
            total_rewards_earned_usd: onchain_total_rewards_earned_usd,
            total_yield_usd: onchain_total_yield_usd,
            total_yield_percentage: ratio_percentage(
                onchain_total_yield_usd,
                onchain_total_invested_usd,
            )
            .unwrap_or(Decimal::ZERO),
            investments_count: onchain_investments.len() as i32,
            risk: OnChainInvestmentRiskSummary {
                average_risk_score: if onchain_investments.is_empty() {
                    Decimal::ZERO
                } else {
                    onchain_risk_score_sum / Decimal::from(onchain_investments.len() as i32)
                },
                high_risk_positions: onchain_high_risk_positions,
                near_liquidation_positions: onchain_near_liquidation_positions,
                total_collateral_usd: onchain_total_collateral_usd,
                total_debt_usd: onchain_total_debt_usd,
                weighted_average_apy: if onchain_total_apy_weight > Decimal::ZERO {
                    onchain_total_apy_weighted / onchain_total_apy_weight
                } else {
                    Decimal::ZERO
                },
            },
            by_chain: onchain_by_chain_vec,
            by_protocol: onchain_by_protocol_vec,
            by_investment_type: onchain_by_type_vec,
        },
        last_synced_at,
    }))
}

/// Scan the currently synced portfolio for actionable, non-executing
/// opportunities.  These are deliberately portfolio-level recommendations
/// (risk, concentration, idle cash and DeFi health), not trade signals or an
/// invitation to place an order.
pub async fn scan_portfolio_opportunities(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Value>, StatusCode> {
    let Json(summary) = get_portfolio_summary(State(app_state), Extension(user)).await?;
    let mut opportunities = Vec::new();
    let total = summary.total_value_usd;

    if total <= Decimal::ZERO {
        opportunities.push(json!({
            "kind": "setup",
            "severity": "info",
            "title": "Sync a source before scanning",
            "detail": "No valued holdings are available yet. Add a read-only exchange or DeFi source, then sync it.",
        }));
    }

    for holding in &summary.top_holdings {
        let weight = if total > Decimal::ZERO {
            holding.value_usd / total
        } else {
            Decimal::ZERO
        };
        if weight >= Decimal::new(40, 2) {
            opportunities.push(json!({
                "kind": "concentration",
                "severity": if weight >= Decimal::new(60, 2) { "high" } else { "medium" },
                "asset": holding.token_symbol,
                "weight_pct": weight * Decimal::new(100, 0),
                "title": format!("{} is concentrated", holding.token_symbol),
                "detail": format!("It represents {:.1}% of the tracked portfolio. Review the position cap or use a rebalance plan before adding exposure.", weight * Decimal::new(100, 0)),
            }));
        }
        if stablecoin_price_usd(&holding.token_symbol).is_some() && weight >= Decimal::new(20, 2) {
            opportunities.push(json!({
                "kind": "idle_cash",
                "severity": "info",
                "asset": holding.token_symbol,
                "weight_pct": weight * Decimal::new(100, 0),
                "title": format!("{} is available as a reserve", holding.token_symbol),
                "detail": "Treat this as optional dry powder: compare a proposed allocation with your risk limits and rebalance targets before deploying it.",
            }));
        }
    }

    let risk = &summary.on_chain_investments.risk;
    if risk.near_liquidation_positions > 0 {
        opportunities.push(json!({
            "kind": "defi_health",
            "severity": "high",
            "title": "DeFi positions need attention",
            "detail": format!("{} tracked position(s) are near liquidation. Consider reducing debt or adding collateral; this scanner never executes that action.", risk.near_liquidation_positions),
        }));
    } else if risk.high_risk_positions > 0 {
        opportunities.push(json!({
            "kind": "defi_health",
            "severity": "medium",
            "title": "Review high-risk DeFi exposure",
            "detail": format!("{} tracked position(s) have elevated risk scores.", risk.high_risk_positions),
        }));
    }
    if !summary.pnl_is_complete {
        opportunities.push(json!({
            "kind": "data_quality",
            "severity": "info",
            "title": "CEX P&L is not yet cost-basis complete",
            "detail": "Opportunity ranking excludes exchange P&L until trade-history ingestion is available.",
        }));
    }

    Ok(Json(json!({
        "generated_at": Utc::now(),
        "execution": "none",
        "opportunities": opportunities,
    })))
}

/// Test a proposed reallocation without sending an order or assuming a price
/// return.  This is the safe first step for an opportunity surfaced by the
/// scanner: users see its impact on allocation and concentration only.
pub async fn simulate_portfolio_opportunity(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<SimulatePortfolioOpportunity>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let from = request.from_symbol.trim().to_uppercase();
    let to = request.to_symbol.trim().to_uppercase();
    if from.is_empty() || to.is_empty() || from == to || request.amount_usd <= Decimal::ZERO {
        return Err(StatusCode::BAD_REQUEST);
    }
    let rows: Vec<PortfolioHoldingRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_holdings WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut values: HashMap<String, Decimal> = HashMap::new();
    for row in rows {
        let value = from_cassandra_decimal(row.total_value_usd)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        *values.entry(row.symbol.to_uppercase()).or_default() += value;
    }
    let total: Decimal = values.values().copied().sum();
    let available = values.get(&from).copied().unwrap_or(Decimal::ZERO);
    if total <= Decimal::ZERO || request.amount_usd > available {
        return Err(StatusCode::BAD_REQUEST);
    }
    let before_max_weight = values
        .values()
        .copied()
        .map(|value| value / total)
        .max()
        .unwrap_or(Decimal::ZERO);
    *values.entry(from.clone()).or_default() -= request.amount_usd;
    *values.entry(to.clone()).or_default() += request.amount_usd;
    let after_max_weight = values
        .values()
        .copied()
        .map(|value| value / total)
        .max()
        .unwrap_or(Decimal::ZERO);
    let mut allocation_values: Vec<(String, Decimal)> = values
        .into_iter()
        .filter(|(_, value)| *value > Decimal::ZERO)
        .collect();
    allocation_values.sort_by(|a, b| b.1.cmp(&a.1));
    let allocation: Vec<Value> = allocation_values
        .into_iter()
        .map(|(symbol, value)| {
            json!({
                "symbol": symbol,
                "value_usd": value,
                "weight_pct": (value / total) * Decimal::new(100, 0),
            })
        })
        .collect();
    Ok(Json(json!({
        "execution": "none",
        "assumptions": [
            "Latest synced CEX valuations are unchanged during the hypothetical transfer.",
            "Fees, slippage, taxes, and future returns are excluded.",
            "On-chain positions are not transferable through this simulator."
        ],
        "transfer": { "from_symbol": from, "to_symbol": to, "amount_usd": request.amount_usd },
        "total_value_usd": total,
        "from_available_usd": available,
        "max_concentration_before_pct": before_max_weight * Decimal::new(100, 0),
        "max_concentration_after_pct": after_max_weight * Decimal::new(100, 0),
        "allocation": allocation,
    })))
}

pub async fn sync_portfolio(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<SyncResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    Ok(Json(
        sync_portfolio_for_user(app_state.cassandra.as_ref(), user_id).await?,
    ))
}

/// Synchronize every configured source for one user. This is deliberately
/// independent of HTTP authentication so the background worker can perform
/// periodic refreshes through the exact same reconciliation path as a manual
/// sync.
pub async fn sync_portfolio_for_user(
    cassandra: &crate::database::cassandra::CassandraClient,
    user_id: Uuid,
) -> Result<SyncResponse, StatusCode> {
    let now = Utc::now().timestamp_millis();
    let mut errors = Vec::new();

    let sources_query = "SELECT * FROM portfolio_sources WHERE user_id = ?";
    let sources: Vec<PortfolioSourceRow> = cassandra
        .execute_typed(sources_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let onchain_query = "SELECT * FROM portfolio_onchain_investments WHERE user_id = ?";
    let existing_onchain_rows: Vec<PortfolioOnChainInvestmentRow> = cassandra
        .execute_typed(onchain_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut existing_onchain_ids: HashMap<String, Uuid> = HashMap::new();
    for row in existing_onchain_rows {
        if let Some(position_id) = row.protocol_position_id {
            let key = onchain_position_key(
                row.chain.as_str(),
                row.protocol_name.as_str(),
                position_id.as_str(),
                row.asset_symbol.as_str(),
            );
            existing_onchain_ids.insert(key, row.investment_id);
        }
    }

    let holdings_pre_query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";
    let existing_holding_rows: Vec<PortfolioHoldingRow> = cassandra
        .execute_typed(holdings_pre_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut existing_holding_ids: HashMap<String, Uuid> = HashMap::new();
    for row in &existing_holding_rows {
        existing_holding_ids.insert(
            holding_key(&row.source_type, &row.source_id, &row.symbol),
            row.holding_id,
        );
    }

    let mut synced_onchain_positions = 0;
    let mut synced_cex_holdings = 0;
    for source in &sources {
        synced_onchain_positions += process_source_for_sync(
            cassandra,
            user_id,
            source,
            now,
            &mut existing_onchain_ids,
            &mut errors,
        )
        .await;
        synced_cex_holdings += process_cex_source_for_sync(
            cassandra,
            user_id,
            source,
            now,
            &mut existing_holding_ids,
            &mut errors,
        )
        .await;
    }

    let holdings_query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";
    let holdings: Vec<PortfolioHoldingRow> = cassandra
        .execute_typed(holdings_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(SyncResponse {
        success: true,
        message: format!(
            "Portfolio sync complete for user {} ({} on-chain positions, {} CEX holdings refreshed)",
            user_id, synced_onchain_positions, synced_cex_holdings
        ),
        synced_sources: sources.len() as i32,
        synced_holdings: holdings.len() as i32,
        errors,
    })
}

pub async fn add_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<AddPortfolioSource>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();

    let encrypted_api_key = match request.api_key.as_deref() {
        Some(value) => Some(encrypt_source_secret(user_id, value).await?),
        None => None,
    };
    let encrypted_api_secret = match request.api_secret.as_deref() {
        Some(value) => Some(encrypt_source_secret(user_id, value).await?),
        None => None,
    };

    let insert_q = r#"
        INSERT INTO portfolio_sources (
            user_id, source_id, source_type, chain, wallet_address, exchange_name, protocol_name,
            api_key, api_secret, last_synced_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(
            insert_q,
            (
                user_id,
                request.source_id.as_str(),
                request.source_type.as_str(),
                request.chain.as_deref(),
                request.wallet_address.as_deref(),
                request.exchange_name.as_deref(),
                request.protocol_name.as_deref(),
                encrypted_api_key.as_deref(),
                encrypted_api_secret.as_deref(),
                None::<i64>,
                now,
                now,
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(PortfolioResponse {
        success: true,
        message: format!(
            "Portfolio source '{}' added for user {}",
            request.source_type, user_id
        ),
        portfolio: None,
    }))
}

pub async fn add_onchain_investment(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateOnChainInvestment>,
) -> Result<Json<OnChainInvestment>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();
    let investment_id = Uuid::new_v4();
    let status = request.status.unwrap_or_else(|| "active".to_string());

    let amount = to_cassandra_decimal(&request.amount).map_err(|_| StatusCode::BAD_REQUEST)?;
    let amount_usd =
        to_cassandra_decimal(&request.amount_usd).map_err(|_| StatusCode::BAD_REQUEST)?;
    let current_value_usd = request
        .current_value_usd
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let rewards_earned_usd = request
        .rewards_earned_usd
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let estimated_apy = request
        .estimated_apy
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let collateral_usd = request
        .collateral_usd
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let debt_usd = request
        .debt_usd
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let liquidation_threshold = request
        .liquidation_threshold
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let liquidation_price_usd = request
        .liquidation_price_usd
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let health_factor = request
        .health_factor
        .as_ref()
        .map(to_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let insert_q = r#"
        INSERT INTO portfolio_onchain_investments (
            user_id, investment_id, chain, protocol_name, investment_type, protocol_position_id,
            asset_symbol, token_address, amount, amount_usd, current_value_usd,
            rewards_earned_usd, estimated_apy, collateral_usd, debt_usd,
            liquidation_threshold, liquidation_price_usd, health_factor, status,
            wallet_address, tx_hash, notes, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let params = InsertOnChainInvestmentParams {
        user_id,
        investment_id,
        chain: request.chain.as_str(),
        protocol_name: request.protocol_name.as_str(),
        investment_type: request.investment_type.as_str(),
        protocol_position_id: request.protocol_position_id.as_deref(),
        asset_symbol: request.asset_symbol.as_str(),
        token_address: request.token_address.as_deref(),
        amount,
        amount_usd,
        current_value_usd,
        rewards_earned_usd,
        estimated_apy,
        collateral_usd,
        debt_usd,
        liquidation_threshold,
        liquidation_price_usd,
        health_factor,
        status: status.as_str(),
        wallet_address: request.wallet_address.as_deref(),
        tx_hash: request.tx_hash.as_deref(),
        notes: request.notes.as_deref(),
        created_at: CqlTimestamp(now),
        updated_at: Some(CqlTimestamp(now)),
    };

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let current_value = request.current_value_usd.unwrap_or(request.amount_usd);
    let rewards_earned = request.rewards_earned_usd.unwrap_or(Decimal::ZERO);
    let metrics = compute_onchain_metrics(
        request.amount_usd,
        current_value,
        rewards_earned,
        request.estimated_apy,
        request.collateral_usd,
        request.debt_usd,
        request.liquidation_threshold,
        request.health_factor,
    );

    Ok(Json(OnChainInvestment {
        user_id,
        investment_id,
        chain: request.chain,
        protocol_name: request.protocol_name,
        investment_type: request.investment_type,
        protocol_position_id: request.protocol_position_id,
        asset_symbol: request.asset_symbol,
        token_address: request.token_address,
        amount: request.amount,
        amount_usd: request.amount_usd,
        current_value_usd: current_value,
        rewards_earned_usd: rewards_earned,
        estimated_apy: request.estimated_apy,
        collateral_usd: request.collateral_usd,
        debt_usd: request.debt_usd,
        liquidation_threshold: request.liquidation_threshold,
        liquidation_price_usd: request.liquidation_price_usd,
        health_factor: request.health_factor,
        metrics,
        status,
        wallet_address: request.wallet_address,
        tx_hash: request.tx_hash,
        notes: request.notes,
        created_at: DateTime::<Utc>::from_timestamp_millis(now).unwrap_or_else(Utc::now),
        updated_at: DateTime::<Utc>::from_timestamp_millis(now).unwrap_or_else(Utc::now),
    }))
}

pub async fn list_onchain_investments(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<OnChainInvestment>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM portfolio_onchain_investments WHERE user_id = ?";
    let rows: Vec<PortfolioOnChainInvestmentRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut investments = Vec::with_capacity(rows.len());
    for row in rows {
        let amount =
            from_cassandra_decimal(row.amount).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let amount_usd = from_cassandra_decimal(row.amount_usd)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let current_value_usd = row
            .current_value_usd
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .unwrap_or(amount_usd);
        let rewards_earned_usd = row
            .rewards_earned_usd
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .unwrap_or(Decimal::ZERO);
        let estimated_apy = row
            .estimated_apy
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let collateral_usd = row
            .collateral_usd
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let debt_usd = row
            .debt_usd
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let liquidation_threshold = row
            .liquidation_threshold
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let liquidation_price_usd = row
            .liquidation_price_usd
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let health_factor = row
            .health_factor
            .map(from_cassandra_decimal)
            .transpose()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let created_at =
            DateTime::<Utc>::from_timestamp_millis(row.created_at.0).unwrap_or_else(Utc::now);
        let updated_at = row
            .updated_at
            .map(|t| t.0)
            .and_then(DateTime::<Utc>::from_timestamp_millis)
            .unwrap_or_else(|| created_at);
        let metrics = compute_onchain_metrics(
            amount_usd,
            current_value_usd,
            rewards_earned_usd,
            estimated_apy,
            collateral_usd,
            debt_usd,
            liquidation_threshold,
            health_factor,
        );

        investments.push(OnChainInvestment {
            user_id: row.user_id,
            investment_id: row.investment_id,
            chain: row.chain,
            protocol_name: row.protocol_name,
            investment_type: row.investment_type,
            protocol_position_id: row.protocol_position_id,
            asset_symbol: row.asset_symbol,
            token_address: row.token_address,
            amount,
            amount_usd,
            current_value_usd,
            rewards_earned_usd,
            estimated_apy,
            collateral_usd,
            debt_usd,
            liquidation_threshold,
            liquidation_price_usd,
            health_factor,
            metrics,
            status: row.status,
            wallet_address: row.wallet_address,
            tx_hash: row.tx_hash,
            notes: row.notes,
            created_at,
            updated_at,
        });
    }

    Ok(Json(investments))
}

pub async fn list_holdings(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";

    let holdings: Vec<PortfolioHoldingRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let overrides = load_holding_overrides(&app_state, user_id).await?;

    let result: Vec<Value> = holdings
        .into_iter()
        .map(|row| holding_row_to_json(row, &overrides))
        .collect();

    Ok(Json(result))
}

fn holding_row_to_json(
    row: PortfolioHoldingRow,
    overrides: &HashMap<Uuid, (Option<String>, Option<bool>)>,
) -> Value {
    let quantity = from_cassandra_decimal(row.quantity).ok();
    let avg_price = from_cassandra_decimal(row.average_buy_price).ok();
    let current_price = from_cassandra_decimal(row.current_price).ok();
    let value = from_cassandra_decimal(row.total_value_usd).ok();
    let pnl = from_cassandra_decimal(row.unrealized_pnl).ok();
    let pnl_pct = from_cassandra_decimal(row.unrealized_pnl_percentage).ok();
    let realized_pnl = from_cassandra_decimal(row.realized_pnl).ok();
    let (notes, hidden) = overrides
        .get(&row.holding_id)
        .cloned()
        .unwrap_or((None, None));

    json!({
        "holding_id": row.holding_id,
        "source_type": row.source_type,
        "source_id": row.source_id,
        "chain": row.chain,
        "symbol": row.symbol,
        "token_address": row.token_address,
        "quantity": quantity,
        "average_buy_price": avg_price,
        "current_price": current_price,
        "total_value_usd": value,
        "unrealized_pnl": pnl,
        "unrealized_pnl_percentage": pnl_pct,
        "realized_pnl": realized_pnl,
        "wallet_address": row.wallet_address,
        "exchange_name": row.exchange_name,
        "protocol_name": row.protocol_name,
        "notes": notes,
        "hidden": hidden.unwrap_or(false),
        "last_synced_at": row.last_synced_at.0,
        "created_at": row.created_at.0,
        "updated_at": row.updated_at.map(|t| t.0),
    })
}

async fn load_holding_overrides(
    app_state: &AppState,
    user_id: Uuid,
) -> Result<HashMap<Uuid, (Option<String>, Option<bool>)>, StatusCode> {
    let rows: Vec<PortfolioHoldingOverrideRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_holding_overrides WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(rows
        .into_iter()
        .map(|r| (r.holding_id, (r.notes, r.hidden)))
        .collect())
}

// ---------- Source management ----------

fn source_row_to_json(row: PortfolioSourceRow) -> Value {
    json!({
        "source_id": row.source_id,
        "source_type": row.source_type,
        "chain": row.chain,
        "wallet_address": row.wallet_address,
        "exchange_name": row.exchange_name,
        "protocol_name": row.protocol_name,
        "has_api_key": row.api_key.is_some(),
        "has_api_secret": row.api_secret.is_some(),
        "last_synced_at": row.last_synced_at.map(|t| t.0).and_then(DateTime::<Utc>::from_timestamp_millis),
        "created_at": DateTime::<Utc>::from_timestamp_millis(row.created_at.0),
        "updated_at": row.updated_at.map(|t| t.0).and_then(DateTime::<Utc>::from_timestamp_millis),
    })
}

pub async fn list_portfolio_sources(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows: Vec<PortfolioSourceRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_sources WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(rows.into_iter().map(source_row_to_json).collect()))
}

pub async fn get_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(source_id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows: Vec<PortfolioSourceRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_sources WHERE user_id = ? AND source_id = ?",
            (user_id, source_id.as_str()),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(source_row_to_json(row)))
}

pub async fn update_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(source_id): Path<String>,
    JsonBody(request): JsonBody<UpdatePortfolioSource>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();

    let exists: Vec<PortfolioSourceRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_sources WHERE user_id = ? AND source_id = ?",
            (user_id, source_id.as_str()),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if exists.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }

    if let Some(chain) = &request.chain {
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_sources SET chain = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
                (chain.as_str(), now, user_id, source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(wallet) = &request.wallet_address {
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_sources SET wallet_address = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
                (wallet.as_str(), now, user_id, source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(exchange) = &request.exchange_name {
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_sources SET exchange_name = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
                (exchange.as_str(), now, user_id, source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(protocol) = &request.protocol_name {
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_sources SET protocol_name = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
                (protocol.as_str(), now, user_id, source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(api_key) = &request.api_key {
        let encrypted = encrypt_source_secret(user_id, api_key).await?;
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_sources SET api_key = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
                (encrypted.as_str(), now, user_id, source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(api_secret) = &request.api_secret {
        let encrypted = encrypt_source_secret(user_id, api_secret).await?;
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_sources SET api_secret = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
                (encrypted.as_str(), now, user_id, source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }

    Ok(Json(PortfolioResponse {
        success: true,
        message: format!("Portfolio source '{source_id}' updated"),
        portfolio: None,
    }))
}

pub async fn delete_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(source_id): Path<String>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    app_state
        .cassandra
        .execute_void(
            "DELETE FROM portfolio_sources WHERE user_id = ? AND source_id = ?",
            (user_id, source_id.as_str()),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(PortfolioResponse {
        success: true,
        message: format!("Portfolio source '{source_id}' deleted"),
        portfolio: None,
    }))
}

pub async fn sync_one_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(source_id): Path<String>,
) -> Result<Json<SyncResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();

    let rows: Vec<PortfolioSourceRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_sources WHERE user_id = ? AND source_id = ?",
            (user_id, source_id.as_str()),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let source = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let mut existing_onchain_ids: HashMap<String, Uuid> = HashMap::new();
    let existing: Vec<PortfolioOnChainInvestmentRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_onchain_investments WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    for row in existing {
        if let Some(position_id) = row.protocol_position_id {
            let key = onchain_position_key(
                row.chain.as_str(),
                row.protocol_name.as_str(),
                position_id.as_str(),
                row.asset_symbol.as_str(),
            );
            existing_onchain_ids.insert(key, row.investment_id);
        }
    }

    let mut existing_holding_ids: HashMap<String, Uuid> = HashMap::new();
    let existing_holdings: Vec<PortfolioHoldingRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_holdings WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    for row in &existing_holdings {
        existing_holding_ids.insert(
            holding_key(&row.source_type, &row.source_id, &row.symbol),
            row.holding_id,
        );
    }

    let mut errors = Vec::new();
    let synced_onchain = process_source_for_sync(
        app_state.cassandra.as_ref(),
        user_id,
        &source,
        now,
        &mut existing_onchain_ids,
        &mut errors,
    )
    .await;
    let synced_cex = process_cex_source_for_sync(
        app_state.cassandra.as_ref(),
        user_id,
        &source,
        now,
        &mut existing_holding_ids,
        &mut errors,
    )
    .await;

    Ok(Json(SyncResponse {
        success: errors.is_empty(),
        message: format!(
            "Source '{}' sync complete ({} on-chain positions, {} CEX holdings refreshed)",
            source.source_id, synced_onchain, synced_cex
        ),
        synced_sources: 1,
        synced_holdings: synced_cex,
        errors,
    }))
}

/// Sync logic for one source — identical to the inner loop of `sync_portfolio`,
/// extracted so the per-source endpoint can call it. Updates `last_synced_at`,
/// fetches DeFi positions, and upserts them; non-DeFi sources are a no-op.
async fn process_source_for_sync(
    cassandra: &crate::database::cassandra::CassandraClient,
    user_id: Uuid,
    source: &PortfolioSourceRow,
    now: i64,
    existing_onchain_ids: &mut HashMap<String, Uuid>,
    errors: &mut Vec<String>,
) -> i32 {
    let _ = cassandra
        .execute_void(
            "UPDATE portfolio_sources SET last_synced_at = ?, updated_at = ? WHERE user_id = ? AND source_id = ?",
            (now, now, user_id, source.source_id.as_str()),
            Consistency::One,
        )
        .await;

    let is_defi_source = source.wallet_address.is_some()
        && (source.source_type.to_lowercase().contains("defi") || source.protocol_name.is_some());
    if !is_defi_source {
        return 0;
    }

    let fetched = match fetch_positions_from_source(source).await {
        Ok(positions) => positions,
        Err(err) => {
            errors.push(format!(
                "source '{}' sync failed: {}",
                source.source_id, err
            ));
            return 0;
        }
    };

    let upsert_q = r#"
        INSERT INTO portfolio_onchain_investments (
            user_id, investment_id, chain, protocol_name, investment_type, protocol_position_id,
            asset_symbol, token_address, amount, amount_usd, current_value_usd,
            rewards_earned_usd, estimated_apy, collateral_usd, debt_usd,
            liquidation_threshold, liquidation_price_usd, health_factor, status,
            wallet_address, tx_hash, notes, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let mut count = 0;
    for position in fetched {
        let position_key = onchain_position_key(
            position.chain.as_str(),
            position.protocol_name.as_str(),
            position.protocol_position_id.as_str(),
            position.asset_symbol.as_str(),
        );
        let investment_id = existing_onchain_ids
            .get(&position_key)
            .copied()
            .unwrap_or_else(Uuid::new_v4);
        existing_onchain_ids.insert(position_key, investment_id);

        let convert = |label: &str,
                       value: Result<scylla::value::CqlDecimal, anyhow::Error>,
                       errors: &mut Vec<String>|
         -> Option<scylla::value::CqlDecimal> {
            match value {
                Ok(v) => Some(v),
                Err(err) => {
                    errors.push(format!(
                        "{} {} conversion failed: {}",
                        position.protocol_position_id, label, err
                    ));
                    None
                }
            }
        };

        let amount = match convert("amount", to_cassandra_decimal(&position.amount), errors) {
            Some(v) => v,
            None => continue,
        };
        let amount_usd = match convert(
            "amount_usd",
            to_cassandra_decimal(&position.amount_usd),
            errors,
        ) {
            Some(v) => v,
            None => continue,
        };
        let current_value_usd = match convert(
            "current_value_usd",
            to_cassandra_decimal(&position.current_value_usd),
            errors,
        ) {
            Some(v) => v,
            None => continue,
        };
        let rewards_earned_usd = match convert(
            "rewards",
            to_cassandra_decimal(&position.rewards_earned_usd),
            errors,
        ) {
            Some(v) => v,
            None => continue,
        };
        let estimated_apy = position
            .estimated_apy
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()
            .ok()
            .flatten();
        let collateral_usd = position
            .collateral_usd
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()
            .ok()
            .flatten();
        let debt_usd = position
            .debt_usd
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()
            .ok()
            .flatten();
        let liquidation_threshold = position
            .liquidation_threshold
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()
            .ok()
            .flatten();
        let liquidation_price_usd = position
            .liquidation_price_usd
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()
            .ok()
            .flatten();
        let health_factor = position
            .health_factor
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()
            .ok()
            .flatten();

        if let Err(err) = cassandra
            .execute_void(
                upsert_q,
                InsertOnChainInvestmentParams {
                    user_id,
                    investment_id,
                    chain: position.chain.as_str(),
                    protocol_name: position.protocol_name.as_str(),
                    investment_type: position.investment_type.as_str(),
                    protocol_position_id: Some(position.protocol_position_id.as_str()),
                    asset_symbol: position.asset_symbol.as_str(),
                    token_address: None,
                    amount,
                    amount_usd,
                    current_value_usd: Some(current_value_usd),
                    rewards_earned_usd: Some(rewards_earned_usd),
                    estimated_apy,
                    collateral_usd,
                    debt_usd,
                    liquidation_threshold,
                    liquidation_price_usd,
                    health_factor,
                    status: "active",
                    wallet_address: Some(position.wallet_address.as_str()),
                    tx_hash: None,
                    notes: position.notes.as_deref(),
                    created_at: CqlTimestamp(now),
                    updated_at: Some(CqlTimestamp(now)),
                },
                Consistency::One,
            )
            .await
        {
            errors.push(format!(
                "onchain upsert failed for {}: {}",
                position.protocol_position_id, err
            ));
            continue;
        }
        count += 1;
    }
    count
}

/// Sync logic for one CEX source — fetches account balances via the broker
/// API and upserts each non-zero balance into `portfolio_holdings`.
///
/// A successful balance response is authoritative for that source: holdings
/// absent from it are deleted after the upsert.  This prevents a sold asset
/// from remaining in the user's portfolio indefinitely. Sources that aren't
/// recognised CEX brokers, or that lack credentials, are a no-op. Brokers that
/// need a passphrase (Coinbase / KuCoin / OKX) currently can't sync via this
/// path because `portfolio_sources` has no passphrase column.
async fn process_cex_source_for_sync(
    cassandra: &crate::database::cassandra::CassandraClient,
    user_id: Uuid,
    source: &PortfolioSourceRow,
    now: i64,
    existing_holding_ids: &mut HashMap<String, Uuid>,
    errors: &mut Vec<String>,
) -> i32 {
    let encrypted_api_key = match source.api_key.as_deref() {
        Some(k) if !k.is_empty() => k,
        _ => return 0,
    };
    let encrypted_api_secret = match source.api_secret.as_deref() {
        Some(k) if !k.is_empty() => k,
        _ => return 0,
    };
    let api_key = match decrypt_source_secret(user_id, encrypted_api_key).await {
        Ok(value) => value,
        Err(err) => {
            errors.push(format!(
                "source '{}' credentials cannot be decrypted; re-save the source credentials: {}",
                source.source_id, err
            ));
            return 0;
        }
    };
    let api_secret = match decrypt_source_secret(user_id, encrypted_api_secret).await {
        Ok(value) => value,
        Err(err) => {
            errors.push(format!(
                "source '{}' credentials cannot be decrypted; re-save the source credentials: {}",
                source.source_id, err
            ));
            return 0;
        }
    };

    let broker_hint = source.source_type.as_str().trim().to_ascii_lowercase();
    let broker_type = parse_broker_type(&broker_hint).or_else(|| {
        source
            .exchange_name
            .as_deref()
            .and_then(|en| parse_broker_type(en.trim()))
    });
    let broker_type = match broker_type.filter(is_cex_broker_type) {
        Some(bt) => bt,
        None => return 0,
    };

    if requires_passphrase(&broker_type) {
        errors.push(format!(
            "source '{}' ({:?}) skipped: passphrase auth not supported in portfolio_sources schema yet",
            source.source_id, broker_type
        ));
        return 0;
    }

    let broker = match BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key,
        secret_key: api_secret,
        passphrase: None,
        is_testnet: false,
        onchain: None,
        gmx_chain_id: None,
    }) {
        Ok(b) => b,
        Err(err) => {
            errors.push(format!(
                "source '{}' broker init failed: {}",
                source.source_id, err
            ));
            return 0;
        }
    };

    let balances = match broker.get_balances().await {
        Ok(b) => b,
        Err(err) => {
            errors.push(format!(
                "source '{}' get_balances failed: {}",
                source.source_id, err
            ));
            return 0;
        }
    };

    let upsert_q = r#"
        INSERT INTO portfolio_holdings (
            user_id, holding_id, source_type, source_id, chain, symbol, token_address,
            quantity, average_buy_price, current_price, total_value_usd,
            unrealized_pnl, unrealized_pnl_percentage, realized_pnl,
            wallet_address, exchange_name, protocol_name,
            last_synced_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let chain_label = source.chain.as_deref().unwrap_or("cex");
    let exchange_name = source
        .exchange_name
        .as_deref()
        .unwrap_or(source.source_type.as_str());

    let mut count = 0;
    let mut observed_symbols = HashSet::new();
    for balance in balances {
        let qty = balance.free + balance.locked;
        if qty <= Decimal::ZERO {
            continue;
        }

        let symbol = balance.asset.to_uppercase();
        observed_symbols.insert(symbol.clone());
        let price = if let Some(stable) = stablecoin_price_usd(&symbol) {
            stable
        } else {
            let pair = format!("{}USDT", symbol);
            match broker.get_market_data(&pair).await {
                Ok(md) => {
                    let mid = (md.bid_price + md.ask_price) / Decimal::new(2, 0);
                    if mid > Decimal::ZERO {
                        mid
                    } else {
                        md.price
                    }
                }
                Err(_) => Decimal::ZERO,
            }
        };
        let value_usd = qty * price;

        let key = holding_key(&source.source_type, &source.source_id, &symbol);
        let holding_id = existing_holding_ids
            .get(&key)
            .copied()
            .unwrap_or_else(Uuid::new_v4);
        existing_holding_ids.insert(key, holding_id);

        let qty_dec = match to_cassandra_decimal(&qty) {
            Ok(v) => v,
            Err(err) => {
                errors.push(format!(
                    "holding {}/{}: quantity conversion failed: {}",
                    source.source_id, symbol, err
                ));
                continue;
            }
        };
        let price_dec = match to_cassandra_decimal(&price) {
            Ok(v) => v,
            Err(_) => match to_cassandra_decimal(&Decimal::ZERO) {
                Ok(v) => v,
                Err(_) => continue,
            },
        };
        let value_dec = match to_cassandra_decimal(&value_usd) {
            Ok(v) => v,
            Err(_) => match to_cassandra_decimal(&Decimal::ZERO) {
                Ok(v) => v,
                Err(_) => continue,
            },
        };
        let zero_dec = match to_cassandra_decimal(&Decimal::ZERO) {
            Ok(v) => v,
            Err(_) => continue,
        };

        if let Err(err) = cassandra
            .execute_void(
                upsert_q,
                InsertHoldingParams {
                    user_id,
                    holding_id,
                    source_type: source.source_type.as_str(),
                    source_id: source.source_id.as_str(),
                    chain: chain_label,
                    symbol: symbol.as_str(),
                    token_address: None,
                    quantity: qty_dec,
                    average_buy_price: price_dec.clone(),
                    current_price: price_dec,
                    total_value_usd: value_dec,
                    unrealized_pnl: zero_dec.clone(),
                    unrealized_pnl_percentage: zero_dec.clone(),
                    realized_pnl: zero_dec,
                    wallet_address: None,
                    exchange_name: Some(exchange_name),
                    protocol_name: None,
                    last_synced_at: CqlTimestamp(now),
                    created_at: CqlTimestamp(now),
                    updated_at: Some(CqlTimestamp(now)),
                },
                Consistency::One,
            )
            .await
        {
            errors.push(format!(
                "holding upsert failed for {}/{}: {}",
                source.source_id, symbol, err
            ));
            continue;
        }
        count += 1;
    }

    // Reconcile only after `get_balances` succeeded.  A transient broker error
    // must never erase a previously known portfolio.
    let existing: Vec<PortfolioHoldingRow> = match cassandra
        .execute_typed(
            "SELECT * FROM portfolio_holdings WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            errors.push(format!(
                "source '{}' could not reconcile stale holdings: {}",
                source.source_id, err
            ));
            return count;
        }
    };
    for holding in existing.into_iter().filter(|holding| {
        holding.source_type == source.source_type
            && holding.source_id == source.source_id
            && !observed_symbols.contains(&holding.symbol.to_uppercase())
    }) {
        if let Err(err) = cassandra
            .execute_void(
                "DELETE FROM portfolio_holdings WHERE user_id = ? AND source_type = ? AND source_id = ? AND symbol = ?",
                (
                    user_id,
                    holding.source_type.as_str(),
                    holding.source_id.as_str(),
                    holding.symbol.as_str(),
                ),
                Consistency::One,
            )
            .await
        {
            errors.push(format!(
                "source '{}' could not delete stale holding '{}': {}",
                source.source_id, holding.symbol, err
            ));
        }
    }
    count
}

// ---------- On-chain investment management ----------

fn investment_row_to_response(
    row: PortfolioOnChainInvestmentRow,
) -> Result<OnChainInvestment, StatusCode> {
    let amount =
        from_cassandra_decimal(row.amount).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let amount_usd =
        from_cassandra_decimal(row.amount_usd).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let current_value_usd = row
        .current_value_usd
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .unwrap_or(amount_usd);
    let rewards_earned_usd = row
        .rewards_earned_usd
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .unwrap_or(Decimal::ZERO);
    let estimated_apy = row
        .estimated_apy
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let collateral_usd = row
        .collateral_usd
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let debt_usd = row
        .debt_usd
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let liquidation_threshold = row
        .liquidation_threshold
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let liquidation_price_usd = row
        .liquidation_price_usd
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let health_factor = row
        .health_factor
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let metrics = compute_onchain_metrics(
        amount_usd,
        current_value_usd,
        rewards_earned_usd,
        estimated_apy,
        collateral_usd,
        debt_usd,
        liquidation_threshold,
        health_factor,
    );

    let created_at =
        DateTime::<Utc>::from_timestamp_millis(row.created_at.0).unwrap_or_else(Utc::now);
    let updated_at = row
        .updated_at
        .map(|t| t.0)
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .unwrap_or(created_at);

    Ok(OnChainInvestment {
        user_id: row.user_id,
        investment_id: row.investment_id,
        chain: row.chain,
        protocol_name: row.protocol_name,
        investment_type: row.investment_type,
        protocol_position_id: row.protocol_position_id,
        asset_symbol: row.asset_symbol,
        token_address: row.token_address,
        amount,
        amount_usd,
        current_value_usd,
        rewards_earned_usd,
        estimated_apy,
        collateral_usd,
        debt_usd,
        liquidation_threshold,
        liquidation_price_usd,
        health_factor,
        metrics,
        status: row.status,
        wallet_address: row.wallet_address,
        tx_hash: row.tx_hash,
        notes: row.notes,
        created_at,
        updated_at,
    })
}

async fn load_investment(
    app_state: &AppState,
    user_id: Uuid,
    investment_id: Uuid,
) -> Result<PortfolioOnChainInvestmentRow, StatusCode> {
    let rows: Vec<PortfolioOnChainInvestmentRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_onchain_investments WHERE user_id = ? AND investment_id = ?",
            (user_id, investment_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)
}

pub async fn get_onchain_investment(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(investment_id): Path<Uuid>,
) -> Result<Json<OnChainInvestment>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let row = load_investment(&app_state, user_id, investment_id).await?;
    Ok(Json(investment_row_to_response(row)?))
}

pub async fn update_onchain_investment(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(investment_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateOnChainInvestment>,
) -> Result<Json<OnChainInvestment>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let _ = load_investment(&app_state, user_id, investment_id).await?;
    let now = Utc::now().timestamp_millis();

    macro_rules! update_text {
        ($field:expr, $col:literal) => {
            if let Some(v) = $field {
                app_state
                    .cassandra
                    .execute_void(
                        concat!(
                            "UPDATE portfolio_onchain_investments SET ",
                            $col,
                            " = ?, updated_at = ? WHERE user_id = ? AND investment_id = ?"
                        ),
                        (v.as_str(), now, user_id, investment_id),
                        Consistency::One,
                    )
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            }
        };
    }
    macro_rules! update_dec {
        ($field:expr, $col:literal) => {
            if let Some(v) = $field {
                let dec = to_cassandra_decimal(&v).map_err(|_| StatusCode::BAD_REQUEST)?;
                app_state
                    .cassandra
                    .execute_void(
                        concat!(
                            "UPDATE portfolio_onchain_investments SET ",
                            $col,
                            " = ?, updated_at = ? WHERE user_id = ? AND investment_id = ?"
                        ),
                        (dec, now, user_id, investment_id),
                        Consistency::One,
                    )
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            }
        };
    }

    update_text!(request.investment_type.as_ref(), "investment_type");
    update_text!(request.token_address.as_ref(), "token_address");
    update_dec!(request.amount, "amount");
    update_dec!(request.amount_usd, "amount_usd");
    update_dec!(request.current_value_usd, "current_value_usd");
    update_dec!(request.rewards_earned_usd, "rewards_earned_usd");
    update_dec!(request.estimated_apy, "estimated_apy");
    update_dec!(request.collateral_usd, "collateral_usd");
    update_dec!(request.debt_usd, "debt_usd");
    update_dec!(request.liquidation_threshold, "liquidation_threshold");
    update_dec!(request.liquidation_price_usd, "liquidation_price_usd");
    update_dec!(request.health_factor, "health_factor");
    update_text!(request.status.as_ref(), "status");
    update_text!(request.wallet_address.as_ref(), "wallet_address");
    update_text!(request.tx_hash.as_ref(), "tx_hash");
    update_text!(request.notes.as_ref(), "notes");

    let refreshed = load_investment(&app_state, user_id, investment_id).await?;
    Ok(Json(investment_row_to_response(refreshed)?))
}

pub async fn delete_onchain_investment(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(investment_id): Path<Uuid>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    app_state
        .cassandra
        .execute_void(
            "DELETE FROM portfolio_onchain_investments WHERE user_id = ? AND investment_id = ?",
            (user_id, investment_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(PortfolioResponse {
        success: true,
        message: format!("On-chain investment '{investment_id}' deleted"),
        portfolio: None,
    }))
}

/// Mark an investment as `closed`. `final_value_usd` overwrites
/// `current_value_usd`; if only `realized_pnl_usd` is given we derive
/// `final_value_usd = amount_usd + realized_pnl_usd - rewards_earned_usd` so
/// `compute_onchain_metrics` (which derives `yield_usd` from those columns)
/// reports the right number on subsequent reads.
pub async fn close_onchain_investment(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(investment_id): Path<Uuid>,
    JsonBody(request): JsonBody<CloseOnChainInvestment>,
) -> Result<Json<OnChainInvestment>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let row = load_investment(&app_state, user_id, investment_id).await?;
    let now = Utc::now().timestamp_millis();

    let amount_usd = from_cassandra_decimal(row.amount_usd.clone())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let rewards_earned_usd = row
        .rewards_earned_usd
        .clone()
        .map(from_cassandra_decimal)
        .transpose()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .unwrap_or(Decimal::ZERO);

    let final_value_usd = if let Some(final_value) = request.final_value_usd {
        Some(final_value)
    } else if let Some(realized) = request.realized_pnl_usd {
        Some(amount_usd + realized - rewards_earned_usd)
    } else {
        None
    };

    if let Some(final_value) = final_value_usd {
        let dec = to_cassandra_decimal(&final_value).map_err(|_| StatusCode::BAD_REQUEST)?;
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_onchain_investments SET current_value_usd = ?, updated_at = ? WHERE user_id = ? AND investment_id = ?",
                (dec, now, user_id, investment_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if let Some(notes) = request.notes.as_deref() {
        app_state
            .cassandra
            .execute_void(
                "UPDATE portfolio_onchain_investments SET notes = ?, updated_at = ? WHERE user_id = ? AND investment_id = ?",
                (notes, now, user_id, investment_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    app_state
        .cassandra
        .execute_void(
            "UPDATE portfolio_onchain_investments SET status = ?, updated_at = ? WHERE user_id = ? AND investment_id = ?",
            ("closed", now, user_id, investment_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let refreshed = load_investment(&app_state, user_id, investment_id).await?;
    Ok(Json(investment_row_to_response(refreshed)?))
}

// ---------- Holding management ----------

async fn find_holding_by_id(
    app_state: &AppState,
    user_id: Uuid,
    holding_id: Uuid,
) -> Result<PortfolioHoldingRow, StatusCode> {
    let rows: Vec<PortfolioHoldingRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_holdings WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    rows.into_iter()
        .find(|r| r.holding_id == holding_id)
        .ok_or(StatusCode::NOT_FOUND)
}

pub async fn get_holding(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(holding_id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let row = find_holding_by_id(&app_state, user_id, holding_id).await?;
    let overrides = load_holding_overrides(&app_state, user_id).await?;
    Ok(Json(holding_row_to_json(row, &overrides)))
}

pub async fn delete_holding(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(holding_id): Path<Uuid>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let row = find_holding_by_id(&app_state, user_id, holding_id).await?;
    app_state
        .cassandra
        .execute_void(
            "DELETE FROM portfolio_holdings WHERE user_id = ? AND source_type = ? AND source_id = ? AND symbol = ?",
            (
                user_id,
                row.source_type.as_str(),
                row.source_id.as_str(),
                row.symbol.as_str(),
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    // Drop the override row too — it's orphan metadata otherwise.
    let _ = app_state
        .cassandra
        .execute_void(
            "DELETE FROM portfolio_holding_overrides WHERE user_id = ? AND holding_id = ?",
            (user_id, holding_id),
            Consistency::One,
        )
        .await;
    Ok(Json(PortfolioResponse {
        success: true,
        message: format!("Holding '{holding_id}' deleted"),
        portfolio: None,
    }))
}

pub async fn patch_holding_override(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(holding_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateHoldingOverride>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    // Verify the holding exists; we accept overrides only for known holdings
    // so stale rows can't accumulate via typo'd ids.
    let _ = find_holding_by_id(&app_state, user_id, holding_id).await?;
    let now = Utc::now().timestamp_millis();

    let existing: Vec<PortfolioHoldingOverrideRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT * FROM portfolio_holding_overrides WHERE user_id = ? AND holding_id = ?",
            (user_id, holding_id),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let prior = existing.into_iter().next();
    let created_at: CqlTimestamp = prior
        .as_ref()
        .map(|p| p.created_at)
        .unwrap_or(CqlTimestamp(now));
    let notes = request
        .notes
        .or_else(|| prior.as_ref().and_then(|p| p.notes.clone()));
    let hidden = request
        .hidden
        .or_else(|| prior.as_ref().and_then(|p| p.hidden));

    app_state
        .cassandra
        .execute_void(
            r#"INSERT INTO portfolio_holding_overrides
                   (user_id, holding_id, notes, hidden, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)"#,
            (
                user_id,
                holding_id,
                notes.as_deref(),
                hidden,
                created_at,
                CqlTimestamp(now),
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({
        "holding_id": holding_id,
        "notes": notes,
        "hidden": hidden.unwrap_or(false),
        "updated_at": DateTime::<Utc>::from_timestamp_millis(now),
    })))
}
