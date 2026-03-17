use axum::{
    Json as JsonBody,
    extract::{Extension, State},
    http::StatusCode,
    response::Json,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use serde_json::{Value, json};
use uuid::Uuid;

use std::collections::HashMap;

use crate::api::AppState;
use crate::database::cassandra_helpers::{
    PortfolioHoldingRow, PortfolioOnChainInvestmentRow, PortfolioSourceRow, from_cassandra_decimal,
    to_cassandra_decimal,
};
use crate::models::{
    AddPortfolioSource, CreateOnChainInvestment, OnChainInvestment, OnChainInvestmentMetrics,
    OnChainInvestmentRiskSummary, OnChainInvestmentSummary, OnChainInvestmentsByChain,
    OnChainInvestmentsByProtocol, OnChainInvestmentsByType, PortfolioBySourceType,
    PortfolioHolding, PortfolioResponse, PortfolioSummary, SyncResponse,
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
    created_at: i64,
    updated_at: Option<i64>,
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

        if latest_synced_at.map_or(true, |ts| row.last_synced_at > ts) {
            latest_synced_at = Some(row.last_synced_at);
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
            last_synced_at: DateTime::<Utc>::from_timestamp_millis(row.last_synced_at)
                .unwrap_or_else(Utc::now),
            updated_at: row
                .updated_at
                .and_then(DateTime::<Utc>::from_timestamp_millis)
                .unwrap_or_else(Utc::now),
        });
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

    let total_pnl = total_unrealized_pnl + total_realized_pnl;
    let total_pnl_percentage = if total_value > Decimal::ZERO {
        (total_pnl / total_value) * Decimal::new(100, 0)
    } else {
        Decimal::ZERO
    };

    let sources_count = sources.len() as i32;
    let last_synced_at = latest_synced_at
        .or_else(|| sources.iter().filter_map(|s| s.last_synced_at).max())
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .unwrap_or_else(Utc::now);

    Ok(Json(PortfolioSummary {
        user_id,
        total_value_usd: total_value,
        total_unrealized_pnl,
        total_realized_pnl,
        total_pnl_percentage,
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

pub async fn sync_portfolio(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<SyncResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();
    let mut errors = Vec::new();

    let sources_query = "SELECT * FROM portfolio_sources WHERE user_id = ?";
    let sources: Vec<PortfolioSourceRow> = app_state
        .cassandra
        .execute_typed(sources_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let onchain_query = "SELECT * FROM portfolio_onchain_investments WHERE user_id = ?";
    let existing_onchain_rows: Vec<PortfolioOnChainInvestmentRow> = app_state
        .cassandra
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

    let upsert_onchain_q = r#"
        INSERT INTO portfolio_onchain_investments (
            user_id, investment_id, chain, protocol_name, investment_type, protocol_position_id,
            asset_symbol, token_address, amount, amount_usd, current_value_usd,
            rewards_earned_usd, estimated_apy, collateral_usd, debt_usd,
            liquidation_threshold, liquidation_price_usd, health_factor, status,
            wallet_address, tx_hash, notes, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let mut synced_onchain_positions = 0;
    for source in &sources {
        let update_q = "UPDATE portfolio_sources SET last_synced_at = ?, updated_at = ? WHERE user_id = ? AND source_id = ?";
        app_state
            .cassandra
            .execute_void(
                update_q,
                (now, now, user_id, source.source_id.as_str()),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let is_defi_source = source.wallet_address.is_some()
            && (source.source_type.to_lowercase().contains("defi")
                || source.protocol_name.is_some());
        if !is_defi_source {
            continue;
        }

        let fetched = match fetch_positions_from_source(source).await {
            Ok(positions) => positions,
            Err(err) => {
                errors.push(format!(
                    "source '{}' sync failed: {}",
                    source.source_id, err
                ));
                continue;
            }
        };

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

            let amount = match to_cassandra_decimal(&position.amount) {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} amount conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let amount_usd = match to_cassandra_decimal(&position.amount_usd) {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} amount_usd conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let current_value_usd = match to_cassandra_decimal(&position.current_value_usd) {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} current_value_usd conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let rewards_earned_usd = match to_cassandra_decimal(&position.rewards_earned_usd) {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} rewards conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let estimated_apy = match position
                .estimated_apy
                .as_ref()
                .map(to_cassandra_decimal)
                .transpose()
            {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} apy conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let collateral_usd = match position
                .collateral_usd
                .as_ref()
                .map(to_cassandra_decimal)
                .transpose()
            {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} collateral conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let debt_usd = match position
                .debt_usd
                .as_ref()
                .map(to_cassandra_decimal)
                .transpose()
            {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} debt conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let liquidation_threshold = match position
                .liquidation_threshold
                .as_ref()
                .map(to_cassandra_decimal)
                .transpose()
            {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} liquidation_threshold conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let liquidation_price_usd = match position
                .liquidation_price_usd
                .as_ref()
                .map(to_cassandra_decimal)
                .transpose()
            {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} liquidation_price conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };
            let health_factor = match position
                .health_factor
                .as_ref()
                .map(to_cassandra_decimal)
                .transpose()
            {
                Ok(v) => v,
                Err(err) => {
                    errors.push(format!(
                        "{} health_factor conversion failed: {}",
                        position.protocol_position_id, err
                    ));
                    continue;
                }
            };

            if let Err(err) = app_state
                .cassandra
                .execute_void(
                    upsert_onchain_q,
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
                        created_at: now,
                        updated_at: Some(now),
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

            synced_onchain_positions += 1;
        }
    }

    let holdings_query = "SELECT * FROM portfolio_holdings WHERE user_id = ?";
    let holdings: Vec<PortfolioHoldingRow> = app_state
        .cassandra
        .execute_typed(holdings_query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(SyncResponse {
        success: true,
        message: format!(
            "Portfolio sync complete for user {} ({} on-chain positions refreshed)",
            user_id, synced_onchain_positions
        ),
        synced_sources: sources.len() as i32,
        synced_holdings: holdings.len() as i32,
        errors,
    }))
}

pub async fn add_portfolio_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<AddPortfolioSource>,
) -> Result<Json<PortfolioResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp_millis();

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
                request.api_key.as_deref(),
                request.api_secret.as_deref(),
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
        created_at: now,
        updated_at: Some(now),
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
            DateTime::<Utc>::from_timestamp_millis(row.created_at).unwrap_or_else(Utc::now);
        let updated_at = row
            .updated_at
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

    let result: Vec<Value> = holdings
        .into_iter()
        .map(|row| {
            let quantity = from_cassandra_decimal(row.quantity).ok();
            let avg_price = from_cassandra_decimal(row.average_buy_price).ok();
            let current_price = from_cassandra_decimal(row.current_price).ok();
            let value = from_cassandra_decimal(row.total_value_usd).ok();
            let pnl = from_cassandra_decimal(row.unrealized_pnl).ok();
            let pnl_pct = from_cassandra_decimal(row.unrealized_pnl_percentage).ok();
            let realized_pnl = from_cassandra_decimal(row.realized_pnl).ok();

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
                "last_synced_at": row.last_synced_at,
                "created_at": row.created_at,
                "updated_at": row.updated_at,
            })
        })
        .collect();

    Ok(Json(result))
}
