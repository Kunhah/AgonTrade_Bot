use axum::{
    extract::{Extension, Path, Query as AxumQuery},
    http::StatusCode as AxumStatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use sqlx::PgPool;
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use tokio::time::{sleep, Duration};
use uuid::Uuid;

use crate::database::cassandra_helpers::from_cassandra_decimal;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;

use crate::api::billing_tiers::effective_volume_fee_bps;
use crate::api::{lead_scoring, AppState};
use crate::brokers::{
    factory::{BrokerConfig, BrokerFactory},
    traits::{Broker, BrokerType, ContractType, MarginMode, OrderRequest, OrderSide, OrderType},
};
use crate::database::cassandra_helpers::to_cassandra_decimal;
use crate::models::{CreateTradeOrder, TradeOrderResponse, TradingHistory};
use crate::observability::{AuditService, OrderLifecycleService};
use crate::risk::{RiskDecision, RiskService};
use crate::security::auth::{
    require_org_role, Claims, InternalAdminAccess, OrgRole, UserInfo, UserTier,
};
use crate::security::crypto::decrypt_api_key;
use crate::security::vault::VaultService;
use crate::utils::validation::*;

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
    max_profit: Option<f64>,
    max_loss: Option<f64>,
    total_profit_loss: Option<f64>,
}

#[derive(Debug, DeserializeRow)]
struct CassandraTradingHistoryRow {
    bot_id: Uuid,
    timestamp: CqlTimestamp,
    trade_id: Uuid,
    order_type: String,
    quantity: CqlDecimal,
    price: CqlDecimal,
    total_amount: CqlDecimal,
    profit_loss: Option<CqlDecimal>,
    quoted_price: Option<CqlDecimal>,
    execution_fee_cost: Option<CqlDecimal>,
    network_cost: Option<CqlDecimal>,
    status: Option<String>,
    error_message: Option<String>,
}

// Per-broker baseline fee + slippage now lives in `crate::brokers::fee_schedules`.
// Legacy env vars (VOLUME_TAX_BPS, CEX_SWAP_TAX_BPS, ONCHAIN_SLIPPAGE_BPS,
// CEX_SLIPPAGE_BPS) are still honoured inside `fee_profile_for_broker` for
// operators who pinned a custom rate before the registry existed.
const HIGHER_TIER_ADVANCED_EXEC_MIN_SLIPPAGE_BPS: u16 = 10; // 0.10%
const HIGHER_TIER_ADVANCED_EXEC_MAX_SLIPPAGE_BPS: u16 = 150; // 1.50%
const DEFAULT_ADVANCED_EXEC_MAX_SLIPPAGE_BPS: u16 = 35; // 0.35%
const DEFAULT_MEV_GUARD_BPS: u16 = 25; // 0.25%
const DEFAULT_ADVANCED_EXEC_SLICES: u8 = 3;
const MAX_ADVANCED_EXEC_SLICES: u8 = 10;
const PERFORMANCE_BILLING_MODEL_TIERED: &str = "performance_tiered";
const PERFORMANCE_BILLING_MODEL_CUSTOM: &str = "performance_custom";
const ENTERPRISE_BILLING_MODEL_CUSTOM: &str = "enterprise_custom";
const DEFAULT_FREE_BILLING_MODEL: &str = "none";
const DEFAULT_FREE_PERFORMANCE_FEE_BPS: i64 = 0;

#[derive(Debug, Clone)]
pub(crate) struct UserBillingSnapshot {
    pub(crate) tier: i32,
    pub(crate) billing_model: String,
    pub(crate) performance_fee_bps: i32,
    pub(crate) performance_net_realized_pnl: Decimal,
    pub(crate) performance_fee_high_water_mark: Decimal,
    pub(crate) amount_traded: Decimal,
    pub(crate) amount_tradeable: Decimal,
    pub(crate) monthly_volume_addon: Decimal,
    pub(crate) reset_timestamp: DateTime<Utc>,
    /// Opt-in: allow trading past the monthly cap up to `volume_overage_limit`.
    pub(crate) volume_auto_overage_enabled: bool,
    /// User-set ceiling on extra notional past the cap. Bounds the overage so it
    /// can never be an unbounded surprise.
    pub(crate) volume_overage_limit: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct VolumeFeeComputation {
    pub(crate) fee_cost: Decimal,
    pub(crate) next_net_realized_pnl: Decimal,
    pub(crate) next_high_water_mark: Decimal,
}

#[derive(Debug, Clone, Copy)]
struct AdvancedExecutionConfig {
    slippage_minimization: bool,
    mev_aware_execution: bool,
    execution_slices: u8,
    max_slippage_rate: Decimal,
    mev_price_guard_rate: Decimal,
}

#[derive(Debug)]
struct ExecutionSummary {
    executed_price: Decimal,
    executed_quantity: Decimal,
    quoted_price: Option<Decimal>,
    execution_fee_cost: Decimal,
    network_cost: Decimal,
}

#[derive(Debug, DeserializeRow)]
pub(crate) struct HistoricalTradeCostRow {
    order_type: String,
    quantity: CqlDecimal,
    total_amount: CqlDecimal,
    execution_fee_cost: Option<CqlDecimal>,
    network_cost: Option<CqlDecimal>,
    // FAILED attempts must never contribute to cost basis / PnL — see
    // build_open_cost_basis_lots which skips them.
    status: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CostBasisLot {
    pub(crate) remaining_quantity: Decimal,
    pub(crate) remaining_cost: Decimal,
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
        "coinw" => Some(BrokerType::CoinW),
        "mexc" => Some(BrokerType::MEXC),
        "okx" => Some(BrokerType::OKX),
        "bybit" => Some(BrokerType::Bybit),
        "bitget" => Some(BrokerType::Bitget),
        "blofin" => Some(BrokerType::BloFin),
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        "onchain" => Some(BrokerType::OnChain),
        "gmx" | "gmx_v2" | "gmxv2" => Some(BrokerType::GmxV2),
        "hyperliquid" | "hl" => Some(BrokerType::Hyperliquid),
        "pacifica" | "solana_perps" => Some(BrokerType::Pacifica),
        _ => None,
    }
}

fn parse_contract_type(raw: Option<&str>) -> Result<ContractType, String> {
    let Some(raw) = raw else {
        return Ok(ContractType::Spot);
    };
    match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "" | "spot" => Ok(ContractType::Spot),
        "perp" | "perpetual" | "linear" | "linear_perp" | "linear_perpetual" => {
            Ok(ContractType::LinearPerpetual)
        }
        "futures" | "linear_futures" | "dated_futures" => Ok(ContractType::LinearFutures),
        other => Err(format!(
            "Invalid contract_type '{}'. Use spot, linear_perpetual, or linear_futures.",
            other
        )),
    }
}

fn parse_margin_mode(raw: Option<&str>) -> Result<Option<MarginMode>, String> {
    let Some(raw) = raw else { return Ok(None) };
    match raw.trim().to_ascii_lowercase().as_str() {
        "" => Ok(None),
        "isolated" => Ok(Some(MarginMode::Isolated)),
        "cross" | "crossed" => Ok(Some(MarginMode::Cross)),
        other => Err(format!(
            "Invalid margin_mode '{}'. Use 'isolated' or 'cross'.",
            other
        )),
    }
}

/// Resolve effective leverage from (per-request override, bot default) and cap it
/// at the broker's max. Returns Err if the user requests leverage beyond what the
/// broker supports or beyond what the bot row authorises.
fn resolve_leverage(
    contract_type: ContractType,
    request_leverage: Option<u32>,
    bot_leverage: Option<i32>,
    broker_type: &BrokerType,
) -> Result<Option<u32>, String> {
    if !contract_type.is_derivative() {
        if request_leverage.unwrap_or(1) > 1 {
            return Err(
                "Leverage > 1 is only valid for linear_perpetual or linear_futures contracts."
                    .to_string(),
            );
        }
        return Ok(None);
    }

    let Some((broker_min, broker_max)) = BrokerFactory::get_leverage_limits(broker_type) else {
        return Err(format!(
            "Broker {:?} does not support leveraged trading.",
            broker_type
        ));
    };

    let bot_cap = bot_leverage
        .filter(|v| *v > 0)
        .map(|v| (v as u32).min(broker_max))
        .unwrap_or(broker_max);
    let requested = request_leverage.unwrap_or_else(|| {
        bot_leverage
            .filter(|v| *v > 0)
            .map(|v| v as u32)
            .unwrap_or(1)
    });
    let requested = requested.max(broker_min);

    if requested > bot_cap {
        return Err(format!(
            "Requested leverage {}x exceeds the maximum allowed for this bot/broker ({}x).",
            requested, bot_cap
        ));
    }
    Ok(Some(requested))
}

async fn load_bot_credentials(
    cassandra: Arc<crate::database::cassandra::CassandraClient>,
    bot: &BotRow,
) -> Result<(String, String, Option<String>, bool), AxumStatusCode> {
    if let Some(credential_id) = bot.credential_id {
        let vault = VaultService::new();
        let creds = vault
            .load_credentials(bot.user_id, bot.org_id, credential_id, Some(bot.user_id))
            .await
            .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
        return Ok((creds.api_key, creds.secret_key, creds.passphrase, creds.is_testnet));
    }

    // Inline keys: decrypt under the owner's per-tenant DEK (legacy fallback inside).
    let scope = crate::security::tenant_keys::KeyScope::for_owner(bot.user_id, bot.org_id);
    let api_key = match bot.api_key_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc)
            .await
            .map_err(|_| AxumStatusCode::BAD_REQUEST)?,
        None => return Err(AxumStatusCode::BAD_REQUEST),
    };
    let secret_key = match bot.secret_key_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc)
            .await
            .map_err(|_| AxumStatusCode::BAD_REQUEST)?,
        None => return Err(AxumStatusCode::BAD_REQUEST),
    };
    let passphrase = match bot.passphrase_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc)
            .await
            .ok(),
        None => None,
    };

    // Inline keys carry no network flag: they are main-network keys.
    Ok((api_key, secret_key, passphrase, false))
}

fn decimal_from_bps(bps: i64) -> Decimal {
    Decimal::from_i64(bps).unwrap_or(Decimal::ZERO)
        / Decimal::from_i64(10_000).unwrap_or(Decimal::ONE)
}

fn decimal_from_u16_bps(bps: u16) -> Decimal {
    Decimal::from_u16(bps).unwrap_or(Decimal::ZERO)
        / Decimal::from_i64(10_000).unwrap_or(Decimal::ONE)
}

fn is_higher_tier_execution_enabled(tier: &UserTier) -> bool {
    matches!(
        tier,
        UserTier::Advanced | UserTier::VIP | UserTier::Fund | UserTier::Enterprise
    )
}

fn is_onchain_like_broker(broker_type: &BrokerType) -> bool {
    matches!(
        broker_type,
        BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain
    )
}

fn decimal_abs(value: Decimal) -> Decimal {
    if value < Decimal::ZERO {
        -value
    } else {
        value
    }
}

fn decimal_from_optional_string(value: Option<&str>) -> Decimal {
    value
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn execution_reference_price(
    side: OrderSide,
    market: &crate::brokers::traits::MarketData,
) -> Decimal {
    match side {
        OrderSide::Buy => market.ask_price.max(market.price),
        OrderSide::Sell => {
            if market.bid_price > Decimal::ZERO {
                market.bid_price
            } else {
                market.price
            }
        }
    }
}

fn merge_order_response(
    submitted: crate::brokers::traits::OrderResponse,
    refreshed: crate::brokers::traits::OrderResponse,
) -> crate::brokers::traits::OrderResponse {
    crate::brokers::traits::OrderResponse {
        id: submitted.id,
        symbol: submitted.symbol,
        side: submitted.side,
        quantity: if refreshed.quantity > Decimal::ZERO {
            refreshed.quantity
        } else {
            submitted.quantity
        },
        filled_quantity: if refreshed.filled_quantity > Decimal::ZERO {
            refreshed.filled_quantity
        } else {
            submitted.filled_quantity
        },
        price: if refreshed.price > Decimal::ZERO {
            refreshed.price
        } else {
            submitted.price
        },
        quoted_price: refreshed.quoted_price.or(submitted.quoted_price),
        execution_fee_cost: refreshed
            .execution_fee_cost
            .or(submitted.execution_fee_cost),
        network_cost: refreshed.network_cost.or(submitted.network_cost),
        status: refreshed.status,
        created_at: refreshed.created_at,
    }
}

/// Poll-and-confirm a freshly submitted IOC / market order. Brokers return
/// `status=New` from `place_order` for ~ms while the venue's matching engine
/// resolves the order — polling once routinely catches that transient window
/// and reports a false zero-fill. Worse, an order that genuinely stays
/// resting (venue glitch on an IOC, say) gets leaked because the bot
/// forgets the id.
///
/// Up to 5 calls to `get_order` with 40 ms between each (≤ 200 ms total
/// budget). Breaks on any definitive status. If the order is still `New`
/// after the budget, cancels it explicitly before reporting failure, so we
/// don't leak a resting order on the venue. A cancel failure is logged via
/// `tracing::warn!` so an operator can clean up — that's the genuine leak
/// case worth investigating.
///
/// Designed for IOC and market chunks (where the venue is supposed to
/// resolve immediately). Do NOT call this for GTC limits like a grid bot's
/// resting orders — they're supposed to sit at `New`.
async fn settle_order_response(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    submitted: crate::brokers::traits::OrderResponse,
) -> Result<crate::brokers::traits::OrderResponse, String> {
    if !matches!(submitted.status, crate::brokers::traits::OrderStatus::New) {
        return Ok(submitted);
    }
    if submitted.id.is_empty() {
        return Err("broker ack had empty order id — cannot poll status".to_string());
    }

    let mut latest = submitted.clone();
    let mut last_err: Option<String> = None;
    for _ in 0..5 {
        sleep(Duration::from_millis(40)).await;
        match broker.get_order(symbol, &submitted.id).await {
            Ok(refreshed) => {
                latest = merge_order_response(submitted.clone(), refreshed);
                if !matches!(latest.status, crate::brokers::traits::OrderStatus::New) {
                    return Ok(latest);
                }
            }
            Err(err) => {
                last_err = Some(err.to_string());
                continue;
            }
        }
    }

    // Still `New` after the poll budget — cancel to avoid leaking a resting
    // order on the venue.
    if let Err(cancel_err) = broker.cancel_order(symbol, &submitted.id).await {
        tracing::warn!(
            "settle_order_response: order {} stuck at New, cancel also failed: {}. \
             Manual venue cleanup may be required.",
            submitted.id,
            cancel_err
        );
        return Err(format!(
            "order {} stuck at New after 200 ms; cancel-on-stuck failed: {} (last poll error: {})",
            submitted.id,
            cancel_err,
            last_err.unwrap_or_else(|| "none".to_string()),
        ));
    }
    Err(format!(
        "order {} stuck at New after 200 ms; canceled to avoid leaking a resting order",
        submitted.id
    ))
}

pub(crate) fn fee_cost_for_trade(
    broker_type: &BrokerType,
    total_amount: Decimal,
    explicit_fee_cost: Decimal,
) -> Decimal {
    if explicit_fee_cost > Decimal::ZERO {
        explicit_fee_cost
    } else {
        let (fee_rate, _) = fee_profile_for_broker(broker_type);
        total_amount * fee_rate
    }
}

/// Estimate per-trade network (gas) cost in quote when the broker fill did
/// not report one. Pulls from the centralised on-chain registry so the
/// estimate matches what the backtest/MC would project for the same chain.
pub(crate) fn network_cost_for_trade(
    broker_type: &BrokerType,
    explicit_network_cost: Decimal,
    chain_hint: Option<&str>,
) -> Decimal {
    if explicit_network_cost > Decimal::ZERO {
        return explicit_network_cost;
    }
    if !matches!(
        broker_type,
        BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain | BrokerType::GmxV2
    ) {
        return Decimal::ZERO;
    }
    let estimate = crate::brokers::resolve_gas_cost_quote(broker_type.clone(), chain_hint);
    Decimal::from_f64(estimate).unwrap_or(Decimal::ZERO)
}

fn trade_total_cost(total_amount: Decimal, fee_cost: Decimal, network_cost: Decimal) -> Decimal {
    total_amount + fee_cost.max(Decimal::ZERO) + network_cost.max(Decimal::ZERO)
}

pub(crate) fn trade_net_proceeds(
    total_amount: Decimal,
    fee_cost: Decimal,
    network_cost: Decimal,
) -> Decimal {
    total_amount - fee_cost.max(Decimal::ZERO) - network_cost.max(Decimal::ZERO)
}

pub(crate) fn consume_cost_basis_lots(
    lots: &mut Vec<CostBasisLot>,
    quantity_to_close: Decimal,
) -> Result<Decimal, String> {
    if quantity_to_close <= Decimal::ZERO {
        return Ok(Decimal::ZERO);
    }

    let mut remaining = quantity_to_close;
    let mut consumed_cost = Decimal::ZERO;

    for lot in lots.iter_mut() {
        if remaining <= Decimal::ZERO {
            break;
        }
        if lot.remaining_quantity <= Decimal::ZERO {
            continue;
        }

        let matched_quantity = lot.remaining_quantity.min(remaining);
        let unit_cost = if lot.remaining_quantity > Decimal::ZERO {
            lot.remaining_cost / lot.remaining_quantity
        } else {
            Decimal::ZERO
        };
        let matched_cost = unit_cost * matched_quantity;
        consumed_cost += matched_cost;
        lot.remaining_quantity -= matched_quantity;
        lot.remaining_cost -= matched_cost;
        remaining -= matched_quantity;
    }

    if remaining > Decimal::ZERO {
        Err("Insufficient open quantity in trade history to compute sell cost basis".to_string())
    } else {
        Ok(consumed_cost)
    }
}

/// Like [`consume_cost_basis_lots`] but never fails: consumes as much of
/// `quantity_to_close` as the open lots cover and returns
/// `(consumed_cost, matched_quantity)`.
pub(crate) fn consume_available_cost_basis(
    lots: &mut Vec<CostBasisLot>,
    quantity_to_close: Decimal,
) -> (Decimal, Decimal) {
    let open: Decimal = lots
        .iter()
        .map(|lot| lot.remaining_quantity.max(Decimal::ZERO))
        .sum();
    let matched = quantity_to_close.min(open).max(Decimal::ZERO);
    let cost = consume_cost_basis_lots(lots, matched).unwrap_or(Decimal::ZERO);
    (cost, matched)
}

pub(crate) fn build_open_cost_basis_lots(
    history_rows: Vec<HistoricalTradeCostRow>,
) -> Result<Vec<CostBasisLot>, String> {
    let mut ordered_rows = history_rows;
    ordered_rows.reverse();

    let mut lots = Vec::new();
    for row in ordered_rows {
        // Skip FAILED attempts: they were never filled, so they neither open a
        // cost-basis lot (a failed BUY) nor consume one (a failed SELL).
        if crate::trading::trade_recording::is_failed_status(row.status.as_deref()) {
            continue;
        }
        let quantity = from_cassandra_decimal(row.quantity).map_err(|_| {
            "Invalid historical trade quantity while computing cost basis".to_string()
        })?;
        let total_amount = from_cassandra_decimal(row.total_amount).map_err(|_| {
            "Invalid historical trade total_amount while computing cost basis".to_string()
        })?;
        let execution_fee_cost = row
            .execution_fee_cost
            .map(from_cassandra_decimal)
            .and_then(Result::ok)
            .unwrap_or(Decimal::ZERO);
        let network_cost = row
            .network_cost
            .map(from_cassandra_decimal)
            .and_then(Result::ok)
            .unwrap_or(Decimal::ZERO);

        if row.order_type.eq_ignore_ascii_case("BUY") {
            lots.push(CostBasisLot {
                remaining_quantity: quantity,
                remaining_cost: trade_total_cost(total_amount, execution_fee_cost, network_cost),
            });
        } else if row.order_type.eq_ignore_ascii_case("SELL") {
            // A historical sell with no recorded entry (its BUY expired from
            // the 90-day history) must not fail the replay — that made every
            // later sell of the bot realize nothing.
            consume_available_cost_basis(&mut lots, quantity);
        }
    }

    lots.retain(|lot| lot.remaining_quantity > Decimal::ZERO && lot.remaining_cost > Decimal::ZERO);
    Ok(lots)
}

/// Net open base-asset quantity a bot currently holds, implied by its recorded
/// fills: Σ(BUY qty) − Σ(SELL qty), clamped at zero (a spot account can't hold a
/// short, so an over-sold history reads as flat). FAILED rows are skipped — they
/// never filled. Used by the spot signal-execution gate so a long-only bot never
/// sells what it doesn't own and never stacks redundant buys. Unlike
/// `build_open_cost_basis_lots`, this never errors on an over-sell — it is a
/// position read, not a cost-basis match.
pub(crate) fn net_open_position_from_rows(rows: &[HistoricalTradeCostRow]) -> Decimal {
    let mut net = Decimal::ZERO;
    for row in rows {
        if crate::trading::trade_recording::is_failed_status(row.status.as_deref()) {
            continue;
        }
        let qty = from_cassandra_decimal(row.quantity.clone()).unwrap_or(Decimal::ZERO);
        if row.order_type.eq_ignore_ascii_case("BUY") {
            net += qty;
        } else if row.order_type.eq_ignore_ascii_case("SELL") {
            net -= qty;
        }
    }
    net.max(Decimal::ZERO)
}

async fn load_open_cost_basis_lots(
    app_state: &AppState,
    bot_id: Uuid,
) -> Result<Vec<CostBasisLot>, AxumStatusCode> {
    let query = r#"
        SELECT order_type, quantity, total_amount, execution_fee_cost, network_cost, status
        FROM trading_history
        WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<HistoricalTradeCostRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id, 5000_i32), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    build_open_cost_basis_lots(rows).map_err(|_| AxumStatusCode::BAD_REQUEST)
}

fn normalize_exit_reason(raw: Option<&str>) -> Result<Option<&'static str>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let normalized = raw.trim().to_ascii_lowercase().replace([' ', '-'], "_");
    if normalized.is_empty() {
        return Ok(None);
    }

    match normalized.as_str() {
        "stop_loss" | "sl" | "loss_exit" | "defensive_exit" => Ok(Some("stop_loss")),
        "take_profit" | "tp" | "profit_target" | "target_profit" => Ok(Some("take_profit")),
        "trailing_stop" | "trailing_loss" | "trailing_exit" => Ok(Some("trailing_stop")),
        "manual" | "manual_exit" => Ok(Some("manual")),
        "signal" | "strategy_signal" | "sell_signal" => Ok(Some("signal")),
        "risk" | "risk_exit" | "risk_limit" => Ok(Some("risk")),
        _ => Err(format!(
            "Invalid exit_reason '{}'. Use one of: stop_loss, take_profit, trailing_stop, manual, signal, risk.",
            raw
        )),
    }
}

fn exit_event_for_reason(exit_reason: &str) -> &'static str {
    match exit_reason {
        "stop_loss" => "stop_loss_triggered",
        "take_profit" => "take_profit_hit",
        "trailing_stop" => "trailing_stop_triggered",
        "manual" => "manual_exit",
        "signal" => "strategy_signal_exit",
        "risk" => "risk_exit",
        _ => "sell_exit",
    }
}

fn parse_execution_order_type(raw: &str) -> Result<OrderType, String> {
    OrderType::parse(raw).ok_or_else(|| {
        "Invalid execution type. Must be MARKET, LIMIT, STOP, or STOP_LIMIT.".to_string()
    })
}

fn validate_execution_order_fields(
    order_type: OrderType,
    request: &CreateTradeOrder,
) -> Result<(), String> {
    if order_type.requires_price() && request.price.is_none() {
        return Err("This order type requires `price`.".to_string());
    }
    if order_type.requires_stop_price() && request.stop_price.is_none() {
        return Err("This order type requires `stop_price`.".to_string());
    }
    if matches!(order_type, OrderType::Market)
        && (request.price.is_some() || request.stop_price.is_some())
    {
        return Err("Market orders must not set `price` or `stop_price`.".to_string());
    }
    Ok(())
}

fn build_order_request(
    symbol: &str,
    side: OrderSide,
    request: &CreateTradeOrder,
    bot_leverage: Option<i32>,
    bot_margin_type: Option<&str>,
    broker_type: &BrokerType,
) -> Result<OrderRequest, String> {
    let order_type = parse_execution_order_type(request.execution_type())?;
    validate_execution_order_fields(order_type, request)?;

    let contract_type = parse_contract_type(request.contract_type.as_deref())?;
    let margin_mode = parse_margin_mode(request.margin_mode.as_deref())?
        .or_else(|| {
            bot_margin_type.and_then(|m| match m.to_ascii_lowercase().as_str() {
                "isolated" => Some(MarginMode::Isolated),
                "cross" | "crossed" => Some(MarginMode::Cross),
                _ => None,
            })
        })
        .or(if contract_type.is_derivative() {
            Some(MarginMode::Isolated)
        } else {
            None
        });
    let leverage = resolve_leverage(contract_type, request.leverage, bot_leverage, broker_type)?;

    Ok(OrderRequest {
        symbol: crate::brokers::canonical_broker_symbol(broker_type.clone(), symbol),
        side,
        order_type,
        quantity: request.quantity,
        price: request.price,
        stop_price: request.stop_price,
        time_in_force: None,
        leverage,
        contract_type,
        margin_mode,
        collateral: request.collateral,
        client_order_id: None,
        maker_first: false,
    })
}

/// For derivatives orders, ensure the broker has the requested leverage and
/// margin mode set on the symbol *before* we submit. CEX brokers like Bybit
/// and Binance Futures require these as separate calls.
async fn apply_pre_trade_settings(
    broker: &Arc<dyn Broker>,
    order: &OrderRequest,
) -> Result<(), String> {
    if !order.contract_type.is_derivative() {
        return Ok(());
    }
    if let Some(margin_mode) = order.margin_mode {
        if let Err(e) = broker.set_margin_mode(&order.symbol, margin_mode).await {
            // Many venues reject set_margin_mode when the position already uses
            // that mode (e.g. Bybit returns "leverage not modified"); treat as
            // soft-warning rather than hard failure when the message says so.
            let msg = e.to_string();
            if !msg.to_lowercase().contains("not modified") {
                return Err(format!("Failed to set margin mode: {}", msg));
            }
        }
    }
    if let Some(leverage) = order.leverage {
        if leverage > 1 {
            if let Err(e) = broker.set_leverage(&order.symbol, leverage).await {
                let msg = e.to_string();
                if !msg.to_lowercase().contains("not modified") {
                    return Err(format!("Failed to set leverage to {}x: {}", leverage, msg));
                }
            }
        }
    }
    Ok(())
}

fn build_advanced_execution_config(
    user: &UserInfo,
    broker_type: &BrokerType,
    request: &CreateTradeOrder,
) -> Result<Option<AdvancedExecutionConfig>, String> {
    let higher_tier = is_higher_tier_execution_enabled(&user.tier);
    let broker_onchain_like = is_onchain_like_broker(broker_type);

    let slippage_requested = request.enable_slippage_minimization.unwrap_or(false)
        || request.max_slippage_bps.is_some()
        || request.execution_slices.is_some();
    let mev_requested =
        request.enable_mev_protection.unwrap_or(false) || request.mev_price_guard_bps.is_some();

    if (slippage_requested || mev_requested) && !higher_tier {
        return Err(
            "Advanced execution is available only for Advanced, VIP, and Enterprise tiers"
                .to_string(),
        );
    }
    if mev_requested && !broker_onchain_like {
        return Err(
            "MEV-aware execution is available only for on-chain brokers (PancakeSwap/SushiSwap/OnChain)"
                .to_string(),
        );
    }

    let slippage_minimization = if higher_tier {
        request.enable_slippage_minimization.unwrap_or(true)
    } else {
        false
    };
    let mev_aware_execution = if higher_tier && broker_onchain_like {
        request.enable_mev_protection.unwrap_or(true)
    } else {
        false
    };

    if !slippage_minimization && !mev_aware_execution {
        return Ok(None);
    }

    let max_slippage_bps = request
        .max_slippage_bps
        .unwrap_or(DEFAULT_ADVANCED_EXEC_MAX_SLIPPAGE_BPS)
        .clamp(
            HIGHER_TIER_ADVANCED_EXEC_MIN_SLIPPAGE_BPS,
            HIGHER_TIER_ADVANCED_EXEC_MAX_SLIPPAGE_BPS,
        );
    let mev_guard_bps = request
        .mev_price_guard_bps
        .unwrap_or(DEFAULT_MEV_GUARD_BPS)
        .clamp(
            HIGHER_TIER_ADVANCED_EXEC_MIN_SLIPPAGE_BPS,
            HIGHER_TIER_ADVANCED_EXEC_MAX_SLIPPAGE_BPS,
        );
    let execution_slices = request
        .execution_slices
        .unwrap_or(if slippage_minimization {
            DEFAULT_ADVANCED_EXEC_SLICES
        } else {
            1
        })
        .clamp(1, MAX_ADVANCED_EXEC_SLICES);

    Ok(Some(AdvancedExecutionConfig {
        slippage_minimization,
        mev_aware_execution,
        execution_slices,
        max_slippage_rate: decimal_from_u16_bps(max_slippage_bps),
        mev_price_guard_rate: decimal_from_u16_bps(mev_guard_bps),
    }))
}

fn split_quantity(total_quantity: Decimal, slices: u8) -> Vec<Decimal> {
    if slices <= 1 {
        return vec![total_quantity];
    }
    let slice_count = i64::from(slices);
    let unit = total_quantity / Decimal::from_i64(slice_count).unwrap_or(Decimal::ONE);
    let mut chunks = Vec::with_capacity(slices as usize);
    let mut remaining = total_quantity;
    for idx in 0..slices {
        let is_last = idx == slices - 1;
        let chunk = if is_last { remaining } else { unit };
        chunks.push(chunk.max(Decimal::ZERO));
        remaining -= chunk;
    }
    chunks
}

fn adverse_move_exceeded(
    side: OrderSide,
    reference_price: Decimal,
    current_price: Decimal,
    max_move_rate: Decimal,
) -> bool {
    if reference_price <= Decimal::ZERO {
        return false;
    }
    match side {
        OrderSide::Buy => current_price > reference_price * (Decimal::ONE + max_move_rate),
        OrderSide::Sell => current_price < reference_price * (Decimal::ONE - max_move_rate),
    }
}

async fn execute_order_with_advanced_controls(
    broker: &Arc<dyn Broker>,
    order_request: OrderRequest,
    config: Option<AdvancedExecutionConfig>,
) -> Result<ExecutionSummary, String> {
    let symbol = order_request.symbol.clone();
    let side = order_request.side;
    let quantity = order_request.quantity;
    let Some(config) = config else {
        let market = broker
            .get_market_data(&symbol)
            .await
            .map_err(|e| format!("Failed to fetch market data for execution: {}", e))?;
        let quoted_price = execution_reference_price(side, &market);
        let order_response = broker
            .place_order(order_request)
            .await
            .map_err(|e| e.to_string())?;
        let order_response = settle_order_response(broker, &symbol, order_response).await?;
        return Ok(ExecutionSummary {
            executed_price: order_response.price,
            executed_quantity: order_response.filled_quantity,
            quoted_price: Some(order_response.quoted_price.unwrap_or(quoted_price)),
            execution_fee_cost: order_response.execution_fee_cost.unwrap_or(Decimal::ZERO),
            network_cost: order_response.network_cost.unwrap_or(Decimal::ZERO),
        });
    };

    let slices = if config.slippage_minimization {
        config.execution_slices
    } else {
        1
    };
    let mut reference_price: Option<Decimal> = None;
    let mut filled_quantity = Decimal::ZERO;
    let mut filled_notional = Decimal::ZERO;
    let mut quoted_notional = Decimal::ZERO;
    let mut execution_fee_cost = Decimal::ZERO;
    let mut network_cost = Decimal::ZERO;

    for chunk in split_quantity(quantity, slices) {
        if chunk <= Decimal::ZERO {
            continue;
        }

        let market = broker
            .get_market_data(&symbol)
            .await
            .map_err(|e| format!("Failed to fetch market data for advanced execution: {}", e))?;
        let quote_price = execution_reference_price(side, &market);
        let baseline = *reference_price.get_or_insert(quote_price);

        if config.mev_aware_execution
            && adverse_move_exceeded(side, baseline, quote_price, config.mev_price_guard_rate)
        {
            return Err(
                "MEV-aware protection halted execution due to adverse pre-trade price movement"
                    .to_string(),
            );
        }

        if config.slippage_minimization {
            let spread_rate = if market.price > Decimal::ZERO {
                decimal_abs(market.ask_price - market.bid_price) / market.price
            } else {
                Decimal::ZERO
            };
            let effective_slippage = config
                .max_slippage_rate
                .min(spread_rate * Decimal::new(3, 0));
            if adverse_move_exceeded(side, baseline, quote_price, effective_slippage) {
                return Err(
                    "Slippage minimization rejected execution because projected slippage exceeded the configured cap"
                        .to_string(),
                );
            }
        }

        let mut chunked_request = order_request.clone();
        chunked_request.quantity = chunk;
        chunked_request.order_type = OrderType::Market;
        chunked_request.price = None;
        chunked_request.stop_price = None;

        let order_response = broker
            .place_order(chunked_request)
            .await
            .map_err(|e| e.to_string())?;
        let order_response = settle_order_response(broker, &symbol, order_response).await?;
        filled_quantity += order_response.filled_quantity;
        filled_notional += order_response.filled_quantity * order_response.price;
        quoted_notional +=
            order_response.filled_quantity * order_response.quoted_price.unwrap_or(quote_price);
        execution_fee_cost += order_response.execution_fee_cost.unwrap_or(Decimal::ZERO);
        network_cost += order_response.network_cost.unwrap_or(Decimal::ZERO);
    }

    if filled_quantity <= Decimal::ZERO {
        return Err("Advanced execution completed with zero filled quantity".to_string());
    }

    Ok(ExecutionSummary {
        executed_price: filled_notional / filled_quantity,
        executed_quantity: filled_quantity,
        quoted_price: Some(quoted_notional / filled_quantity),
        execution_fee_cost,
        network_cost,
    })
}

fn fee_profile_for_broker(broker_type: &BrokerType) -> (Decimal, Decimal) {
    // Anchor on the per-broker schedule so backtest, MC, and live cost basis
    // share the same numbers. Legacy env vars still win when set, so an
    // operator can dial fees up/down without a redeploy.
    let schedule = crate::brokers::baseline_schedule(broker_type.clone(), ContractType::Spot);
    let (mut fee, mut slip) = crate::brokers::schedule_as_decimals(schedule);

    match broker_type {
        BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain => {
            if let Ok(raw) = env::var("VOLUME_TAX_BPS") {
                if let Ok(parsed) = raw.parse::<i64>() {
                    fee = decimal_from_bps(parsed);
                }
            }
            if let Ok(raw) = env::var("ONCHAIN_SLIPPAGE_BPS") {
                if let Ok(parsed) = raw.parse::<i64>() {
                    slip = decimal_from_bps(parsed);
                }
            }
            (fee, slip)
        }
        _ => {
            if let Ok(raw) = env::var("CEX_SWAP_TAX_BPS") {
                if let Ok(parsed) = raw.parse::<i64>() {
                    fee = decimal_from_bps(parsed);
                }
            }
            if let Ok(raw) = env::var("CEX_SLIPPAGE_BPS") {
                if let Ok(parsed) = raw.parse::<i64>() {
                    slip = decimal_from_bps(parsed);
                }
            }
            (fee, slip)
        }
    }
}

fn is_cex_broker(broker_type: &BrokerType) -> bool {
    !matches!(
        broker_type,
        BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain
    )
}

fn billing_model_default_for_tier(tier: i32) -> &'static str {
    match tier {
        0 => DEFAULT_FREE_BILLING_MODEL,
        1..=5 => "monthly",
        _ => ENTERPRISE_BILLING_MODEL_CUSTOM,
    }
}

pub(crate) fn is_performance_billing_model(billing_model: &str) -> bool {
    matches!(
        billing_model,
        PERFORMANCE_BILLING_MODEL_TIERED
            | PERFORMANCE_BILLING_MODEL_CUSTOM
            | "performance"
            | "performance_19_7"
            | "profit_share_19_7"
            | "performance_user_27_9"
            | "profit_share_user_27_9"
    )
}

fn default_monthly_trade_volume_cap_for_tier(tier: i32) -> Option<Decimal> {
    // Must be >= the "Monthly trading volume" advertised on the pricing page
    // (Frontend home.rs). Keep in sync with TierLimits::for_tier and free_tier.rs.
    match tier {
        0 => Some(Decimal::from(10_000)),    // Free — advertised $10,000
        1 => Some(Decimal::from(25_000)),    // Basic — advertised $25,000
        2 => Some(Decimal::from(100_000)),   // Pro — advertised $100,000
        3 => Some(Decimal::from(250_000)),   // Advanced — advertised $250,000
        4 => Some(Decimal::from(750_000)),   // VIP — advertised $750,000
        5 => Some(Decimal::from(1_000_000)), // Fund — advertised $800,000 (kept higher)
        _ => None,
    }
}

pub(crate) fn monthly_volume_cap_for_snapshot(snapshot: &UserBillingSnapshot) -> Option<Decimal> {
    // Tier 6+ OR enterprise billing model: no cap. Some accounts run on
    // enterprise contracts at lower tier numbers (custom deals), so honoring
    // the billing model here matters as much as the tier.
    if snapshot.tier >= 6 || snapshot.billing_model == ENTERPRISE_BILLING_MODEL_CUSTOM {
        return None;
    }
    let base = if snapshot.amount_tradeable > Decimal::ZERO {
        snapshot.amount_tradeable
    } else {
        default_monthly_trade_volume_cap_for_tier(snapshot.tier)?
    };
    Some(base + snapshot.monthly_volume_addon.max(Decimal::ZERO))
}

pub(crate) fn should_enforce_monthly_trade_volume_cap(snapshot: &UserBillingSnapshot) -> bool {
    !is_performance_billing_model(snapshot.billing_model.as_str())
}

/// What to do with a trade relative to the monthly volume cap.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum VolumeCapDecision {
    /// Under the base cap — proceed normally.
    Allow,
    /// Over the base cap but within the opt-in overage ceiling. Proceed, but
    /// the caller should surface that overage is being consumed.
    Overage {
        cap: Decimal,
        projected: Decimal,
        ceiling: Decimal,
    },
    /// Over everything available — block.
    Block { cap: Decimal, projected: Decimal },
}

/// The full cap decision, folding in opt-in overage.
///
/// Overage is deliberately BOUNDED and OPT-IN: a user must both flip
/// `volume_auto_overage_enabled` and set a non-zero `volume_overage_limit`.
/// Absent that, this collapses to the historical hard wall, so no existing
/// account can be silently pushed past its cap. The ceiling means overage can
/// never be an unbounded, surprise extension either.
pub(crate) fn evaluate_volume_cap(
    snapshot: &UserBillingSnapshot,
    trade_notional: Decimal,
) -> VolumeCapDecision {
    let Some(cap) = monthly_volume_cap_for_snapshot(snapshot) else {
        return VolumeCapDecision::Allow; // uncapped billing model
    };
    let projected = snapshot.amount_traded + trade_notional.max(Decimal::ZERO);
    if projected <= cap {
        return VolumeCapDecision::Allow;
    }
    let ceiling = if snapshot.volume_auto_overage_enabled {
        cap + snapshot.volume_overage_limit.max(Decimal::ZERO)
    } else {
        cap
    };
    if projected <= ceiling && ceiling > cap {
        VolumeCapDecision::Overage {
            cap,
            projected,
            ceiling,
        }
    } else {
        VolumeCapDecision::Block { cap, projected }
    }
}

pub(crate) async fn load_user_billing_snapshot(
    pg_pool: &PgPool,
    user_id: Uuid,
) -> Result<UserBillingSnapshot, AxumStatusCode> {
    let row: Option<(i32, String, i32, Decimal, Decimal, Decimal, Decimal, Decimal, DateTime<Utc>, bool, Decimal)> = sqlx::query_as(
        "SELECT tier, billing_model, performance_fee_bps, performance_net_realized_pnl, performance_fee_high_water_mark, amount_traded, amount_tradeable, monthly_volume_addon, reset_timestamp, volume_auto_overage_enabled, volume_overage_limit_usd FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(pg_pool)
    .await
    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(match row {
        Some((
            tier,
            billing_model,
            performance_fee_bps,
            performance_net_realized_pnl,
            performance_fee_high_water_mark,
            amount_traded,
            amount_tradeable,
            monthly_volume_addon,
            reset_timestamp,
            volume_auto_overage_enabled,
            volume_overage_limit,
        )) => UserBillingSnapshot {
            tier,
            billing_model,
            performance_fee_bps,
            performance_net_realized_pnl,
            performance_fee_high_water_mark,
            amount_traded,
            amount_tradeable,
            monthly_volume_addon,
            reset_timestamp,
            volume_auto_overage_enabled,
            volume_overage_limit,
        },
        None => UserBillingSnapshot {
            tier: 0,
            billing_model: billing_model_default_for_tier(0).to_string(),
            performance_fee_bps: DEFAULT_FREE_PERFORMANCE_FEE_BPS as i32,
            performance_net_realized_pnl: Decimal::ZERO,
            performance_fee_high_water_mark: Decimal::ZERO,
            amount_traded: Decimal::ZERO,
            amount_tradeable: Decimal::ZERO,
            monthly_volume_addon: Decimal::ZERO,
            reset_timestamp: Utc::now() + chrono::Duration::days(30),
            volume_auto_overage_enabled: false,
            volume_overage_limit: Decimal::ZERO,
        },
    })
}

async fn maybe_reset_monthly_volume_window(
    pg_pool: &PgPool,
    user_id: Uuid,
    snapshot: &mut UserBillingSnapshot,
) -> Result<(), AxumStatusCode> {
    if Utc::now() < snapshot.reset_timestamp {
        return Ok(());
    }

    let new_reset = Utc::now() + chrono::Duration::days(30);
    sqlx::query(
        "UPDATE users SET amount_traded = 0, monthly_volume_addon = 0, reset_timestamp = $1, updated_at = NOW() WHERE id = $2",
    )
    .bind(new_reset)
    .bind(user_id)
    .execute(pg_pool)
    .await
    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    snapshot.amount_traded = Decimal::ZERO;
    snapshot.monthly_volume_addon = Decimal::ZERO;
    snapshot.reset_timestamp = new_reset;
    Ok(())
}

async fn increment_monthly_traded_amount(
    pg_pool: &PgPool,
    user_id: Uuid,
    amount: Decimal,
) -> Result<(), AxumStatusCode> {
    if amount <= Decimal::ZERO {
        return Ok(());
    }

    sqlx::query(
        "UPDATE users SET amount_traded = amount_traded + $1, updated_at = NOW() WHERE id = $2",
    )
    .bind(amount)
    .bind(user_id)
    .execute(pg_pool)
    .await
    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(())
}

/// Compute the platform **volume fee** for a realizing (closing) CEX fill.
///
/// The fee is charged on the trade *notional* (`trade_notional`), not on
/// profit, so it applies whether the fill won or lost — that is the whole
/// point of a volume-based model, and it is why the rate is kept tiny (see
/// `billing_tiers::volume_fee_bps_for_tier`). `next_net_realized_pnl` still
/// tracks cumulative realized P&L (net of the fee) for reporting; the
/// high-water-mark field is retained for `users`-column compatibility and now
/// simply follows that running P&L peak — it no longer gates the fee.
pub(crate) fn calculate_volume_fee_state(
    trade_notional: Decimal,
    net_before_fee: Decimal,
    current_net_realized_pnl: Decimal,
    current_high_water_mark: Decimal,
    effective_bps: i32,
    volume_mode_selected: bool,
    is_cex: bool,
) -> VolumeFeeComputation {
    let gross_net_realized_pnl = current_net_realized_pnl + net_before_fee;
    if !(volume_mode_selected && is_cex) {
        return VolumeFeeComputation {
            fee_cost: Decimal::ZERO,
            next_net_realized_pnl: gross_net_realized_pnl,
            next_high_water_mark: current_high_water_mark,
        };
    }

    let fee_cost = trade_notional.max(Decimal::ZERO)
        * (Decimal::from_i32(effective_bps).unwrap_or(Decimal::ZERO)
            / Decimal::from_i32(10_000).unwrap_or(Decimal::ONE));
    let next_net_realized_pnl = gross_net_realized_pnl - fee_cost;
    let next_high_water_mark = current_high_water_mark.max(next_net_realized_pnl);

    VolumeFeeComputation {
        fee_cost,
        next_net_realized_pnl,
        next_high_water_mark,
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

    if !validate_order_side(request.execution_type()) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Invalid execution type. Must be MARKET, LIMIT, STOP, or STOP_LIMIT"
                .to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }
    if let Err(message) = validate_execution_order_fields(
        parse_execution_order_type(request.execution_type())
            .map_err(|_| AxumStatusCode::BAD_REQUEST)?,
        &request,
    ) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message,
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

    let bot_rows: Vec<BotRow> = app_state
        .cassandra
        .execute_typed(select_bot_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_row = bot_rows
        .into_iter()
        .next()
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
            }));
        }
    };

    let trade_id = Uuid::new_v4();
    let mut executed_price = Decimal::ZERO;
    let mut executed_quantity = Decimal::ZERO;
    let mut quoted_price: Option<Decimal> = None;
    let mut execution_fee_cost = Decimal::ZERO;
    let mut network_cost = Decimal::ZERO;
    let mut user_billing = load_user_billing_snapshot(&app_state.pg_pool, bot_row.user_id).await?;
    if should_enforce_monthly_trade_volume_cap(&user_billing) {
        maybe_reset_monthly_volume_window(&app_state.pg_pool, bot_row.user_id, &mut user_billing)
            .await?;
    }

    // Execute trade (or simulation)
    if !simulation_mode {
        let (api_key, secret_key, passphrase, is_testnet) = if matches!(
            broker_type,
            BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain
        ) {
            (String::new(), String::new(), None, false)
        } else {
            load_bot_credentials(app_state.cassandra.clone(), &bot_row).await?
        };

        let broker_config = BrokerConfig {
            broker_type: broker_type.clone(),
            api_key,
            secret_key,
            passphrase,
            is_testnet,
            onchain: None,
            gmx_chain_id: None,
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
                let venue_symbol =
                    crate::brokers::canonical_broker_symbol(broker.get_type(), &symbol);
                let market_data = broker
                    .get_market_data(&venue_symbol)
                    .await
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
                let notional = request.quantity * market_data.price;
                if should_enforce_monthly_trade_volume_cap(&user_billing) {
                    match evaluate_volume_cap(&user_billing, notional) {
                        VolumeCapDecision::Allow => {}
                        VolumeCapDecision::Overage {
                            cap,
                            projected,
                            ceiling,
                        } => {
                            // Opt-in, user-bounded relief: the trade runs past
                            // the base cap but stays within the ceiling the user
                            // set, so a bot never halts mid-position for someone
                            // who explicitly enabled overage. Logged for billing
                            // reconciliation and so the behaviour is auditable.
                            tracing::info!(
                                user = %bot_row.user_id,
                                %cap, %projected, %ceiling,
                                "monthly volume cap exceeded within opt-in overage ceiling — allowing"
                            );
                        }
                        VolumeCapDecision::Block { cap, projected } => {
                            return Ok(Json(TradeOrderResponse {
                                success: false,
                                message: format!(
                                    "Monthly trade volume cap exceeded. Projected: {:.2}, cap: {:.2}. Enable volume overage (with a limit) or switch to a fee-based plan to trade past the monthly volume cap.",
                                    projected, cap
                                ),
                                trade_id: None,
                                executed_price: None,
                                executed_quantity: None,
                            }));
                        }
                    }
                }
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

                let advanced_config =
                    match build_advanced_execution_config(&user, &broker_type, &request) {
                        Ok(cfg) => cfg,
                        Err(msg) => {
                            return Ok(Json(TradeOrderResponse {
                                success: false,
                                message: msg,
                                trade_id: None,
                                executed_price: None,
                                executed_quantity: None,
                            }));
                        }
                    };

                let order_request = match build_order_request(
                    &symbol,
                    OrderSide::Buy,
                    &request,
                    bot_row.leverage,
                    bot_row.margin_type.as_deref(),
                    &broker_type,
                ) {
                    Ok(order_request) => order_request,
                    Err(message) => {
                        return Ok(Json(TradeOrderResponse {
                            success: false,
                            message,
                            trade_id: None,
                            executed_price: None,
                            executed_quantity: None,
                        }));
                    }
                };

                if advanced_config.is_some()
                    && !matches!(order_request.order_type, OrderType::Market)
                {
                    return Ok(Json(TradeOrderResponse {
                        success: false,
                        message:
                            "Advanced execution controls currently support only MARKET orders."
                                .to_string(),
                        trade_id: None,
                        executed_price: None,
                        executed_quantity: None,
                    }));
                }

                if let Err(message) = apply_pre_trade_settings(&broker, &order_request).await {
                    return Ok(Json(TradeOrderResponse {
                        success: false,
                        message,
                        trade_id: None,
                        executed_price: None,
                        executed_quantity: None,
                    }));
                }

                match execute_order_with_advanced_controls(&broker, order_request, advanced_config)
                    .await
                {
                    Ok(summary) => {
                        executed_price = summary.executed_price;
                        executed_quantity = summary.executed_quantity;
                        quoted_price = summary.quoted_price;
                        execution_fee_cost = fee_cost_for_trade(
                            &broker_type,
                            summary.executed_price * summary.executed_quantity,
                            summary.execution_fee_cost,
                        );
                        network_cost = summary.network_cost;
                    }
                    Err(e) => {
                        let lifecycle = OrderLifecycleService::new();
                        let _ = lifecycle
                            .record_event(
                                bot_row.user_id,
                                bot_row.org_id,
                                "unknown",
                                "rejected",
                                Some(&e),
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
        execution_fee_cost = fee_cost_for_trade(
            &broker_type,
            executed_quantity * executed_price,
            Decimal::ZERO,
        );
        if should_enforce_monthly_trade_volume_cap(&user_billing) {
            let simulated_notional = executed_quantity * executed_price;
            match evaluate_volume_cap(&user_billing, simulated_notional) {
                VolumeCapDecision::Allow => {}
                VolumeCapDecision::Overage {
                    cap,
                    projected,
                    ceiling,
                } => {
                    tracing::info!(%cap, %projected, %ceiling, "monthly volume cap exceeded within opt-in overage ceiling — allowing");
                }
                VolumeCapDecision::Block { cap, projected } => {
                    return Ok(Json(TradeOrderResponse {
                        success: false,
                        message: format!(
                            "Monthly trade volume cap exceeded. Projected: {:.2}, cap: {:.2}. Enable volume overage (with a limit) or switch to a fee-based plan to trade past the monthly volume cap.",
                            projected, cap
                        ),
                        trade_id: None,
                        executed_price: None,
                        executed_quantity: None,
                    }));
                }
            }
        }
    }

    let total_amount = executed_quantity * executed_price;

    let insert_trade_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    app_state
        .cassandra
        .execute_rows(
            insert_trade_q,
            (
                request.bot_id,
                CqlTimestamp(Utc::now().timestamp_millis()),
                trade_id,
                "BUY",
                to_cassandra_decimal(&executed_quantity)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&executed_price)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&total_amount)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&Decimal::ZERO)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&quoted_price.unwrap_or(executed_price))
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&execution_fee_cost)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&network_cost)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let risk_service = RiskService::new(app_state.cassandra.clone());
    let _ = risk_service
        .record_daily_trade(
            bot_row.org_id,
            bot_row.user_id,
            "user",
            bot_row.user_id,
            total_amount,
            Decimal::ZERO,
        )
        .await;
    let _ = risk_service
        .record_daily_trade(
            bot_row.org_id,
            bot_row.user_id,
            "bot",
            bot_row.id,
            total_amount,
            Decimal::ZERO,
        )
        .await;
    if let Some(strategy_id) = bot_row.strategy_id {
        let _ = risk_service
            .record_daily_trade(
                bot_row.org_id,
                bot_row.user_id,
                "strategy",
                strategy_id,
                total_amount,
                Decimal::ZERO,
            )
            .await;
    }

    // Increment counters
    let inc_counters_q =
        r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1 WHERE bot_id = ?"#;
    app_state
        .cassandra
        .execute_rows(inc_counters_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
    if should_enforce_monthly_trade_volume_cap(&user_billing) {
        increment_monthly_traded_amount(&app_state.pg_pool, bot_row.user_id, total_amount).await?;
    }

    lead_scoring::track_user_event_best_effort(
        &app_state,
        bot_row.user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "trade_executed",
    )
    .await;

    let audit = AuditService::new();
    let audit_metadata = json!({
        "trade_id": trade_id,
        "bot_id": request.bot_id,
        "symbol": symbol,
        "order_type": "BUY",
        "execution_type": request.execution_type(),
        "order_side": request.execution_type(),
        "simulation_mode": simulation_mode,
        "quantity": executed_quantity.to_string(),
        "executed_price": executed_price.to_string(),
        "quoted_price": quoted_price.map(|value| value.to_string()),
        "total_amount": total_amount.to_string(),
        "execution_fee_cost": execution_fee_cost.to_string(),
        "network_cost": network_cost.to_string(),
    });
    let _ = audit
        .record_event(
            bot_row.user_id,
            bot_row.org_id,
            Some(bot_row.user_id),
            "trade.buy",
            "trading_order",
            audit_metadata.clone(),
        )
        .await;

    let lifecycle = OrderLifecycleService::new();
    let _ = lifecycle
        .record_event(
            bot_row.user_id,
            bot_row.org_id,
            &trade_id.to_string(),
            "executed",
            None,
            audit_metadata,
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
    if !validate_order_side(request.execution_type()) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message: "Invalid execution type. Must be MARKET, LIMIT, STOP, or STOP_LIMIT"
                .to_string(),
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }
    if let Err(message) = validate_execution_order_fields(
        parse_execution_order_type(request.execution_type())
            .map_err(|_| AxumStatusCode::BAD_REQUEST)?,
        &request,
    ) {
        return Ok(Json(TradeOrderResponse {
            success: false,
            message,
            trade_id: None,
            executed_price: None,
            executed_quantity: None,
        }));
    }
    let exit_reason = match normalize_exit_reason(request.exit_reason.as_deref()) {
        Ok(exit_reason) => exit_reason,
        Err(message) => {
            return Ok(Json(TradeOrderResponse {
                success: false,
                message,
                trade_id: None,
                executed_price: None,
                executed_quantity: None,
            }));
        }
    };
    let exit_event = exit_reason.map(exit_event_for_reason);

    // Fetch bot using execute_typed
    let select_bot_q = r#"
        SELECT id, symbol, simulation_mode, is_active, broker,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, user_id, credential_id,
               strategy_id, leverage, margin_type, org_id
        FROM trading_bots WHERE id = ?
    "#;

    let bot_rows: Vec<BotRow> = app_state
        .cassandra
        .execute_typed(select_bot_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_row = bot_rows
        .into_iter()
        .next()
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
        None => {
            return Ok(Json(TradeOrderResponse {
                success: false,
                message: format!("Unsupported broker: {}", broker_str),
                trade_id: None,
                executed_price: None,
                executed_quantity: None,
            }));
        }
    };

    let trade_id = Uuid::new_v4();
    let mut executed_price = Decimal::ZERO;
    let mut executed_quantity = Decimal::ZERO;
    let mut quoted_price: Option<Decimal> = None;
    let mut execution_fee_cost = Decimal::ZERO;
    let mut network_cost = Decimal::ZERO;
    let mut user_billing = load_user_billing_snapshot(&app_state.pg_pool, bot_row.user_id).await?;
    if should_enforce_monthly_trade_volume_cap(&user_billing) {
        maybe_reset_monthly_volume_window(&app_state.pg_pool, bot_row.user_id, &mut user_billing)
            .await?;
    }

    // Execute or simulate
    if !simulation_mode {
        let (api_key, secret_key, passphrase, is_testnet) = if matches!(
            broker_type,
            BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain
        ) {
            (String::new(), String::new(), None, false)
        } else {
            load_bot_credentials(app_state.cassandra.clone(), &bot_row).await?
        };

        let broker_config = BrokerConfig {
            broker_type: broker_type.clone(),
            api_key,
            secret_key,
            passphrase,
            is_testnet,
            onchain: None,
            gmx_chain_id: None,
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
                let venue_symbol =
                    crate::brokers::canonical_broker_symbol(broker.get_type(), &symbol);
                let market_data = broker
                    .get_market_data(&venue_symbol)
                    .await
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
                let notional = request.quantity * market_data.price;
                if should_enforce_monthly_trade_volume_cap(&user_billing) {
                    match evaluate_volume_cap(&user_billing, notional) {
                        VolumeCapDecision::Allow => {}
                        VolumeCapDecision::Overage {
                            cap,
                            projected,
                            ceiling,
                        } => {
                            // Opt-in, user-bounded relief: the trade runs past
                            // the base cap but stays within the ceiling the user
                            // set, so a bot never halts mid-position for someone
                            // who explicitly enabled overage. Logged for billing
                            // reconciliation and so the behaviour is auditable.
                            tracing::info!(
                                user = %bot_row.user_id,
                                %cap, %projected, %ceiling,
                                "monthly volume cap exceeded within opt-in overage ceiling — allowing"
                            );
                        }
                        VolumeCapDecision::Block { cap, projected } => {
                            return Ok(Json(TradeOrderResponse {
                                success: false,
                                message: format!(
                                    "Monthly trade volume cap exceeded. Projected: {:.2}, cap: {:.2}. Enable volume overage (with a limit) or switch to a fee-based plan to trade past the monthly volume cap.",
                                    projected, cap
                                ),
                                trade_id: None,
                                executed_price: None,
                                executed_quantity: None,
                            }));
                        }
                    }
                }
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

                let advanced_config =
                    match build_advanced_execution_config(&user, &broker_type, &request) {
                        Ok(cfg) => cfg,
                        Err(msg) => {
                            return Ok(Json(TradeOrderResponse {
                                success: false,
                                message: msg,
                                trade_id: None,
                                executed_price: None,
                                executed_quantity: None,
                            }));
                        }
                    };
                let order_request = match build_order_request(
                    &symbol,
                    OrderSide::Sell,
                    &request,
                    bot_row.leverage,
                    bot_row.margin_type.as_deref(),
                    &broker_type,
                ) {
                    Ok(order_request) => order_request,
                    Err(message) => {
                        return Ok(Json(TradeOrderResponse {
                            success: false,
                            message,
                            trade_id: None,
                            executed_price: None,
                            executed_quantity: None,
                        }));
                    }
                };
                if advanced_config.is_some()
                    && !matches!(order_request.order_type, OrderType::Market)
                {
                    return Ok(Json(TradeOrderResponse {
                        success: false,
                        message:
                            "Advanced execution controls currently support only MARKET orders."
                                .to_string(),
                        trade_id: None,
                        executed_price: None,
                        executed_quantity: None,
                    }));
                }
                if let Err(message) = apply_pre_trade_settings(&broker, &order_request).await {
                    return Ok(Json(TradeOrderResponse {
                        success: false,
                        message,
                        trade_id: None,
                        executed_price: None,
                        executed_quantity: None,
                    }));
                }
                match execute_order_with_advanced_controls(&broker, order_request, advanced_config)
                    .await
                {
                    Ok(summary) => {
                        executed_price = summary.executed_price;
                        executed_quantity = summary.executed_quantity;
                        quoted_price = summary.quoted_price;
                        execution_fee_cost = fee_cost_for_trade(
                            &broker_type,
                            summary.executed_price * summary.executed_quantity,
                            summary.execution_fee_cost,
                        );
                        network_cost = summary.network_cost;
                    }
                    Err(e) => {
                        let lifecycle = OrderLifecycleService::new();
                        let _ = lifecycle
                            .record_event(
                                bot_row.user_id,
                                bot_row.org_id,
                                "unknown",
                                "rejected",
                                Some(&e),
                                json!({
                                    "bot_id": bot_row.id.to_string(),
                                    "symbol": symbol,
                                    "exit_reason": exit_reason,
                                    "exit_event": exit_event,
                                }),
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
        execution_fee_cost = fee_cost_for_trade(
            &broker_type,
            executed_quantity * executed_price,
            Decimal::ZERO,
        );
        if should_enforce_monthly_trade_volume_cap(&user_billing) {
            let simulated_notional = executed_quantity * executed_price;
            match evaluate_volume_cap(&user_billing, simulated_notional) {
                VolumeCapDecision::Allow => {}
                VolumeCapDecision::Overage {
                    cap,
                    projected,
                    ceiling,
                } => {
                    tracing::info!(%cap, %projected, %ceiling, "monthly volume cap exceeded within opt-in overage ceiling — allowing");
                }
                VolumeCapDecision::Block { cap, projected } => {
                    return Ok(Json(TradeOrderResponse {
                        success: false,
                        message: format!(
                            "Monthly trade volume cap exceeded. Projected: {:.2}, cap: {:.2}. Enable volume overage (with a limit) or switch to a fee-based plan to trade past the monthly volume cap.",
                            projected, cap
                        ),
                        trade_id: None,
                        executed_price: None,
                        executed_quantity: None,
                    }));
                }
            }
        }
    }

    let total_amount = executed_price * executed_quantity;
    let mut open_lots = load_open_cost_basis_lots(&app_state, request.bot_id).await?;
    let entry_cost_basis = consume_cost_basis_lots(&mut open_lots, executed_quantity)
        .map_err(|_| AxumStatusCode::BAD_REQUEST)?;
    let net_sell_proceeds = trade_net_proceeds(total_amount, execution_fee_cost, network_cost);
    let net_before_fee = net_sell_proceeds - entry_cost_basis;

    let effective_bps =
        effective_volume_fee_bps(user_billing.performance_fee_bps, user_billing.tier);

    let volume_mode_selected =
        effective_bps > 0 && is_performance_billing_model(user_billing.billing_model.as_str());

    let volume_fee_state = calculate_volume_fee_state(
        total_amount,
        net_before_fee,
        user_billing.performance_net_realized_pnl,
        user_billing.performance_fee_high_water_mark,
        effective_bps,
        volume_mode_selected,
        is_cex_broker(&broker_type),
    );
    let volume_fee_cost = volume_fee_state.fee_cost;

    let profit_loss = net_before_fee - volume_fee_cost;

    sqlx::query(
        r#"
        UPDATE users
        SET performance_fees_accrued = performance_fees_accrued + $1,
            performance_net_realized_pnl = $2,
            performance_fee_high_water_mark = $3,
            updated_at = NOW()
        WHERE id = $4
        "#,
    )
    .bind(volume_fee_cost)
    .bind(volume_fee_state.next_net_realized_pnl)
    .bind(volume_fee_state.next_high_water_mark)
    .bind(bot_row.user_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let insert_trade_q = r#"
        INSERT INTO trading_history (bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;
    app_state
        .cassandra
        .execute_rows(
            insert_trade_q,
            (
                request.bot_id,
                CqlTimestamp(Utc::now().timestamp_millis()),
                trade_id,
                "SELL",
                to_cassandra_decimal(&executed_quantity)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&executed_price)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&total_amount)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&profit_loss)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&quoted_price.unwrap_or(executed_price))
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&execution_fee_cost)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
                to_cassandra_decimal(&network_cost)
                    .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let risk_service = RiskService::new(app_state.cassandra.clone());
    let _ = risk_service
        .record_daily_trade(
            bot_row.org_id,
            bot_row.user_id,
            "user",
            bot_row.user_id,
            total_amount,
            profit_loss,
        )
        .await;
    let _ = risk_service
        .record_daily_trade(
            bot_row.org_id,
            bot_row.user_id,
            "bot",
            bot_row.id,
            total_amount,
            profit_loss,
        )
        .await;
    if let Some(strategy_id) = bot_row.strategy_id {
        let _ = risk_service
            .record_daily_trade(
                bot_row.org_id,
                bot_row.user_id,
                "strategy",
                strategy_id,
                total_amount,
                profit_loss,
            )
            .await;
    }

    // Update counters
    let is_winning_trade = profit_loss > Decimal::ZERO;
    let update_counters_q = r#"UPDATE bot_performance_counters SET total_trades = total_trades + 1, winning_trades = winning_trades + ? WHERE bot_id = ?"#;
    app_state
        .cassandra
        .execute_rows(
            update_counters_q,
            (
                scylla::value::Counter(if is_winning_trade { 1_i64 } else { 0_i64 }),
                request.bot_id,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
    if should_enforce_monthly_trade_volume_cap(&user_billing) {
        increment_monthly_traded_amount(&app_state.pg_pool, bot_row.user_id, total_amount).await?;
    }

    // Update metrics (read-modify-write)
    let select_metrics_q = r#"SELECT max_profit, max_loss, total_profit_loss FROM bot_performance_metrics WHERE bot_id = ?"#;
    let metrics_rows: Vec<MetricsRow> = app_state
        .cassandra
        .execute_typed(select_metrics_q, (request.bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    // Cassandra UPDATE is an upsert, so this also creates the row on a bot's
    // first sell.
    {
        let prior = metrics_rows.into_iter().next();
        let prev_max = prior.as_ref().and_then(|m| m.max_profit).unwrap_or(0.0);
        let prev_min = prior.as_ref().and_then(|m| m.max_loss).unwrap_or(0.0);
        let prev_total = prior.as_ref().and_then(|m| m.total_profit_loss).unwrap_or(0.0);
        let pnl = profit_loss.to_f64().unwrap_or(0.0);

        let update_metrics_q = r#"UPDATE bot_performance_metrics SET total_profit_loss = ?, max_profit = ?, max_loss = ?, updated_at = ? WHERE bot_id = ?"#;
        app_state
            .cassandra
            .execute_rows(
                update_metrics_q,
                (
                    prev_total + pnl,
                    prev_max.max(pnl),
                    prev_min.min(pnl),
                    CqlTimestamp(Utc::now().timestamp_millis()),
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

    let audit = AuditService::new();
    let audit_metadata = json!({
        "trade_id": trade_id,
        "bot_id": request.bot_id,
        "symbol": symbol,
        "order_type": "SELL",
        "execution_type": request.execution_type(),
        "order_side": request.execution_type(),
        "simulation_mode": simulation_mode,
        "quantity": executed_quantity.to_string(),
        "executed_price": executed_price.to_string(),
        "quoted_price": quoted_price.map(|value| value.to_string()),
        "total_amount": total_amount.to_string(),
        "entry_cost_basis": entry_cost_basis.to_string(),
        "execution_fee_cost": execution_fee_cost.to_string(),
        "network_cost": network_cost.to_string(),
        "net_profit_loss": profit_loss.to_string(),
        "volume_fee_cost": volume_fee_cost.to_string(),
        "exit_reason": exit_reason,
        "exit_event": exit_event,
        "is_stop_loss": exit_reason == Some("stop_loss"),
        "is_take_profit": exit_reason == Some("take_profit"),
    });
    let _ = audit
        .record_event(
            bot_row.user_id,
            bot_row.org_id,
            Some(bot_row.user_id),
            "trade.sell",
            "trading_order",
            audit_metadata.clone(),
        )
        .await;

    let lifecycle = OrderLifecycleService::new();
    let _ = lifecycle
        .record_event(
            bot_row.user_id,
            bot_row.org_id,
            &trade_id.to_string(),
            "executed",
            exit_event,
            audit_metadata,
        )
        .await;

    Ok(Json(TradeOrderResponse {
        success: true,
        message: if simulation_mode {
            format!(
                "Simulated sell order executed. Net P&L after execution costs/volume-fee: {:.4} (volume fee: {:.4})",
                profit_loss, volume_fee_cost
            )
        } else {
            format!(
                "Sell order executed successfully. Net P&L after execution costs/volume-fee: {:.4} (volume fee: {:.4})",
                profit_loss, volume_fee_cost
            )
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
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
    AxumQuery(params): AxumQuery<HistoryQuery>,
) -> Result<Json<Vec<TradingHistory>>, AxumStatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| AxumStatusCode::UNAUTHORIZED)?;
    can_access_bot_read(&app_state, bot_id, requester_id, internal_admin).await?;

    let limit = params.limit.unwrap_or(100).min(1000);
    // CQL LIMIT takes `int` (32-bit). The scylla driver's type-check
    // rejects an i64 against Native(Int), so cast here. clamped to 1000
    // above so the truncation is harmless.
    let limit_i32: i32 = limit.try_into().unwrap_or(1000);

    let query = r#"
        SELECT bot_id, timestamp, trade_id, order_type, quantity, price, total_amount, profit_loss, quoted_price, execution_fee_cost, network_cost, status, error_message
        FROM trading_history
        WHERE bot_id = ? LIMIT ?
    "#;
    let rows: Vec<CassandraTradingHistoryRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id, limit_i32), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(%bot_id, limit, error = ?e, "get_trading_history: cassandra query failed");
            AxumStatusCode::INTERNAL_SERVER_ERROR
        })?;

    tracing::info!(
        %bot_id,
        %requester_id,
        limit,
        rows_returned = rows.len(),
        "get_trading_history: query returned rows (0 means no fills recorded for this bot_id — check engine record_bot_trade logs)"
    );

    let history = rows
        .into_iter()
        .map(|row| TradingHistory {
            id: row.trade_id,
            bot_id: row.bot_id,
            order_type: row.order_type,
            quantity: from_cassandra_decimal(row.quantity).unwrap_or(Decimal::ZERO),
            price: from_cassandra_decimal(row.price).unwrap_or(Decimal::ZERO),
            total_amount: from_cassandra_decimal(row.total_amount).unwrap_or(Decimal::ZERO),
            profit_loss: row
                .profit_loss
                .map(from_cassandra_decimal)
                .and_then(Result::ok),
            quoted_price: row
                .quoted_price
                .map(from_cassandra_decimal)
                .and_then(Result::ok),
            execution_fee_cost: row
                .execution_fee_cost
                .map(from_cassandra_decimal)
                .and_then(Result::ok),
            network_cost: row
                .network_cost
                .map(from_cassandra_decimal)
                .and_then(Result::ok),
            timestamp: DateTime::from_timestamp_millis(row.timestamp.0).unwrap_or_else(Utc::now),
            // Normalize legacy NULL status to "FILLED" so the frontend can rely
            // on a concrete value; carry the failure reason through verbatim.
            status: Some(row.status.clone().unwrap_or_else(|| {
                crate::trading::trade_recording::TRADE_STATUS_FILLED.to_string()
            })),
            error_message: row.error_message.clone(),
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

async fn can_access_bot_read(
    app_state: &AppState,
    bot_id: Uuid,
    requester_id: Uuid,
    internal_admin: InternalAdminAccess,
) -> Result<(), AxumStatusCode> {
    let rows: Vec<(Uuid, Option<Uuid>)> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id, org_id FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;

    let (owner_id, org_id) = rows.into_iter().next().ok_or(AxumStatusCode::NOT_FOUND)?;
    if owner_id == requester_id || internal_admin.0 {
        return Ok(());
    }

    if let Some(org_id) = org_id {
        require_org_role(&app_state.pg_pool, org_id, requester_id, OrgRole::Viewer)
            .await
            .map_err(|_| AxumStatusCode::FORBIDDEN)?;
        return Ok(());
    }

    Err(AxumStatusCode::FORBIDDEN)
}

// ───────── GMX V2 (on-chain perps) endpoints ─────────
//
// GMX V2 signing happens on the user's wallet via MetaMask / WalletConnect on the
// frontend — the bot never touches the user's private key. The flow is:
//
//   1. Frontend POST /api/trading/gmx/prepare with bot_id + leverage + collateral.
//      Backend validates the bot, caps leverage at the broker max, and returns
//      an UnsignedEvmOrder containing (a) the GMX ExchangeRouter address, (b) a
//      structured `intent` for the frontend's GMX SDK to ABI-encode, and (c) a
//      human-readable description for the wallet UI.
//   2. Frontend asks the wallet to sign + broadcast the resulting transaction.
//   3. Frontend POST /api/trading/gmx/confirm with the resulting tx_hash so we
//      can persist the trade intent and start tracking the position.

#[derive(Debug, Deserialize)]
pub struct GmxPrepareRequest {
    pub bot_id: Uuid,
    pub side: String, // "buy" / "sell" (long / short)
    pub quantity: Decimal,
    pub collateral: Decimal,
    pub leverage: Option<u32>,
    pub price: Option<Decimal>,
    pub wallet_address: String,
    #[serde(default)]
    pub contract_type: Option<String>,
}

#[derive(Debug, serde::Serialize)]
pub struct GmxPrepareResponse {
    pub success: bool,
    pub message: String,
    pub trade_intent_id: Option<Uuid>,
    pub unsigned_order: Option<crate::brokers::traits::UnsignedEvmOrder>,
}

#[axum::debug_handler]
pub async fn gmx_prepare_order(
    axum::extract::State(app_state): axum::extract::State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<GmxPrepareRequest>,
) -> Result<Json<GmxPrepareResponse>, AxumStatusCode> {
    let select_bot_q = r#"
        SELECT id, symbol, simulation_mode, is_active, broker,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, user_id, credential_id,
               strategy_id, leverage, margin_type, org_id
        FROM trading_bots WHERE id = ?
    "#;
    let bot_rows: Vec<BotRow> = app_state
        .cassandra
        .execute_typed(select_bot_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
    let bot_row = bot_rows
        .into_iter()
        .next()
        .ok_or(AxumStatusCode::NOT_FOUND)?;

    if bot_row.user_id.to_string() != user.id {
        return Ok(Json(GmxPrepareResponse {
            success: false,
            message: "Trading bot not found or access denied".to_string(),
            trade_intent_id: None,
            unsigned_order: None,
        }));
    }
    if !bot_row.is_active {
        return Ok(Json(GmxPrepareResponse {
            success: false,
            message: "Trading bot is not active".to_string(),
            trade_intent_id: None,
            unsigned_order: None,
        }));
    }

    let broker_type = match broker_type_from_str(&bot_row.broker) {
        Some(BrokerType::GmxV2) => BrokerType::GmxV2,
        _ => {
            return Ok(Json(GmxPrepareResponse {
                success: false,
                message: "This endpoint is only valid for GMX V2 bots".to_string(),
                trade_intent_id: None,
                unsigned_order: None,
            }));
        }
    };

    let side = match request.side.trim().to_ascii_lowercase().as_str() {
        "buy" | "long" => OrderSide::Buy,
        "sell" | "short" => OrderSide::Sell,
        other => {
            return Ok(Json(GmxPrepareResponse {
                success: false,
                message: format!("Invalid side '{}'. Use 'buy' or 'sell'.", other),
                trade_intent_id: None,
                unsigned_order: None,
            }));
        }
    };

    let contract_type = match parse_contract_type(request.contract_type.as_deref()) {
        Ok(ct) if ct.is_derivative() => ct,
        Ok(_) => ContractType::LinearPerpetual,
        Err(e) => {
            return Ok(Json(GmxPrepareResponse {
                success: false,
                message: e,
                trade_intent_id: None,
                unsigned_order: None,
            }));
        }
    };

    let leverage = match resolve_leverage(
        contract_type,
        request.leverage,
        bot_row.leverage,
        &broker_type,
    ) {
        Ok(Some(l)) => Some(l),
        Ok(None) => Some(1),
        Err(e) => {
            return Ok(Json(GmxPrepareResponse {
                success: false,
                message: e,
                trade_intent_id: None,
                unsigned_order: None,
            }));
        }
    };

    let order_request = OrderRequest {
        symbol: crate::brokers::canonical_broker_symbol(broker_type.clone(), &bot_row.symbol),
        side,
        order_type: if request.price.is_some() {
            OrderType::Limit
        } else {
            OrderType::Market
        },
        quantity: request.quantity,
        price: request.price,
        stop_price: None,
        time_in_force: None,
        leverage,
        contract_type,
        margin_mode: Some(MarginMode::Isolated),
        collateral: Some(request.collateral),
        client_order_id: None,
        maker_first: false,
    };

    let broker_config = BrokerConfig {
        broker_type: broker_type.clone(),
        api_key: String::new(),
        secret_key: String::new(),
        passphrase: None,
        is_testnet: false,
        onchain: None,
        gmx_chain_id: None,
    };
    if let Err(e) = BrokerFactory::validate_config(&broker_config) {
        return Ok(Json(GmxPrepareResponse {
            success: false,
            message: format!("Invalid broker configuration: {}", e),
            trade_intent_id: None,
            unsigned_order: None,
        }));
    }
    let broker = match BrokerFactory::create_broker(broker_config) {
        Ok(b) => b,
        Err(e) => {
            return Ok(Json(GmxPrepareResponse {
                success: false,
                message: format!("Failed to create broker: {}", e),
                trade_intent_id: None,
                unsigned_order: None,
            }));
        }
    };

    match broker
        .prepare_evm_order(order_request, &request.wallet_address)
        .await
    {
        Ok(unsigned) => {
            let trade_intent_id = Uuid::new_v4();
            let lifecycle = OrderLifecycleService::new();
            let _ = lifecycle
                .record_event(
                    bot_row.user_id,
                    bot_row.org_id,
                    &trade_intent_id.to_string(),
                    "gmx_intent_prepared",
                    None,
                    json!({
                        "bot_id": bot_row.id.to_string(),
                        "symbol": bot_row.symbol,
                        "leverage": leverage,
                        "wallet_address": request.wallet_address,
                    }),
                )
                .await;
            Ok(Json(GmxPrepareResponse {
                success: true,
                message:
                    "Unsigned GMX order prepared. Sign with the user's wallet on the frontend."
                        .to_string(),
                trade_intent_id: Some(trade_intent_id),
                unsigned_order: Some(unsigned),
            }))
        }
        Err(e) => {
            let reason = e.to_string();
            let lifecycle = OrderLifecycleService::new();
            let _ = lifecycle
                .record_event(
                    bot_row.user_id,
                    bot_row.org_id,
                    &format!(
                        "gmx-prep-{}-{}",
                        bot_row.id,
                        chrono::Utc::now().timestamp_millis()
                    ),
                    "rejected",
                    Some(&reason),
                    json!({
                        "bot_id": bot_row.id.to_string(),
                        "symbol": bot_row.symbol,
                        "stage": "prepare",
                        "leverage": leverage,
                        "wallet_address": request.wallet_address,
                    }),
                )
                .await;
            Ok(Json(GmxPrepareResponse {
                success: false,
                message: format!("Failed to prepare GMX order: {}", reason),
                trade_intent_id: None,
                unsigned_order: None,
            }))
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct GmxConfirmRequest {
    pub bot_id: Uuid,
    pub trade_intent_id: Uuid,
    pub tx_hash: String,
    pub chain_id: u64,
}

#[derive(Debug, serde::Serialize)]
pub struct GmxConfirmResponse {
    pub success: bool,
    pub message: String,
}

#[axum::debug_handler]
pub async fn gmx_confirm_order(
    axum::extract::State(app_state): axum::extract::State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<GmxConfirmRequest>,
) -> Result<Json<GmxConfirmResponse>, AxumStatusCode> {
    if !request.tx_hash.starts_with("0x") || request.tx_hash.len() != 66 {
        return Ok(Json(GmxConfirmResponse {
            success: false,
            message: "Malformed tx_hash (expected 0x-prefixed 32-byte hex)".to_string(),
        }));
    }
    let select_bot_q = r#"
        SELECT id, symbol, simulation_mode, is_active, broker,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, user_id, credential_id,
               strategy_id, leverage, margin_type, org_id
        FROM trading_bots WHERE id = ?
    "#;
    let bot_rows: Vec<BotRow> = app_state
        .cassandra
        .execute_typed(select_bot_q, (request.bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| AxumStatusCode::INTERNAL_SERVER_ERROR)?;
    let bot_row = bot_rows
        .into_iter()
        .next()
        .ok_or(AxumStatusCode::NOT_FOUND)?;
    if bot_row.user_id.to_string() != user.id {
        return Ok(Json(GmxConfirmResponse {
            success: false,
            message: "Trading bot not found or access denied".to_string(),
        }));
    }

    let lifecycle = OrderLifecycleService::new();
    let _ = lifecycle
        .record_event(
            bot_row.user_id,
            bot_row.org_id,
            &request.trade_intent_id.to_string(),
            "gmx_intent_broadcast",
            None,
            json!({
                "bot_id": bot_row.id.to_string(),
                "tx_hash": request.tx_hash,
                "chain_id": request.chain_id,
            }),
        )
        .await;

    Ok(Json(GmxConfirmResponse {
        success: true,
        message: format!(
            "Recorded broadcast tx {} on chain {} for trade intent {}",
            request.tx_hash, request.chain_id, request.trade_intent_id
        ),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use std::collections::HashMap;

    fn user_for_tier(tier: UserTier) -> UserInfo {
        UserInfo {
            id: Uuid::new_v4().to_string(),
            tier,
            usage_today: HashMap::new(),
            last_reset: Utc::now(),
        }
    }

    fn lot(qty: i64, cost: i64) -> CostBasisLot {
        CostBasisLot {
            remaining_quantity: Decimal::new(qty, 0),
            remaining_cost: Decimal::new(cost, 0),
        }
    }

    fn hist_row(order_type: &str, qty: i64, status: Option<&str>) -> HistoricalTradeCostRow {
        let q = Decimal::new(qty, 0);
        HistoricalTradeCostRow {
            order_type: order_type.to_string(),
            quantity: to_cassandra_decimal(&q).unwrap(),
            total_amount: to_cassandra_decimal(&(q * Decimal::new(100, 0))).unwrap(),
            execution_fee_cost: None,
            network_cost: None,
            status: status.map(|s| s.to_string()),
        }
    }

    #[test]
    fn net_position_buys_minus_sells() {
        // 3 bought, 1 sold → net long 2.
        let rows = vec![
            hist_row("BUY", 2, Some("FILLED")),
            hist_row("BUY", 1, None),
            hist_row("SELL", 1, Some("FILLED")),
        ];
        assert_eq!(net_open_position_from_rows(&rows), Decimal::new(2, 0));
    }

    #[test]
    fn net_position_clamps_oversell_to_zero() {
        // The broken DOGE bot's shape: nothing but SELLs and no BUYs. A spot
        // account can't be short, so the net read is flat (0), never negative —
        // which is what suppresses any further phantom SELL.
        let rows = vec![
            hist_row("SELL", 1000, Some("FILLED")),
            hist_row("SELL", 1000, Some("FILLED")),
        ];
        assert_eq!(net_open_position_from_rows(&rows), Decimal::ZERO);
    }

    #[test]
    fn net_position_skips_failed_rows() {
        // A FAILED BUY never filled, so it must not count toward the held qty.
        let rows = vec![
            hist_row("BUY", 5, Some("FAILED")),
            hist_row("BUY", 2, Some("FILLED")),
        ];
        assert_eq!(net_open_position_from_rows(&rows), Decimal::new(2, 0));
    }

    #[test]
    fn cost_basis_consumes_single_lot() {
        // One lot of 2 @ cost 200 (unit 100). Sell 1 → cost basis 100.
        let mut lots = vec![lot(2, 200)];
        let consumed = consume_cost_basis_lots(&mut lots, Decimal::new(1, 0)).unwrap();
        assert_eq!(consumed, Decimal::new(100, 0));
        assert_eq!(lots[0].remaining_quantity, Decimal::new(1, 0));
        assert_eq!(lots[0].remaining_cost, Decimal::new(100, 0));
    }

    #[test]
    fn cost_basis_is_fifo_across_lots() {
        // Oldest lot first: 1 @ 100, then 1 @ 150. Selling 1 must consume the
        // 100 lot (FIFO), not average and not the newer 150 lot.
        let mut lots = vec![lot(1, 100), lot(1, 150)];
        let consumed = consume_cost_basis_lots(&mut lots, Decimal::new(1, 0)).unwrap();
        assert_eq!(consumed, Decimal::new(100, 0));
        // First lot fully consumed; second intact.
        assert_eq!(lots[0].remaining_quantity, Decimal::ZERO);
        assert_eq!(lots[1].remaining_quantity, Decimal::new(1, 0));
        assert_eq!(lots[1].remaining_cost, Decimal::new(150, 0));
    }

    #[test]
    fn cost_basis_spans_multiple_lots_partially() {
        // Sell 1.5 across a 1 @ 100 and a 2 @ 300 (unit 150) lot →
        // 100 + 0.5*150 = 175.
        let mut lots = vec![lot(1, 100), lot(2, 300)];
        let consumed = consume_cost_basis_lots(&mut lots, Decimal::new(15, 1)).unwrap();
        assert_eq!(consumed, Decimal::new(175, 0));
        assert_eq!(lots[1].remaining_quantity, Decimal::new(15, 1));
    }

    #[test]
    fn cost_basis_errors_when_selling_more_than_held() {
        // Selling more than the open quantity must error, not silently
        // under-report cost basis (which would inflate realized PnL).
        let mut lots = vec![lot(1, 100)];
        let result = consume_cost_basis_lots(&mut lots, Decimal::new(2, 0));
        assert!(result.is_err());
    }

    #[test]
    fn history_replay_survives_a_sell_with_no_recorded_entry() {
        // Rows arrive newest-first. The oldest is a SELL whose BUY has expired
        // from the history; the later BUYs must still open lots.
        let rows = vec![
            hist_row("BUY", 1, Some("FILLED")),
            hist_row("BUY", 1, Some("FILLED")),
            hist_row("SELL", 1, Some("FILLED")),
        ];
        let lots = build_open_cost_basis_lots(rows).unwrap();
        let open: Decimal = lots.iter().map(|l| l.remaining_quantity).sum();
        assert_eq!(open, Decimal::new(2, 0));
    }

    #[test]
    fn available_cost_basis_matches_only_what_is_held() {
        let mut lots = vec![lot(1, 100)];
        let (cost, matched) = consume_available_cost_basis(&mut lots, Decimal::new(3, 0));
        assert_eq!(matched, Decimal::new(1, 0));
        assert_eq!(cost, Decimal::new(100, 0));
        let (cost, matched) = consume_available_cost_basis(&mut lots, Decimal::new(1, 0));
        assert_eq!((cost, matched), (Decimal::ZERO, Decimal::ZERO));
    }

    #[test]
    fn cost_basis_zero_sell_is_noop() {
        let mut lots = vec![lot(1, 100)];
        let consumed = consume_cost_basis_lots(&mut lots, Decimal::ZERO).unwrap();
        assert_eq!(consumed, Decimal::ZERO);
        assert_eq!(lots[0].remaining_quantity, Decimal::new(1, 0));
    }

    #[test]
    fn volume_fee_cost_matches_notional_formula() {
        // 2500 notional at the Starter volume rate (25 bps) = 6.25, charged on
        // volume regardless of the 2500 realized P&L.
        let notional = Decimal::new(2500, 0);
        let pnl = Decimal::new(2500, 0);
        let fee_state =
            calculate_volume_fee_state(notional, pnl, Decimal::ZERO, Decimal::ZERO, 25, true, true);
        assert_eq!(fee_state.fee_cost, Decimal::new(625, 2)); // 6.25
        assert_eq!(fee_state.next_net_realized_pnl, Decimal::new(249375, 2)); // 2493.75
        assert_eq!(fee_state.next_high_water_mark, Decimal::new(249375, 2));
    }

    #[test]
    fn volume_fee_still_charges_on_losing_closes_but_not_when_disabled() {
        // A losing close STILL pays the volume fee — the fee is on notional,
        // not profit. 1000 notional at 25 bps = 2.50.
        let losing = calculate_volume_fee_state(
            Decimal::new(1000, 0),
            Decimal::new(-500, 0),
            Decimal::ZERO,
            Decimal::ZERO,
            25,
            true,
            true,
        );
        assert_eq!(losing.fee_cost, Decimal::new(250, 2)); // 2.50

        // Non-performance billing model → no fee.
        assert_eq!(
            calculate_volume_fee_state(
                Decimal::new(1000, 0),
                Decimal::new(1000, 0),
                Decimal::ZERO,
                Decimal::ZERO,
                25,
                false,
                true,
            )
            .fee_cost,
            Decimal::ZERO
        );
        // Non-CEX broker → no fee.
        assert_eq!(
            calculate_volume_fee_state(
                Decimal::new(1000, 0),
                Decimal::new(1000, 0),
                Decimal::ZERO,
                Decimal::ZERO,
                25,
                true,
                false,
            )
            .fee_cost,
            Decimal::ZERO
        );
    }

    #[test]
    fn volume_fee_ignores_high_water_mark() {
        // Prior gains / HWM do not affect a volume fee: it is purely notional.
        let fee_state = calculate_volume_fee_state(
            Decimal::new(600, 0), // notional
            Decimal::new(600, 0), // net_before_fee
            Decimal::new(300, 0), // current cumulative realized pnl
            Decimal::new(800, 0), // current HWM (ignored for the fee)
            25,
            true,
            true,
        );

        assert_eq!(fee_state.fee_cost, Decimal::new(150, 2)); // 600 * 25/10000 = 1.50
                                                              // 300 + 600 - 1.50 = 898.50
        assert_eq!(fee_state.next_net_realized_pnl, Decimal::new(89850, 2));
        assert_eq!(fee_state.next_high_water_mark, Decimal::new(89850, 2));
    }

    #[test]
    fn monthly_volume_cap_applies_only_to_non_performance_billing() {
        let monthly = UserBillingSnapshot {
            tier: 1,
            billing_model: "monthly".to_string(),
            performance_fee_bps: 1390,
            performance_net_realized_pnl: Decimal::ZERO,
            performance_fee_high_water_mark: Decimal::ZERO,
            amount_traded: Decimal::ZERO,
            amount_tradeable: Decimal::from(5000),
            monthly_volume_addon: Decimal::ZERO,
            reset_timestamp: Utc::now() + Duration::days(30),
            volume_auto_overage_enabled: false,
            volume_overage_limit: Decimal::ZERO,
        };
        let performance = UserBillingSnapshot {
            billing_model: "performance_tiered".to_string(),
            ..monthly.clone()
        };

        assert!(should_enforce_monthly_trade_volume_cap(&monthly));
        assert!(!should_enforce_monthly_trade_volume_cap(&performance));
    }

    #[test]
    fn monthly_volume_cap_uses_user_override_and_detects_excess() {
        let snapshot = UserBillingSnapshot {
            tier: 2,
            billing_model: "monthly".to_string(),
            performance_fee_bps: 1590,
            performance_net_realized_pnl: Decimal::ZERO,
            performance_fee_high_water_mark: Decimal::ZERO,
            amount_traded: Decimal::from(9000),
            amount_tradeable: Decimal::from(10000),
            monthly_volume_addon: Decimal::ZERO,
            reset_timestamp: Utc::now() + Duration::days(30),
            volume_auto_overage_enabled: false,
            volume_overage_limit: Decimal::ZERO,
        };

        // Base cap comes from the user override (amount_tradeable = 10_000);
        // 9_000 already traded + 2_000 crosses it.
        match evaluate_volume_cap(&snapshot, Decimal::from(2000)) {
            VolumeCapDecision::Block { cap, projected } => {
                assert_eq!(cap, Decimal::from(10000));
                assert_eq!(projected, Decimal::from(11000));
            }
            other => panic!("expected Block, got {other:?}"),
        }
    }

    #[test]
    fn enterprise_has_no_default_monthly_volume_cap() {
        let snapshot = UserBillingSnapshot {
            tier: 5,
            billing_model: "enterprise_custom".to_string(),
            performance_fee_bps: 0,
            performance_net_realized_pnl: Decimal::ZERO,
            performance_fee_high_water_mark: Decimal::ZERO,
            amount_traded: Decimal::from(999999),
            amount_tradeable: Decimal::from(1000),
            monthly_volume_addon: Decimal::ZERO,
            reset_timestamp: Utc::now() + Duration::days(30),
            volume_auto_overage_enabled: false,
            volume_overage_limit: Decimal::ZERO,
        };

        assert_eq!(monthly_volume_cap_for_snapshot(&snapshot), None);
    }

    #[test]
    fn monthly_volume_cap_includes_addon_volume() {
        let snapshot = UserBillingSnapshot {
            tier: 1,
            billing_model: "monthly".to_string(),
            performance_fee_bps: 1390,
            performance_net_realized_pnl: Decimal::ZERO,
            performance_fee_high_water_mark: Decimal::ZERO,
            amount_traded: Decimal::from(12000),
            amount_tradeable: Decimal::from(5000),
            monthly_volume_addon: Decimal::from(10000),
            reset_timestamp: Utc::now() + Duration::days(30),
            volume_auto_overage_enabled: false,
            volume_overage_limit: Decimal::ZERO,
        };
        // Cap = tier-1 override 5_000 + 10_000 addon = 15_000. 12_000 traded.
        assert_eq!(
            evaluate_volume_cap(&snapshot, Decimal::from(2000)),
            VolumeCapDecision::Allow
        );
        match evaluate_volume_cap(&snapshot, Decimal::from(4000)) {
            VolumeCapDecision::Block { cap, projected } => {
                assert_eq!(cap, Decimal::from(15000));
                assert_eq!(projected, Decimal::from(16000));
            }
            other => panic!("expected Block, got {other:?}"),
        }
    }

    fn capped_snapshot(amount_traded: i64) -> UserBillingSnapshot {
        // Tier 1 base cap is 25_000 with no override/addon.
        UserBillingSnapshot {
            tier: 1,
            billing_model: "monthly".to_string(),
            performance_fee_bps: 1390,
            performance_net_realized_pnl: Decimal::ZERO,
            performance_fee_high_water_mark: Decimal::ZERO,
            amount_traded: Decimal::from(amount_traded),
            amount_tradeable: Decimal::ZERO,
            monthly_volume_addon: Decimal::ZERO,
            reset_timestamp: Utc::now() + Duration::days(30),
            volume_auto_overage_enabled: false,
            volume_overage_limit: Decimal::ZERO,
        }
    }

    #[test]
    fn cap_decision_allows_under_the_cap() {
        let snapshot = capped_snapshot(20_000);
        assert_eq!(
            evaluate_volume_cap(&snapshot, Decimal::from(1000)),
            VolumeCapDecision::Allow
        );
    }

    #[test]
    fn cap_decision_blocks_over_cap_without_overage_optin() {
        // The historical hard-wall behaviour must be exactly preserved when the
        // user has not opted in.
        let snapshot = capped_snapshot(24_000);
        match evaluate_volume_cap(&snapshot, Decimal::from(5000)) {
            VolumeCapDecision::Block { cap, projected } => {
                assert_eq!(cap, Decimal::from(25_000));
                assert_eq!(projected, Decimal::from(29_000));
            }
            other => panic!("expected Block, got {other:?}"),
        }
    }

    #[test]
    fn cap_decision_allows_overage_within_the_opt_in_ceiling() {
        let mut snapshot = capped_snapshot(24_000);
        snapshot.volume_auto_overage_enabled = true;
        snapshot.volume_overage_limit = Decimal::from(10_000);
        // Projected 29_000: over the 25_000 cap, under the 35_000 ceiling.
        match evaluate_volume_cap(&snapshot, Decimal::from(5000)) {
            VolumeCapDecision::Overage {
                cap,
                projected,
                ceiling,
            } => {
                assert_eq!(cap, Decimal::from(25_000));
                assert_eq!(projected, Decimal::from(29_000));
                assert_eq!(ceiling, Decimal::from(35_000));
            }
            other => panic!("expected Overage, got {other:?}"),
        }
    }

    #[test]
    fn cap_decision_blocks_past_the_overage_ceiling() {
        let mut snapshot = capped_snapshot(24_000);
        snapshot.volume_auto_overage_enabled = true;
        snapshot.volume_overage_limit = Decimal::from(2_000);
        // Ceiling 27_000; projected 29_000 blows past it.
        match evaluate_volume_cap(&snapshot, Decimal::from(5000)) {
            VolumeCapDecision::Block { cap, projected } => {
                assert_eq!(cap, Decimal::from(25_000));
                assert_eq!(projected, Decimal::from(29_000));
            }
            other => panic!("expected Block past ceiling, got {other:?}"),
        }
    }

    #[test]
    fn overage_flag_without_a_limit_is_still_a_hard_wall() {
        // Opting in but leaving the limit at zero must NOT silently allow
        // unbounded overage — the ceiling equals the cap, so it blocks.
        let mut snapshot = capped_snapshot(24_000);
        snapshot.volume_auto_overage_enabled = true;
        snapshot.volume_overage_limit = Decimal::ZERO;
        assert!(matches!(
            evaluate_volume_cap(&snapshot, Decimal::from(5000)),
            VolumeCapDecision::Block { .. }
        ));
    }

    #[test]
    fn performance_billing_skips_the_cap_gate_entirely() {
        // The billing-model exemption lives in `should_enforce_...`, which every
        // caller checks BEFORE `evaluate_volume_cap`. So a performance-billed
        // account is never volume-gated regardless of what evaluate would say.
        let mut snapshot = capped_snapshot(20_000);
        snapshot.billing_model = "performance_tiered".to_string();
        assert!(!should_enforce_monthly_trade_volume_cap(&snapshot));
    }

    #[test]
    fn evaluate_allows_any_size_for_uncapped_tiers() {
        // Enterprise/tier-6+ has no cap, so `evaluate_volume_cap` itself returns
        // Allow for an arbitrarily large trade.
        let mut snapshot = capped_snapshot(999_999);
        snapshot.tier = 6;
        assert_eq!(
            evaluate_volume_cap(&snapshot, Decimal::from(1_000_000)),
            VolumeCapDecision::Allow
        );
    }

    #[test]
    fn advanced_execution_is_restricted_below_advanced_tier() {
        let request = CreateTradeOrder {
            bot_id: Uuid::new_v4(),
            order_type: "BUY".to_string(),
            quantity: Decimal::ONE,
            execution_type: "MARKET".to_string(),
            price: None,
            stop_price: None,
            exit_reason: None,
            enable_mev_protection: Some(true),
            enable_slippage_minimization: Some(true),
            max_slippage_bps: None,
            execution_slices: None,
            mev_price_guard_bps: None,
            contract_type: None,
            margin_mode: None,
            leverage: None,
            collateral: None,
        };
        let user = user_for_tier(UserTier::Pro);
        assert!(
            build_advanced_execution_config(&user, &BrokerType::PancakeSwap, &request).is_err()
        );
    }

    #[test]
    fn mev_aware_execution_requires_onchain_like_broker() {
        let request = CreateTradeOrder {
            bot_id: Uuid::new_v4(),
            order_type: "BUY".to_string(),
            quantity: Decimal::ONE,
            execution_type: "MARKET".to_string(),
            price: None,
            stop_price: None,
            exit_reason: None,
            enable_mev_protection: Some(true),
            enable_slippage_minimization: Some(false),
            max_slippage_bps: None,
            execution_slices: None,
            mev_price_guard_bps: None,
            contract_type: None,
            margin_mode: None,
            leverage: None,
            collateral: None,
        };
        let user = user_for_tier(UserTier::Advanced);
        assert!(
            build_advanced_execution_config(&user, &BrokerType::BinanceSpot, &request).is_err()
        );
    }

    #[test]
    fn higher_tier_defaults_enable_both_engines_onchain() {
        let request = CreateTradeOrder {
            bot_id: Uuid::new_v4(),
            order_type: "BUY".to_string(),
            quantity: Decimal::ONE,
            execution_type: "MARKET".to_string(),
            price: None,
            stop_price: None,
            exit_reason: None,
            enable_mev_protection: None,
            enable_slippage_minimization: None,
            max_slippage_bps: None,
            execution_slices: None,
            mev_price_guard_bps: None,
            contract_type: None,
            margin_mode: None,
            leverage: None,
            collateral: None,
        };
        let user = user_for_tier(UserTier::VIP);
        let config = build_advanced_execution_config(&user, &BrokerType::SushiSwap, &request)
            .expect("config result")
            .expect("config present");
        assert!(config.slippage_minimization);
        assert!(config.mev_aware_execution);
        assert_eq!(config.execution_slices, DEFAULT_ADVANCED_EXEC_SLICES);
    }

    #[test]
    fn exit_reason_aliases_are_normalized() {
        assert_eq!(
            normalize_exit_reason(Some("stop-loss")).unwrap(),
            Some("stop_loss")
        );
        assert_eq!(
            normalize_exit_reason(Some("TP")).unwrap(),
            Some("take_profit")
        );
        assert_eq!(
            normalize_exit_reason(Some("trailing stop")).unwrap(),
            Some("trailing_stop")
        );
    }
}
