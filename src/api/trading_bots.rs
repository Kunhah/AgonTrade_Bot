use axum::{
    extract::{Extension, Path, Query},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::str::FromStr;
use uuid::Uuid;

use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use scylla::DeserializeRow;

use crate::{
    api::lead_scoring,
    api::AppState,
    database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal},
    database::BotState,
    models::{
        CreateTradingBot, PositionSizingMode, TradingBot, TradingBotSummary, UpdateTradingBot,
    },
    security::auth::{
        require_internal_admin, require_org_role, Claims, InternalAdminAccess, OrgRole, UserTier,
    },
    security::crypto::encrypt_api_key,
    security::vault::VaultService,
    trading::ml,
    utils::validation::*,
};

/// Where a "wallet" bot actually trades.
#[derive(Debug, Clone, PartialEq)]
pub struct WalletRoute {
    pub broker: String,
    pub symbol: String,
    pub chain: Option<String>,
}

/// Base asset of a symbol in any notation: "BTCUSDT", "BTC/USDC", "btc-usd" → "BTC".
fn wallet_base_asset(symbol: &str) -> String {
    let upper = symbol.trim().to_ascii_uppercase();
    let base = upper
        .split(|c| c == '/' || c == '-' || c == '_')
        .next()
        .unwrap_or("")
        .to_string();
    for quote in ["USDT", "USDC", "USD"] {
        if let Some(stripped) = base.strip_suffix(quote) {
            if !stripped.is_empty() {
                return stripped.to_string();
            }
        }
    }
    base
}

/// Pick the venue for a wallet bot:
/// * leverage above 1x → the perps protocol (Hyperliquid, trade-only agent);
/// * simulation → Hyperliquid's public market data (no keys, no wallet needed);
/// * live spot → our swap contract on the default chain, which routes every
///   order through the aggregator's cheapest DEX route, when that chain lists
///   the asset; otherwise Hyperliquid, which fills spot as a 1x long-only perp.
pub fn resolve_wallet_route(symbol: &str, leverage: i32, simulation: bool) -> WalletRoute {
    let base = wallet_base_asset(symbol);
    let perps = WalletRoute {
        broker: "hyperliquid".to_string(),
        symbol: format!("{base}USDC"),
        chain: None,
    };
    if leverage > 1 || simulation {
        return perps;
    }
    let chain = std::env::var("WALLET_SPOT_CHAIN")
        .ok()
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "polygon".to_string());
    let Ok(config) = crate::web3::ChainOnChainConfig::load(&chain) else {
        return perps;
    };
    let tokens = config.token_map();
    let candidates: Vec<String> = match base.as_str() {
        "BTC" => vec!["WBTC".into()],
        "ETH" => vec!["WETH".into()],
        "POL" | "MATIC" => vec!["WPOL".into(), "WMATIC".into()],
        other => vec![other.to_string(), format!("W{other}")],
    };
    let quote = ["USDC", "USDT"].into_iter().find(|q| tokens.contains_key(*q));
    match (candidates.into_iter().find(|t| tokens.contains_key(t)), quote) {
        (Some(token), Some(quote)) => WalletRoute {
            broker: "onchain".to_string(),
            symbol: format!("{token}/{quote}"),
            chain: Some(chain),
        },
        _ => perps,
    }
}

/// Converts a `Decimal` into Cassandra's `CqlDecimal` and surfaces conversion errors as a
/// `400 Bad Request` instead of a panic. Used in bot-creation/update handlers where the
/// `Decimal` values come from user JSON and may (rarely) be out of range for Cassandra.
fn to_cass_dec_or_400(d: &Decimal) -> Result<CqlDecimal, Response> {
    to_cassandra_decimal(d).map_err(|_| {
        err_response(
            StatusCode::BAD_REQUEST,
            "One of the numeric fields is out of range. Please check your input.",
        )
    })
}

/// Build an error response with a JSON body so the frontend / browser can show
/// the user *why* the request failed instead of a bare status code.
fn err_response(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "success": false, "error": message }))).into_response()
}

/// Cap a string for inclusion in a user-facing error message. We want the
/// upstream error text to surface so the user can act on it, but a multi-page
/// stack trace would be hostile.
fn truncate_for_user(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max).collect();
        out.push_str("…");
        out
    }
}

#[derive(Deserialize)]
pub struct ListBotsQuery {
    pub user_id: Option<Uuid>,
    pub symbol: Option<String>,
    pub active_only: Option<bool>,
}

//
// --- Row structs for deserialization (scylla 1.4.1 API)
//

#[derive(Debug, DeserializeRow)]
struct CountRow {
    count: i64,
}

#[derive(Debug, DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
    is_active: bool,
    org_id: Option<Uuid>,
    symbol: String,
    watchlist: Option<Vec<String>>,
    only_best_signal: Option<bool>,
}

/// Owner + market-config row for the technical-indicators endpoint. Kept
/// separate from `BotOwnerRow` (shared by many queries) so the extra columns
/// needed by the compute-on-demand fallback don't force every other query to
/// SELECT them. scylla's DeserializeRow matches SELECTed columns to fields.
#[derive(Debug, DeserializeRow)]
struct IndicatorOwnerRow {
    user_id: Uuid,
    symbol: String,
    broker: Option<String>,
    timeframe: Option<String>,
    ema_short_period: Option<i32>,
}

#[derive(Debug, DeserializeRow)]
struct BotInfoRow {
    user_id: Uuid,
    name: String,
    symbol: String,
    is_active: bool,
    simulation_mode: bool,
    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
}

#[derive(Debug, DeserializeRow)]
struct CountersRow {
    total_trades: i64,
    winning_trades: i64,
}

#[derive(Debug, DeserializeRow)]
struct MetricsRow {
    total_profit_loss: f64,
    max_profit: f64,
    max_loss: f64,
}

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

#[derive(Debug, DeserializeRow)]
struct TradingBotSummaryRow {
    id: Uuid,
    user_id: Uuid,
    name: String,
    broker: String,
    symbol: String,
    is_active: bool,
    simulation_mode: bool,
    created_at: CqlTimestamp,
    /// Vault credential UUID. Added via ALTER TABLE so it's `Option` — null for
    /// legacy bots that pre-date the vault and stored encrypted keys inline.
    credential_id: Option<Uuid>,
}

#[derive(Debug, DeserializeRow)]
struct TechnicalIndicatorRow {
    timestamp: CqlTimestamp,
    price: CqlDecimal,
    volume: CqlDecimal,
    short_ema: Option<CqlDecimal>,
    upper_band: Option<CqlDecimal>,
    lower_band: Option<CqlDecimal>,
    macd: Option<CqlDecimal>,
    signal: Option<CqlDecimal>,
    rsi: Option<CqlDecimal>,
    vwap: Option<CqlDecimal>,
    tenkan_sen: Option<CqlDecimal>,
    kijun_sen: Option<CqlDecimal>,
    senkou_span_a: Option<CqlDecimal>,
    senkou_span_b: Option<CqlDecimal>,
}

#[derive(serde::Serialize)]
pub struct IndicatorDescriptor {
    pub name: &'static str,
    pub category: &'static str,
    pub description: &'static str,
}

pub fn available_indicators() -> Vec<IndicatorDescriptor> {
    vec![
        IndicatorDescriptor {
            name: "SMA",
            category: "Trend",
            description: "Simple Moving Average",
        },
        IndicatorDescriptor {
            name: "EMA",
            category: "Trend",
            description: "Exponential Moving Average",
        },
        IndicatorDescriptor {
            name: "WMA",
            category: "Trend",
            description: "Weighted Moving Average",
        },
        IndicatorDescriptor {
            name: "HMA",
            category: "Trend",
            description: "Hull Moving Average",
        },
        IndicatorDescriptor {
            name: "VWMA",
            category: "Trend",
            description: "Volume Weighted Moving Average",
        },
        IndicatorDescriptor {
            name: "MACD",
            category: "Trend",
            description: "Moving Average Convergence Divergence",
        },
        IndicatorDescriptor {
            name: "ADX/DMI",
            category: "Trend",
            description: "Average Directional Index / Directional Movement",
        },
        IndicatorDescriptor {
            name: "Parabolic SAR",
            category: "Trend",
            description: "Stop and Reverse",
        },
        IndicatorDescriptor {
            name: "Ichimoku Cloud",
            category: "Trend",
            description: "Multi-line cloud indicator",
        },
        IndicatorDescriptor {
            name: "Supertrend",
            category: "Trend",
            description: "ATR-based trailing bands",
        },
        IndicatorDescriptor {
            name: "RSI",
            category: "Momentum",
            description: "Relative Strength Index",
        },
        IndicatorDescriptor {
            name: "Stochastic RSI",
            category: "Momentum",
            description: "Stochastically scaled RSI",
        },
        IndicatorDescriptor {
            name: "MFI",
            category: "Momentum",
            description: "Money Flow Index",
        },
        IndicatorDescriptor {
            name: "CCI",
            category: "Momentum",
            description: "Commodity Channel Index",
        },
        IndicatorDescriptor {
            name: "MOM",
            category: "Momentum",
            description: "Momentum change",
        },
        IndicatorDescriptor {
            name: "ROC",
            category: "Momentum",
            description: "Rate of Change",
        },
        IndicatorDescriptor {
            name: "Bollinger Bands",
            category: "Volatility",
            description: "SMA ± StdDev bands",
        },
        IndicatorDescriptor {
            name: "ATR",
            category: "Volatility",
            description: "Average True Range",
        },
        IndicatorDescriptor {
            name: "Keltner Channels",
            category: "Volatility",
            description: "EMA ± ATR bands",
        },
        IndicatorDescriptor {
            name: "Donchian Channels",
            category: "Volatility",
            description: "High/Low channel",
        },
        IndicatorDescriptor {
            name: "OBV",
            category: "Volume",
            description: "On-Balance Volume",
        },
        IndicatorDescriptor {
            name: "VWAP",
            category: "Volume",
            description: "Volume Weighted Average Price",
        },
        IndicatorDescriptor {
            name: "Volume Oscillator",
            category: "Volume",
            description: "Short vs long volume",
        },
        IndicatorDescriptor {
            name: "Chaikin Money Flow",
            category: "Volume",
            description: "Accumulation/distribution flow",
        },
        IndicatorDescriptor {
            name: "Support/Resistance",
            category: "Market Structure",
            description: "Auto-detected levels",
        },
        IndicatorDescriptor {
            name: "Pivot Points",
            category: "Market Structure",
            description: "Classic floor pivots",
        },
        IndicatorDescriptor {
            name: "Fibonacci Retracements",
            category: "Market Structure",
            description: "Fib retracement levels",
        },
        IndicatorDescriptor {
            name: "Candle Patterns",
            category: "Market Structure",
            description: "Doji, engulfing, stars, harami, soldiers/crows",
        },
        IndicatorDescriptor {
            name: "ML",
            category: "Machine Learning",
            description: "Trained ML price prediction signal",
        },
    ]
}

fn ml_allowed_for_tier(tier: &UserTier) -> bool {
    matches!(tier, UserTier::VIP | UserTier::Fund | UserTier::Enterprise)
}

#[derive(Debug, Deserialize)]
pub struct MlPredictRequest {
    pub model: Option<ml::MlModelSnapshot>,
    pub current: Option<ml::MlCandleInput>,
}

#[derive(Debug, DeserializeRow)]
struct MlModelRow {
    ml_model: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct MlFeedbackTradeRow {
    order_type: String,
    profit_loss: Option<String>,
    timestamp: CqlTimestamp,
    // FAILED attempts are not real fills — they must not feed ML realized-PnL.
    status: Option<String>,
}

async fn verify_bot_owner(
    app_state: &AppState,
    bot_id: Uuid,
    user_id: Uuid,
) -> Result<(), StatusCode> {
    let select_q = "SELECT user_id, is_active, org_id, symbol, watchlist, only_best_signal FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let owner_row = match rows.into_iter().next() {
        Some(r) => r,
        None => return Err(StatusCode::NOT_FOUND),
    };

    if owner_row.user_id != user_id {
        return Err(StatusCode::FORBIDDEN);
    }

    if let Some(org_id) = owner_row.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Trader)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }

    Ok(())
}

async fn invalidate_usage_snapshot_cache(app_state: &AppState, user_id: Uuid) {
    app_state
        .auth_service
        .invalidate_usage_snapshot_cache(user_id)
        .await;
}

pub(crate) async fn verify_bot_reader(
    app_state: &AppState,
    bot_id: Uuid,
    user_id: Uuid,
    internal_admin: InternalAdminAccess,
) -> Result<(), StatusCode> {
    let select_q = "SELECT user_id, is_active, org_id, symbol, watchlist, only_best_signal FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let owner_row = match rows.into_iter().next() {
        Some(r) => r,
        None => return Err(StatusCode::NOT_FOUND),
    };

    if owner_row.user_id == user_id || internal_admin.0 {
        return Ok(());
    }

    if let Some(org_id) = owner_row.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
        return Ok(());
    }

    Err(StatusCode::FORBIDDEN)
}

pub(crate) async fn load_bot_by_id(
    app_state: &AppState,
    bot_id: Uuid,
) -> Result<TradingBot, StatusCode> {
    let query = r#"
        SELECT id, user_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_active, is_minimal, simulation_mode,
               sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
               stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
               stop_loss_trailing_start, stop_loss_trailing_end,
               take_profit_partial, take_profit_lower_half_average, take_profit_last,
               take_profit_trailing_start, take_profit_trailing_end,
               ema_short_period, ema_long_period, bollinger_period, signal_period,
               tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
               ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
               vwap_exponent, ichimoku_exponent, selling_exponent,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
        timeframe, leverage, margin_type, position_side,
        profit, total_trades, winning_trades,
        instance_id, heartbeat_at, lease_expires_at, last_signal_at,
        created_at, updated_at, indicator_config
        FROM trading_bots WHERE id = ?
    "#;

    let rows: Vec<TradingBotRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    let to_dec = |value: CqlDecimal| {
        from_cassandra_decimal(value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    };

    let mut bot = TradingBot {
        id: row.id,
        user_id: row.user_id,
        strategy_id: row.strategy_id,
        org_id: row.org_id,
        name: row.name,
        broker: row.broker,
        symbol: row.symbol,
        watchlist: row.watchlist,
        only_best_signal: row.only_best_signal.unwrap_or(false),
        is_active: row.is_active,
        is_minimal: row.is_minimal,
        simulation_mode: row.simulation_mode,
        sensitivity_buy: to_dec(row.sensitivity_buy)?,
        sensitivity_sell: to_dec(row.sensitivity_sell)?,
        threshold: to_dec(row.threshold)?,
        quantity: to_dec(row.quantity)?,
        position_sizing_mode: parse_position_sizing_mode(row.position_sizing_mode.as_deref())?,
        balance_allocation_pct: row.balance_allocation_pct.map(to_dec).transpose()?,
        risk_per_trade_pct: row.risk_per_trade_pct.map(to_dec).transpose()?,
        stop_loss_partial: to_dec(row.stop_loss_partial)?,
        stop_loss_lower_half_average: to_dec(row.stop_loss_lower_half_average)?,
        stop_loss_last: to_dec(row.stop_loss_last)?,
        stop_loss_trailing_start: to_dec(row.stop_loss_trailing_start)?,
        stop_loss_trailing_end: to_dec(row.stop_loss_trailing_end)?,
        take_profit_partial: to_dec(row.take_profit_partial)?,
        take_profit_lower_half_average: to_dec(row.take_profit_lower_half_average)?,
        take_profit_last: to_dec(row.take_profit_last)?,
        take_profit_trailing_start: to_dec(row.take_profit_trailing_start)?,
        take_profit_trailing_end: to_dec(row.take_profit_trailing_end)?,
        ema_short_period: row.ema_short_period,
        ema_long_period: row.ema_long_period,
        bollinger_period: row.bollinger_period,
        signal_period: row.signal_period,
        tenkan_period: row.tenkan_period,
        kijun_period: row.kijun_period,
        senkou_span_b_period: row.senkou_span_b_period,
        chikou_span_period: row.chikou_span_period,
        ema_exponent: to_dec(row.ema_exponent)?,
        bollinger_exponent: to_dec(row.bollinger_exponent)?,
        macd_exponent: to_dec(row.macd_exponent)?,
        rsi_exponent: to_dec(row.rsi_exponent)?,
        vwap_exponent: to_dec(row.vwap_exponent)?,
        ichimoku_exponent: to_dec(row.ichimoku_exponent)?,
        selling_exponent: to_dec(row.selling_exponent)?,
        api_key_encrypted: row.api_key_encrypted,
        secret_key_encrypted: row.secret_key_encrypted,
        passphrase_encrypted: row.passphrase_encrypted,
        timeframe: row.timeframe,
        leverage: row.leverage,
        margin_type: row.margin_type,
        position_side: row.position_side,
        profit: to_dec(row.profit)?,
        total_trades: row.total_trades,
        winning_trades: row.winning_trades,
        instance_id: row.instance_id,
        heartbeat_at: ts_to_datetime_opt(row.heartbeat_at.map(|t| t.0)),
        lease_expires_at: ts_to_datetime_opt(row.lease_expires_at.map(|t| t.0)),
        last_signal_at: ts_to_datetime_opt(row.last_signal_at.map(|t| t.0)),
        created_at: ts_to_datetime(row.created_at.0),
        updated_at: ts_to_datetime(row.updated_at.0),
        indicator_config: row
            .indicator_config
            .and_then(|cfg| serde_json::from_str(&cfg).ok()),
    };

    if let Ok(Some(state)) = app_state.bot_cache.get_bot(&bot_id).await {
        apply_live_bot_state(&mut bot, &state);
    }

    let _ = cache_bot_preserving_live_state(app_state, &bot).await;

    Ok(bot)
}

fn apply_live_bot_state(bot: &mut TradingBot, state: &BotState) {
    bot.instance_id = state.instance_id.clone();
    bot.heartbeat_at = ts_to_datetime_opt(state.heartbeat_at);
    bot.lease_expires_at = ts_to_datetime_opt(state.lease_expires_at);
    bot.last_signal_at = ts_to_datetime_opt(state.last_signal_at);
}

fn bot_state_from_summary_row(row: &TradingBotSummaryRow) -> BotState {
    BotState {
        bot_id: row.id,
        user_id: row.user_id,
        name: row.name.clone(),
        broker: row.broker.clone(),
        symbol: row.symbol.clone(),
        created_at: Some(row.created_at.0),
        is_active: row.is_active,
        simulation_mode: row.simulation_mode,
        instance_id: None,
        heartbeat_at: None,
        lease_expires_at: None,
        last_signal_at: None,
        credential_id: row.credential_id,
    }
}

fn trading_bot_summary_from_row(
    row: TradingBotSummaryRow,
    label_map: &HashMap<Uuid, String>,
) -> TradingBotSummary {
    let credential_label = row.credential_id.and_then(|id| label_map.get(&id).cloned());
    TradingBotSummary {
        id: row.id,
        user_id: row.user_id,
        name: row.name,
        broker: row.broker,
        symbol: row.symbol,
        is_active: row.is_active,
        simulation_mode: row.simulation_mode,
        profit: Decimal::ZERO,
        total_trades: 0,
        winning_trades: 0,
        win_rate: 0.0,
        created_at: ts_to_datetime(row.created_at.0),
        credential_label,
    }
}

/// Aggregate trade stats for one bot card, read from the same counter +
/// metrics tables the single-bot detail endpoints use. Returns zeros on any
/// lookup failure so a missing row never breaks the list.
struct BotCardStats {
    total_trades: i32,
    winning_trades: i32,
    win_rate: f64,
    profit: Decimal,
}

async fn fetch_bot_card_stats(app_state: &AppState, bot_id: Uuid) -> BotCardStats {
    let counters_q =
        "SELECT total_trades, winning_trades FROM bot_performance_counters WHERE bot_id = ?";
    let counter_rows: Vec<CountersRow> = app_state
        .cassandra
        .execute_typed(counters_q, (bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();
    let (total_trades, winning_trades) = counter_rows
        .first()
        .map(|r| (r.total_trades, r.winning_trades))
        .unwrap_or((0, 0));

    let metrics_q =
        "SELECT total_profit_loss, max_profit, max_loss FROM bot_performance_metrics WHERE bot_id = ?";
    let metric_rows: Vec<MetricsRow> = app_state
        .cassandra
        .execute_typed(metrics_q, (bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();
    let profit = metric_rows
        .first()
        .map(|r| r.total_profit_loss)
        .unwrap_or(0.0);

    let win_rate = if total_trades > 0 {
        (winning_trades as f64 / total_trades as f64) * 100.0
    } else {
        0.0
    };
    BotCardStats {
        total_trades: total_trades as i32,
        winning_trades: winning_trades as i32,
        win_rate,
        profit: Decimal::from_f64(profit).unwrap_or(Decimal::ZERO),
    }
}

/// Fill in real `total_trades` / `winning_trades` / `win_rate` / `profit` for
/// a page of bot summaries. Counters and metrics live in separate per-bot
/// tables, so we fan out one lookup per bot and join — a page holds only a
/// handful of bots, and this is what stops every list card from showing a
/// permanent "0 trades / 0% win" (the values used to be hardcoded to zero).
async fn enrich_summaries_with_stats(app_state: &AppState, summaries: &mut [TradingBotSummary]) {
    let stats = futures::future::join_all(
        summaries
            .iter()
            .map(|s| fetch_bot_card_stats(app_state, s.id)),
    )
    .await;
    for (summary, st) in summaries.iter_mut().zip(stats) {
        summary.total_trades = st.total_trades;
        summary.winning_trades = st.winning_trades;
        summary.win_rate = st.win_rate;
        summary.profit = st.profit;
    }
}

/// Resolve credential_id → user-chosen label so each bot card can display
/// "real binance" vs "test binance". Without this the user has no way to
/// tell which saved API key a bot is bound to, leading to bots silently
/// using the wrong (e.g. unfunded) account.
///
/// `user_id` is `None` for the admin "all bots, no user filter" branch —
/// we can't scope a vault lookup to one user there, so labels stay blank.
/// Errors are non-fatal: an empty map just means no labels on the cards.
async fn build_credential_label_map(user_id: Option<Uuid>) -> HashMap<Uuid, String> {
    let Some(uid) = user_id else {
        return HashMap::new();
    };
    let vault = VaultService::new();
    match vault.list_credentials(uid, None).await {
        Ok(rows) => rows
            .into_iter()
            .map(|(cid, _broker, label, _active)| (cid, label))
            .collect(),
        Err(e) => {
            tracing::warn!(user = %uid, error = ?e, "REST list_bots: vault label lookup failed; bot cards will show no credential label");
            HashMap::new()
        }
    }
}

async fn warm_cache_from_summary_rows(app_state: &AppState, rows: &[TradingBotSummaryRow]) {
    for row in rows {
        let _ = app_state
            .bot_cache
            .set_bot(&bot_state_from_summary_row(row))
            .await;
    }
}

async fn cache_bot_preserving_live_state(
    app_state: &AppState,
    bot: &TradingBot,
) -> Result<(), StatusCode> {
    let live_state = app_state
        .bot_cache
        .get_bot(&bot.id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let state = if let Some(existing) = live_state {
        BotState {
            last_signal_at: existing.last_signal_at,
            ..BotState::from_trading_bot(bot, None)
        }
    } else {
        BotState::from_trading_bot(bot, None)
    };

    app_state
        .bot_cache
        .set_bot(&state)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn load_ml_model_snapshot(
    app_state: &AppState,
    bot_id: Uuid,
) -> Result<Option<ml::MlModelSnapshot>, StatusCode> {
    let query = "SELECT ml_model FROM trading_bots WHERE id = ?";
    let rows: Vec<MlModelRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let model_json = rows.into_iter().next().and_then(|row| row.ml_model);
    let snapshot =
        model_json.and_then(|value| serde_json::from_str::<ml::MlModelSnapshot>(&value).ok());
    Ok(snapshot)
}

pub async fn get_ml_features(
    Extension(claims): Extension<Claims>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !ml_allowed_for_tier(&claims.tier) {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "ML bots are restricted to VIP, Fund, and Enterprise tiers"
        })));
    }

    Ok(Json(serde_json::json!({
        "success": true,
        "min_tier": "vip",
        "features": ml::ml_supported_feature_keys(),
        "default_features": ml::ml_default_feature_keys()
    })))
}

pub async fn train_ml_model(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !ml_allowed_for_tier(&claims.tier) {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "ML bots are restricted to VIP, Fund, and Enterprise tiers"
        })));
    }

    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_owner(&app_state, bot_id, user_id).await?;

    let bot = load_bot_by_id(&app_state, bot_id).await?;
    let indicator_cfg = bot.indicator_config.clone().unwrap_or_default();
    let ml_config = match indicator_cfg.ml_config.clone() {
        Some(cfg) if cfg.enabled => cfg,
        _ => {
            return Ok(Json(serde_json::json!({
                "success": false,
                "error": "ML config is not enabled for this bot"
            })));
        }
    };

    let bot_clone = bot.clone();
    let indicator_cfg_clone = indicator_cfg.clone();
    let ml_config_clone = ml_config.clone();
    // One call: fit the deployable model AND walk-forward validate it, so the
    // response carries an honest verdict the user can act on (no deploying a
    // coin flip).
    let (model, validation) = tokio::task::spawn_blocking(move || {
        ml::train_and_validate_for_bot(&bot_clone, &indicator_cfg_clone, &ml_config_clone, 5)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::BAD_REQUEST)?;

    let snapshot = model.to_snapshot();
    let model_json =
        serde_json::to_string(&snapshot).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    // Writes need full PK (user_id, bot_id) — secondary index on `id` is reads-only.
    let update_q = "UPDATE trading_bots SET ml_model = ? WHERE user_id = ? AND bot_id = ?";
    app_state
        .cassandra
        .execute_void(update_q, (model_json, user_id, bot_id), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, bot_id = %bot_id, "train_ml_model: cassandra update failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(Json(serde_json::json!({
        "success": true,
        "bot_id": bot_id,
        "target": ml_config.target.clone().unwrap_or_else(|| "direction".to_string()),
        "model_type": snapshot.kind.map(|k| k.name()).unwrap_or("linear"),
        "train_metrics": snapshot.train_metrics,
        "feature_importance": snapshot.feature_importance,
        "feature_keys": snapshot.feature_keys,
        "prediction_threshold": snapshot.prediction_threshold,
        // Honest, plain-language out-of-sample validation. `validation.verdict`
        // is "learnable" | "weak" | "no_edge"; `validation.deployable` gates
        // whether the UI should let the user turn this model on.
        "validation": validation,
    })))
}

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct MlBacktestRequest {
    /// Fraction of the candle series used for training; the remainder is the
    /// out-of-sample test slice. Default 0.7. Clamped server-side to [0.3, 0.9].
    pub train_fraction: Option<f64>,
    /// Override the bot's initial balance for the backtest. Default 10_000.
    pub initial_balance: Option<f64>,
    /// Override broker fee bps. None ⇒ 0 (already applied via slippage_bps).
    pub broker_fee_bps: Option<f64>,
    pub slippage_bps: Option<f64>,
    pub gas_cost_quote: Option<f64>,
    pub funding_bps_per_day: Option<f64>,
}

pub async fn run_ml_backtest(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Path(bot_id): Path<Uuid>,
    JsonBody(payload): JsonBody<MlBacktestRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !ml_allowed_for_tier(&claims.tier) {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "ML bots are restricted to VIP, Fund, and Enterprise tiers"
        })));
    }

    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_owner(&app_state, bot_id, user_id).await?;

    let bot = load_bot_by_id(&app_state, bot_id).await?;
    let indicator_cfg = bot.indicator_config.clone().unwrap_or_default();
    let ml_config = match indicator_cfg.ml_config.clone() {
        Some(cfg) if cfg.enabled => cfg,
        _ => {
            return Ok(Json(serde_json::json!({
                "success": false,
                "error": "ML config is not enabled for this bot"
            })));
        }
    };

    let timeframe = ml_config
        .data_timeframe
        .clone()
        .unwrap_or_else(|| bot.timeframe.clone());
    let data_dir = ml_config
        .data_dir
        .clone()
        .unwrap_or_else(|| "past_data".to_string());

    // Convert MlCandleInput candles (loaded by ml.rs) into the strategy
    // backtest's `Kline` shape — we only need OHLCV, time fields can be
    // synthetic since the backtest engine only looks at price.
    let candles = match ml::load_historical_candles(&data_dir, &timeframe, &bot.symbol) {
        Ok(c) => c,
        Err(e) => {
            return Ok(Json(serde_json::json!({
                "success": false,
                "error": format!("Failed to load past data: {}", truncate_for_user(&e.to_string(), 200))
            })));
        }
    };
    let bar_ms: i64 = bar_duration_ms_for_timeframe(&timeframe);
    let klines: Vec<crate::brokers::traits::Kline> = candles
        .iter()
        .enumerate()
        .map(|(i, c)| crate::brokers::traits::Kline {
            open_time: i as i64 * bar_ms,
            open: ml::candle_open(c),
            high: ml::candle_high(c),
            low: ml::candle_low(c),
            close: c.close(),
            volume: ml::candle_volume(c),
            close_time: (i as i64 + 1) * bar_ms - 1,
        })
        .collect();

    let train_fraction = payload.train_fraction.unwrap_or(0.7);
    let initial_balance = payload.initial_balance.unwrap_or(10_000.0);
    let fee_bps = payload.broker_fee_bps.unwrap_or(0.0);
    let slip_bps = payload.slippage_bps.unwrap_or(0.0);
    // Combine taker fee + slippage into a single per-leg cost rate. The
    // research backtest expects a fraction (0.0..=0.99); 1 bp = 0.0001.
    let combined = ((fee_bps + slip_bps).max(0.0) / 10_000.0).min(0.99);
    let costs = crate::brokers::fee_schedules::ExecutionCosts {
        rate: combined,
        gas_cost_quote: payload.gas_cost_quote.unwrap_or(0.0).max(0.0),
        funding_bps_per_day: payload.funding_bps_per_day.unwrap_or(0.0).max(0.0),
    };
    let rules = crate::research::BacktestRules::default();

    let bot_clone = bot.clone();
    let indicator_cfg_clone = indicator_cfg.clone();
    let ml_config_clone = ml_config.clone();
    let report = tokio::task::spawn_blocking(move || {
        crate::research::train_and_backtest_ml_for_bot(
            &bot_clone,
            &indicator_cfg_clone,
            &ml_config_clone,
            &klines,
            initial_balance,
            costs,
            rules,
            train_fraction,
        )
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    match report {
        Ok(report) => Ok(Json(serde_json::json!({
            "success": true,
            "report": report,
        }))),
        Err(e) => Ok(Json(serde_json::json!({
            "success": false,
            "error": truncate_for_user(&e.to_string(), 400),
        }))),
    }
}

fn bar_duration_ms_for_timeframe(timeframe: &str) -> i64 {
    let trimmed = timeframe.trim();
    if trimmed.is_empty() {
        return 60_000;
    }
    let (count, unit) = trimmed.split_at(trimmed.len().saturating_sub(1));
    let value = count.parse::<i64>().unwrap_or(1).max(1);
    match unit {
        "s" => value * 1_000,
        "m" => value * 60_000,
        "h" => value * 3_600_000,
        "d" => value * 86_400_000,
        "w" => value * 7 * 86_400_000,
        _ => 60_000,
    }
}

pub async fn predict_ml(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Path(bot_id): Path<Uuid>,
    JsonBody(payload): JsonBody<MlPredictRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !ml_allowed_for_tier(&claims.tier) {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "ML bots are restricted to VIP, Fund, and Enterprise tiers"
        })));
    }

    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_owner(&app_state, bot_id, user_id).await?;

    let bot = load_bot_by_id(&app_state, bot_id).await?;
    let indicator_cfg = bot.indicator_config.clone().unwrap_or_default();
    let ml_config = match indicator_cfg.ml_config.clone() {
        Some(cfg) if cfg.enabled => cfg,
        _ => {
            return Ok(Json(serde_json::json!({
                "success": false,
                "error": "ML config is not enabled for this bot"
            })));
        }
    };

    let timeframe = ml_config
        .data_timeframe
        .as_deref()
        .unwrap_or(&bot.timeframe);
    let data_dir = ml_config.data_dir.as_deref().unwrap_or("past_data");
    let candles = ml::load_historical_candles(data_dir, timeframe, &bot.symbol)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if candles.is_empty() {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "No historical data available for prediction"
        })));
    }

    let (calculator, current) = if let Some(current) = payload.current {
        (ml::build_calculator_from_candles(&candles), current)
    } else {
        let current = candles.last().cloned().ok_or(StatusCode::BAD_REQUEST)?;
        let history = if candles.len() > 1 {
            &candles[..candles.len() - 1]
        } else {
            &candles[..0]
        };
        (ml::build_calculator_from_candles(history), current)
    };

    let model = if let Some(snapshot) = payload.model {
        ml::MlModel::from_snapshot(snapshot).map_err(|_| StatusCode::BAD_REQUEST)?
    } else if let Some(snapshot) = load_ml_model_snapshot(&app_state, bot_id).await? {
        ml::MlModel::from_snapshot(snapshot).map_err(|_| StatusCode::BAD_REQUEST)?
    } else {
        let bot_clone = bot.clone();
        let indicator_cfg_clone = indicator_cfg.clone();
        let ml_config_clone = ml_config.clone();
        tokio::task::spawn_blocking(move || {
            ml::train_model_for_bot(&bot_clone, &indicator_cfg_clone, &ml_config_clone)
        })
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map_err(|_| StatusCode::BAD_REQUEST)?
    };

    let prediction = ml::predict_with_model(&model, &calculator, &current, &bot, &indicator_cfg)
        .ok_or(StatusCode::BAD_REQUEST)?;
    let signal = model
        .predict_signal(&calculator, current.close(), &bot, &indicator_cfg)
        .unwrap_or(0);
    let direction = match signal {
        1 => "BUY",
        -1 => "SELL",
        _ => "HOLD",
    };

    Ok(Json(serde_json::json!({
        "success": true,
        "bot_id": bot_id,
        "prediction": prediction,
        "threshold": model.prediction_threshold(),
        "signal": signal,
        "direction": direction,
    })))
}

pub async fn get_ml_status(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_reader(&app_state, bot_id, requester_id, internal_admin).await?;

    let bot = load_bot_by_id(&app_state, bot_id).await?;
    let indicator_cfg = bot.indicator_config.clone().unwrap_or_default();
    let ml_config = indicator_cfg.ml_config.clone().unwrap_or_default();
    let timeframe = ml_config
        .data_timeframe
        .clone()
        .unwrap_or_else(|| bot.timeframe.clone());
    let data_dir = ml_config
        .data_dir
        .clone()
        .unwrap_or_else(|| "past_data".to_string());

    let candles = ml::load_historical_candles(&data_dir, &timeframe, &bot.symbol).ok();
    let mut candle_pattern = None;
    let mut prediction = None;
    let mut threshold = None;
    let mut signal = None;
    let mut direction = None;
    let sample_size = candles.as_ref().map(|items| items.len()).unwrap_or(0);
    let mut model_type: Option<String> = None;
    let mut train_metrics: Option<ml::TrainMetrics> = None;
    let mut feature_importance: Option<Vec<ml::FeatureImportance>> = None;
    let mut model_trained_now = false;
    let mut feature_keys: Option<Vec<String>> = None;

    if let Some(candles) = candles.as_ref() {
        if !candles.is_empty() {
            let history = if candles.len() > 1 {
                &candles[..candles.len() - 1]
            } else {
                &candles[..0]
            };
            let calculator = ml::build_calculator_from_candles(history);
            candle_pattern = calculator.recognize_candle_pattern().map(str::to_string);

            if ml_config.enabled {
                // Prefer the persisted snapshot — training is a several-second
                // CPU job and the status endpoint is polled by the UI, so we
                // can't afford to retrain on every call.
                let model = if let Some(snapshot) =
                    load_ml_model_snapshot(&app_state, bot_id).await?
                {
                    ml::MlModel::from_snapshot(snapshot).ok()
                } else {
                    model_trained_now = true;
                    let bot_clone = bot.clone();
                    let indicator_cfg_clone = indicator_cfg.clone();
                    let ml_config_clone = ml_config.clone();
                    tokio::task::spawn_blocking(move || {
                        ml::train_model_for_bot(&bot_clone, &indicator_cfg_clone, &ml_config_clone)
                    })
                    .await
                    .ok()
                    .and_then(Result::ok)
                };

                if let Some(model) = model.as_ref() {
                    model_type = Some(model.model_kind().name().to_string());
                    train_metrics = model.train_metrics().cloned();
                    feature_importance = model.feature_importance().map(|v| v.to_vec());
                    feature_keys = Some(model.feature_keys().to_vec());
                }

                if let (Some(model), Some(current)) = (model, candles.last()) {
                    if let Some(next_prediction) =
                        ml::predict_with_model(&model, &calculator, current, &bot, &indicator_cfg)
                    {
                        let next_signal = model
                            .predict_signal(&calculator, current.close(), &bot, &indicator_cfg)
                            .unwrap_or(0);
                        prediction = Some(next_prediction);
                        threshold = Some(model.prediction_threshold());
                        signal = Some(next_signal);
                        direction = Some(match next_signal {
                            1 => "BUY".to_string(),
                            -1 => "SELL".to_string(),
                            _ => "HOLD".to_string(),
                        });
                    }
                }
            }
        }
    }

    let feedback_q = r#"
        SELECT order_type, profit_loss, timestamp, status
        FROM trading_history
        WHERE bot_id = ?
        LIMIT 20
    "#;
    let feedback_rows: Vec<MlFeedbackTradeRow> = app_state
        .cassandra
        .execute_typed(feedback_q, (bot_id,), Consistency::One)
        .await
        .unwrap_or_default();

    let realized_trades: Vec<(f64, i64)> = feedback_rows
        .into_iter()
        .filter(|row| !crate::trading::trade_recording::is_failed_status(row.status.as_deref()))
        .filter(|row| row.order_type.eq_ignore_ascii_case("SELL"))
        .filter_map(|row| {
            row.profit_loss
                .as_deref()
                .and_then(|value| f64::from_str(value).ok())
                .map(|profit_loss| (profit_loss, row.timestamp.0))
        })
        .collect();

    let realized_count = realized_trades.len();
    let last_realized_profit_loss = realized_trades.first().map(|(profit_loss, _)| *profit_loss);
    let feedback_score = match last_realized_profit_loss {
        Some(value) if value > 0.0 => 1,
        Some(value) if value < 0.0 => -1,
        Some(_) => 0,
        None => 0,
    };
    let feedback_label = match feedback_score {
        1 => "positive",
        -1 => "negative",
        _ => "neutral",
    };
    let realized_win_rate = if realized_count > 0 {
        realized_trades
            .iter()
            .filter(|(profit_loss, _)| *profit_loss > 0.0)
            .count() as f64
            / realized_count as f64
    } else {
        0.0
    };
    let avg_realized_profit_loss = if realized_count > 0 {
        realized_trades
            .iter()
            .map(|(profit_loss, _)| *profit_loss)
            .sum::<f64>()
            / realized_count as f64
    } else {
        0.0
    };

    let counters_q =
        "SELECT total_trades, winning_trades FROM bot_performance_counters WHERE bot_id = ?";
    let counter_rows: Vec<CountersRow> = app_state
        .cassandra
        .execute_typed(counters_q, (bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();
    let (total_trades, winning_trades) = counter_rows
        .first()
        .map(|r| (r.total_trades, r.winning_trades))
        .unwrap_or((0, 0));

    let metrics_q = "SELECT total_profit_loss, max_profit, max_loss FROM bot_performance_metrics WHERE bot_id = ?";
    let metric_rows: Vec<MetricsRow> = app_state
        .cassandra
        .execute_typed(metrics_q, (bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();
    let total_profit_loss = metric_rows
        .first()
        .map(|row| row.total_profit_loss)
        .unwrap_or(0.0);

    let model_persisted = !model_trained_now && model_type.is_some();
    Ok(Json(json!({
        "success": true,
        "bot_id": bot_id,
        "ml_enabled": ml_config.enabled,
        "sample_size": sample_size,
        "candle_pattern": candle_pattern,
        "prediction": prediction,
        "threshold": threshold,
        "signal": signal,
        "direction": direction,
        "model_type": model_type,
        "model_persisted": model_persisted,
        "feature_keys": feature_keys,
        "train_metrics": train_metrics,
        "feature_importance": feature_importance,
        "feedback_score": feedback_score,
        "feedback_label": feedback_label,
        "last_realized_profit_loss": last_realized_profit_loss,
        "avg_realized_profit_loss": avg_realized_profit_loss,
        "realized_win_rate": realized_win_rate,
        "total_trades": total_trades,
        "winning_trades": winning_trades,
        "total_profit_loss": total_profit_loss
    })))
}

#[derive(Debug, DeserializeRow)]
struct TradingBotRow {
    id: Uuid,
    user_id: Uuid,
    strategy_id: Option<Uuid>,
    org_id: Option<Uuid>,
    name: String,
    broker: String,
    symbol: String,
    watchlist: Option<Vec<String>>,
    only_best_signal: Option<bool>,
    is_active: bool,
    is_minimal: bool,
    simulation_mode: bool,
    sensitivity_buy: CqlDecimal,
    sensitivity_sell: CqlDecimal,
    threshold: CqlDecimal,
    quantity: CqlDecimal,
    position_sizing_mode: Option<String>,
    balance_allocation_pct: Option<CqlDecimal>,
    risk_per_trade_pct: Option<CqlDecimal>,
    stop_loss_partial: CqlDecimal,
    stop_loss_lower_half_average: CqlDecimal,
    stop_loss_last: CqlDecimal,
    stop_loss_trailing_start: CqlDecimal,
    stop_loss_trailing_end: CqlDecimal,
    take_profit_partial: CqlDecimal,
    take_profit_lower_half_average: CqlDecimal,
    take_profit_last: CqlDecimal,
    take_profit_trailing_start: CqlDecimal,
    take_profit_trailing_end: CqlDecimal,
    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,
    chikou_span_period: i32,
    ema_exponent: CqlDecimal,
    bollinger_exponent: CqlDecimal,
    macd_exponent: CqlDecimal,
    rsi_exponent: CqlDecimal,
    vwap_exponent: CqlDecimal,
    ichimoku_exponent: CqlDecimal,
    selling_exponent: CqlDecimal,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    timeframe: String,
    leverage: Option<i32>,
    margin_type: Option<String>,
    position_side: Option<String>,
    profit: CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
    instance_id: Option<String>,
    heartbeat_at: Option<CqlTimestamp>,
    lease_expires_at: Option<CqlTimestamp>,
    last_signal_at: Option<CqlTimestamp>,
    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
    indicator_config: Option<String>,
}

fn ts_to_datetime(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_else(|| Utc::now())
}

fn ts_to_datetime_opt(ms: Option<i64>) -> Option<DateTime<Utc>> {
    ms.and_then(|value| DateTime::from_timestamp_millis(value))
}

fn parse_position_sizing_mode(raw: Option<&str>) -> Result<PositionSizingMode, StatusCode> {
    match raw.unwrap_or("fixed_quantity") {
        "fixed_quantity" => Ok(PositionSizingMode::FixedQuantity),
        "percent_of_equity" => Ok(PositionSizingMode::PercentOfEquity),
        "risk_per_trade" => Ok(PositionSizingMode::RiskPerTrade),
        "vol_targeted" => Ok(PositionSizingMode::VolTargeted),
        "fixed_notional" => Ok(PositionSizingMode::FixedNotional),
        _ => Err(StatusCode::BAD_REQUEST),
    }
}

/// Reject grid bots whose config is missing or self-inconsistent. Returns `Some(reason)`
/// to surface as a 400-style error to the user; `None` means the config is acceptable
/// (including the common "this isn't a grid bot" case).
/// The sentiment gate a create/update request would persist: the top-level
/// field wins over one nested in `indicator_config`, matching the splice.
fn sentiment_filter_of<'a>(
    top_level: Option<&'a crate::trading::sentiment_gate::SentimentFilterConfig>,
    indicator_config: Option<&'a crate::models::trading_bot::IndicatorConfig>,
) -> Option<&'a crate::trading::sentiment_gate::SentimentFilterConfig> {
    top_level.or_else(|| indicator_config.and_then(|c| c.sentiment_filter.as_ref()))
}

fn validate_grid_bot_config(
    indicator_config: Option<&crate::models::trading_bot::IndicatorConfig>,
) -> Option<String> {
    let cfg = indicator_config?;
    let bot_type = cfg.bot_type.as_deref().unwrap_or("signal");
    if bot_type == "signal" {
        return None;
    }
    if bot_type == "cash_carry" {
        return validate_cash_carry_config(cfg);
    }
    if bot_type == "funding_fade" {
        return validate_funding_fade_config(cfg);
    }
    if bot_type == "market_making" {
        return validate_market_making_config(cfg);
    }
    if bot_type == "donchian" {
        return validate_donchian_config(cfg);
    }
    if bot_type == "composite" {
        return match cfg.composite_config.as_ref() {
            None => Some("composite bot requires composite_config".to_string()),
            Some(c) => c.validate().err(),
        };
    }
    if bot_type != "grid" {
        return Some(format!(
            "Unknown bot_type '{}': expected 'signal', 'grid', 'cash_carry', 'funding_fade', 'market_making', 'donchian', or 'composite'",
            bot_type
        ));
    }
    let grid = match cfg.grid_config.as_ref() {
        Some(g) => g,
        None => return Some("grid bot requires grid_config".to_string()),
    };
    if grid.lower_price <= Decimal::ZERO {
        return Some("grid_config.lower_price must be > 0".to_string());
    }
    if grid.upper_price <= grid.lower_price {
        return Some("grid_config.upper_price must be greater than lower_price".to_string());
    }
    if grid.grid_count < 2 {
        return Some("grid_config.grid_count must be at least 2".to_string());
    }
    if grid.grid_count > 500 {
        return Some("grid_config.grid_count must not exceed 500".to_string());
    }
    if grid.total_quote <= Decimal::ZERO {
        return Some("grid_config.total_quote must be > 0".to_string());
    }
    if let Some(stop) = grid.stop_lower {
        if stop >= grid.lower_price {
            return Some("grid_config.stop_lower must be strictly below lower_price".to_string());
        }
    }
    if let Some(stop) = grid.stop_upper {
        if stop <= grid.upper_price {
            return Some("grid_config.stop_upper must be strictly above upper_price".to_string());
        }
    }
    None
}

/// Validate a `market_making` bot's config at create/update time. Returns
/// `Some(err)` on the first problem, `None` if valid.
fn validate_market_making_config(
    cfg: &crate::models::trading_bot::IndicatorConfig,
) -> Option<String> {
    let mm = match cfg.market_making_config.as_ref() {
        Some(m) => m,
        None => return Some("market_making bot requires market_making_config".to_string()),
    };
    if mm.half_spread_bps <= Decimal::ZERO {
        return Some("market_making_config.half_spread_bps must be > 0".to_string());
    }
    if mm.half_spread_bps > Decimal::from(5_000) {
        return Some("market_making_config.half_spread_bps must not exceed 5000 (50%)".to_string());
    }
    if mm.levels < 1 {
        return Some("market_making_config.levels must be at least 1".to_string());
    }
    if mm.levels > 50 {
        return Some("market_making_config.levels must not exceed 50".to_string());
    }
    if mm.level_spacing_bps < Decimal::ZERO {
        return Some("market_making_config.level_spacing_bps must be >= 0".to_string());
    }
    if mm.order_size_base <= Decimal::ZERO {
        return Some("market_making_config.order_size_base must be > 0".to_string());
    }
    if mm.max_inventory_base <= Decimal::ZERO {
        return Some("market_making_config.max_inventory_base must be > 0".to_string());
    }
    if mm.inventory_skew_bps < Decimal::ZERO {
        return Some("market_making_config.inventory_skew_bps must be >= 0".to_string());
    }
    if mm.refresh_bps <= Decimal::ZERO {
        return Some("market_making_config.refresh_bps must be > 0".to_string());
    }
    if let Some(lo) = mm.stop_lower {
        if lo <= Decimal::ZERO {
            return Some("market_making_config.stop_lower must be > 0".to_string());
        }
    }
    if let (Some(lo), Some(hi)) = (mm.stop_lower, mm.stop_upper) {
        if hi <= lo {
            return Some(
                "market_making_config.stop_upper must be strictly above stop_lower".to_string(),
            );
        }
    }
    None
}

/// Validate a `donchian` bot's config at create/update time. Returns `Some(err)`
/// on the first problem, `None` if valid.
fn validate_donchian_config(cfg: &crate::models::trading_bot::IndicatorConfig) -> Option<String> {
    let dc = match cfg.donchian_config.as_ref() {
        Some(d) => d,
        None => return Some("donchian bot requires donchian_config".to_string()),
    };
    if dc.entry_period < 2 {
        return Some("donchian_config.entry_period must be at least 2".to_string());
    }
    if dc.entry_period > 1000 {
        return Some("donchian_config.entry_period must not exceed 1000".to_string());
    }
    if dc.exit_period < 1 {
        return Some("donchian_config.exit_period must be at least 1".to_string());
    }
    if dc.exit_period > dc.entry_period {
        return Some("donchian_config.exit_period must not exceed entry_period".to_string());
    }
    if dc.order_size_base <= Decimal::ZERO {
        return Some("donchian_config.order_size_base must be > 0".to_string());
    }
    if let Some(f) = dc.failsafe_period {
        if f <= dc.entry_period {
            return Some(
                "donchian_config.failsafe_period must be greater than entry_period".to_string(),
            );
        }
        if f > 1000 {
            return Some("donchian_config.failsafe_period must not exceed 1000".to_string());
        }
    }
    if let Some(a) = dc.atr_period {
        if a < 1 || a > 1000 {
            return Some("donchian_config.atr_period must be in [1, 1000]".to_string());
        }
    }
    if let Some(m) = dc.stop_atr_mult {
        if m <= Decimal::ZERO {
            return Some("donchian_config.stop_atr_mult must be > 0".to_string());
        }
    }
    None
}

/// Validate a `cash_carry` bot's config at create/update time. Returns `Some(err)`
/// on the first problem, `None` if valid.
fn validate_cash_carry_config(cfg: &crate::models::trading_bot::IndicatorConfig) -> Option<String> {
    let cc = match cfg.cash_carry_config.as_ref() {
        Some(c) => c,
        None => return Some("cash_carry bot requires cash_carry_config".to_string()),
    };
    if cc.symbols.is_empty() {
        return Some("cash_carry_config.symbols must list at least one symbol".to_string());
    }
    if cc.symbols.len() > 50 {
        return Some("cash_carry_config.symbols must not exceed 50".to_string());
    }
    if cc.total_quote <= Decimal::ZERO {
        return Some("cash_carry_config.total_quote must be > 0".to_string());
    }
    if let Some(lev) = cc.perp_leverage {
        if lev <= Decimal::ZERO || lev > Decimal::from(10) {
            return Some("cash_carry_config.perp_leverage must be in (0, 10]".to_string());
        }
    }
    if let Some(band) = cc.rebalance_threshold {
        if band <= Decimal::ZERO || band > Decimal::ONE {
            return Some("cash_carry_config.rebalance_threshold must be in (0, 1]".to_string());
        }
    }
    if let Some(cap) = cc.max_symbols {
        if cap == 0 {
            return Some("cash_carry_config.max_symbols must be >= 1 when set".to_string());
        }
    }
    None
}

/// Validate a `funding_fade` bot's config at create/update time. Returns
/// `Some(err)` on the first problem, `None` if valid.
fn validate_funding_fade_config(
    cfg: &crate::models::trading_bot::IndicatorConfig,
) -> Option<String> {
    let ff = match cfg.funding_fade_config.as_ref() {
        Some(c) => c,
        None => return Some("funding_fade bot requires funding_fade_config".to_string()),
    };
    if ff.symbols.is_empty() {
        return Some("funding_fade_config.symbols must list at least one symbol".to_string());
    }
    if ff.symbols.len() > 20 {
        return Some("funding_fade_config.symbols must not exceed 20".to_string());
    }
    if ff.total_quote <= Decimal::ZERO {
        return Some("funding_fade_config.total_quote must be > 0".to_string());
    }
    if let Some(w) = ff.z_window {
        if w < 2 {
            return Some("funding_fade_config.z_window must be >= 2 when set".to_string());
        }
    }
    if let Some(q) = ff.gate_quantile {
        if !(q > 0.0 && q < 1.0) {
            return Some("funding_fade_config.gate_quantile must be in (0, 1)".to_string());
        }
    }
    if let Some(h) = ff.hold_hours {
        if h < 1 {
            return Some("funding_fade_config.hold_hours must be >= 1 when set".to_string());
        }
    }
    None
}

fn validate_percentage_field(
    value: Option<Decimal>,
    field_name: &str,
) -> Result<Option<Decimal>, serde_json::Value> {
    if let Some(value) = value {
        if value <= Decimal::ZERO || value > Decimal::ONE {
            return Err(json!({
                "success": false,
                "error": format!("{field_name} must be greater than 0 and at most 1")
            }));
        }
    }
    Ok(value)
}

fn normalize_watchlist(
    primary_symbol: &str,
    watchlist: Option<Vec<String>>,
    only_best_signal: bool,
) -> Result<Option<Vec<String>>, StatusCode> {
    let primary = primary_symbol.trim().to_uppercase();
    let mut symbols: Vec<String> = watchlist
        .unwrap_or_default()
        .into_iter()
        .map(|symbol| symbol.trim().to_uppercase())
        .filter(|symbol| !symbol.is_empty())
        .collect();

    if symbols.is_empty() {
        if only_best_signal {
            symbols.push(primary.clone());
        } else {
            return Ok(None);
        }
    } else if only_best_signal && !symbols.contains(&primary) {
        symbols.insert(0, primary.clone());
    }

    for symbol in &symbols {
        if !validate_symbol(symbol) {
            return Err(StatusCode::BAD_REQUEST);
        }
    }

    Ok(Some(symbols))
}
//
// --- Structs used as serialize-row params for scylla.execute_rows
//

// Insert params for trading_bots (full table row)
#[derive(Debug, scylla::SerializeRow)]
struct InsertTradingBotParams<'a> {
    id: Uuid,
    user_id: Uuid,
    bot_id: Uuid,
    strategy_id: Option<Uuid>,
    org_id: Option<Uuid>,
    name: &'a str,
    broker: &'a str,
    symbol: &'a str,
    watchlist: Option<Vec<String>>,
    only_best_signal: bool,
    is_minimal: bool,
    simulation_mode: bool,

    sensitivity_buy: CqlDecimal,
    sensitivity_sell: CqlDecimal,
    threshold: CqlDecimal,
    quantity: CqlDecimal,
    position_sizing_mode: &'a str,
    balance_allocation_pct: Option<CqlDecimal>,
    risk_per_trade_pct: Option<CqlDecimal>,

    stop_loss_partial: CqlDecimal,
    stop_loss_lower_half_average: CqlDecimal,
    stop_loss_last: CqlDecimal,
    stop_loss_trailing_start: CqlDecimal,
    stop_loss_trailing_end: CqlDecimal,

    take_profit_partial: CqlDecimal,
    take_profit_lower_half_average: CqlDecimal,
    take_profit_last: CqlDecimal,
    take_profit_trailing_start: CqlDecimal,
    take_profit_trailing_end: CqlDecimal,

    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,
    chikou_span_period: i32,

    ema_exponent: CqlDecimal,
    bollinger_exponent: CqlDecimal,
    macd_exponent: CqlDecimal,
    rsi_exponent: CqlDecimal,
    vwap_exponent: CqlDecimal,
    ichimoku_exponent: CqlDecimal,
    selling_exponent: CqlDecimal,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    credential_id: Option<Uuid>,

    timeframe: &'a str,
    leverage: Option<i32>,
    margin_type: Option<&'a str>,
    position_side: Option<&'a str>,

    profit: CqlDecimal,
    total_trades: i32,
    winning_trades: i32,

    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
    // Cassandra normalizes unquoted identifiers to lowercase, so `isVolumeBased`
    // in the schema becomes `isvolumebased` in the prepared statement metadata.
    // The field name MUST match exactly for scylla's by-name SerializeRow.
    isvolumebased: bool,
    is_active: bool,
    indicator_config: Option<&'a str>,
    chain: Option<&'a str>,
}

// Update params struct to avoid large tuple inference issues
#[derive(Debug, scylla::SerializeRow)]
struct UpdateTradingBotParams {
    name: Option<String>,
    is_active: Option<bool>,
    sensitivity_buy: Option<CqlDecimal>,
    sensitivity_sell: Option<CqlDecimal>,
    threshold: Option<CqlDecimal>,
    quantity: Option<CqlDecimal>,
    position_sizing_mode: Option<String>,
    balance_allocation_pct: Option<CqlDecimal>,
    risk_per_trade_pct: Option<CqlDecimal>,
    stop_loss_partial: Option<CqlDecimal>,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    credential_id: Option<Uuid>,
    strategy_id: Option<Uuid>,
    org_id: Option<Uuid>,
    indicator_config: Option<String>,
    watchlist: Option<Vec<String>>,
    only_best_signal: Option<bool>,
    simulation_mode: Option<bool>,
    updated_at: CqlTimestamp,
    // PK on trading_bots is (user_id, bot_id); both are required on writes.
    user_id: Uuid,
    bot_id: Uuid,
}

//
// LIST BOTS
//
pub async fn list_indicators() -> Result<Json<Vec<IndicatorDescriptor>>, StatusCode> {
    Ok(Json(available_indicators()))
}

/// Build the technical-indicators JSON payload (signal scoring + recommendation)
/// from already-decoded values. Shared by the stored-row path and the
/// compute-on-demand fallback so both return an identical shape.
#[allow(clippy::too_many_arguments)]
fn build_indicator_json(
    bot_id: Uuid,
    timestamp_ms: i64,
    price: Decimal,
    volume: Decimal,
    short_ema: Option<Decimal>,
    macd: Option<Decimal>,
    signal_line: Option<Decimal>,
    rsi: Option<Decimal>,
    vwap: Option<Decimal>,
    upper_band: Option<Decimal>,
    lower_band: Option<Decimal>,
    tenkan_sen: Option<Decimal>,
    kijun_sen: Option<Decimal>,
    senkou_span_a: Option<Decimal>,
    senkou_span_b: Option<Decimal>,
) -> serde_json::Value {
    let mut buy_signals = Decimal::ZERO;
    let mut sell_signals = Decimal::ZERO;
    if let Some(short_ema) = short_ema {
        if price > short_ema {
            buy_signals += Decimal::ONE;
        } else if price < short_ema {
            sell_signals += Decimal::ONE;
        }
    }
    if let (Some(macd), Some(signal_line)) = (macd, signal_line) {
        if macd > signal_line {
            buy_signals += Decimal::ONE;
        } else if macd < signal_line {
            sell_signals += Decimal::ONE;
        }
    }
    if let Some(rsi) = rsi {
        if rsi < Decimal::from(30) {
            buy_signals += Decimal::ONE;
        } else if rsi > Decimal::from(70) {
            sell_signals += Decimal::ONE;
        }
    }
    if let Some(vwap) = vwap {
        if price > vwap {
            buy_signals += Decimal::new(5, 1);
        } else if price < vwap {
            sell_signals += Decimal::new(5, 1);
        }
    }
    if let (Some(upper_band), Some(lower_band)) = (upper_band, lower_band) {
        if price <= lower_band {
            buy_signals += Decimal::new(5, 1);
        } else if price >= upper_band {
            sell_signals += Decimal::new(5, 1);
        }
    }
    if let (Some(tenkan_sen), Some(kijun_sen)) = (tenkan_sen, kijun_sen) {
        if tenkan_sen > kijun_sen {
            buy_signals += Decimal::new(5, 1);
        } else if tenkan_sen < kijun_sen {
            sell_signals += Decimal::new(5, 1);
        }
    }
    if let (Some(span_a), Some(span_b)) = (senkou_span_a, senkou_span_b) {
        if price > span_a.max(span_b) {
            buy_signals += Decimal::new(5, 1);
        } else if price < span_a.min(span_b) {
            sell_signals += Decimal::new(5, 1);
        }
    }

    let recommendation = if buy_signals > sell_signals {
        "BUY"
    } else if sell_signals > buy_signals {
        "SELL"
    } else {
        "HOLD"
    };

    json!({
        "bot_id": bot_id,
        "timestamp": timestamp_ms,
        "price": price,
        "volume": volume,
        "rsi": rsi,
        "vwap": vwap,
        "macd": macd,
        "signal": signal_line,
        "buy_signals": buy_signals,
        "sell_signals": sell_signals,
        "recommendation": recommendation,
        "ema_short": short_ema,
        "bollinger_upper": upper_band,
        "bollinger_lower": lower_band,
        "ichimoku": {
            "tenkan_sen": tenkan_sen,
            "kijun_sen": kijun_sen,
            "senkou_span_a": senkou_span_a,
            "senkou_span_b": senkou_span_b,
        }
    })
}

/// Compute a fresh technical-indicator snapshot directly from recent market
/// klines, used when the engine has not yet written a `technical_indicators`
/// row for the bot (brand-new bot, paused bot, or a bot not currently scheduled
/// on this engine instance). Returns `None` on any fetch/compute failure so the
/// caller can fall back to an empty object instead of erroring the dashboard.
async fn compute_live_indicators_fallback(
    bot_id: Uuid,
    symbol: &str,
    broker: &str,
    timeframe: &str,
    ema_short_period: i32,
) -> Option<serde_json::Value> {
    // `Broker` is imported so `get_klines` (a trait method) resolves on the
    // `Arc<dyn Broker>` returned by the factory.
    use crate::brokers::{factory::BrokerConfig, Broker, BrokerFactory};
    use crate::trading::indicators::TechnicalIndicatorCalculator;

    let broker_type = crate::brokers::parse_broker_type(broker)
        .unwrap_or(crate::brokers::BrokerType::BinanceSpot);
    let interval = if timeframe.trim().is_empty() {
        "1h"
    } else {
        timeframe
    };

    let broker_client = BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key: "public_data".to_string(),
        secret_key: "public_data".to_string(),
        passphrase: Some("public_data".to_string()),
        is_testnet: false,
        gmx_chain_id: None,
        onchain: None,
    })
    .map_err(|e| {
        tracing::warn!(bot_id = %bot_id, error = ?e, "technical_indicators: fallback broker create failed");
    })
    .ok()?;

    // Canonicalize to the venue's symbol form (e.g. BTC/USDT → BTCUSDT for
    // Binance). The engine's seed path does this; the fallback must too, or a
    // stored separator symbol makes `get_klines` 400 and the dashboard shows
    // empty indicators.
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker_type, symbol);
    let klines = broker_client
        .get_klines(&venue_symbol, interval, Some(500))
        .await
        .map_err(|e| {
            tracing::warn!(bot_id = %bot_id, symbol = %venue_symbol, interval = %interval, error = ?e, "technical_indicators: fallback get_klines failed");
        })
        .ok()?;
    if klines.is_empty() {
        return None;
    }

    let mut calc = TechnicalIndicatorCalculator::default();
    for k in &klines {
        calc.add_price_data(k.open, k.close, k.volume, k.high, k.low);
    }

    let last = klines.last()?;
    let price = last.close;
    let volume = last.volume;
    let ema_period = if ema_short_period > 0 {
        ema_short_period as usize
    } else {
        9
    };

    let (macd, signal_line) = calc
        .calculate_macd(12, 26, 9)
        .map(|(m, s, _)| (Some(m), Some(s)))
        .unwrap_or((None, None));
    let rsi = calc.calculate_rsi(14);
    let vwap = calc.calculate_vwap();
    let short_ema = calc.calculate_ema(ema_period);
    let (upper_band, lower_band) = calc
        .calculate_bollinger_bands(20, 2.0)
        .map(|(u, l, _)| (Some(u), Some(l)))
        .unwrap_or((None, None));
    let (tenkan_sen, kijun_sen, senkou_span_a, senkou_span_b) = calc
        .calculate_ichimoku_cloud(9, 26, 52)
        .map(|c| {
            (
                Some(c.tenkan_sen),
                Some(c.kijun_sen),
                Some(c.senkou_span_a),
                Some(c.senkou_span_b),
            )
        })
        .unwrap_or((None, None, None, None));

    let timestamp_ms = chrono::Utc::now().timestamp_millis();
    Some(build_indicator_json(
        bot_id,
        timestamp_ms,
        price,
        volume,
        short_ema,
        macd,
        signal_line,
        rsi,
        vwap,
        upper_band,
        lower_band,
        tenkan_sen,
        kijun_sen,
        senkou_span_a,
        senkou_span_b,
    ))
}

pub async fn get_latest_technical_indicators(
    Extension(claims): Extension<Claims>,
    Extension(app_state): Extension<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let claims_user_id = Uuid::parse_str(&claims.sub).map_err(|e| {
        tracing::warn!(sub = %claims.sub, error = %e, "technical_indicators: invalid claims.sub");
        StatusCode::UNAUTHORIZED
    })?;
    let owner_q = "SELECT user_id, symbol, broker, timeframe, ema_short_period FROM trading_bots WHERE id = ?";
    let owners: Vec<IndicatorOwnerRow> = app_state
        .cassandra
        .execute_typed(owner_q, (id,), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(bot_id = %id, error = ?e, "technical_indicators: owner lookup failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let owner = owners.into_iter().next().ok_or_else(|| {
        tracing::info!(bot_id = %id, "technical_indicators: bot not found");
        StatusCode::NOT_FOUND
    })?;
    if owner.user_id != claims_user_id {
        return Err(StatusCode::FORBIDDEN);
    }

    let latest_q = r#"
        SELECT timestamp, price, volume, short_ema, upper_band, lower_band,
               macd, signal, rsi, vwap, tenkan_sen, kijun_sen, senkou_span_a, senkou_span_b
        FROM technical_indicators
        WHERE bot_id = ?
        LIMIT 1
    "#;
    let rows: Vec<TechnicalIndicatorRow> = app_state
        .cassandra
        .execute_typed(latest_q, (id,), Consistency::One)
        .await
        .map_err(|e| {
            tracing::error!(bot_id = %id, error = ?e, "technical_indicators: cassandra query failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let row = match rows.into_iter().next() {
        Some(r) => r,
        None => {
            // Engine never wrote a row yet — common for a brand-new bot before
            // the first kline closes, a paused bot, or a bot not currently
            // scheduled on this engine instance. Rather than show blank
            // indicators (the old behavior returned an empty `{}`), compute a
            // live snapshot directly from fresh market klines so the dashboard
            // still has values. Falls back to `{}` only if that fetch fails.
            tracing::info!(bot_id = %id, "technical_indicators: no stored row — computing live fallback");
            let fallback = compute_live_indicators_fallback(
                id,
                &owner.symbol,
                owner.broker.as_deref().unwrap_or("binance_spot"),
                owner.timeframe.as_deref().unwrap_or("1h"),
                owner.ema_short_period.unwrap_or(9),
            )
            .await;
            return Ok(Json(fallback.unwrap_or_else(|| json!({}))));
        }
    };

    let dec_required = |label: &'static str, v: CqlDecimal| -> Result<Decimal, StatusCode> {
        from_cassandra_decimal(v).map_err(|e| {
            tracing::error!(bot_id = %id, %label, error = ?e, "technical_indicators: decimal decode failed (required)");
            StatusCode::INTERNAL_SERVER_ERROR
        })
    };
    let dec_optional = |label: &'static str,
                        v: Option<CqlDecimal>|
     -> Result<Option<Decimal>, StatusCode> {
        v.map(from_cassandra_decimal).transpose().map_err(|e| {
                tracing::error!(bot_id = %id, %label, error = ?e, "technical_indicators: decimal decode failed (optional)");
                StatusCode::INTERNAL_SERVER_ERROR
            })
    };

    let price = dec_required("price", row.price)?;
    let volume = dec_required("volume", row.volume)?;
    let short_ema = dec_optional("short_ema", row.short_ema)?;
    let macd = dec_optional("macd", row.macd)?;
    let rsi = dec_optional("rsi", row.rsi)?;
    let vwap = dec_optional("vwap", row.vwap)?;
    let signal_line = dec_optional("signal", row.signal)?;
    let upper_band = dec_optional("upper_band", row.upper_band)?;
    let lower_band = dec_optional("lower_band", row.lower_band)?;
    let tenkan_sen = dec_optional("tenkan_sen", row.tenkan_sen)?;
    let kijun_sen = dec_optional("kijun_sen", row.kijun_sen)?;
    let senkou_span_a = dec_optional("senkou_span_a", row.senkou_span_a)?;
    let senkou_span_b = dec_optional("senkou_span_b", row.senkou_span_b)?;

    Ok(Json(build_indicator_json(
        id,
        row.timestamp.0,
        price,
        volume,
        short_ema,
        macd,
        signal_line,
        rsi,
        vwap,
        upper_band,
        lower_band,
        tenkan_sen,
        kijun_sen,
        senkou_span_a,
        senkou_span_b,
    )))
}

pub async fn list_bots(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Query(params): Query<ListBotsQuery>,
) -> Result<Json<Vec<TradingBotSummary>>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let is_admin = internal_admin.0;
    if !is_admin && params.user_id.is_some() && params.user_id != Some(requester_id) {
        return Err(StatusCode::FORBIDDEN);
    }
    let effective_user_id = if is_admin {
        params.user_id
    } else {
        Some(requester_id)
    };

    // Fast path: active-bot listing is frequently requested and can be served from Valkey.
    if params.active_only.unwrap_or(false) && params.symbol.is_none() {
        let cached = if let Some(user_id) = effective_user_id {
            app_state.bot_cache.get_user_bots(&user_id).await
        } else {
            app_state.bot_cache.get_active_bots().await
        };

        if let Ok(mut bots) = cached {
            bots.retain(|b| b.is_active);
            let label_map = build_credential_label_map(effective_user_id).await;
            let mut summaries: Vec<TradingBotSummary> = bots
                .into_iter()
                .map(|b| {
                    let credential_label =
                        b.credential_id.and_then(|id| label_map.get(&id).cloned());
                    TradingBotSummary {
                        id: b.bot_id,
                        user_id: b.user_id,
                        name: b.name,
                        broker: b.broker,
                        symbol: b.symbol,
                        is_active: b.is_active,
                        simulation_mode: b.simulation_mode,
                        profit: Decimal::ZERO,
                        total_trades: 0,
                        winning_trades: 0,
                        win_rate: 0.0,
                        created_at: b.created_at.map(ts_to_datetime).unwrap_or_else(Utc::now),
                        credential_label,
                    }
                })
                .collect();
            enrich_summaries_with_stats(&app_state, &mut summaries).await;
            return Ok(Json(summaries));
        }
    }

    let mut query = String::from(
        "SELECT id, user_id, name, broker, symbol, is_active, simulation_mode, created_at, credential_id \
         FROM trading_bots WHERE",
    );
    let mut clauses: Vec<String> = Vec::new();

    if effective_user_id.is_some() {
        clauses.push(" user_id = ?".into());
    }
    if params.symbol.is_some() {
        if !clauses.is_empty() {
            clauses.push(" AND symbol = ?".into());
        } else {
            clauses.push(" symbol = ?".into());
        }
    }
    if params.active_only.unwrap_or(false) {
        if clauses.is_empty() {
            clauses.push(" is_active = true".into());
        } else {
            clauses.push(" AND is_active = true".into());
        }
    }

    if clauses.is_empty() {
        query.push_str(" is_active = true");
        query.push_str(" ALLOW FILTERING");
        let rows: Vec<TradingBotSummaryRow> = app_state
            .cassandra
            .execute_typed(&query, (), Consistency::One)
            .await
            .map_err(|e| {
                tracing::error!(error = ?e, query = %query, "REST list_bots: cassandra query failed (no filter)");
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        warm_cache_from_summary_rows(&app_state, &rows).await;

        // No effective user — admin-style query across users — labels stay blank.
        let label_map = build_credential_label_map(effective_user_id).await;
        let mut summaries: Vec<TradingBotSummary> = rows
            .into_iter()
            .map(|r| trading_bot_summary_from_row(r, &label_map))
            .collect();
        enrich_summaries_with_stats(&app_state, &mut summaries).await;
        return Ok(Json(summaries));
    } else {
        query.push_str(&clauses.join(""));
        query.push_str(" ALLOW FILTERING");

        match (effective_user_id, params.symbol) {
            (Some(user_id), Some(symbol)) => {
                let symbol_for_log = symbol.clone();
                let rows: Vec<TradingBotSummaryRow> = app_state
                    .cassandra
                    .execute_typed(&query, (user_id, symbol), Consistency::One)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = ?e, user = %user_id, symbol = %symbol_for_log, query = %query, "REST list_bots: cassandra query failed (user+symbol)");
                        StatusCode::INTERNAL_SERVER_ERROR
                    })?;
                warm_cache_from_summary_rows(&app_state, &rows).await;
                let label_map = build_credential_label_map(Some(user_id)).await;
                let mut summaries: Vec<TradingBotSummary> = rows
                    .into_iter()
                    .map(|r| trading_bot_summary_from_row(r, &label_map))
                    .collect();
                enrich_summaries_with_stats(&app_state, &mut summaries).await;
                Ok(Json(summaries))
            }
            (Some(user_id), None) => {
                let rows: Vec<TradingBotSummaryRow> = app_state
                    .cassandra
                    .execute_typed(&query, (user_id,), Consistency::One)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = ?e, user = %user_id, query = %query, "REST list_bots: cassandra query failed (user)");
                        StatusCode::INTERNAL_SERVER_ERROR
                    })?;
                warm_cache_from_summary_rows(&app_state, &rows).await;
                let label_map = build_credential_label_map(Some(user_id)).await;
                let mut summaries: Vec<TradingBotSummary> = rows
                    .into_iter()
                    .map(|r| trading_bot_summary_from_row(r, &label_map))
                    .collect();
                enrich_summaries_with_stats(&app_state, &mut summaries).await;
                Ok(Json(summaries))
            }
            (None, Some(symbol)) => {
                let symbol_for_log = symbol.clone();
                let rows: Vec<TradingBotSummaryRow> = app_state
                    .cassandra
                    .execute_typed(&query, (symbol,), Consistency::One)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = ?e, symbol = %symbol_for_log, query = %query, "REST list_bots: cassandra query failed (symbol)");
                        StatusCode::INTERNAL_SERVER_ERROR
                    })?;
                warm_cache_from_summary_rows(&app_state, &rows).await;
                // Cross-user query — can't scope vault to one user, leave labels blank.
                let label_map: HashMap<Uuid, String> = HashMap::new();
                let mut summaries: Vec<TradingBotSummary> = rows
                    .into_iter()
                    .map(|r| trading_bot_summary_from_row(r, &label_map))
                    .collect();
                enrich_summaries_with_stats(&app_state, &mut summaries).await;
                Ok(Json(summaries))
            }
            (None, None) => {
                let rows: Vec<TradingBotSummaryRow> = app_state
                    .cassandra
                    .execute_typed(&query, (), Consistency::One)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = ?e, query = %query, "REST list_bots: cassandra query failed (no filter, branch)");
                        StatusCode::INTERNAL_SERVER_ERROR
                    })?;
                warm_cache_from_summary_rows(&app_state, &rows).await;
                let label_map: HashMap<Uuid, String> = HashMap::new();
                let mut summaries: Vec<TradingBotSummary> = rows
                    .into_iter()
                    .map(|r| trading_bot_summary_from_row(r, &label_map))
                    .collect();
                enrich_summaries_with_stats(&app_state, &mut summaries).await;
                Ok(Json(summaries))
            }
        }
    }
}

//
// CREATE BOT
//
pub async fn create_bot(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    JsonBody(mut request): JsonBody<CreateTradingBot>,
) -> Result<Json<serde_json::Value>, Response> {
    tracing::info!(
        sub = %claims.sub,
        target_user_id = ?request.target_user_id,
        broker = %request.broker,
        symbol = %request.symbol,
        name = %request.name,
        chain = ?request.chain,
        has_api_key = request.api_key.is_some(),
        has_secret_key = request.secret_key.is_some(),
        has_credential_id = request.credential_id.is_some(),
        org_id = ?request.org_id,
        strategy_id = ?request.strategy_id,
        "create_bot: handler entered"
    );
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|e| {
        tracing::error!(sub = %claims.sub, error = ?e, "create_bot: invalid claims.sub uuid");
        err_response(StatusCode::UNAUTHORIZED, "Invalid authentication token.")
    })?;
    let user_id = match request.target_user_id {
        Some(target_user_id) => {
            if require_internal_admin(internal_admin).is_err() {
                return Err(err_response(
                    StatusCode::FORBIDDEN,
                    "Only internal admins can create bots for other users.",
                ));
            }
            target_user_id
        }
        None => requester_id,
    };

    if let Some(org_id) = request.org_id {
        require_org_role(&app_state.pg_pool, org_id, requester_id, OrgRole::Trader)
            .await
            .map_err(|e| {
                tracing::warn!(user = %requester_id, org_id = %org_id, error = ?e, "create_bot: require_org_role denied");
                err_response(
                    StatusCode::FORBIDDEN,
                    "You do not have the Trader role on this organization.",
                )
            })?;
    }
    let (effective_tier, tier_limits) = app_state
        .auth_service
        .get_effective_limits_for_user(user_id)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "create_bot: get_effective_limits_for_user failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load your account tier. Please try again or contact support.",
            )
        })?;
    let limit = tier_limits.active_bots as i32;

    let count_query = "SELECT COUNT(*) as count FROM trading_bots WHERE user_id = ? AND is_active = true ALLOW FILTERING";
    let rows: Vec<CountRow> = app_state
        .cassandra
        .execute_typed(count_query, (user_id,), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "create_bot: count active bots query failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to check your active bot count. Please try again or contact support.",
            )
        })?;

    let active_count = rows.first().map(|r| r.count).unwrap_or(0);

    if active_count as i32 >= limit {
        tracing::info!(user = %user_id, active = active_count, limit = limit, tier = ?effective_tier, "create_bot: rejected, active bot limit reached");
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "Active bots limit reached",
            "message": format!(
                "You have reached your limit of {} active bots for {:?} tier",
                tier_limits.active_bots, effective_tier
            ),
            "current_active": active_count,
            "limit": tier_limits.active_bots
        })));
    }

    if !validate_symbol(&request.symbol) {
        tracing::info!(user = %user_id, symbol = %request.symbol, "create_bot: rejected, invalid symbol");
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "Invalid trading symbol format"
        })));
    }

    // "wallet" is the venue users pick in the app; which DEX or perps
    // protocol carries the order is ours to decide, never theirs.
    if request.broker.trim().eq_ignore_ascii_case("wallet") {
        let route = resolve_wallet_route(
            &request.symbol,
            request.leverage.unwrap_or(1),
            request.simulation_mode.unwrap_or(true),
        );
        tracing::info!(user = %user_id, symbol = %request.symbol, broker = %route.broker, chain = ?route.chain, "create_bot: wallet venue routed");
        request.broker = route.broker;
        request.symbol = route.symbol;
        request.chain = route.chain;
        request.watchlist = None;
        if request.broker == "onchain" {
            // The user's linked wallet and token allowance carry on-chain
            // trades; an exchange credential has no role there.
            request.credential_id = None;
        } else if request.credential_id.is_none() && !request.simulation_mode.unwrap_or(true) {
            // Live perps need the trade-only agent the user approved from
            // their wallet; attach it so the user never picks it by hand.
            if let Ok(rows) = VaultService::new().list_credentials(user_id, None).await {
                request.credential_id = rows
                    .into_iter()
                    .find(|(_, broker, _, active)| *active && broker.eq_ignore_ascii_case("hyperliquid"))
                    .map(|(id, _, _, _)| id);
            }
            if request.credential_id.is_none() {
                return Ok(Json(serde_json::json!({
                    "success": false,
                    "error": "wallet_not_connected",
                    "message": "Connect your wallet for leveraged trading first (one signature, no withdrawals possible)."
                })));
            }
        }
    }

    // Normalize the symbol(s) to the broker's VENUE notation before anything
    // else touches them, so the DB stores exactly ONE form (e.g. "BTC/USDT" →
    // "BTCUSDT" for Binance, "BTC-USDT" for KuCoin/OKX, "BTC/USDT" for Kraken).
    // This is load-bearing: the kline websocket emits bars tagged with the venue
    // symbol, and the engine routes a bar to its bots by that exact string. A bot
    // stored in a different notation than its stream emits is NEVER dispatched a
    // bar — it sits forever with last_signal_at=null and zero trades (the
    // "BTC/USDT bot that never runs" bug). The engine also canonicalizes at
    // routing time as a backstop, but normalizing at the source keeps stored
    // data, the dashboard, and analytics all speaking one notation.
    {
        let bt = crate::brokers::parse_broker_type(&request.broker)
            .unwrap_or(crate::brokers::BrokerType::BinanceSpot);
        request.symbol = crate::brokers::canonical_broker_symbol(bt.clone(), &request.symbol);
        if let Some(list) = request.watchlist.as_mut() {
            for s in list.iter_mut() {
                *s = crate::brokers::canonical_broker_symbol(bt.clone(), s);
            }
        }
    }

    if !validate_broker(&request.broker) {
        tracing::info!(user = %user_id, broker = %request.broker, "create_bot: rejected, unsupported broker");
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "Unsupported broker"
        })));
    }

    if request.broker.eq_ignore_ascii_case("onchain") {
        let chain = request
            .chain
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if chain.is_none() {
            tracing::info!(user = %user_id, "create_bot: rejected, onchain bot missing chain");
            return Ok(Json(serde_json::json!({
                "success": false,
                "error": "On-chain bots require a chain (e.g. \"polygon\")."
            })));
        }
    }

    // Only fixed-quantity bots trade the stored quantity; every other sizing
    // mode (fixed USD amount, % of equity, risk per trade, vol-targeted)
    // derives the order size itself and the form sends 0 as a placeholder.
    let sizes_by_quantity = matches!(
        request.position_sizing_mode,
        None | Some(PositionSizingMode::FixedQuantity)
    );
    if sizes_by_quantity && request.quantity <= Decimal::ZERO {
        tracing::info!(user = %user_id, quantity = %request.quantity, "create_bot: rejected, quantity <= 0");
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "Quantity must be greater than 0"
        })));
    }

    let position_sizing_mode = request
        .position_sizing_mode
        .clone()
        .unwrap_or(PositionSizingMode::FixedQuantity);
    let balance_allocation_pct =
        match validate_percentage_field(request.balance_allocation_pct, "balance_allocation_pct") {
            Ok(value) => value,
            Err(err) => return Ok(Json(err)),
        };
    let risk_per_trade_pct =
        match validate_percentage_field(request.risk_per_trade_pct, "risk_per_trade_pct") {
            Ok(value) => value,
            Err(err) => return Ok(Json(err)),
        };
    match position_sizing_mode {
        PositionSizingMode::PercentOfEquity if balance_allocation_pct.is_none() => {
            return Ok(Json(json!({
                "success": false,
                "error": "balance_allocation_pct is required for percent_of_equity sizing"
            })));
        }
        PositionSizingMode::RiskPerTrade if risk_per_trade_pct.is_none() => {
            return Ok(Json(json!({
                "success": false,
                "error": "risk_per_trade_pct is required for risk_per_trade sizing"
            })));
        }
        _ => {}
    }

    let only_best_signal = request.only_best_signal.unwrap_or(false);
    let watchlist =
        normalize_watchlist(&request.symbol, request.watchlist.clone(), only_best_signal)
            .map_err(|e| {
                tracing::warn!(user = %user_id, symbol = %request.symbol, only_best_signal = only_best_signal, error = ?e, "create_bot: normalize_watchlist failed (400)");
                err_response(
                    StatusCode::BAD_REQUEST,
                    "Invalid watchlist. Check that every symbol is valid and that the primary symbol is included.",
                )
            })?;

    let ml_requested = request
        .indicator_config
        .as_ref()
        .and_then(|cfg| cfg.ml_config.as_ref())
        .map(|cfg| cfg.enabled)
        .unwrap_or(false);
    if ml_requested && !ml_allowed_for_tier(&claims.tier) {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "ML bots are restricted to VIP, Fund, and Enterprise tiers"
        })));
    }

    if let Some(err) = validate_grid_bot_config(request.indicator_config.as_ref()) {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": err,
        })));
    }
    if let Some(Err(err)) = sentiment_filter_of(
        request.sentiment_filter.as_ref(),
        request.indicator_config.as_ref(),
    )
    .map(|f| f.validate())
    {
        return Ok(Json(serde_json::json!({ "success": false, "error": err })));
    }

    // Tier gate on the strategy type. Checked after config validation so a
    // malformed config still returns the specific validation error, but before
    // any bot is written. Gates CREATION only — a bot of this type created on a
    // higher plan keeps running if the user later downgrades. Internal-admin
    // provisioning (target_user_id flows) is exempt: it acts on behalf of the
    // account owner and already passed its own authorization.
    if !internal_admin.0 {
        if let Some(cfg) = request.indicator_config.as_ref() {
            let bot_type = cfg.bot_type.as_deref().unwrap_or("signal");
            crate::security::feature_gate::require_bot_type(&claims.tier, bot_type)?;
        }

        // Soft market gate: lower tiers create bots on the majors + large caps;
        // Pro+ unlock the full long-tail. Checked at CREATION only — the
        // bot's primary symbol and every watchlist market. An existing bot on a
        // long-tail pair keeps running after a downgrade; manual/limit orders
        // are intentionally not gated (creation-time only, by design).
        crate::security::feature_gate::require_pair(&claims.tier, &request.symbol)?;
        if let Some(watchlist) = request.watchlist.as_ref() {
            for market in watchlist {
                crate::security::feature_gate::require_pair(&claims.tier, market)?;
            }
        }
    }

    let bot_id = Uuid::new_v4();
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    // `regime_filter` arrives as a top-level field on the request but is
    // persisted *inside* the `indicator_config` JSON blob (no schema
    // change). Splice before serializing. We only materialize a JSON column
    // when at least one of the two fields was supplied — sending nothing
    // for both preserves the legacy "no indicator_config" persistence.
    let mut indicator_cfg_for_persist = request.indicator_config.clone();
    if let Some(rf) = request.regime_filter.clone() {
        indicator_cfg_for_persist
            .get_or_insert_with(Default::default)
            .regime_filter = Some(rf);
    }
    // Protective exit rides on `indicator_config.protective_exit` the same way.
    if let Some(pe) = request.protective_exit.clone() {
        indicator_cfg_for_persist
            .get_or_insert_with(Default::default)
            .protective_exit = Some(pe);
    }
    // Volatility / volume trading filter — same splice.
    if let Some(mf) = request.market_filter.clone() {
        indicator_cfg_for_persist
            .get_or_insert_with(Default::default)
            .market_filter = Some(mf);
    }
    // Sentiment entry gate — same splice.
    if let Some(sf) = request.sentiment_filter.clone() {
        indicator_cfg_for_persist
            .get_or_insert_with(Default::default)
            .sentiment_filter = Some(sf);
    }
    let indicator_config_json = indicator_cfg_for_persist
        .as_ref()
        .and_then(|cfg| serde_json::to_string(cfg).ok());

    let (api_key_encrypted, secret_key_encrypted, passphrase_encrypted) = if request
        .credential_id
        .is_some()
    {
        (None, None, None)
    } else if request.api_key.is_some() || request.secret_key.is_some() {
        // Inline keys are encrypted under the owner's per-tenant DEK (software
        // KMS), same as vault credentials.
        let scope = crate::security::tenant_keys::KeyScope::for_owner(user_id, request.org_id);
        let api_key = request.api_key.clone().unwrap_or_default();
        let secret_key = request.secret_key.clone().unwrap_or_default();
        let api_key_encrypted = crate::security::tenant_keys::tenant_encrypt(
            &app_state.pg_pool,
            scope,
            &api_key,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "create_bot: encrypt api_key failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to encrypt your API key. Please contact support.",
            )
        })?;
        let secret_key_encrypted = crate::security::tenant_keys::tenant_encrypt(
            &app_state.pg_pool,
            scope,
            &secret_key,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "create_bot: encrypt secret_key failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to encrypt your secret key. Please contact support.",
            )
        })?;
        let passphrase_encrypted = match request.passphrase.as_ref() {
                Some(p) => Some(
                    crate::security::tenant_keys::tenant_encrypt(&app_state.pg_pool, scope, p)
                        .await
                        .map_err(|e| {
                            tracing::error!(user = %user_id, error = ?e, "create_bot: encrypt passphrase failed");
                            err_response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "Failed to encrypt your passphrase. Please contact support.",
                            )
                        })?,
                ),
                None => None,
            };
        (
            Some(api_key_encrypted),
            Some(secret_key_encrypted),
            passphrase_encrypted,
        )
    } else {
        (None, None, None)
    };

    // Resolve the effective trading mode and gate live trading on a durable,
    // server-side risk acknowledgement. A bot may only run against real funds
    // after the user has explicitly accepted the live-trading risk disclosure
    // (POST /api/users/me/risk-acknowledge). The browser localStorage flag is
    // not trustworthy, so the server is the source of truth.
    let simulation_mode = request.simulation_mode.unwrap_or(true);
    if !simulation_mode
        && !crate::api::users::user_has_acknowledged_risk(&app_state.pg_pool, user_id).await
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({
                "success": false,
                "error": "acknowledge_live_risk",
                "message": "Acknowledge the live-trading risk disclosure before creating a live bot.",
            })),
        )
            .into_response());
    }

    // Org governance: live bots must respect every applicable org policy
    // (allowed exchanges, leverage cap). Fails closed on lookup errors —
    // a live-money gate that can't read its policy refuses.
    if !simulation_mode {
        let violation = crate::api::governance::live_bot_policy_violation(
            &app_state.pg_pool,
            user_id,
            &request.broker,
            request.leverage,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "create_bot: org policy lookup failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to check your organization's trading policy. Please retry.",
            )
        })?;
        if let Some(v) = violation {
            return Err((
                StatusCode::FORBIDDEN,
                Json(json!({
                    "success": false,
                    "error": v.code,
                    "org_id": v.org_id,
                    "message": v.message,
                })),
            )
                .into_response());
        }
    }

    let insert_q = r#"
        INSERT INTO trading_bots (
            id, user_id, bot_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_minimal, simulation_mode,
            sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
            stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
            stop_loss_trailing_start, stop_loss_trailing_end,
            take_profit_partial, take_profit_lower_half_average, take_profit_last,
            take_profit_trailing_start, take_profit_trailing_end,
            ema_short_period, ema_long_period, bollinger_period, signal_period,
            tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
            ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
            vwap_exponent, ichimoku_exponent, selling_exponent,
            api_key_encrypted, secret_key_encrypted, passphrase_encrypted, credential_id,
            timeframe, leverage, margin_type, position_side, indicator_config,
            profit, total_trades, winning_trades,
            created_at, updated_at, isVolumeBased, is_active, chain
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let params = InsertTradingBotParams {
        id: bot_id,
        user_id,
        bot_id,
        strategy_id: request.strategy_id,
        org_id: request.org_id,
        name: request.name.as_str(),
        broker: request.broker.as_str(),
        symbol: request.symbol.as_str(),
        watchlist,
        only_best_signal,
        is_minimal: request.is_minimal.unwrap_or(true),
        // Paper by default — live trading is an explicit opt-in, resolved and
        // risk-gated above into `simulation_mode`.
        simulation_mode,
        sensitivity_buy: to_cass_dec_or_400(&request.sensitivity_buy.unwrap_or(Decimal::ONE))?,
        sensitivity_sell: to_cass_dec_or_400(&request.sensitivity_sell.unwrap_or(Decimal::ONE))?,
        // Default 0.50, NOT 0.95. `finalize()` trades only when
        // |buy−sell|/(buy+sell) > threshold, so 0.95 demands the winning side
        // carry ~39× the losing side's strength — near-unanimous agreement that
        // essentially never occurs with multiple indicators, leaving the bot at
        // HOLD forever (user-created bots showed zero trades for days). 0.50
        // (the winning side must be ~3× the other) matches the quick-create
        // default below and actually fires in real directional moves.
        threshold: to_cass_dec_or_400(&request.threshold.unwrap_or(Decimal::new(50, 2)))?,
        quantity: to_cass_dec_or_400(&request.quantity)?,
        position_sizing_mode: match position_sizing_mode {
            PositionSizingMode::FixedQuantity => "fixed_quantity",
            PositionSizingMode::PercentOfEquity => "percent_of_equity",
            PositionSizingMode::RiskPerTrade => "risk_per_trade",
            PositionSizingMode::VolTargeted => "vol_targeted",
            PositionSizingMode::FixedNotional => "fixed_notional",
        },
        balance_allocation_pct: balance_allocation_pct
            .as_ref()
            .and_then(|v| to_cassandra_decimal(v).ok()),
        risk_per_trade_pct: risk_per_trade_pct
            .as_ref()
            .and_then(|v| to_cassandra_decimal(v).ok()),
        stop_loss_partial: to_cass_dec_or_400(
            &request.stop_loss_partial.unwrap_or(Decimal::new(5, 2)),
        )?,
        stop_loss_lower_half_average: to_cass_dec_or_400(
            &request
                .stop_loss_lower_half_average
                .unwrap_or(Decimal::new(5, 2)),
        )?,
        stop_loss_last: to_cass_dec_or_400(&request.stop_loss_last.unwrap_or(Decimal::new(5, 2)))?,
        stop_loss_trailing_start: to_cass_dec_or_400(
            &request
                .stop_loss_trailing_start
                .unwrap_or(Decimal::new(2, 2)),
        )?,
        stop_loss_trailing_end: to_cass_dec_or_400(
            &request.stop_loss_trailing_end.unwrap_or(Decimal::new(1, 2)),
        )?,

        take_profit_partial: to_cass_dec_or_400(
            &request.take_profit_partial.unwrap_or(Decimal::new(1, 1)),
        )?,
        take_profit_lower_half_average: to_cass_dec_or_400(
            &request
                .take_profit_lower_half_average
                .unwrap_or(Decimal::new(15, 2)),
        )?,
        take_profit_last: to_cass_dec_or_400(
            &request.take_profit_last.unwrap_or(Decimal::new(2, 1)),
        )?,
        take_profit_trailing_start: to_cass_dec_or_400(
            &request
                .take_profit_trailing_start
                .unwrap_or(Decimal::new(5, 2)),
        )?,
        take_profit_trailing_end: to_cass_dec_or_400(
            &request
                .take_profit_trailing_end
                .unwrap_or(Decimal::new(3, 2)),
        )?,

        ema_short_period: request.ema_short_period.unwrap_or(200),
        ema_long_period: request.ema_long_period.unwrap_or(1000),
        bollinger_period: request.bollinger_period.unwrap_or(250),
        signal_period: request.signal_period.unwrap_or(9),
        tenkan_period: request.tenkan_period.unwrap_or(9),
        kijun_period: request.kijun_period.unwrap_or(26),
        senkou_span_b_period: request.senkou_span_b_period.unwrap_or(52),
        chikou_span_period: request.chikou_span_period.unwrap_or(26),

        ema_exponent: to_cass_dec_or_400(&request.ema_exponent.unwrap_or(Decimal::ONE))?,
        bollinger_exponent: to_cass_dec_or_400(
            &request.bollinger_exponent.unwrap_or(Decimal::new(115, 2)),
        )?,
        macd_exponent: to_cass_dec_or_400(&request.macd_exponent.unwrap_or(Decimal::new(125, 2)))?,
        rsi_exponent: to_cass_dec_or_400(&request.rsi_exponent.unwrap_or(Decimal::new(115, 2)))?,
        vwap_exponent: to_cass_dec_or_400(&request.vwap_exponent.unwrap_or(Decimal::new(3, 0)))?,
        ichimoku_exponent: to_cass_dec_or_400(
            &request.ichimoku_exponent.unwrap_or(Decimal::new(15, 1)),
        )?,
        selling_exponent: to_cass_dec_or_400(
            &request.selling_exponent.unwrap_or(Decimal::new(25, 1)),
        )?,
        api_key_encrypted,
        secret_key_encrypted,
        passphrase_encrypted,
        credential_id: request.credential_id,

        timeframe: request.timeframe.as_deref().unwrap_or("1m"),
        leverage: request.leverage,
        margin_type: request.margin_type.as_deref(),
        position_side: request.position_side.as_deref(),

        profit: to_cass_dec_or_400(&Decimal::ZERO)?,
        total_trades: 0,
        winning_trades: 0,

        created_at: CqlTimestamp(now_ms),
        updated_at: CqlTimestamp(now_ms),
        isvolumebased: false,
        is_active: true,
        indicator_config: indicator_config_json.as_deref(),
        chain: request
            .chain
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    };

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, bot_id = %bot_id, broker = %request.broker, symbol = %request.symbol, error = ?e, "create_bot: trading_bots INSERT failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!(
                    "Failed to save trading bot to the database: {}",
                    truncate_for_user(&format!("{e:#}"), 400)
                ),
            )
        })?;

    // Populate the cache so the next list call (which hits the cache fast path)
    // reflects the new bot. set_bot SADDs the bot_id to the user's set inside
    // valkey, so this is atomic from list_bots' point of view.
    match load_bot_by_id(&app_state, bot_id).await {
        Ok(bot) => {
            if let Err(e) = cache_bot_preserving_live_state(&app_state, &bot).await {
                tracing::warn!(user = %user_id, bot_id = %bot_id, error = ?e, "create_bot: cache_bot_preserving_live_state failed (bot is in DB but not cached → next list may miss it until cache refresh)");
            }
        }
        Err(e) => {
            tracing::error!(user = %user_id, bot_id = %bot_id, error = ?e, "create_bot: load_bot_by_id failed after INSERT (bot in DB but cache not updated; list_bots fast path will not show it until something forces a re-read)");
        }
    }

    let _ = app_state
        .bot_cache
        .valkey()
        .publish_bot_changed(&bot_id)
        .await;
    invalidate_usage_snapshot_cache(&app_state, user_id).await;

    lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(format!("{:?}", claims.tier).to_lowercase()),
        "bot_created",
    )
    .await;

    // Audit any bot that starts live against real funds (it passed the risk
    // gate above). Best-effort — never block bot creation on an audit failure.
    if !simulation_mode {
        let _ = crate::observability::AuditService::new()
            .record_event(
                user_id,
                request.org_id,
                Some(requester_id),
                "bot_live_enabled",
                "trading_bot",
                serde_json::json!({
                    "bot_id": bot_id.to_string(),
                    "event": "create",
                    "broker": request.broker,
                    "symbol": request.symbol,
                    "simulation_mode_after": false,
                }),
            )
            .await;
    }

    tracing::info!(user = %user_id, bot_id = %bot_id, broker = %request.broker, symbol = %request.symbol, "create_bot: success");
    Ok(Json(serde_json::json!({
        "success": true,
        "bot_id": bot_id,
        "message": "Trading bot created successfully"
    })))
}

//
// GET BOT
//
pub async fn get_bot(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<TradingBot>, StatusCode> {
    let query = r#"
        SELECT id, user_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_active, is_minimal, simulation_mode,
               sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
               stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
               stop_loss_trailing_start, stop_loss_trailing_end,
               take_profit_partial, take_profit_lower_half_average, take_profit_last,
               take_profit_trailing_start, take_profit_trailing_end,
               ema_short_period, ema_long_period, bollinger_period, signal_period,
               tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
               ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
               vwap_exponent, ichimoku_exponent, selling_exponent,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
        timeframe, leverage, margin_type, position_side,
        profit, total_trades, winning_trades,
        instance_id, heartbeat_at, lease_expires_at, last_signal_at,
        created_at, updated_at, indicator_config
        FROM trading_bots WHERE id = ?
    "#;

    let rows: Vec<TradingBotRow> = app_state
        .cassandra
        .execute_typed(query, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    if row.user_id != requester_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }
    let to_dec = |value: CqlDecimal| {
        from_cassandra_decimal(value).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    };

    let mut bot = TradingBot {
        id: row.id,
        user_id: row.user_id,
        strategy_id: row.strategy_id,
        org_id: row.org_id,
        name: row.name,
        broker: row.broker,
        symbol: row.symbol,
        watchlist: row.watchlist,
        only_best_signal: row.only_best_signal.unwrap_or(false),
        is_active: row.is_active,
        is_minimal: row.is_minimal,
        simulation_mode: row.simulation_mode,
        sensitivity_buy: to_dec(row.sensitivity_buy)?,
        sensitivity_sell: to_dec(row.sensitivity_sell)?,
        threshold: to_dec(row.threshold)?,
        quantity: to_dec(row.quantity)?,
        position_sizing_mode: parse_position_sizing_mode(row.position_sizing_mode.as_deref())?,
        balance_allocation_pct: row.balance_allocation_pct.map(to_dec).transpose()?,
        risk_per_trade_pct: row.risk_per_trade_pct.map(to_dec).transpose()?,
        stop_loss_partial: to_dec(row.stop_loss_partial)?,
        stop_loss_lower_half_average: to_dec(row.stop_loss_lower_half_average)?,
        stop_loss_last: to_dec(row.stop_loss_last)?,
        stop_loss_trailing_start: to_dec(row.stop_loss_trailing_start)?,
        stop_loss_trailing_end: to_dec(row.stop_loss_trailing_end)?,
        take_profit_partial: to_dec(row.take_profit_partial)?,
        take_profit_lower_half_average: to_dec(row.take_profit_lower_half_average)?,
        take_profit_last: to_dec(row.take_profit_last)?,
        take_profit_trailing_start: to_dec(row.take_profit_trailing_start)?,
        take_profit_trailing_end: to_dec(row.take_profit_trailing_end)?,
        ema_short_period: row.ema_short_period,
        ema_long_period: row.ema_long_period,
        bollinger_period: row.bollinger_period,
        signal_period: row.signal_period,
        tenkan_period: row.tenkan_period,
        kijun_period: row.kijun_period,
        senkou_span_b_period: row.senkou_span_b_period,
        chikou_span_period: row.chikou_span_period,
        ema_exponent: to_dec(row.ema_exponent)?,
        bollinger_exponent: to_dec(row.bollinger_exponent)?,
        macd_exponent: to_dec(row.macd_exponent)?,
        rsi_exponent: to_dec(row.rsi_exponent)?,
        vwap_exponent: to_dec(row.vwap_exponent)?,
        ichimoku_exponent: to_dec(row.ichimoku_exponent)?,
        selling_exponent: to_dec(row.selling_exponent)?,
        api_key_encrypted: row.api_key_encrypted,
        secret_key_encrypted: row.secret_key_encrypted,
        passphrase_encrypted: row.passphrase_encrypted,
        timeframe: row.timeframe,
        leverage: row.leverage,
        margin_type: row.margin_type,
        position_side: row.position_side,
        profit: to_dec(row.profit)?,
        total_trades: row.total_trades,
        winning_trades: row.winning_trades,
        instance_id: row.instance_id,
        heartbeat_at: ts_to_datetime_opt(row.heartbeat_at.map(|t| t.0)),
        lease_expires_at: ts_to_datetime_opt(row.lease_expires_at.map(|t| t.0)),
        last_signal_at: ts_to_datetime_opt(row.last_signal_at.map(|t| t.0)),
        created_at: ts_to_datetime(row.created_at.0),
        updated_at: ts_to_datetime(row.updated_at.0),
        indicator_config: row
            .indicator_config
            .and_then(|cfg| serde_json::from_str(&cfg).ok()),
    };

    if let Ok(Some(state)) = app_state.bot_cache.get_bot(&bot_id).await {
        apply_live_bot_state(&mut bot, &state);
    }

    Ok(Json(bot))
}

//
// UPDATE BOT
//
pub async fn update_bot(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
    JsonBody(update): JsonBody<UpdateTradingBot>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    if let Some(Err(err)) = sentiment_filter_of(
        update.sentiment_filter.as_ref(),
        update.indicator_config.as_ref(),
    )
    .map(|f| f.validate())
    {
        return Ok(Json(serde_json::json!({ "success": false, "error": err })));
    }

    // BotOwnerRow has 6 fields — scylla's DeserializeRow requires SELECTed
    // columns to match the struct's field count and order.
    let select_q = "SELECT user_id, is_active, org_id, symbol, watchlist, only_best_signal FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let owner_row = match rows.into_iter().next() {
        Some(r) => r,
        None => return Err(StatusCode::NOT_FOUND),
    };

    if owner_row.user_id != user_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }

    let activating = update.is_active == Some(true) && !owner_row.is_active;
    if activating {
        let (effective_tier, tier_limits) = app_state
            .auth_service
            .get_effective_limits_for_user(owner_row.user_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let limit = tier_limits.active_bots as i32;

        let count_q = "SELECT COUNT(*) as count FROM trading_bots WHERE user_id = ? AND is_active = true ALLOW FILTERING";
        let rows: Vec<CountRow> = app_state
            .cassandra
            .execute_typed(count_q, (owner_row.user_id,), Consistency::Quorum)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        let active_count = rows.first().map(|r| r.count).unwrap_or(0);

        if active_count as i32 >= limit {
            return Ok(Json(json!({
                "success": false,
                "error": "Active bots limit reached",
                "message": format!(
                    "You have reached your limit of {} active bots for {:?} tier",
                    tier_limits.active_bots, effective_tier
                ),
                "current_active": active_count,
                "limit": tier_limits.active_bots
            })));
        }
    }

    let ml_requested = update
        .indicator_config
        .as_ref()
        .and_then(|cfg| cfg.ml_config.as_ref())
        .map(|cfg| cfg.enabled)
        .unwrap_or(false);
    if ml_requested && !ml_allowed_for_tier(&claims.tier) {
        return Ok(Json(json!({
            "success": false,
            "error": "ML bots are restricted to VIP, Fund, and Enterprise tiers"
        })));
    }

    let existing_bot = load_bot_by_id(&app_state, bot_id).await?;
    let target_position_sizing_mode = update
        .position_sizing_mode
        .clone()
        .unwrap_or(existing_bot.position_sizing_mode.clone());
    let target_balance_allocation_pct = match validate_percentage_field(
        update
            .balance_allocation_pct
            .or(existing_bot.balance_allocation_pct),
        "balance_allocation_pct",
    ) {
        Ok(value) => value,
        Err(err) => return Ok(Json(err)),
    };
    let target_risk_per_trade_pct = match validate_percentage_field(
        update
            .risk_per_trade_pct
            .or(existing_bot.risk_per_trade_pct),
        "risk_per_trade_pct",
    ) {
        Ok(value) => value,
        Err(err) => return Ok(Json(err)),
    };
    match target_position_sizing_mode {
        PositionSizingMode::PercentOfEquity if target_balance_allocation_pct.is_none() => {
            return Ok(Json(json!({
                "success": false,
                "error": "balance_allocation_pct is required for percent_of_equity sizing"
            })));
        }
        PositionSizingMode::RiskPerTrade if target_risk_per_trade_pct.is_none() => {
            return Ok(Json(json!({
                "success": false,
                "error": "risk_per_trade_pct is required for risk_per_trade sizing"
            })));
        }
        _ => {}
    }

    let target_only_best = update
        .only_best_signal
        .unwrap_or(owner_row.only_best_signal.unwrap_or(false));
    let watchlist_update = if update.watchlist.is_some() || update.only_best_signal.is_some() {
        let base_list = update
            .watchlist
            .clone()
            .or_else(|| owner_row.watchlist.clone());
        normalize_watchlist(&owner_row.symbol, base_list, target_only_best)
            .map_err(|_| StatusCode::BAD_REQUEST)?
    } else {
        None
    };

    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let (api_key_encrypted, secret_key_encrypted, passphrase_encrypted) = if update
        .credential_id
        .is_some()
    {
        (None, None, None)
    } else if update.api_key.is_some() || update.secret_key.is_some() {
        let scope =
            crate::security::tenant_keys::KeyScope::for_owner(owner_row.user_id, owner_row.org_id);
        let api_key = update.api_key.clone().unwrap_or_default();
        let secret_key = update.secret_key.clone().unwrap_or_default();
        let api_key_encrypted =
            crate::security::tenant_keys::tenant_encrypt(&app_state.pg_pool, scope, &api_key)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let secret_key_encrypted =
            crate::security::tenant_keys::tenant_encrypt(&app_state.pg_pool, scope, &secret_key)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let passphrase_encrypted = match update.passphrase.as_ref() {
            Some(p) => Some(
                crate::security::tenant_keys::tenant_encrypt(&app_state.pg_pool, scope, p)
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            ),
            None => None,
        };
        (
            Some(api_key_encrypted),
            Some(secret_key_encrypted),
            passphrase_encrypted,
        )
    } else {
        (None, None, None)
    };

    // Gate switching a bot to live on the same durable risk acknowledgement as
    // create_bot, and audit the sim→live transition. Returns 403 as a backstop;
    // the frontend acknowledges (POST /api/users/me/risk-acknowledge) before
    // sending a live switch, so this only trips on direct API access.
    if update.simulation_mode == Some(false) {
        if !crate::api::users::user_has_acknowledged_risk(&app_state.pg_pool, owner_row.user_id)
            .await
        {
            tracing::info!(bot_id = %bot_id, user = %owner_row.user_id, "update_bot: live switch blocked — risk not acknowledged");
            return Err(StatusCode::FORBIDDEN);
        }
        // Org governance: the sim→live flip is a live-bot creation in
        // disguise — check the same exchange/leverage policy. The bot's
        // broker and (post-update) leverage need a dedicated read; the
        // owner_row SELECT above is deliberately minimal.
        {
            #[derive(scylla::DeserializeRow)]
            struct BrokerLeverageRow {
                broker: String,
                leverage: Option<i32>,
            }
            let rows: Vec<BrokerLeverageRow> = app_state
                .cassandra
                .execute_typed(
                    "SELECT broker, leverage FROM trading_bots WHERE id = ?",
                    (bot_id,),
                    Consistency::Quorum,
                )
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            if let Some(row) = rows.into_iter().next() {
                let effective_leverage = update.leverage.or(row.leverage);
                let violation = crate::api::governance::live_bot_policy_violation(
                    &app_state.pg_pool,
                    owner_row.user_id,
                    &row.broker,
                    effective_leverage,
                )
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                if let Some(v) = violation {
                    tracing::info!(bot_id = %bot_id, user = %owner_row.user_id, code = v.code, "update_bot: live switch blocked by org policy");
                    return Ok(Json(json!({
                        "success": false,
                        "error": v.code,
                        "org_id": v.org_id,
                        "message": v.message,
                    })));
                }
            }
        }
        let _ = crate::observability::AuditService::new()
            .record_event(
                owner_row.user_id,
                owner_row.org_id,
                Some(user_id),
                "bot_live_enabled",
                "trading_bot",
                serde_json::json!({
                    "bot_id": bot_id.to_string(),
                    "event": "update",
                    "simulation_mode_after": false,
                }),
            )
            .await;
    }

    let params = UpdateTradingBotParams {
        name: update.name.clone(),
        is_active: update.is_active,
        sensitivity_buy: update
            .sensitivity_buy
            .and_then(|v| to_cassandra_decimal(&v).ok()),
        sensitivity_sell: update
            .sensitivity_sell
            .and_then(|v| to_cassandra_decimal(&v).ok()),
        threshold: update.threshold.and_then(|v| to_cassandra_decimal(&v).ok()),
        quantity: update.quantity.and_then(|v| to_cassandra_decimal(&v).ok()),
        position_sizing_mode: update.position_sizing_mode.map(|mode| match mode {
            PositionSizingMode::FixedQuantity => "fixed_quantity".to_string(),
            PositionSizingMode::PercentOfEquity => "percent_of_equity".to_string(),
            PositionSizingMode::RiskPerTrade => "risk_per_trade".to_string(),
            PositionSizingMode::VolTargeted => "vol_targeted".to_string(),
            PositionSizingMode::FixedNotional => "fixed_notional".to_string(),
        }),
        balance_allocation_pct: update
            .balance_allocation_pct
            .and_then(|v| to_cassandra_decimal(&v).ok()),
        risk_per_trade_pct: update
            .risk_per_trade_pct
            .and_then(|v| to_cassandra_decimal(&v).ok()),
        stop_loss_partial: update
            .stop_loss_partial
            .and_then(|v| to_cassandra_decimal(&v).ok()),
        api_key_encrypted,
        secret_key_encrypted,
        passphrase_encrypted,
        credential_id: update.credential_id,
        strategy_id: update.strategy_id,
        org_id: update.org_id,
        updated_at: CqlTimestamp(now_ms),
        user_id: owner_row.user_id,
        bot_id,
        // Same splice as create_bot: top-level `regime_filter` is folded
        // into `indicator_config.regime_filter` before serializing so the
        // existing JSON column carries it. COALESCE-on-NULL semantics
        // preserved — if neither field is provided, nothing is written.
        indicator_config: {
            let mut merged = update.indicator_config.clone();
            if let Some(rf) = update.regime_filter.clone() {
                merged.get_or_insert_with(Default::default).regime_filter = Some(rf);
            }
            if let Some(pe) = update.protective_exit.clone() {
                merged.get_or_insert_with(Default::default).protective_exit = Some(pe);
            }
            if let Some(mf) = update.market_filter.clone() {
                merged.get_or_insert_with(Default::default).market_filter = Some(mf);
            }
            if let Some(sf) = update.sentiment_filter.clone() {
                merged.get_or_insert_with(Default::default).sentiment_filter = Some(sf);
            }
            merged
                .as_ref()
                .and_then(|cfg| serde_json::to_string(cfg).ok())
        },
        watchlist: watchlist_update,
        only_best_signal: update.only_best_signal,
        simulation_mode: update.simulation_mode,
    };

    let update_q = r#"
        UPDATE trading_bots SET
            name = COALESCE(?, name),
            is_active = COALESCE(?, is_active),
            sensitivity_buy = COALESCE(?, sensitivity_buy),
            sensitivity_sell = COALESCE(?, sensitivity_sell),
            threshold = COALESCE(?, threshold),
            quantity = COALESCE(?, quantity),
            position_sizing_mode = COALESCE(?, position_sizing_mode),
            balance_allocation_pct = COALESCE(?, balance_allocation_pct),
            risk_per_trade_pct = COALESCE(?, risk_per_trade_pct),
            stop_loss_partial = COALESCE(?, stop_loss_partial),
            api_key_encrypted = COALESCE(?, api_key_encrypted),
            secret_key_encrypted = COALESCE(?, secret_key_encrypted),
            passphrase_encrypted = COALESCE(?, passphrase_encrypted),
            credential_id = COALESCE(?, credential_id),
            strategy_id = COALESCE(?, strategy_id),
            org_id = COALESCE(?, org_id),
            indicator_config = COALESCE(?, indicator_config),
            watchlist = COALESCE(?, watchlist),
            only_best_signal = COALESCE(?, only_best_signal),
            simulation_mode = COALESCE(?, simulation_mode),
            updated_at = ?
        WHERE user_id = ? AND bot_id = ?
    "#;

    app_state
        .cassandra
        .execute_void(update_q, params, Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, bot_id = %bot_id, "update_bot: cassandra update failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    if let Ok(bot) = load_bot_by_id(&app_state, bot_id).await {
        let _ = cache_bot_preserving_live_state(&app_state, &bot).await;
    }

    let _ = app_state
        .bot_cache
        .valkey()
        .publish_bot_changed(&bot_id)
        .await;
    invalidate_usage_snapshot_cache(&app_state, owner_row.user_id).await;

    Ok(Json(json!({
        "success": true,
        "message": "Trading bot updated successfully"
    })))
}

//
// DELETE BOT
//
pub async fn delete_bot(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let select_q = "SELECT user_id, org_id FROM trading_bots WHERE id = ?";
    let rows: Vec<(Uuid, Option<Uuid>)> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let (owner_id, org_id) = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner_id != user_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }
    if let Some(org_id) = org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }

    // trading_bots has PRIMARY KEY (user_id, bot_id) — Cassandra requires the
    // full PK on writes. The `id` column has a secondary index used by reads,
    // but secondary indexes are read-only; UPDATE/DELETE WHERE id = ? errors.
    //
    // Use execute_void rather than execute_rows: DELETE doesn't return rows,
    // and execute_rows fails when it tries to materialize them — the row
    // actually gets deleted, but the handler then returns a spurious 500
    // (as observed in production: "Cassandra query did not return rows").
    let query = "DELETE FROM trading_bots WHERE user_id = ? AND bot_id = ?";

    app_state
        .cassandra
        .execute_void(query, (owner_id, bot_id), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, bot_id = %bot_id, "delete_bot: cassandra delete failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let _ = app_state.bot_cache.delete_bot(&bot_id, &owner_id).await;
    let _ = app_state
        .bot_cache
        .valkey()
        .publish_bot_changed(&bot_id)
        .await;
    invalidate_usage_snapshot_cache(&app_state, owner_id).await;

    Ok(Json(json!({
        "success": true,
        "message": "Trading bot deleted successfully"
    })))
}

//
// START BOT
//
pub async fn start_bot(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;

    // BotOwnerRow has 6 fields — scylla's DeserializeRow requires SELECTed
    // columns to match the struct's field count and order.
    let select_q = "SELECT user_id, is_active, org_id, symbol, watchlist, only_best_signal FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, bot_id = %bot_id, "start_bot: cassandra select owner failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let owner_row = match rows.into_iter().next() {
        Some(r) => r,
        None => return Err(StatusCode::NOT_FOUND),
    };

    if owner_row.user_id != user_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }

    if owner_row.is_active {
        return Ok(Json(json!({
            "success": true,
            "message": "Trading bot is already active"
        })));
    }

    let (_effective_tier, tier_limits) = app_state
        .auth_service
        .get_effective_limits_for_user(owner_row.user_id)
        .await
        .map_err(|e| {
            tracing::error!(
                error = ?e,
                bot_id = %bot_id,
                user_id = %owner_row.user_id,
                "start_bot: get_effective_limits_for_user failed",
            );
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let limit = tier_limits.active_bots as i32;
    let count_q = "SELECT COUNT(*) as count FROM trading_bots WHERE user_id = ? AND is_active = true ALLOW FILTERING";

    let rows: Vec<CountRow> = app_state
        .cassandra
        .execute_typed(count_q, (owner_row.user_id,), Consistency::Quorum)
        .await
        .map_err(|e| {
            tracing::error!(
                error = %e,
                bot_id = %bot_id,
                user_id = %owner_row.user_id,
                "start_bot: cassandra count active bots failed",
            );
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let active_count = rows.first().map(|r| r.count).unwrap_or(0);

    if active_count as i32 >= limit {
        return Ok(Json(json!({
            "success": false,
            "error": "Active bots limit reached",
            "current_active": active_count,
            "limit": limit
        })));
    }

    // PK on this table is (user_id, bot_id); writes can't use the `id` secondary
    // index, so include both partition + clustering keys explicitly.
    let update_q =
        "UPDATE trading_bots SET is_active = true, updated_at = ? WHERE user_id = ? AND bot_id = ?";
    let now_ts = Utc::now().timestamp_millis();
    app_state
        .cassandra
        .execute_void(
            update_q,
            (CqlTimestamp(now_ts), owner_row.user_id, bot_id),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = %e, bot_id = %bot_id, "start_bot: cassandra update failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    if let Ok(bot) = load_bot_by_id(&app_state, bot_id).await {
        let _ = cache_bot_preserving_live_state(&app_state, &bot).await;
    }

    let _ = app_state
        .bot_cache
        .valkey()
        .publish_bot_changed(&bot_id)
        .await;
    invalidate_usage_snapshot_cache(&app_state, owner_row.user_id).await;

    Ok(Json(json!({
        "success": true,
        "message": "Trading bot started successfully"
    })))
}

//
// STOP BOT
//
pub async fn stop_bot(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let owner_rows: Vec<(Uuid,)> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let (owner_id,) = owner_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner_id != requester_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }

    // Writes need the full PK (user_id, bot_id); `id` is only a secondary index.
    let update_q =
        "UPDATE trading_bots SET is_active = false, updated_at = ? WHERE user_id = ? AND bot_id = ?";
    let now_ts = Utc::now().timestamp_millis();
    app_state
        .cassandra
        .execute_void(
            update_q,
            (CqlTimestamp(now_ts), owner_id, bot_id),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = %e, bot_id = %bot_id, "stop_bot: cassandra update failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    if let Ok(bot) = load_bot_by_id(&app_state, bot_id).await {
        let _ = cache_bot_preserving_live_state(&app_state, &bot).await;
    }

    let _ = app_state
        .bot_cache
        .valkey()
        .publish_bot_changed(&bot_id)
        .await;
    invalidate_usage_snapshot_cache(&app_state, owner_id).await;

    Ok(Json(json!({
        "success": true,
        "message": "Trading bot stopped successfully"
    })))
}

#[derive(Deserialize)]
pub struct ManualOrderRequest {
    pub bot_id: String,
    pub side: String,
    pub quantity: String,
}

//
// MANUAL ORDER
//
pub async fn manual_order(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    JsonBody(request): JsonBody<ManualOrderRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let bot_id = Uuid::parse_str(&request.bot_id).map_err(|_| StatusCode::BAD_REQUEST)?;

    // Verify bot ownership
    let owner_rows: Vec<(Uuid,)> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let (owner_id,) = owner_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner_id != requester_id {
        return Err(StatusCode::FORBIDDEN);
    }

    // Validate side
    let side = match request.side.to_lowercase().as_str() {
        "buy" => "buy",
        "sell" => "sell",
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    // Parse quantity
    let quantity =
        rust_decimal::Decimal::from_str(&request.quantity).map_err(|_| StatusCode::BAD_REQUEST)?;

    if quantity <= rust_decimal::Decimal::ZERO {
        return Err(StatusCode::BAD_REQUEST);
    }

    // Get bot details
    let bot_rows: Vec<BotRow> = app_state
        .cassandra
        .execute_typed(
            r#"
            SELECT id, symbol, simulation_mode, is_active, broker,
                   api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                   user_id, credential_id, strategy_id, leverage, margin_type, org_id
            FROM trading_bots WHERE id = ?
            "#,
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_row = bot_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    if !bot_row.is_active {
        return Ok(Json(json!({
            "success": false,
            "message": "Bot is not active"
        })));
    }

    // For now, just return success - actual order execution would need broker integration
    Ok(Json(json!({
        "success": true,
        "message": format!("Manual {} order submitted: {} units", side, quantity),
        "bot_id": bot_id,
        "side": side,
        "quantity": quantity.to_string()
    })))
}

//
// GET BOT PERFORMANCE
//
pub async fn get_bot_performance(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_reader(&app_state, bot_id, requester_id, internal_admin).await?;

    let bot_q = "SELECT user_id, name, symbol, is_active, simulation_mode, created_at, updated_at FROM trading_bots WHERE id = ?";
    let rows: Vec<BotInfoRow> = app_state
        .cassandra
        .execute_typed(bot_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let bot_info = match rows.into_iter().next() {
        Some(r) => r,
        None => return Err(StatusCode::NOT_FOUND),
    };

    let counters_q =
        "SELECT total_trades, winning_trades FROM bot_performance_counters WHERE bot_id = ?";
    let counter_rows: Vec<CountersRow> = app_state
        .cassandra
        .execute_typed(counters_q, (bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    let (total_trades, winning_trades) = counter_rows
        .first()
        .map(|r| (r.total_trades, r.winning_trades))
        .unwrap_or((0, 0));

    let metrics_q = "SELECT total_profit_loss, max_profit, max_loss FROM bot_performance_metrics WHERE bot_id = ?";
    let metric_rows: Vec<MetricsRow> = app_state
        .cassandra
        .execute_typed(metrics_q, (bot_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    let (total_profit_loss, max_profit, max_loss) = metric_rows
        .first()
        .map(|r| (r.total_profit_loss, r.max_profit, r.max_loss))
        .unwrap_or((0.0, 0.0, 0.0));

    let win_rate = if total_trades > 0 {
        (winning_trades as f64 / total_trades as f64) * 100.0
    } else {
        0.0
    };

    let average_profit_loss = if total_trades > 0 {
        total_profit_loss / total_trades as f64
    } else {
        0.0
    };

    Ok(Json(json!({
        "bot_id": bot_id,
        "name": bot_info.name,
        "symbol": bot_info.symbol,
        "is_active": bot_info.is_active,
        "simulation_mode": bot_info.simulation_mode,
        "performance": {
            "total_trades": total_trades,
            "winning_trades": winning_trades,
            "losing_trades": total_trades - winning_trades,
            "win_rate": win_rate,
            "total_profit_loss": total_profit_loss,
            "average_profit_loss": average_profit_loss,
            "best_trade": max_profit,
            "worst_trade": max_loss
        },
        "created_at": bot_info.created_at.0,
        "updated_at": bot_info.updated_at.0
    })))
}

/// One row of the per-bot decision journal (`bot_decision_log`). DeserializeRow
/// matches SELECTed columns to fields by name.
#[derive(Debug, DeserializeRow)]
struct DecisionLogRow {
    timestamp: CqlTimestamp,
    action: Option<String>,
    reason: Option<String>,
    symbol: Option<String>,
    price: Option<CqlDecimal>,
    recommendation: Option<String>,
    confidence: Option<CqlDecimal>,
    rsi: Option<CqlDecimal>,
    macd: Option<CqlDecimal>,
    short_ema: Option<CqlDecimal>,
    vwap: Option<CqlDecimal>,
    trend_ma: Option<CqlDecimal>,
    above_trend: Option<bool>,
}

#[derive(Debug, serde::Deserialize)]
pub struct DecisionsQuery {
    /// Max rows to return, newest first. Defaults to 200, capped at 1000.
    limit: Option<i32>,
}

/// GET /api/bots/{id}/decisions — the bot's activity feed.
///
/// Every evaluation the engine records what it decided and why (HOLD, WARMUP,
/// ENTER/EXIT, REBALANCE, TRADE, SUPPRESSED, REGIME_HOLD…), with the indicators
/// and trend context behind the call. This is what lets the UI show a bot
/// "doing its work" even when it isn't trading — the fix for bots that looked
/// silent because only executed orders were ever persisted.
pub async fn get_bot_decisions(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
    Query(params): Query<DecisionsQuery>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_reader(&app_state, bot_id, requester_id, internal_admin).await?;

    let limit = params.limit.unwrap_or(200).clamp(1, 1000);
    let select_q = r#"
        SELECT timestamp, action, reason, symbol, price, recommendation, confidence,
               rsi, macd, short_ema, vwap, trend_ma, above_trend
        FROM bot_decision_log
        WHERE bot_id = ?
        LIMIT ?
    "#;
    let rows: Vec<DecisionLogRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id, limit), Consistency::One)
        .await
        .map_err(|e| {
            tracing::error!(bot_id = %bot_id, error = ?e, "decisions: cassandra query failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Best-effort decimal decode: a decode failure on one optional field must
    // not blank the whole feed, so each falls back to null.
    let dec = |v: Option<CqlDecimal>| -> Option<String> {
        v.and_then(|d| from_cassandra_decimal(d).ok())
            .map(|d| d.to_string())
    };

    let items: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|r| {
            // Emit RFC3339 so the frontend renders it the same way as trade
            // history; fall back to the raw millis if the value is out of range.
            let ts = chrono::DateTime::from_timestamp_millis(r.timestamp.0)
                .map(|dt| dt.to_rfc3339())
                .unwrap_or_else(|| r.timestamp.0.to_string());
            json!({
                "timestamp": ts,
                "action": r.action.unwrap_or_default(),
                "reason": r.reason.unwrap_or_default(),
                "symbol": r.symbol.unwrap_or_default(),
                "price": dec(r.price),
                "recommendation": r.recommendation,
                "confidence": dec(r.confidence),
                "rsi": dec(r.rsi),
                "macd": dec(r.macd),
                "short_ema": dec(r.short_ema),
                "vwap": dec(r.vwap),
                "trend_ma": dec(r.trend_ma),
                "above_trend": r.above_trend,
            })
        })
        .collect();

    Ok(Json(json!({ "bot_id": bot_id, "decisions": items })))
}

/// Read the live grid state for a grid bot — current levels, open orders, realized PnL.
/// Returns 404 if no state exists yet (bot hasn't started its first tick).
pub async fn get_grid_state(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_reader(&app_state, bot_id, requester_id, internal_admin).await?;

    let state = app_state
        .bot_cache
        .get_grid_state(&bot_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let state = match state {
        Some(s) => s,
        None => {
            return Ok(Json(json!({
                "success": true,
                "initialized": false,
                "halted": false,
                "levels": [],
                "orders": [],
                "realized_quote_pnl": "0",
            })));
        }
    };

    Ok(Json(json!({
        "success": true,
        "initialized": state.initialized,
        "halted": state.halted,
        "levels": state.levels,
        "orders": state.orders,
        "realized_quote_pnl": state.realized_quote_pnl.to_string(),
    })))
}

/// Reset a grid bot's state — cancels nothing on the broker (operator should stop the bot
/// first), only clears Valkey state so the next tick will re-bootstrap. Owner-only.
pub async fn reset_grid_state(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    // Reset is destructive — require ownership, not just read access.
    let select_q = "SELECT user_id FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let owner = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner.user_id != requester_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }

    app_state
        .bot_cache
        .delete_grid_state(&bot_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({ "success": true })))
}

/// Read the live market-making state for a bot — inventory, resting quotes,
/// realized PnL. Returns a flat "not started" body if no state exists yet.
pub async fn get_mm_state(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_reader(&app_state, bot_id, requester_id, internal_admin).await?;

    let state = app_state
        .bot_cache
        .get_mm_state(&bot_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let state = match state {
        Some(s) => s,
        None => {
            return Ok(Json(json!({
                "success": true,
                "initialized": false,
                "halted": false,
                "inventory_base": "0",
                "avg_entry_price": "0",
                "quotes": [],
                "realized_quote_pnl": "0",
            })));
        }
    };

    Ok(Json(json!({
        "success": true,
        "initialized": state.initialized,
        "halted": state.halted,
        "inventory_base": state.inventory_base.to_string(),
        "avg_entry_price": state.avg_entry_price.to_string(),
        "quotes": state.quotes,
        "realized_quote_pnl": state.realized_quote_pnl.to_string(),
        "fees_quote_paid": state.fees_quote_paid.to_string(),
        "last_quote_mid": state.last_quote_mid.to_string(),
    })))
}

/// Reset a market-making bot's state — clears Valkey state only (does not cancel
/// resting orders; stop the bot first). Owner-only, destructive.
pub async fn reset_mm_state(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let select_q = "SELECT user_id FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let owner = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner.user_id != requester_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }

    app_state
        .bot_cache
        .delete_mm_state(&bot_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({ "success": true })))
}

/// Read the live donchian-breakout state for a bot — current position (incl.
/// whether it's a trade-dependency phantom), the last-trade outcome the filter
/// keys off, and realized paper P&L. Returns a flat "not started" body if no
/// state exists yet.
pub async fn get_donchian_state(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    verify_bot_reader(&app_state, bot_id, requester_id, internal_admin).await?;

    let state = app_state
        .bot_cache
        .get_donchian_state(&bot_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let state = match state {
        Some(s) => s,
        None => {
            return Ok(Json(json!({
                "success": true,
                "initialized": false,
                "position": null,
                "last_trade_won": null,
                "realized_quote_pnl": "0",
                "trades": 0,
                "wins": 0,
            })));
        }
    };

    Ok(Json(json!({
        "success": true,
        "initialized": state.initialized,
        "position": state.position,
        "last_trade_won": state.last_trade_won,
        "realized_quote_pnl": state.realized_quote_pnl.to_string(),
        "trades": state.trades,
        "wins": state.wins,
    })))
}

/// Reset a donchian bot's state — clears Valkey state only (does not flatten any
/// live position; stop the bot / flatten manually first). Owner-only, destructive.
pub async fn reset_donchian_state(
    Extension(app_state): Extension<AppState>,
    Extension(claims): Extension<Claims>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(bot_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let requester_id = Uuid::parse_str(&claims.sub).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let select_q = "SELECT user_id FROM trading_bots WHERE id = ?";
    let rows: Vec<BotOwnerRow> = app_state
        .cassandra
        .execute_typed(select_q, (bot_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let owner = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    if owner.user_id != requester_id && !internal_admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }

    app_state
        .bot_cache
        .delete_donchian_state(&bot_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({ "success": true })))
}

// ── Fund deployment: create one live bot from a validated AccountBotSpec ─────
//
// Reuses the canonical trading_bots INSERT (same struct, same CQL, same cache +
// publish) as `create_bot`, so a deployed fund bot can never drift from the
// schema or the live-engine contract. Distinct from create_bot only in that the
// config is already a VALIDATED IndicatorConfig (no user defaulting) and the
// credential/sizing come from the managed account. Returns the new bot_id.
//
// Safety: caller (fund deployment) guarantees the account is active + consented
// and the credential is the client's trade-only key. simulation_mode is taken
// from the caller so deployments can be dry-run first.
pub(crate) async fn deploy_fund_bot(
    app_state: &AppState,
    spec: &crate::funds::AccountBotSpec,
    fund_id: Uuid,
    deployment_id: Uuid,
    symbol: &str,
    broker: &str,
    timeframe: &str,
    org_id: Option<Uuid>,
    simulation_mode: bool,
) -> Result<Uuid, String> {
    let bot_id = Uuid::new_v4();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let dec = |d: Decimal| to_cassandra_decimal(&d).map_err(|e| format!("decimal: {e}"));

    // AUM-based sizing: the validated strategies size by vol-targeting, but a
    // fund client's wallet may hold far more than the manager allocated. We stamp
    // the account's allocation onto the bot's IndicatorConfig as a hard equity
    // cap, so the sizer deploys against `min(wallet, allocation)` rather than the
    // whole balance. allocation_target_usd is also recorded on the managed_account
    // for reporting / fee math.
    let mut indicator_config = spec.indicator_config.clone();
    if spec.allocation_target_usd > Decimal::ZERO {
        indicator_config.sizing_equity_cap_usd = Some(spec.allocation_target_usd);
    }
    let indicator_config_json = serde_json::to_string(&indicator_config)
        .map_err(|e| format!("indicator_config serialize: {e}"))?;

    // Fixed quantity stays 0 — the strategy's vol_targeted sizing (now AUM-capped)
    // computes the order size each tick.
    let zero = dec(Decimal::ZERO)?;
    let one = dec(Decimal::ONE)?;
    let bot_name = format!("Fund {fund_id} deployment");

    let params = InsertTradingBotParams {
        id: bot_id,
        user_id: spec.client_user_id, // bot runs on the CLIENT's account
        bot_id,
        strategy_id: Some(deployment_id), // link bot → fund deployment
        org_id,
        name: &bot_name,
        broker,
        symbol,
        watchlist: None,
        only_best_signal: false,
        is_minimal: false,
        simulation_mode,
        sensitivity_buy: one.clone(),
        sensitivity_sell: one.clone(),
        threshold: dec(Decimal::new(50, 2))?,
        quantity: zero.clone(),
        position_sizing_mode: "vol_targeted",
        balance_allocation_pct: None,
        risk_per_trade_pct: None,
        stop_loss_partial: zero.clone(),
        stop_loss_lower_half_average: zero.clone(),
        stop_loss_last: zero.clone(),
        stop_loss_trailing_start: zero.clone(),
        stop_loss_trailing_end: zero.clone(),
        take_profit_partial: zero.clone(),
        take_profit_lower_half_average: zero.clone(),
        take_profit_last: zero.clone(),
        take_profit_trailing_start: zero.clone(),
        take_profit_trailing_end: zero.clone(),
        ema_short_period: 24,
        ema_long_period: 168,
        bollinger_period: 48,
        signal_period: 30,
        tenkan_period: 24,
        kijun_period: 60,
        senkou_span_b_period: 120,
        chikou_span_period: 60,
        ema_exponent: one.clone(),
        bollinger_exponent: dec(Decimal::new(115, 2))?,
        macd_exponent: dec(Decimal::new(125, 2))?,
        rsi_exponent: dec(Decimal::new(115, 2))?,
        vwap_exponent: dec(Decimal::new(12, 1))?,
        ichimoku_exponent: dec(Decimal::new(12, 1))?,
        selling_exponent: dec(Decimal::new(196, 2))?,
        api_key_encrypted: None,
        secret_key_encrypted: None,
        passphrase_encrypted: None,
        credential_id: Some(spec.client_credential_id),
        timeframe,
        leverage: None,
        margin_type: None,
        position_side: None,
        profit: zero.clone(),
        total_trades: 0,
        winning_trades: 0,
        created_at: CqlTimestamp(now_ms),
        updated_at: CqlTimestamp(now_ms),
        isvolumebased: false,
        is_active: true,
        indicator_config: Some(indicator_config_json.as_str()),
        chain: None,
    };

    let insert_q = r#"
        INSERT INTO trading_bots (
            id, user_id, bot_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_minimal, simulation_mode,
            sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
            stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
            stop_loss_trailing_start, stop_loss_trailing_end,
            take_profit_partial, take_profit_lower_half_average, take_profit_last,
            take_profit_trailing_start, take_profit_trailing_end,
            ema_short_period, ema_long_period, bollinger_period, signal_period,
            tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
            ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
            vwap_exponent, ichimoku_exponent, selling_exponent,
            api_key_encrypted, secret_key_encrypted, passphrase_encrypted, credential_id,
            timeframe, leverage, margin_type, position_side, indicator_config,
            profit, total_trades, winning_trades,
            created_at, updated_at, isVolumeBased, is_active, chain
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::Quorum)
        .await
        .map_err(|e| format!("trading_bots INSERT failed: {e:#}"))?;

    if let Ok(bot) = load_bot_by_id(app_state, bot_id).await {
        let _ = cache_bot_preserving_live_state(app_state, &bot).await;
    }
    let _ = app_state
        .bot_cache
        .valkey()
        .publish_bot_changed(&bot_id)
        .await;

    Ok(bot_id)
}

#[cfg(test)]
mod wallet_route_tests {
    use super::{resolve_wallet_route, wallet_base_asset};

    #[test]
    fn base_asset_from_any_notation() {
        assert_eq!(wallet_base_asset("BTCUSDT"), "BTC");
        assert_eq!(wallet_base_asset("eth/usdc"), "ETH");
        assert_eq!(wallet_base_asset("SOL-USD"), "SOL");
        assert_eq!(wallet_base_asset("kPEPE"), "KPEPE");
    }

    #[test]
    fn leverage_and_simulation_go_to_perps() {
        let route = resolve_wallet_route("BTCUSDT", 5, false);
        assert_eq!(route.broker, "hyperliquid");
        assert_eq!(route.symbol, "BTCUSDC");
        assert_eq!(route.chain, None);
        assert_eq!(resolve_wallet_route("ETH/USDC", 1, true).broker, "hyperliquid");
    }

    #[test]
    fn live_spot_without_chain_token_falls_back_to_perps() {
        // No chain lists this asset, so it fills as a 1x perp.
        let route = resolve_wallet_route("DOGEUSDT", 1, false);
        assert_eq!(route.broker, "hyperliquid");
    }
}
