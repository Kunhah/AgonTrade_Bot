use anyhow::{anyhow, Context, Result};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::CqlDecimal;
use scylla::DeserializeRow;
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

use crate::brokers::factory::{BrokerFactory, BrokerConfig};
use crate::brokers::traits::{
    AccountBalance, Broker, BrokerType, OrderRequest, OrderResponse, OrderSide, OrderStatus,
    OrderType, TimeInForce,
};

/// Whether an `OrderStatus` is a definitive outcome (the venue is done with
/// this order). `New` and `PartiallyFilled` are the transient states — a
/// partial fill on an IOC/market order means the matching engine is still
/// working the order, so returning it as terminal understates the recorded
/// quantity and leaks the unfilled remainder (neither tracked nor cancelled).
/// Keep polling on a partial; the settle loop cancels any remainder when the
/// poll budget is exhausted and surfaces the partial via the cancel branch.
/// Every other variant (Filled / Canceled / Rejected / Expired) is terminal
/// and safe to surface to the caller.
fn order_status_is_definitive(status: &OrderStatus) -> bool {
    !matches!(status, OrderStatus::New | OrderStatus::PartiallyFilled)
}

/// Whether a *settled* (definitive) order actually moved money. A definitive
/// status is NOT the same as a fill: Rejected, Expired and Canceled are
/// definitive too. Treating them as success (the old behaviour) recorded
/// phantom fills for zero-fill EXPIRED market orders and told callers like
/// the funding-fade leg coordinator that a leg was open when nothing
/// executed — the state says hedged while the account is naked.
fn settled_order_executed(resp: &OrderResponse) -> bool {
    matches!(resp.status, OrderStatus::Filled | OrderStatus::PartiallyFilled)
        || resp.filled_quantity > Decimal::ZERO
}

/// Process-global per-account order locks. The pre-trade risk gate (per-order
/// caps + aggregate exposure + daily-notional) READS state, then submits, with
/// no serialization — so concurrent orders on ONE account (multi-pair
/// distributor bots, funding-fade legs, several bots sharing credentials, all
/// dispatched in parallel by the engine's `FuturesUnordered`) each observe the
/// same headroom and collectively breach the cap. Serializing the
/// gate→submit→record section per account closes that window: the next order's
/// gate runs only after the previous order has recorded, so it sees the updated
/// exposure. Keyed by `user_id` (the account owner) — the granularity every
/// notional cap is scoped at. NB: this is per-PROCESS; a truly multi-instance
/// guarantee would need a DB-level atomic reservation, out of scope here.
static ACCOUNT_ORDER_LOCKS: std::sync::OnceLock<
    dashmap::DashMap<Uuid, Arc<tokio::sync::Mutex<()>>>,
> = std::sync::OnceLock::new();

fn account_order_lock(user_id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
    ACCOUNT_ORDER_LOCKS
        .get_or_init(dashmap::DashMap::new)
        .entry(user_id)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// Effective max-slippage tolerance (bps) for an order: the TIGHTER of the
/// bot's configured `max_slippage_bps` risk limit and the operator floor
/// `EQ_MAX_SLIPPAGE_BPS`. `None` means unbounded (plain MARKET). An operator
/// can thus impose a platform-wide slippage ceiling even on bots that set none.
fn effective_max_slippage_bps(limit_bps: Option<Decimal>) -> Option<Decimal> {
    let env_bps = std::env::var("EQ_MAX_SLIPPAGE_BPS")
        .ok()
        .and_then(|s| s.parse::<Decimal>().ok())
        .filter(|v| *v > Decimal::ZERO);
    match (limit_bps.filter(|v| *v > Decimal::ZERO), env_bps) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Adverse execution versus the executable side of the quote. Price improvement
/// returns zero; missing prices are not evidence of good or bad execution.
fn adverse_fill_slippage_bps(
    side: OrderSide,
    quoted_price: Decimal,
    filled_price: Decimal,
) -> Option<Decimal> {
    if quoted_price <= Decimal::ZERO || filled_price <= Decimal::ZERO {
        return None;
    }
    let adverse = match side {
        OrderSide::Buy => filled_price - quoted_price,
        OrderSide::Sell => quoted_price - filled_price,
    };
    Some((adverse.max(Decimal::ZERO) / quoted_price) * Decimal::from(10_000))
}

fn quote_for_side(side: OrderSide, market: &crate::brokers::traits::MarketData) -> Option<Decimal> {
    let price = match side {
        OrderSide::Buy => market.ask_price,
        OrderSide::Sell => market.bid_price,
    };
    (price > Decimal::ZERO).then_some(price)
}

/// Why a settle failed, and — critically — whether the order is provably no
/// longer live on the venue. `order_resolved == false` (our cancel attempt
/// failed, outcome unknown) must leave the pending-orders safety-net row in
/// place so the reconciliation worker chases the true outcome; resolving it
/// as "canceled" (the old behaviour) cleared the net in exactly the case it
/// exists for.
#[derive(Debug)]
struct SettleFailure {
    reason: String,
    order_resolved: bool,
}

/// Max resubmits for a market order, and only for provably pre-send-safe
/// failures (see `order_errors`). Timeouts / 5xx are never resubmitted.
const ORDER_SUBMIT_MAX_RETRIES: u32 = 2;

/// IOC / market orders return `status=New` from the venue for a few ms while
/// the matching engine resolves them. Polling exactly once after submit
/// routinely catches that transient window and reports a false zero-fill,
/// and if the venue genuinely keeps the order on the book we leak a resting
/// order the bot doesn't track.
///
/// This helper polls `get_order` with linear backoff (40 ms, 80 ms, … up to
/// 8 attempts ≈ 1.4 s of sleep) and breaks as soon as it sees a definitive
/// status — one slow venue response no longer burns the whole budget the way
/// the old flat 5×40 ms loop did. If the order is still `New` afterwards,
/// cancels it so we don't leak a resting order. A failed cancel usually
/// means "the order just filled" (venues reject cancels on executed orders),
/// so we re-query once before giving up; a genuinely unknown outcome is
/// returned with `order_resolved = false` so the caller keeps the
/// reconciliation safety net armed.
///
/// Only call this for orders that are expected to resolve immediately
/// (IOC / market). Don't call it for GTC limits like a grid bot's resting
/// orders — they're *supposed* to sit at `New`.
async fn settle_ioc_or_market_order(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    submitted: OrderResponse,
) -> std::result::Result<OrderResponse, SettleFailure> {
    if order_status_is_definitive(&submitted.status) {
        return Ok(submitted);
    }
    if submitted.id.is_empty() {
        return Err(SettleFailure {
            reason: "broker ack had empty order id — cannot poll status".to_string(),
            // Nothing to reconcile against either — no id was ever recorded.
            order_resolved: true,
        });
    }

    let mut latest = submitted.clone();
    let mut last_err: Option<String> = None;
    let mut refresh = |refreshed: OrderResponse, latest: &mut OrderResponse| {
        latest.filled_quantity = if refreshed.filled_quantity > Decimal::ZERO {
            refreshed.filled_quantity
        } else {
            latest.filled_quantity
        };
        latest.price = if refreshed.price > Decimal::ZERO {
            refreshed.price
        } else {
            latest.price
        };
        latest.execution_fee_cost = refreshed.execution_fee_cost.or(latest.execution_fee_cost);
        latest.status = refreshed.status;
    };
    for attempt in 1..=8u64 {
        tokio::time::sleep(std::time::Duration::from_millis(40 * attempt)).await;
        match broker.get_order(symbol, &submitted.id).await {
            Ok(refreshed) => {
                refresh(refreshed, &mut latest);
                if order_status_is_definitive(&latest.status) {
                    return Ok(latest);
                }
            }
            Err(err) => {
                last_err = Some(err.to_string());
                continue;
            }
        }
    }

    // Still `New` after the poll budget — cancel before reporting failure so
    // we don't silently leak a resting order on the venue.
    if let Err(cancel_err) = broker.cancel_order(symbol, &submitted.id).await {
        // Cancels routinely fail BECAUSE the order filled in the race window.
        // One more query settles it either way.
        if let Ok(refreshed) = broker.get_order(symbol, &submitted.id).await {
            refresh(refreshed, &mut latest);
            if order_status_is_definitive(&latest.status) {
                return Ok(latest);
            }
        }
        tracing::warn!(
            "settle_ioc_or_market_order: order {} stuck at New, cancel also failed: {}. \
             Outcome UNKNOWN — leaving the pending-order row for the reconciliation worker.",
            submitted.id,
            cancel_err
        );
        return Err(SettleFailure {
            reason: format!(
                "order {} stuck at New after poll budget; cancel-on-stuck failed: {} (last poll error: {})",
                submitted.id,
                cancel_err,
                last_err.unwrap_or_else(|| "none".to_string()),
            ),
            order_resolved: false,
        });
    }
    // Cancel succeeded — but the order may have partially filled before the
    // cancel landed. Surface that fill to the caller instead of dropping it
    // from the ledger.
    if let Ok(refreshed) = broker.get_order(symbol, &submitted.id).await {
        refresh(refreshed, &mut latest);
        if latest.filled_quantity > Decimal::ZERO {
            if !order_status_is_definitive(&latest.status) {
                latest.status = OrderStatus::Canceled;
            }
            return Ok(latest);
        }
    }
    Err(SettleFailure {
        reason: format!(
            "order {} stuck at New after poll budget; canceled to avoid leaking a resting order",
            submitted.id
        ),
        order_resolved: true,
    })
}
use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::database::cassandra::CassandraClient;
use crate::models::PositionSizingMode;
use crate::models::trading_bot::IndicatorConfig;
use crate::trading::vol_targeting;
use crate::observability::OrderLifecycleService;
use crate::risk::{check_aggregate_exposure, check_correlation_adjusted_exposure, RiskDecision, RiskService};
use crate::security::crypto::decrypt_api_key;
use crate::security::vault::VaultService;

#[derive(Debug, Clone, DeserializeRow)]
struct BotExecRow {
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
    /// Extra pairs this bot may trade beyond `symbol`. Drives the automatic risk
    /// distributor (per-pair capital weighting) when
    /// `indicator_config.risk_distribution.enabled`. Nullable for legacy rows.
    pub watchlist: Option<Vec<String>>,
    pub simulation_mode: bool,
    pub is_active: bool,
    pub quantity: Option<CqlDecimal>,
    pub position_sizing_mode: Option<String>,
    pub balance_allocation_pct: Option<CqlDecimal>,
    pub risk_per_trade_pct: Option<CqlDecimal>,
    pub stop_loss_partial: Option<CqlDecimal>,
    pub stop_loss_lower_half_average: Option<CqlDecimal>,
    pub stop_loss_last: Option<CqlDecimal>,
    pub api_key_encrypted: Option<String>,
    pub secret_key_encrypted: Option<String>,
    pub passphrase_encrypted: Option<String>,
    pub leverage: Option<i32>,
    pub margin_type: Option<String>,
    pub strategy_id: Option<Uuid>,
    pub credential_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    pub chain: Option<String>,
    /// Bot's kline interval, e.g. "1h". Required by VolTargeted sizing to pick
    /// the right annualisation factor — see
    /// [`crate::trading::vol_targeting::bars_per_year`]. Nullable because
    /// legacy rows wrote it implicitly and the column accepts NULL.
    pub timeframe: Option<String>,
    /// Serialized [`crate::models::trading_bot::IndicatorConfig`]. Vol-target
    /// parameters (`target_annualized_vol`, `vol_lookback_bars`) live inside
    /// this JSON blob; left untouched by every other sizing mode.
    pub indicator_config: Option<String>,
}

/// Delegates to the crate-wide parser. This used to be a private copy that
/// had drifted: it never learned bybit / bitget / blofin / gmx_v2, so live
/// bots on those venues failed with "Unsupported broker".
fn broker_type_from_str(broker: &str) -> Option<BrokerType> {
    crate::brokers::parse_broker_type(broker.trim())
}

/// Returns `(api_key, secret_key, passphrase, is_testnet)`. `is_testnet` is
/// carried on the credential (its natural home: a key is either testnet or
/// mainnet) and drives whether the authenticated broker is built against the
/// venue's testnet endpoints. Inline-key and no-key paths default to mainnet.
async fn load_credentials(
    _cassandra: &CassandraClient,
    user_id: Uuid,
    bot: &BotExecRow,
) -> Result<(String, String, Option<String>, bool)> {
    if matches!(
        broker_type_from_str(&bot.broker),
        Some(BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain)
    ) {
        return Ok((String::new(), String::new(), None, false));
    }

    // Simulation bots never reach an authenticated broker call — `place_market_order`
    // short-circuits to a synthetic OrderResponse, and `get_market_data` uses public
    // endpoints. Skip credential loading entirely so preset/demo bots without keys
    // don't spam "Missing API key" on every kline tick.
    if bot.simulation_mode && bot.credential_id.is_none() && bot.api_key_encrypted.is_none() {
        return Ok((String::new(), String::new(), None, false));
    }

    if let Some(credential_id) = bot.credential_id {
        let vault = VaultService::new();
        let creds = vault
            .load_credentials(user_id, bot.org_id, credential_id, None)
            .await?;
        return Ok((creds.api_key, creds.secret_key, creds.passphrase, creds.is_testnet));
    }

    // Inline keys: decrypt under the owner's per-tenant DEK (legacy blobs fall
    // back to the master key inside tenant_decrypt).
    let scope = crate::security::tenant_keys::KeyScope::for_owner(user_id, bot.org_id);
    let api_key = match bot.api_key_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc).await?,
        None => return Err(anyhow!("Missing API key")),
    };
    let secret_key = match bot.secret_key_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc).await?,
        None => return Err(anyhow!("Missing secret key")),
    };
    let passphrase = match bot.passphrase_encrypted.as_ref() {
        Some(enc) => crate::security::tenant_keys::tenant_decrypt_default(scope, enc).await.ok(),
        None => None,
    };

    // Inline-key bots have no credential record to carry a testnet flag → mainnet.
    Ok((api_key, secret_key, passphrase, false))
}

fn parse_position_sizing_mode(raw: Option<&str>) -> PositionSizingMode {
    match raw.unwrap_or("fixed_quantity") {
        "percent_of_equity" => PositionSizingMode::PercentOfEquity,
        "risk_per_trade" => PositionSizingMode::RiskPerTrade,
        "vol_targeted" => PositionSizingMode::VolTargeted,
        "fixed_notional" => PositionSizingMode::FixedNotional,
        _ => PositionSizingMode::FixedQuantity,
    }
}

fn dec_opt(value: Option<CqlDecimal>) -> Result<Option<Decimal>> {
    value.map(from_cassandra_decimal).transpose().map_err(|e| anyhow!(e))
}

fn fixed_quantity(bot: &BotExecRow) -> Result<Decimal> {
    dec_opt(bot.quantity.clone())?
        .filter(|value| *value > Decimal::ZERO)
        .ok_or_else(|| anyhow!("Bot quantity is not configured"))
}

/// Optional hard cap (quote currency) on the equity base a dynamic sizer may
/// use, read from `indicator_config.sizing_equity_cap_usd`. The Fund tier sets
/// this to each client's `allocation_target_usd` so a bot sizes to the AUM the
/// manager allocated, not the client's whole wallet. `None` → uncapped.
fn sizing_equity_cap(bot: &BotExecRow) -> Option<Decimal> {
    bot.indicator_config
        .as_deref()
        .and_then(|s| serde_json::from_str::<IndicatorConfig>(s).ok())
        .and_then(|c| c.sizing_equity_cap_usd)
        .filter(|c| *c > Decimal::ZERO)
}

/// Clamp a wallet-collateral figure to the AUM cap, if any. We size against
/// `min(actual_collateral, cap)`: never deploy more than allocated, but if the
/// wallet holds less than the allocation, only what's actually there is usable.
fn cap_collateral(collateral: Decimal, cap: Option<Decimal>) -> Decimal {
    match cap {
        Some(c) => collateral.min(c),
        None => collateral,
    }
}

/// True when a (broker, leverage) pair describes a long-only **spot** account:
/// a SELL can only *close* an existing long — it can never open a short. The
/// signal engine uses this to gate spot bots so they don't place a phantom
/// market SELL on every bearish bar while holding nothing. Futures/perp venues
/// or any leverage > 1 may legitimately short, so the gate doesn't apply there.
/// An unparseable broker string is treated as spot (the safe, gated default).
pub fn is_long_only_spot(broker: &str, leverage: Option<i32>) -> bool {
    let leveraged = leverage.unwrap_or(0) > 1;
    let spot_venue = crate::brokers::fee_schedules::parse_broker_type(broker)
        .map(is_spot_broker)
        .unwrap_or(true);
    spot_venue && !leveraged
}

fn is_spot_broker(broker_type: BrokerType) -> bool {
    matches!(
        broker_type,
        BrokerType::BinanceSpot
            | BrokerType::Coinbase
            | BrokerType::Kraken
            | BrokerType::KuCoin
            | BrokerType::CoinEx
            | BrokerType::CoinW
            | BrokerType::MEXC
            | BrokerType::OKX
            | BrokerType::PancakeSwap
            | BrokerType::SushiSwap
            | BrokerType::OnChain
    )
}

fn split_symbol_assets(symbol: &str) -> (Option<String>, Option<String>) {
    for delimiter in ['-', '/', '_'] {
        if let Some((base, quote)) = symbol.split_once(delimiter) {
            return (
                Some(base.trim().to_uppercase()),
                Some(quote.trim().to_uppercase()),
            );
        }
    }

    const QUOTES: [&str; 11] = [
        "USDT", "USDC", "BUSD", "FDUSD", "USD", "BTC", "ETH", "EUR", "GBP", "BRL", "TRY",
    ];
    let upper = symbol.trim().to_uppercase();
    for quote in QUOTES {
        if upper.len() > quote.len() && upper.ends_with(quote) {
            let base = upper[..upper.len() - quote.len()].to_string();
            return (Some(base), Some(quote.to_string()));
        }
    }

    (None, None)
}

fn balance_free_for_asset(balances: &[AccountBalance], asset: &str) -> Option<Decimal> {
    balances
        .iter()
        .find(|balance| balance.asset.eq_ignore_ascii_case(asset))
        .map(|balance| balance.free.max(Decimal::ZERO))
}

fn choose_collateral_balance(balances: &[AccountBalance], quote_asset: Option<&str>) -> Option<Decimal> {
    if let Some(quote_asset) = quote_asset {
        if let Some(value) = balance_free_for_asset(balances, quote_asset) {
            return Some(value);
        }
    }

    for asset in ["USDT", "USDC", "BUSD", "FDUSD", "USD"] {
        if let Some(value) = balance_free_for_asset(balances, asset) {
            if value > Decimal::ZERO {
                return Some(value);
            }
        }
    }

    balances
        .iter()
        .map(|balance| balance.free.max(Decimal::ZERO))
        .max()
}

/// Strategy types that fully manage their OWN entries AND exits — and therefore
/// their own drawdown control: `grid` + `market_making` (resting ladders with
/// their own stop-bounds), `cash_carry` + `funding_fade` (perp legs opened and
/// flattened by the strategy's own coordinator).
///
/// These are EXEMPTED from the two generic risk-layer rules that would otherwise
/// break or fight the strategy:
///   1. `require_stop_loss` — they carry no per-position stop by design, so
///      requiring one would permanently block every entry.
///   2. the protective-exit engine — flattening a leg out from under the
///      strategy desyncs its own position tracking, and a naive % stop on a
///      mean-reverting fade (e.g. Funding Fade, whose drawdown edge is the OFI
///      divergence filter, not a fixed stop) tends to cut right before reversion.
///
/// The account-level ceilings (portfolio %-caps, equity-drawdown breakers,
/// kill-switch, aggregate/correlation exposure) STILL apply — those are safety
/// nets, not strategy mechanics.
fn is_self_managed_strategy(bot: &BotExecRow) -> bool {
    bot.indicator_config
        .as_ref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|v| v.get("bot_type").and_then(|b| b.as_str()).map(str::to_string))
        .map(|t| matches!(t.as_str(), "grid" | "market_making" | "cash_carry" | "funding_fade"))
        .unwrap_or(false)
}

/// Map the drawdown-breaker thresholds out of a bot's effective `RiskLimits`.
fn breaker_thresholds_from(limits: &crate::risk::RiskLimits) -> crate::risk::BreakerThresholds {
    crate::risk::BreakerThresholds {
        daily_reduce: limits.daily_dd_reduce_pct,
        daily_halt: limits.daily_dd_halt_pct,
        weekly_reduce: limits.weekly_dd_reduce_pct,
        weekly_halt: limits.weekly_dd_halt_pct,
        peak_halt: limits.peak_dd_halt_pct,
        reduce_size_mult: limits.dd_reduce_size_mult,
    }
}

/// New-order size multiplier from the drawdown "reduce" tier: `1.0` normally,
/// or the configured `dd_reduce_size_mult` (default 0.5) while a soft breaker
/// window is open at the bot or the account scope. Reads the window persisted by
/// the last equity evaluation / the risk-monitor worker, so it costs one indexed
/// row read per scope and never blocks on the network.
///
/// Shared by every entry path so "reduce all sizes" means the same thing for a
/// signal bot, a grid ladder and a perp open.
async fn breaker_reduce_multiplier(
    risk_service: &RiskService,
    effective_limits: &crate::risk::RiskLimits,
    user_id: Uuid,
    bot_id: Uuid,
) -> Decimal {
    let reduce_mult = || {
        effective_limits
            .dd_reduce_size_mult
            .filter(|m| *m > Decimal::ZERO)
            .unwrap_or(Decimal::new(5, 1))
    };
    match risk_service.entry_breaker_windows(user_id, Some(bot_id)).await {
        Ok(windows) if windows.iter().any(|w| w.reduce_active) => reduce_mult(),
        Ok(_) => Decimal::ONE,
        // Can't tell whether a reduce window is open → assume it is. (A halt
        // read failure is caught, fail-closed, by `check_pre_trade`.)
        Err(e) => {
            tracing::warn!(%bot_id, error = %e, "breaker reduce read failed — sizing as if the reduce tier is active");
            reduce_mult()
        }
    }
}

/// Shared "Risk Management Layer" ENTRY gates: the position-level rules
/// (mandatory stop, minimum size), the portfolio percentage caps (total
/// exposure / single name / concurrent positions / leverage), gap risk, and the
/// tiered equity-drawdown circuit breakers.
///
/// This is called by EVERY entry path — spot market, perp open, and resting
/// limit orders — so the configured limits bind identically for every bot type
/// (signal, grid, market-making, funding-fade, cash-carry, and anything added
/// later). Callers pass the symbol they price exposure against (`bot.symbol` on
/// spot, the venue symbol on perps) and must only invoke this for ENTRIES:
/// exits are never gated, so a position can always be closed.
///
/// Every rule is a no-op when its limit is unset, and the two network polls
/// (positions/balances) are skipped entirely when nothing is configured.
#[allow(clippy::too_many_arguments)]
async fn risk_management_entry_gates(
    risk_service: &RiskService,
    effective_limits: &crate::risk::RiskLimits,
    broker: &Arc<dyn Broker>,
    bot: &BotExecRow,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: &str,
    notional: Decimal,
) -> Result<()> {
    // Agon risk desk (levels 1–3): hold new entries on a venue or asset the
    // desk has flagged. Entries only, like every gate here; reads bot.symbol
    // (canonical) rather than the venue spelling so base/quote split cleanly.
    if let crate::risk::agon_overlay::AgonVerdict::Block { reason } =
        crate::risk::agon_overlay::entry_verdict(user_id, &bot.broker, &bot.symbol).await
    {
        record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_agon", &reason).await;
        return Err(anyhow!("Risk check failed: {}", reason));
    }

    // Mandatory stop-loss: refuse entries with no positive stop configured.
    // Self-managed strategies (grid / market-making / cash-carry / funding-fade)
    // are exempt — they control drawdown intrinsically and carry no per-position
    // stop, so requiring one would permanently block them.
    let stop_required = effective_limits.require_stop_loss.unwrap_or(false) && !is_self_managed_strategy(bot);
    if stop_required && stop_loss_pct(bot).is_err() {
        let reason =
            "Entry refused: a stop-loss is required by risk controls but none is configured".to_string();
        record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_require_stop", &reason).await;
        return Err(anyhow!("Risk check failed: {}", reason));
    }
    // A required stop must also be able to FIRE. Live protective exits only
    // place real orders when STOP_LOSS_LIVE_ENABLED is set; without it a live
    // bot's stop is paper-only ("would close") and the position rides the loss.
    // Refuse the entry rather than open a position whose mandatory stop is
    // decorative. Paper bots are unaffected (their stops are simulated anyway).
    if stop_required && !bot.simulation_mode && !stop_loss_live_enabled() {
        let reason = "Entry refused: a stop-loss is required, but live stop execution is disabled on this \
                      server (STOP_LOSS_LIVE_ENABLED is off) — the stop would only be simulated"
            .to_string();
        record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_stop_not_live", &reason).await;
        return Err(anyhow!("Risk check failed: {}", reason));
    }

    // Minimum position notional (dust / sub-scale guard).
    if let Some(min_usd) = effective_limits.min_position_usd {
        if notional < min_usd {
            let reason = format!(
                "Entry refused: order notional ${} is below the ${} minimum position",
                notional.round_dp(2),
                min_usd
            );
            record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_min_position", &reason).await;
            return Err(anyhow!("Risk check failed: {}", reason));
        }
    }

    // One account poll serves the percentage caps, gap risk and the drawdown
    // breakers. Previously the poll only happened when a percentage cap was
    // set, so with only gap-risk or breaker thresholds configured the equity
    // read as 0 and both gates silently never ran.
    let plimits = crate::risk::PortfolioLimits {
        max_total_exposure_pct: effective_limits.max_total_exposure_pct,
        max_single_position_pct: effective_limits.max_single_position_pct,
        max_concurrent_positions: effective_limits.max_concurrent_positions,
        max_portfolio_leverage: effective_limits.max_portfolio_leverage,
    };
    let gap_mult = effective_limits.gap_risk_multiplier.filter(|m| *m > Decimal::ZERO);
    let thresholds = breaker_thresholds_from(effective_limits);
    let needs_account = !plimits.is_empty() || (!bot.simulation_mode && (gap_mult.is_some() || !thresholds.is_empty()));
    let account = if needs_account {
        Some(crate::risk::poll_account(broker).await.map_err(|e| {
            anyhow!("Risk check failed: could not value the account for portfolio/drawdown gates: {e}")
        })?)
    } else {
        None
    };

    // Portfolio-level percentage caps.
    let mut equity = account.as_ref().map(|a| a.valuation.equity);
    if !plimits.is_empty() {
        if let Some(acct) = account.as_ref() {
            let portfolio = crate::risk::evaluate_portfolio_limits(acct, symbol, notional, &plimits);
            if let RiskDecision::Deny { reason } = &portfolio.decision {
                record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_portfolio", reason).await;
                return Err(anyhow!("Portfolio limit check failed: {}", reason));
            }
            equity = Some(portfolio.portfolio_value);
        }
    }

    // Gap risk: assume an adverse move gaps THROUGH the stop by
    // `gap_risk_multiplier`×. Refuse when that modelled loss exceeds the
    // gap-loss budget (2% of equity). Needs a stop and a known equity.
    if let Some(gap_mult) = gap_mult {
        if let (Ok(stop_pct), Some(eq)) = (stop_loss_pct(bot), equity.filter(|e| *e > Decimal::ZERO)) {
            let gap_loss = notional * stop_pct * gap_mult;
            let budget = Decimal::new(2, 2) * eq; // 2%
            if gap_loss > budget {
                let reason = format!(
                    "Gap-risk cap: a {}× gap through the {}% stop models a ${} loss, over the ${} budget (2% of ${} portfolio)",
                    gap_mult,
                    (stop_pct * Decimal::from(100)).round_dp(2),
                    gap_loss.round_dp(2),
                    budget.round_dp(2),
                    eq.round_dp(2),
                );
                record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_gap_risk", &reason).await;
                return Err(anyhow!("Risk check failed: {}", reason));
            }
        }
    }

    // Tiered equity-drawdown breakers on the bot's own curve and on the
    // exchange account's curve. Feeding fresh readings both advances the
    // high-water state and returns the live outcome, so a breach halts this
    // order immediately. A failed evaluation on a LIVE bot fails closed.
    if !thresholds.is_empty() {
        match evaluate_bot_breakers(risk_service, bot, broker, account.as_ref(), &thresholds).await {
            Ok(evals) => {
                if let Some(halt) = evals.iter().find(|e| e.halted) {
                    let reason = halt
                        .outcome
                        .reason
                        .clone()
                        .unwrap_or_else(|| "Drawdown circuit breaker halted trading".to_string());
                    record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_breaker", &reason).await;
                    return Err(anyhow!("Risk check failed: {}", reason));
                }
            }
            Err(e) if !bot.simulation_mode => {
                let reason = format!("drawdown breaker could not be evaluated ({e}) — refusing the entry");
                record_risk_reject(user_id, bot.org_id, bot_id, symbol, "pre_trade_breaker_error", &reason).await;
                return Err(anyhow!("Risk check failed: {}", reason));
            }
            Err(e) => {
                tracing::warn!(%bot_id, error = %e, "paper bot: drawdown breaker evaluation failed — continuing");
            }
        }
    }

    Ok(())
}

/// Best-effort lifecycle event for a pre-trade risk rejection (mirrors the
/// inline pattern used by the exposure gates).
async fn record_risk_reject(
    user_id: Uuid,
    org_id: Option<Uuid>,
    bot_id: Uuid,
    symbol: &str,
    event: &str,
    reason: &str,
) {
    let lifecycle = OrderLifecycleService::new();
    let _ = lifecycle
        .record_event(
            user_id,
            org_id,
            event,
            "rejected",
            Some(reason),
            json!({ "bot_id": bot_id.to_string(), "symbol": symbol }),
        )
        .await;
}

fn stop_loss_pct(bot: &BotExecRow) -> Result<Decimal> {
    [
        dec_opt(bot.stop_loss_last.clone())?,
        dec_opt(bot.stop_loss_partial.clone())?,
        dec_opt(bot.stop_loss_lower_half_average.clone())?,
    ]
    .into_iter()
    .flatten()
    .find(|value| *value > Decimal::ZERO)
    .ok_or_else(|| anyhow!("risk_per_trade sizing requires a positive stop loss percentage"))
}

/// Live vol-targeted sizing. Fetches the most recent `lookback + 1` klines
/// at the bot's configured timeframe, computes annualised realised vol over
/// those bars, and returns the base-unit quantity that makes the position's
/// dollar exposure target the configured `target_annualized_vol`.
///
/// On insufficient history (new market, brief outage) or a degenerate vol
/// estimate (zero variance), this falls back to a plain
/// `target_annualized_vol × equity / price` so that the bot still emits a
/// tradeable order — same fallback shape as the backtest path.
///
/// For spot sells we additionally cap the quantity at the user's free
/// balance of the base asset; on perps we leverage-scale the notional.
#[allow(clippy::too_many_arguments)]
async fn vol_targeted_size(
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    broker_type: BrokerType,
    side: OrderSide,
    price: Decimal,
    balances: &[AccountBalance],
    quote_asset: Option<&str>,
    base_asset: Option<&str>,
    leverage: Decimal,
) -> Result<Decimal> {
    let cfg: Option<IndicatorConfig> = bot
        .indicator_config
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    let target = cfg
        .as_ref()
        .and_then(|c| c.target_annualized_vol)
        .filter(|v| *v > Decimal::ZERO)
        .and_then(|d| d.to_string().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| anyhow!(
            "vol_targeted sizing requires indicator_config.target_annualized_vol > 0"
        ))?;
    let lookback = cfg
        .as_ref()
        .and_then(|c| c.vol_lookback_bars)
        .filter(|n| *n >= 3)
        .unwrap_or(vol_targeting::DEFAULT_LOOKBACK_BARS);
    let timeframe = bot
        .timeframe
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("vol_targeted sizing requires bot.timeframe"))?;
    let bars_per_year = vol_targeting::bars_per_year(timeframe);

    let equity_dec = choose_collateral_balance(balances, quote_asset)
        .ok_or_else(|| anyhow!("No collateral balance available for {}", bot.symbol))?;
    // AUM cap: size against the allocated capital, not the whole wallet.
    let equity_dec = cap_collateral(equity_dec, sizing_equity_cap(bot));
    let equity = equity_dec.to_string().parse::<f64>().unwrap_or(0.0);
    let price_f = price.to_string().parse::<f64>().unwrap_or(0.0);
    let lev_f = leverage.to_string().parse::<f64>().unwrap_or(1.0).max(1.0);

    let venue_symbol = crate::brokers::canonical_broker_symbol(broker_type, &bot.symbol);
    let limit = (lookback as u32).saturating_add(1);
    let klines = broker
        .get_klines(&venue_symbol, timeframe, Some(limit))
        .await
        .map_err(|e| anyhow!("vol_targeted: kline fetch failed for {}: {}", venue_symbol, e))?;

    // Convert closes to f64. Skip rows whose Decimal → f64 round-trip fails.
    let closes: Vec<f64> = klines
        .iter()
        .filter_map(|k| k.close.to_string().parse::<f64>().ok())
        .collect();
    let realized = vol_targeting::realized_annualized_vol(&closes, bars_per_year);

    // Effective equity = collateral × leverage for perp / margin venues so the
    // target vol applies to the *position notional*, not the wallet balance.
    let effective_equity = equity * lev_f;

    let qty_f = match realized {
        Some(rv) => {
            vol_targeting::vol_targeted_quantity(effective_equity, price_f, target, rv)?
        }
        None => (target * effective_equity) / price_f,
    };

    if !(qty_f.is_finite() && qty_f > 0.0) {
        return Err(anyhow!("vol_targeted sizing produced non-positive quantity"));
    }

    let quantity = Decimal::from_f64_retain(qty_f)
        .ok_or_else(|| anyhow!("vol_targeted: quantity {} could not be encoded", qty_f))?;

    // Spot sells: never order more than the free base balance.
    if is_spot_broker(broker_type) && matches!(side, OrderSide::Sell) {
        if let Some(base_asset) = base_asset {
            if let Some(base_balance) = balance_free_for_asset(balances, base_asset) {
                return Ok(quantity.min(base_balance));
            }
        }
    }
    Ok(quantity)
}

/// Fixed quote-currency (USD/USDT) notional sizing: convert the configured
/// `order_notional_usd` to a base-asset quantity at the current price
/// (`notional / price`). Unlike the equity-relative modes this needs no wallet
/// balance to compute the size — but on spot SELLS we still cap the quantity at
/// the free base balance so the bot never tries to sell more than it holds.
/// The notional rides on the `indicator_config` JSON blob, mirroring how the
/// vol-target params are stored.
fn fixed_notional_size(
    bot: &BotExecRow,
    broker_type: BrokerType,
    side: OrderSide,
    price: Decimal,
    balances: &[AccountBalance],
    base_asset: Option<&str>,
) -> Result<Decimal> {
    if price <= Decimal::ZERO {
        return Err(anyhow!("fixed_notional sizing requires a positive price"));
    }
    let cfg: Option<IndicatorConfig> = bot
        .indicator_config
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    let notional = cfg
        .as_ref()
        .and_then(|c| c.order_notional_usd)
        .filter(|v| *v > Decimal::ZERO)
        .ok_or_else(|| anyhow!(
            "fixed_notional sizing requires indicator_config.order_notional_usd > 0"
        ))?;
    let quantity = notional / price;

    // Spot sells: never order more than the free base balance.
    if is_spot_broker(broker_type) && matches!(side, OrderSide::Sell) {
        if let Some(base_asset) = base_asset {
            if let Some(base_balance) = balance_free_for_asset(balances, base_asset) {
                return Ok(quantity.min(base_balance));
            }
        }
    }
    Ok(quantity)
}

/// The automatic risk distributor's capital weight for `bot.symbol` among the
/// bot's full watchlist, in `(0, 1]`. Returns `None` (no scaling) unless the
/// distributor is enabled, the order is a BUY/entry, and the watchlist holds at
/// least two distinct pairs — exits and single-pair bots always use the full
/// allocation. Fetches recent closes for every watchlist pair and delegates the
/// math to [`crate::trading::risk_distributor::compute_weights`].
///
/// Only entries (BUY) are weighted: sells close the full position (no dust), and
/// short-side weighting is deferred. A broker fetch failure for one pair simply
/// omits it (it falls back to the mean vol inside the weighter); a total failure
/// degrades to equal weight, never to a zero-size order.
async fn risk_distribution_weight(
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    broker_type: BrokerType,
    side: OrderSide,
) -> Option<Decimal> {
    use crate::trading::risk_distributor::{compute_weights, RiskDistributionConfig};

    if !matches!(side, OrderSide::Buy) {
        return None;
    }
    let cfg: RiskDistributionConfig = bot
        .indicator_config
        .as_deref()
        .and_then(|s| serde_json::from_str::<IndicatorConfig>(s).ok())
        .and_then(|c| c.risk_distribution)?;
    if !cfg.enabled {
        return None;
    }

    // Active pairs = primary symbol + watchlist, de-duplicated (case-sensitive,
    // matching how the engine keys symbols).
    let mut symbols: Vec<String> = vec![bot.symbol.clone()];
    if let Some(list) = &bot.watchlist {
        for s in list {
            let s = s.trim();
            if !s.is_empty() && !symbols.iter().any(|u| u.eq_ignore_ascii_case(s)) {
                symbols.push(s.to_string());
            }
        }
    }
    if symbols.len() < 2 {
        return None;
    }

    let timeframe = bot
        .timeframe
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("1h");
    let limit = (cfg.lookback_bars() as u32).saturating_add(1);

    let mut closes_by_symbol: std::collections::HashMap<String, Vec<f64>> =
        std::collections::HashMap::new();
    for sym in &symbols {
        let venue = crate::brokers::canonical_broker_symbol(broker_type, sym);
        match broker.get_klines(&venue, timeframe, Some(limit)).await {
            Ok(klines) => {
                let closes: Vec<f64> = klines
                    .iter()
                    .filter_map(|k| k.close.to_string().parse::<f64>().ok())
                    .collect();
                if !closes.is_empty() {
                    closes_by_symbol.insert(sym.clone(), closes);
                }
            }
            Err(e) => {
                tracing::debug!(symbol = %sym, error = %e, "risk distributor: kline fetch failed; pair uses fallback vol");
            }
        }
    }

    let weights = compute_weights(&symbols, &closes_by_symbol, timeframe, &cfg);
    let w = weights.weight_for(&bot.symbol);
    if !w.is_finite() || w <= 0.0 {
        return None;
    }
    Decimal::try_from(w).ok()
}

async fn compute_bot_order_quantity(
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    broker_type: BrokerType,
    side: OrderSide,
    price: Decimal,
) -> Result<Decimal> {
    let mode = parse_position_sizing_mode(bot.position_sizing_mode.as_deref());
    if mode == PositionSizingMode::FixedQuantity {
        return fixed_quantity(bot);
    }

    // Every non-fixed sizing mode divides by `price` (percent-of-equity,
    // risk-per-trade, vol-targeted, fixed-notional). `rust_decimal` PANICS on
    // division by zero — and an empty order book makes Binance's bookTicker
    // return "0" bid/ask, which parses to a clean Decimal::ZERO here. Reject
    // it as an error so the whole engine task doesn't crash on a thin market.
    if price <= Decimal::ZERO {
        return Err(anyhow!(
            "Cannot size an order at a non-positive reference price ({price}) — \
             refusing to trade on a stale/empty book"
        ));
    }

    let balances = broker
        .get_balances()
        .await
        .map_err(|e| anyhow!("Failed to load balances for dynamic sizing: {}", e))?;
    let (base_asset, quote_asset) = split_symbol_assets(&bot.symbol);
    let leverage = Decimal::from(bot.leverage.unwrap_or(1).max(1));
    // AUM cap (Fund tier): limit the collateral base to allocated capital.
    let equity_cap = sizing_equity_cap(bot);

    let computed = match mode {
        PositionSizingMode::FixedQuantity => fixed_quantity(bot)?,
        PositionSizingMode::PercentOfEquity => {
            let allocation_pct = dec_opt(bot.balance_allocation_pct.clone())?
                .filter(|value| *value > Decimal::ZERO)
                .ok_or_else(|| anyhow!("balance_allocation_pct is required for percent_of_equity sizing"))?;
            if is_spot_broker(broker_type) {
                match side {
                    OrderSide::Buy => {
                        let quote_balance = choose_collateral_balance(&balances, quote_asset.as_deref())
                            .ok_or_else(|| anyhow!("No quote balance available for {}", bot.symbol))?;
                        let quote_balance = cap_collateral(quote_balance, equity_cap);
                        (quote_balance * allocation_pct) / price
                    }
                    OrderSide::Sell => {
                        let base_asset = base_asset
                            .as_deref()
                            .ok_or_else(|| anyhow!("Unable to infer base asset for {}", bot.symbol))?;
                        let base_balance = balance_free_for_asset(&balances, base_asset)
                            .ok_or_else(|| anyhow!("No base balance available for {}", bot.symbol))?;
                        base_balance * allocation_pct
                    }
                }
            } else {
                let collateral = choose_collateral_balance(&balances, quote_asset.as_deref())
                    .ok_or_else(|| anyhow!("No collateral balance available for {}", bot.symbol))?;
                let collateral = cap_collateral(collateral, equity_cap);
                (collateral * allocation_pct * leverage) / price
            }
        }
        PositionSizingMode::RiskPerTrade => {
            let risk_pct = dec_opt(bot.risk_per_trade_pct.clone())?
                .filter(|value| *value > Decimal::ZERO)
                .ok_or_else(|| anyhow!("risk_per_trade_pct is required for risk_per_trade sizing"))?;
            let account_equity = choose_collateral_balance(&balances, quote_asset.as_deref())
                .ok_or_else(|| anyhow!("No collateral balance available for {}", bot.symbol))?;
            let account_equity = cap_collateral(account_equity, equity_cap);
            let stop_loss_pct = stop_loss_pct(bot)?;
            let risk_amount = account_equity * risk_pct;
            let quantity = risk_amount / (price * stop_loss_pct);
            if is_spot_broker(broker_type) && matches!(side, OrderSide::Sell) {
                if let Some(base_asset) = base_asset.as_deref() {
                    if let Some(base_balance) = balance_free_for_asset(&balances, base_asset) {
                        quantity.min(base_balance)
                    } else {
                        quantity
                    }
                } else {
                    quantity
                }
            } else {
                quantity
            }
        }
        PositionSizingMode::VolTargeted => {
            vol_targeted_size(bot, broker, broker_type, side, price, &balances, quote_asset.as_deref(), base_asset.as_deref(), leverage).await?
        }
        PositionSizingMode::FixedNotional => {
            fixed_notional_size(bot, broker_type, side, price, &balances, base_asset.as_deref())?
        }
    };

    // Automatic risk distributor: scale this BUY/entry down to the pair's share
    // of the bot's allocation across its watchlist. No-op (weight = None) for
    // single-pair bots, exits, or when the distributor is disabled.
    let computed = match risk_distribution_weight(bot, broker, broker_type, side).await {
        Some(weight) => {
            let scaled = computed * weight;
            tracing::debug!(
                symbol = %bot.symbol,
                base_qty = %computed,
                pair_weight = %weight,
                scaled_qty = %scaled,
                "risk distributor: scaled order to pair's capital share"
            );
            scaled
        }
        None => computed,
    };

    if computed <= Decimal::ZERO {
        return Err(anyhow!("Dynamic sizing produced a non-positive quantity"));
    }

    Ok(computed)
}

/// Thin wrapper over [`place_market_order_inner`] that persists a FAILED
/// `trading_history` row (with the rejection reason) whenever the attempt
/// errors — risk denial, broker rejection (the common Binance-testnet case),
/// settle timeout, or market-data fetch failure. Every market-order caller
/// (engine signals and copy-trade followers via `execute_market_order` /
/// `execute_market_order_for_bot`) funnels through here, so this is the single
/// chokepoint that guarantees a failed trade shows up in the dashboard history
/// instead of vanishing. Best-effort recording: a logging failure never masks
/// the original error, which is always returned to the caller unchanged.
async fn place_market_order(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    bot: BotExecRow,
    broker: Arc<dyn Broker>,
    side: OrderSide,
    quantity: Decimal,
    maker_first: bool,
) -> Result<OrderResponse> {
    // Agon AI entry check (mode A): approve, shrink or skip an entry, never
    // enlarge it. Runs here, BEFORE the per-account lock in the inner
    // function, so an AI call can never delay another bot's exit. Paper bots
    // (and unlocked live ones) wait for the answer; other live bots only
    // record it in the background (shadow), so their orders are not delayed.
    let mut quantity = quantity;
    let is_entry = matches!(side, OrderSide::Buy) || !is_long_only_spot(&bot.broker, bot.leverage);
    if is_entry
        && !is_self_managed_strategy(&bot)
        && !crate::agon::trader::is_ai_bot(bot.indicator_config.as_deref())
        && crate::agon::trader::wants_entry_check(user_id, bot_id).await
    {
        let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
        let price = broker.get_market_data(&venue_symbol).await.map(|m| m.price).unwrap_or(Decimal::ZERO);
        let is_buy = matches!(side, OrderSide::Buy);
        let (broker_s, symbol_s, sim, cfg) =
            (bot.broker.clone(), bot.symbol.clone(), bot.simulation_mode, bot.indicator_config.clone());
        if sim || crate::agon::trader::live_entry_check_applies(user_id).await {
            if let Some(v) = crate::agon::trader::entry_check(
                user_id, bot_id, &broker_s, &symbol_s, sim, is_buy, price, cfg.as_deref(),
            )
            .await
            {
                if v.applied && v.size_mult.is_zero() {
                    let reason = format!("Agon AI skipped this entry: {}", v.rationale);
                    record_risk_reject(user_id, bot.org_id, bot_id, &bot.symbol, "pre_trade_agon_ai", &reason).await;
                    return Err(anyhow!("Risk check failed: {}", reason));
                }
                if v.applied && v.size_mult < Decimal::ONE {
                    tracing::info!(%bot_id, original = %quantity, mult = %v.size_mult, decision = %v.decision,
                        "agon AI entry check: scaling entry size down");
                    quantity *= v.size_mult;
                }
            }
        } else {
            tokio::spawn(async move {
                let _ = crate::agon::trader::entry_check(
                    user_id, bot_id, &broker_s, &symbol_s, sim, is_buy, price, cfg.as_deref(),
                )
                .await;
            });
        }
    }

    let result =
        place_market_order_inner(cassandra, user_id, bot_id, bot, broker, side, quantity, maker_first)
            .await;
    if let Err(ref err) = result {
        // attempted_price is unknown at this layer (the failure may have
        // happened before/after pricing), so record 0 — the error_message is
        // the actionable field. profit_loss/fees are 0 on a non-fill.
        if let Err(rec_err) = crate::trading::trade_recording::record_failed_trade(
            cassandra,
            bot_id,
            side,
            quantity,
            Decimal::ZERO,
            &err.to_string(),
        )
        .await
        {
            tracing::warn!(
                %bot_id,
                error = ?rec_err,
                "place_market_order: failed to record FAILED trade to trading_history — dashboard will be missing this rejection"
            );
        }
    }
    result
}

async fn place_market_order_inner(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    bot: BotExecRow,
    broker: Arc<dyn Broker>,
    side: OrderSide,
    quantity: Decimal,
    maker_first: bool,
) -> Result<OrderResponse> {
    let venue_symbol =
        crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    // Serialize the risk-gate→submit→record critical section per account so
    // concurrent orders can't collectively slip past the exposure/daily caps
    // (see ACCOUNT_ORDER_LOCKS). Held for the whole function via RAII, so every
    // early return releases it. Live orders only — a paper fill touches no real
    // exposure and shouldn't stall a busy account behind another bot's settle.
    let _account_guard = if bot.simulation_mode {
        None
    } else {
        let lock = account_order_lock(user_id);
        Some(lock.lock_owned().await)
    };
    tracing::info!(
        %bot_id,
        %user_id,
        side = ?side,
        quantity = %quantity,
        symbol = %bot.symbol,
        %venue_symbol,
        simulation_mode = bot.simulation_mode,
        broker = ?broker.get_type(),
        "place_market_order: entry — about to fetch market data + run risk checks"
    );
    let market_data = broker
        .get_market_data(&venue_symbol)
        .await
        .map_err(|e| {
            tracing::warn!(%bot_id, %venue_symbol, error = %e, "place_market_order: get_market_data failed — trade aborted, nothing recorded");
            anyhow!(e.to_string())
        })?;

    // A spot SELL reduces exposure and must remain possible after a bot's
    // kill switch trips. A derivative SELL may open a short, so it still needs
    // the complete risk gate.
    let is_entry = matches!(side, OrderSide::Buy)
        || !is_long_only_spot(&bot.broker, bot.leverage);
    let risk_service = RiskService::new(cassandra.clone());
    let effective_limits = risk_service
        .effective_limits_for_bot(bot.org_id, user_id, Some(bot_id), bot.strategy_id)
        .await?;

    // Drawdown "reduce" tier: shrink this entry while a soft breaker window is
    // open. Applied before LOT_SIZE normalization so the scaled size still snaps
    // to the venue's step. Self-managed strategies are exempt — scaling one leg
    // of a delta-neutral / fixed-notional strategy would break its sizing model.
    let quantity = if is_entry && !is_self_managed_strategy(&bot) {
        // An Agon risk-desk hold refuses the entry with its own reason
        // (instead of shrinking it to zero and failing on lot size).
        let agon_mult = match crate::risk::agon_overlay::entry_verdict(user_id, &bot.broker, &bot.symbol).await {
            crate::risk::agon_overlay::AgonVerdict::Block { reason } => {
                record_risk_reject(user_id, bot.org_id, bot_id, &bot.symbol, "pre_trade_agon", &reason).await;
                return Err(anyhow!("Risk check failed: {}", reason));
            }
            crate::risk::agon_overlay::AgonVerdict::Scale { mult, .. } => mult,
            crate::risk::agon_overlay::AgonVerdict::Pass => Decimal::ONE,
        };
        let mult = breaker_reduce_multiplier(&risk_service, &effective_limits, user_id, bot_id)
            .await
            .min(agon_mult);
        if mult < Decimal::ONE {
            let scaled = quantity * mult;
            tracing::info!(%bot_id, original = %quantity, %mult, scaled = %scaled,
                "risk breaker / agon desk: reduce tier active — scaling entry size down");
            scaled
        } else {
            quantity
        }
    } else {
        quantity
    };

    // Normalize the computed quantity to the venue's LOT_SIZE step and reject
    // it up-front if it's below minQty / minNotional. Without this a
    // dynamically-sized order (percent-of-equity, vol-target, risk-distributed)
    // carries a scale-28 quantity that Binance rejects deterministically with
    // `-1013 LOT_SIZE` — every such live order failed. Fail-OPEN if the venue
    // doesn't publish filters (default None) or the fetch hiccups: the settle
    // path now handles a real venue rejection correctly, so a missing filter
    // must not block trading. A definitive below-minimum is a hard reject.
    // Fetch venue filters once; reused for both quantity normalization and the
    // slippage-cap tick rounding below. Fail-open on error (None).
    let symbol_filters = match broker.get_symbol_filters(&venue_symbol).await {
        Ok(f) => f,
        Err(err) => {
            tracing::warn!(%bot_id, %venue_symbol, error = %err, "place_market_order: could not fetch venue filters — sending un-normalized (fail-open)");
            None
        }
    };
    let quantity = match symbol_filters.as_ref() {
        Some(filters) => {
            match crate::brokers::symbols::normalize_quantity(quantity, market_data.price, filters) {
                Ok(normalized) => {
                    if normalized != quantity {
                        tracing::info!(
                            %bot_id, %venue_symbol,
                            raw = %quantity, normalized = %normalized,
                            "place_market_order: snapped quantity to venue LOT_SIZE step"
                        );
                    }
                    normalized
                }
                Err(reason) => {
                    tracing::warn!(%bot_id, %venue_symbol, %reason, "place_market_order: quantity fails venue filters — rejecting before submit");
                    let lifecycle = OrderLifecycleService::new();
                    let _ = lifecycle
                        .record_event(
                            user_id,
                            bot.org_id,
                            "pre_trade_lot_size",
                            "rejected",
                            Some(&reason.to_string()),
                            json!({ "bot_id": bot_id.to_string(), "symbol": bot.symbol }),
                        )
                        .await;
                    return Err(anyhow!("Order quantity rejected by venue filters: {}", reason));
                }
            }
        }
        None => quantity,
    };

    let notional = quantity * market_data.price;
    if is_entry {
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
            tracing::warn!(%bot_id, %reason, "pre-trade risk check DENIED — no trade executed, no trading_history row written");
            let lifecycle = OrderLifecycleService::new();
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

    // Cross-bot aggregate exposure check. Lives outside `check_pre_trade`
    // because it needs the broker to enumerate live positions — that's a
    // live network call we only want to make once we know per-order caps
    // already passed. No-op when both `max_aggregate_notional` and
    // `max_symbol_notional` are NULL. `effective_limits` was resolved above.
    let agg = check_aggregate_exposure(
        &broker,
        &bot.symbol,
        notional,
        effective_limits.max_aggregate_notional,
        effective_limits.max_symbol_notional,
    )
    .await?;
    if let RiskDecision::Deny { reason } = agg.decision {
        let lifecycle = OrderLifecycleService::new();
        let _ = lifecycle
            .record_event(
                user_id,
                bot.org_id,
                "pre_trade_aggregate",
                "rejected",
                Some(&reason),
                json!({
                    "bot_id": bot_id.to_string(),
                    "symbol": bot.symbol,
                    "current_aggregate": agg.current_aggregate.to_string(),
                    "current_symbol": agg.current_symbol.to_string(),
                    "projected_aggregate": agg.projected_aggregate.to_string(),
                    "projected_symbol": agg.projected_symbol.to_string(),
                }),
            )
            .await;
        return Err(anyhow!("Aggregate exposure check failed: {}", reason));
    }

    // Correlation-adjusted exposure (Item 5D): prices in concentration the raw
    // per-symbol caps miss. Only loads the matrix + polls positions when the cap
    // is configured.
    if effective_limits.max_correlation_adjusted_notional.is_some() {
        let corr = risk_service.load_correlation_matrix().await.unwrap_or_default();
        let corr_decision = check_correlation_adjusted_exposure(
            &broker,
            &bot.symbol,
            notional,
            side,
            &corr,
            effective_limits.max_correlation_adjusted_notional,
        )
        .await?;
        if let RiskDecision::Deny { reason } = corr_decision {
            let lifecycle = OrderLifecycleService::new();
            let _ = lifecycle
                .record_event(
                    user_id,
                    bot.org_id,
                    "pre_trade_correlation",
                    "rejected",
                    Some(&reason),
                    json!({ "bot_id": bot_id.to_string(), "symbol": bot.symbol }),
                )
                .await;
            return Err(anyhow!("Correlation-adjusted exposure check failed: {}", reason));
        }
    }

    // "Risk Management Layer" entry gates — shared with the perp-open and
    // limit-order paths so every bot type is held to the same limits.
        risk_management_entry_gates(
            &risk_service,
            &effective_limits,
            &broker,
            &bot,
            user_id,
            bot_id,
            &bot.symbol,
            notional,
        )
        .await?;
    }

    if bot.simulation_mode {
        let lifecycle = OrderLifecycleService::new();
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
        let response = OrderResponse {
            id: format!("simulation-{}", uuid::Uuid::new_v4()),
            symbol: bot.symbol.clone(),
            side,
            quantity,
            filled_quantity: quantity,
            price: market_data.price,
            quoted_price: Some(market_data.price),
            execution_fee_cost: None,
            network_cost: None,
            status: crate::brokers::traits::OrderStatus::Filled,
            created_at: chrono::Utc::now(),
        };
        // Previously the simulation branch returned here WITHOUT recording the
        // fill, so an autonomous paper-trading bot would trade on every signal
        // yet `trading_history` stayed empty forever — the dashboard showed no
        // history on any timeframe. The manual buy_order/sell_order REST path
        // records sim fills, so engine sim bots must too for parity.
        tracing::info!(
            %bot_id,
            side = ?side,
            quantity = %quantity,
            price = %market_data.price,
            "place_market_order: SIMULATION fill — recording to trading_history"
        );
        record_filled_trade(cassandra, user_id, bot.org_id, bot_id, broker.get_type(), bot.chain.as_deref(), &response).await;
        return Ok(response);
    }

    let contract_type = if bot.leverage.unwrap_or(0) > 1 {
        crate::brokers::traits::ContractType::LinearPerpetual
    } else {
        crate::brokers::traits::ContractType::Spot
    };
    let margin_mode = bot.margin_type.as_deref().and_then(|raw| {
        match raw.trim().to_ascii_lowercase().as_str() {
            "cross" | "crossed" => Some(crate::brokers::traits::MarginMode::Cross),
            "isolated" => Some(crate::brokers::traits::MarginMode::Isolated),
            _ => None,
        }
    });
    // Max-slippage guard: when a slippage cap is in effect AND we know the
    // venue tick, send a LIMIT-IOC at quote±bps instead of a pure MARKET, so a
    // thin book can't fill the order arbitrarily far from the price the risk
    // checks used. The unfilled remainder just doesn't execute (settle handles
    // partial/zero fills). Falls back to MARKET when no cap is set or the tick
    // is unknown (can't build a valid limit) rather than blocking the trade.
    let (order_type, limit_price, tif) = match (
        effective_max_slippage_bps(effective_limits.max_slippage_bps),
        symbol_filters.as_ref().and_then(|f| f.tick_size),
    ) {
        (Some(bps), Some(tick)) => {
            match crate::brokers::symbols::slippage_limit_price(
                side,
                market_data.bid_price,
                market_data.ask_price,
                bps,
                tick,
            ) {
                Some(px) => {
                    tracing::info!(%bot_id, %venue_symbol, %bps, limit_price = %px,
                        "place_market_order: slippage-capped LIMIT-IOC in place of MARKET");
                    (OrderType::Limit, Some(px), Some(TimeInForce::IOC))
                }
                None => (OrderType::Market, None, Some(TimeInForce::GTC)),
            }
        }
        (Some(bps), None) => {
            tracing::info!(%bot_id, %venue_symbol, %bps,
                "place_market_order: slippage cap set but venue tick unknown — sending MARKET (guard not applied)");
            (OrderType::Market, None, Some(TimeInForce::GTC))
        }
        (None, _) => (OrderType::Market, None, Some(TimeInForce::GTC)),
    };
    // Client order id (H4): generated BEFORE submit and sent to the venue as
    // `newClientOrderId`, so an order whose submit ACK is lost (timeout / 5xx)
    // can still be found on the venue by the reconciliation worker. Binance
    // caps client ids at 36 chars; "eq" + 32 hex = 34.
    let client_order_id = format!("eq{}", Uuid::new_v4().simple());
    let order = OrderRequest {
        symbol: venue_symbol.clone(),
        side,
        order_type,
        quantity,
        price: limit_price,
        stop_price: None,
        time_in_force: tif,
        leverage: bot.leverage.map(|l| l as u32),
        contract_type,
        margin_mode,
        collateral: None,
        client_order_id: Some(client_order_id.clone()),
        maker_first,
    };

    // Only a recent, executable bid/ask can substantiate a post-fill breach.
    // Maker-first orders may rest before filling, so their initial quote is not
    // a fair reference for an automatic halt.
    let quote_age = chrono::Utc::now().signed_duration_since(market_data.timestamp);
    let fill_reference = if !maker_first
        && quote_age >= chrono::Duration::zero()
        && quote_age <= chrono::Duration::seconds(10)
    {
        quote_for_side(side, &market_data)
    } else {
        None
    };
    let post_fill_limit = effective_max_slippage_bps(effective_limits.max_slippage_bps);

    // Single lifecycle handle reused across this order's submit / settle /
    // record path (it owns its own pool).
    let lifecycle = OrderLifecycleService::new();

    // Safety net FIRST: record the in-flight order keyed on the client id
    // BEFORE submitting. Previously the pending row was written only after a
    // successful ACK — so a submit that timed out AFTER the venue executed it
    // left an untracked live position with nothing to reconcile against. With
    // the row written first, the reconciliation worker can query the venue by
    // client id and recover the true outcome. Best-effort — never blocks trading.
    let pending_id: Option<Uuid> = match lifecycle
        .record_pending_order(
            user_id,
            bot.org_id,
            bot_id,
            &format!("{:?}", broker.get_type()),
            &venue_symbol,
            None, // venue id not known until the ACK lands
            Some(&client_order_id),
            &format!("{:?}", side),
            quantity,
        )
        .await
    {
        Ok(id) => Some(id),
        Err(err) => {
            tracing::warn!(%bot_id, error = %err, "place_market_order: failed to pre-record pending order (continuing)");
            None
        }
    };

    // Submit with a bounded retry that ONLY resubmits on provably pre-send-safe
    // failures (connection refused / DNS / TLS). Timeouts, resets, and 5xx are
    // *ambiguous* — the order may already be live on the venue — so we never
    // blindly resubmit them; they're recorded as `unknown` and the
    // reconciliation worker verifies the true outcome against the venue by
    // client id.
    let submitted = {
        let mut attempt: u32 = 0;
        loop {
            match broker.place_order(order.clone()).await {
                Ok(resp) => break resp,
                Err(err) => {
                    let reason = err.to_string();
                    let class = crate::trading::order_errors::classify_broker_error(&reason);
                    if class.is_retryable() && attempt < ORDER_SUBMIT_MAX_RETRIES {
                        attempt += 1;
                        let backoff_ms = 200_u64 * attempt as u64;
                        tracing::warn!(
                            %bot_id,
                            attempt,
                            reason = %reason,
                            "place_market_order: pre-send-safe submit error — retrying in {backoff_ms}ms"
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    let ambiguous = matches!(
                        class,
                        crate::trading::order_errors::OrderErrorClass::Ambiguous
                    );
                    // Ambiguous (`unknown`): the order MAY be live — LEAVE the
                    // pending row so the worker reconciles it by client id.
                    // Otherwise (pre-send-safe / hard business reject): the order
                    // never reached the matching engine, so resolve the row.
                    if !ambiguous {
                        if let Some(pid) = pending_id {
                            let _ = lifecycle.resolve_pending_order(pid, "rejected").await;
                        }
                    }
                    let _ = lifecycle
                        .record_event(
                            user_id,
                            bot.org_id,
                            &format!("market-{}-{}", bot_id, chrono::Utc::now().timestamp_millis()),
                            if ambiguous { "unknown" } else { "rejected" },
                            Some(&reason),
                            serde_json::json!({
                                "bot_id": bot_id.to_string(),
                                "symbol": venue_symbol,
                                "side": format!("{:?}", side).to_lowercase(),
                                "order_type": "market",
                                "quantity": quantity.to_string(),
                                "error_class": format!("{:?}", class),
                                "submit_attempts": attempt + 1,
                                "client_order_id": client_order_id,
                            }),
                        )
                        .await;
                    return Err(anyhow!(reason));
                }
            }
        }
    };

    // ACK landed — attach the venue order id to the pending row so reconciliation
    // (and settle below) can also address the order the normal way.
    if let (Some(pid), false) = (pending_id, submitted.id.is_empty()) {
        let _ = lifecycle.attach_venue_order_id(pid, &submitted.id).await;
    }

    // Market orders return status=New from the broker layer for ~ms while the
    // venue resolves; poll-and-confirm before reporting back, and cancel any
    // order that stays stuck at New so we don't leak a resting order.
    let mut response = match settle_ioc_or_market_order(&broker, &venue_symbol, submitted).await {
        Ok(resp) => resp,
        Err(failure) => {
            // Only resolve the safety-net row when the order is provably no
            // longer live (settle canceled it). An UNKNOWN outcome (cancel
            // failed) must stay 'pending' so the reconciliation worker
            // re-queries the venue — that's the crash-net's whole job.
            if failure.order_resolved {
                if let Some(pid) = pending_id {
                    let _ = lifecycle.resolve_pending_order(pid, "canceled").await;
                }
            }
            let reason = failure.reason;
            let _ = lifecycle
                .record_event(
                    user_id,
                    bot.org_id,
                    &format!("market-{}-{}", bot_id, chrono::Utc::now().timestamp_millis()),
                    if failure.order_resolved { "rejected" } else { "unknown" },
                    Some(&reason),
                    serde_json::json!({
                        "bot_id": bot_id.to_string(),
                        "symbol": venue_symbol,
                        "side": format!("{:?}", side).to_lowercase(),
                        "order_type": "market",
                        "quantity": quantity.to_string(),
                        "stage": "settle",
                    }),
                )
                .await;
            return Err(anyhow!(reason));
        }
    };

    // Definitive but NOT executed (rejected / expired / canceled with zero
    // fill) is a failed trade, not a fill — recording it as one wrote phantom
    // full-size rows into trading_history and let strategy callers believe a
    // position exists.
    if !settled_order_executed(&response) {
        let reason = format!(
            "order {} ended {:?} with zero fill — treated as a failed trade",
            response.id, response.status
        );
        if let Some(pid) = pending_id {
            let _ = lifecycle
                .resolve_pending_order(pid, &format!("{:?}", response.status).to_lowercase())
                .await;
        }
        let _ = lifecycle
            .record_event(
                user_id,
                bot.org_id,
                &response.id,
                "rejected",
                Some(&reason),
                serde_json::json!({
                    "bot_id": bot_id.to_string(),
                    "symbol": venue_symbol,
                    "side": format!("{:?}", side).to_lowercase(),
                    "order_type": "market",
                    "quantity": quantity.to_string(),
                    "stage": "settle",
                }),
            )
            .await;
        return Err(anyhow!(reason));
    }

    // The broker adapters normally leave quoted_price empty. Persist the
    // executable pre-submit quote alongside the actual fill for later review.
    response.quoted_price = response.quoted_price.or(fill_reference);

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

    // Persist the fill so it shows up in the dashboard's trade history and
    // counters. Best-effort: a recording failure must not fail the trade,
    // which the broker has already executed.
    tracing::info!(
        %bot_id,
        order_id = %response.id,
        side = ?response.side,
        filled_quantity = %response.filled_quantity,
        price = %response.price,
        status = ?response.status,
        "place_market_order: LIVE fill confirmed — recording to trading_history"
    );
    record_filled_trade(cassandra, user_id, bot.org_id, bot_id, broker.get_type(), bot.chain.as_deref(), &response).await;

    if let (Some(reference), Some(limit)) = (fill_reference, post_fill_limit) {
        if let Some(actual_bps) = adverse_fill_slippage_bps(side, reference, response.price) {
            if actual_bps > limit {
                let halt_persisted = match risk_service.trip_bot_kill_switch(user_id, bot_id).await {
                    Ok(()) => true,
                    Err(err) => {
                        tracing::error!(%bot_id, error = %err,
                            "post-fill slippage breached limit but kill switch could not be persisted");
                        false
                    }
                };
                let reason = format!(
                    "Adverse fill slippage {actual_bps:.2} bps exceeded {limit} bps; bot kill switch persisted: {halt_persisted}"
                );
                if let Err(err) = lifecycle
                    .record_event(
                        user_id,
                        bot.org_id,
                        &response.id,
                        "slippage_breach",
                        Some(&reason),
                        json!({
                            "bot_id": bot_id.to_string(),
                            "symbol": venue_symbol,
                            "side": format!("{:?}", side).to_lowercase(),
                            "quoted_price": reference.to_string(),
                            "filled_price": response.price.to_string(),
                            "actual_bps": actual_bps.to_string(),
                            "limit_bps": limit.to_string(),
                            "halt_persisted": halt_persisted,
                        }),
                    )
                    .await
                {
                    tracing::error!(%bot_id, order_id = %response.id, error = %err,
                        "post-fill slippage breached limit but audit event could not be persisted");
                }
                tracing::error!(%bot_id, order_id = %response.id, %reason);
            }
        }
    }

    // Fill is confirmed and recorded — clear the in-flight safety-net row.
    if let Some(pid) = pending_id {
        let _ = lifecycle.resolve_pending_order(pid, "filled").await;
    }

    Ok(response)
}

/// Best-effort FAILED-trade row for the perp helpers. `attempted_price` is
/// recorded as 0 (the failure may precede pricing); `error_message` is the
/// actionable field. A logging failure never masks the original error.
async fn record_failed_perp_trade(
    cassandra: &Arc<CassandraClient>,
    bot_id: Uuid,
    side: OrderSide,
    quantity: Decimal,
    error_message: &str,
) {
    if let Err(rec_err) = crate::trading::trade_recording::record_failed_trade(
        cassandra,
        bot_id,
        side,
        quantity,
        Decimal::ZERO,
        error_message,
    )
    .await
    {
        tracing::warn!(
            %bot_id,
            error = ?rec_err,
            "failed to record FAILED perp trade to trading_history — dashboard will be missing this rejection"
        );
    }
}

/// Pre-trade risk gate for an OPENING perp leg (funding-fade pool). Mirrors the
/// spot engine path: kill-switch / pause / leverage / position-size / notional
/// caps via [`RiskService::check_pre_trade`], then cross-bot aggregate and
/// correlation-adjusted exposure. Returns `Err` on any denial so the caller can
/// record a FAILED trade. Deliberately NOT used when flattening — closing a
/// position reduces risk and must never be blocked, or a tripped kill-switch
/// would strand a naked perp.
async fn perp_open_risk_gate(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    venue_symbol: &str,
    side: OrderSide,
    quantity: Decimal,
    notional: Decimal,
    leverage: u32,
) -> Result<()> {
    let risk_service = RiskService::new(cassandra.clone());
    match risk_service
        .check_pre_trade(
            bot.org_id,
            user_id,
            Some(bot_id),
            bot.strategy_id,
            quantity,
            Some(notional),
            Some(leverage as i32),
            bot.margin_type.as_deref(),
        )
        .await?
    {
        RiskDecision::Allow => {}
        RiskDecision::Deny { reason } => {
            let lifecycle = OrderLifecycleService::new();
            let _ = lifecycle
                .record_event(
                    user_id,
                    bot.org_id,
                    "pre_trade_perp",
                    "rejected",
                    Some(&reason),
                    json!({ "bot_id": bot_id.to_string(), "symbol": venue_symbol }),
                )
                .await;
            return Err(anyhow!("Risk check failed: {}", reason));
        }
    }

    let effective_limits = risk_service
        .effective_limits_for_bot(bot.org_id, user_id, Some(bot_id), bot.strategy_id)
        .await?;
    let agg = check_aggregate_exposure(
        broker,
        venue_symbol,
        notional,
        effective_limits.max_aggregate_notional,
        effective_limits.max_symbol_notional,
    )
    .await?;
    if let RiskDecision::Deny { reason } = agg.decision {
        return Err(anyhow!("Aggregate exposure check failed: {}", reason));
    }

    if effective_limits.max_correlation_adjusted_notional.is_some() {
        let corr = risk_service.load_correlation_matrix().await.unwrap_or_default();
        let corr_decision = check_correlation_adjusted_exposure(
            broker,
            venue_symbol,
            notional,
            side,
            &corr,
            effective_limits.max_correlation_adjusted_notional,
        )
        .await?;
        if let RiskDecision::Deny { reason } = corr_decision {
            return Err(anyhow!(
                "Correlation-adjusted exposure check failed: {}",
                reason
            ));
        }
    }

    // Same "Risk Management Layer" entry gates the spot path runs. This function
    // is the perp OPEN gate (flatten/close deliberately bypasses it), so every
    // call here is an entry regardless of side — a short open is `Sell`.
    risk_management_entry_gates(
        &risk_service,
        &effective_limits,
        broker,
        bot,
        user_id,
        bot_id,
        venue_symbol,
        notional,
    )
    .await?;

    Ok(())
}

/// Place a perpetual MARKET order for an ARBITRARY symbol on the bot's account.
/// Unlike [`place_market_order_for_bot`] (which trades `bot.symbol`), this is
/// parameterized by symbol/side/quantity so a pool strategy (funding_fade) can
/// open a leg on any of its symbols. Sets leverage best-effort, then records the
/// pending-order safety net + the confirmed fill. This NEVER simulates — the
/// caller owns the live/paper gate.
///
/// Thin wrapper over [`place_perp_market_for_symbol_inner`] that records a FAILED
/// `trading_history` row on any error (risk denial, broker rejection, settle
/// timeout) so a rejected open never vanishes from the dashboard.
pub(crate) async fn place_perp_market_for_symbol(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: &str,
    side: OrderSide,
    quantity: Decimal,
    leverage: u32,
) -> Result<OrderResponse> {
    let result = place_perp_market_for_symbol_inner(
        cassandra, user_id, bot_id, symbol, side, quantity, leverage,
    )
    .await;
    if let Err(ref err) = result {
        record_failed_perp_trade(cassandra, bot_id, side, quantity, &err.to_string()).await;
    }
    result
}

async fn place_perp_market_for_symbol_inner(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: &str,
    side: OrderSide,
    quantity: Decimal,
    leverage: u32,
) -> Result<OrderResponse> {
    if quantity <= Decimal::ZERO {
        return Err(anyhow!(
            "place_perp_market_for_symbol: non-positive quantity for {symbol}"
        ));
    }
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), symbol);

    // Pre-trade risk gate BEFORE any leverage change or order submission. An
    // opening funding-fade leg must honor the same kill-switch / pause / caps /
    // aggregate+correlation exposure limits as the spot engine path. Price the
    // leg first so the notional caps and exposure checks are meaningful.
    let market_data = broker
        .get_market_data(&venue_symbol)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    let notional = quantity * market_data.price;
    perp_open_risk_gate(
        cassandra,
        user_id,
        bot_id,
        &bot,
        &broker,
        &venue_symbol,
        side,
        quantity,
        notional,
        leverage,
    )
    .await?;

    // Best-effort leverage set so notional sizing is faithful (1x = full margin,
    // most conservative). "No need to change" errors are benign.
    if let Err(e) = broker.set_leverage(&venue_symbol, leverage).await {
        tracing::debug!(%bot_id, symbol = %venue_symbol, error = %e, "place_perp_market_for_symbol: set_leverage failed (continuing)");
    }

    let order = OrderRequest {
        symbol: venue_symbol.clone(),
        side,
        order_type: OrderType::Market,
        quantity,
        price: None,
        stop_price: None,
        time_in_force: Some(TimeInForce::GTC),
        leverage: Some(leverage),
        contract_type: crate::brokers::traits::ContractType::LinearPerpetual,
        margin_mode: None,
        collateral: None,
        client_order_id: None,
        maker_first: false,
    };

    let lifecycle = OrderLifecycleService::new();
    let submitted = broker
        .place_order(order)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    let pending_id: Option<Uuid> = if submitted.id.is_empty() {
        None
    } else {
        lifecycle
            .record_pending_order(
                user_id,
                bot.org_id,
                bot_id,
                &format!("{:?}", broker.get_type()),
                &venue_symbol,
                Some(&submitted.id),
                None,
                &format!("{:?}", side),
                quantity,
            )
            .await
            .ok()
    };
    let response = match settle_ioc_or_market_order(&broker, &venue_symbol, submitted).await {
        Ok(r) => r,
        Err(failure) => {
            // Keep the safety-net row on an unknown outcome (see place_market_order).
            if failure.order_resolved {
                if let Some(pid) = pending_id {
                    let _ = lifecycle.resolve_pending_order(pid, "canceled").await;
                }
            }
            return Err(anyhow!(failure.reason));
        }
    };
    if !settled_order_executed(&response) {
        let reason = format!(
            "perp order {} ended {:?} with zero fill — treated as a failed trade",
            response.id, response.status
        );
        if let Some(pid) = pending_id {
            let _ = lifecycle
                .resolve_pending_order(pid, &format!("{:?}", response.status).to_lowercase())
                .await;
        }
        return Err(anyhow!(reason));
    }
    record_filled_trade(
        cassandra,
        user_id,
        bot.org_id,
        bot_id,
        broker.get_type(),
        bot.chain.as_deref(),
        &response,
    )
    .await;
    if let Some(pid) = pending_id {
        let _ = lifecycle.resolve_pending_order(pid, "filled").await;
    }
    Ok(response)
}

/// Flatten any open perpetual position for `symbol` on the bot's account with an
/// opposite MARKET order sized to the live position. Returns `Ok(None)` if the
/// account is already flat on that symbol (idempotent — safe to call again).
pub(crate) async fn flatten_perp_for_symbol(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: &str,
) -> Result<Option<OrderResponse>> {
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), symbol);

    let positions = broker
        .get_positions()
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    // Tolerant match: an exact-string compare missed venues whose position
    // symbol differs from the order symbol (Hyperliquid: `BTC-USDC` vs `BTC`)
    // and reported "already flat" while the position stayed open.
    let pos = match positions
        .into_iter()
        .find(|p| p.size > Decimal::ZERO && position_matches_symbol(&p.symbol, &venue_symbol, symbol))
    {
        Some(p) => p,
        None => return Ok(None),
    };
    let close_side = match pos.side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    };

    let order = OrderRequest {
        symbol: venue_symbol.clone(),
        side: close_side,
        order_type: OrderType::Market,
        quantity: pos.size,
        price: None,
        stop_price: None,
        time_in_force: Some(TimeInForce::GTC),
        leverage: pos.leverage,
        contract_type: crate::brokers::traits::ContractType::LinearPerpetual,
        margin_mode: None,
        collateral: None,
        client_order_id: None,
        maker_first: false,
    };

    // NB: a flatten is risk-reducing, so it is NOT subject to the pre-trade risk
    // gate — a tripped kill-switch must never prevent closing a position. But a
    // FAILED close is exactly the naked-exposure case, so any failure here is
    // recorded to trading_history (we know the close side + size) for visibility.
    let lifecycle = OrderLifecycleService::new();
    let submitted = match broker.place_order(order).await {
        Ok(s) => s,
        Err(e) => {
            let msg = e.to_string();
            record_failed_perp_trade(cassandra, bot_id, close_side, pos.size, &msg).await;
            return Err(anyhow!(msg));
        }
    };
    let pending_id: Option<Uuid> = if submitted.id.is_empty() {
        None
    } else {
        lifecycle
            .record_pending_order(
                user_id,
                bot.org_id,
                bot_id,
                &format!("{:?}", broker.get_type()),
                &venue_symbol,
                Some(&submitted.id),
                None,
                &format!("{:?}", close_side),
                pos.size,
            )
            .await
            .ok()
    };
    let response = match settle_ioc_or_market_order(&broker, &venue_symbol, submitted).await {
        Ok(r) => r,
        Err(failure) => {
            // Keep the safety-net row on an unknown outcome (see place_market_order).
            if failure.order_resolved {
                if let Some(pid) = pending_id {
                    let _ = lifecycle.resolve_pending_order(pid, "canceled").await;
                }
            }
            let reason = failure.reason;
            record_failed_perp_trade(cassandra, bot_id, close_side, pos.size, &reason).await;
            return Err(anyhow!(reason));
        }
    };
    // A "successful" close that never executed leaves the position OPEN — the
    // naked-exposure case. Fail loudly so the caller retries the flatten.
    if !settled_order_executed(&response) {
        let reason = format!(
            "flatten order {} ended {:?} with zero fill — position is still open",
            response.id, response.status
        );
        if let Some(pid) = pending_id {
            let _ = lifecycle
                .resolve_pending_order(pid, &format!("{:?}", response.status).to_lowercase())
                .await;
        }
        record_failed_perp_trade(cassandra, bot_id, close_side, pos.size, &reason).await;
        return Err(anyhow!(reason));
    }
    record_filled_trade(
        cassandra,
        user_id,
        bot.org_id,
        bot_id,
        broker.get_type(),
        bot.chain.as_deref(),
        &response,
    )
    .await;
    if let Some(pid) = pending_id {
        let _ = lifecycle.resolve_pending_order(pid, "filled").await;
    }
    Ok(Some(response))
}

/// Shared best-effort bridge from a confirmed broker fill to the analytical
/// store (`trading_history` + performance counters/metrics) AND the daily risk
/// metrics (`risk_daily_metrics`). Logs and swallows errors so persistence
/// never fails an already-executed trade. Recording realized PnL here is what
/// keeps the daily-loss / give-back circuit breakers honest for market-order
/// engine bots (the grid path records separately in engine.rs).
async fn record_filled_trade(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    org_id: Option<Uuid>,
    bot_id: Uuid,
    broker_type: BrokerType,
    chain_hint: Option<&str>,
    response: &OrderResponse,
) {
    // Trust the reported fill quantity. Falling back to the ORDERED quantity
    // is only sound when the venue says the order fully executed but its ack
    // omitted the executed amount — for any other status it fabricates a
    // phantom full-size fill in trading_history (cost basis, PnL, breakers
    // and the spot position gate all consume these rows).
    let filled = if response.filled_quantity > Decimal::ZERO {
        response.filled_quantity
    } else if matches!(response.status, OrderStatus::Filled) {
        response.quantity
    } else {
        tracing::warn!(
            order_id = %response.id,
            status = ?response.status,
            "record_filled_trade: no fill quantity to record — skipping trading_history row"
        );
        return;
    };
    match crate::trading::trade_recording::record_bot_trade(
        cassandra,
        bot_id,
        &broker_type,
        response.side,
        filled,
        response.price,
        response.quoted_price,
        response.execution_fee_cost,
        response.network_cost,
        chain_hint,
    )
    .await
    {
        Ok(outcome) => {
            // Roll realized PnL into risk_daily_metrics so the daily-loss /
            // give-back circuit breakers see market-order engine fills too.
            crate::trading::trade_recording::record_daily_metrics_best_effort(
                cassandra.clone(),
                org_id,
                user_id,
                bot_id,
                &outcome,
            )
            .await;
        }
        Err(err) => {
            tracing::warn!(
                bot_id = %bot_id,
                order_id = %response.id,
                error = ?err,
                "failed to record bot trade to trading_history — dashboard history/counters will be missing this fill"
            );
        }
    }
}

async fn load_bot_and_broker(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot_id: Uuid,
) -> Result<(BotExecRow, BrokerType, Arc<dyn Broker>)> {
    let query = r#"
        SELECT user_id, bot_id, broker, symbol, watchlist, simulation_mode, is_active, quantity,
               position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
               stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
               api_key_encrypted, secret_key_encrypted, passphrase_encrypted, leverage, margin_type, strategy_id, credential_id, org_id, chain,
               timeframe, indicator_config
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

    if matches!(broker_type, BrokerType::OnChain) {
        let broker = build_onchain_broker(cassandra, user_id, &bot).await?;
        return Ok((bot, broker_type, broker));
    }

    let (api_key, secret_key, passphrase, is_testnet) =
        load_credentials(cassandra, user_id, &bot).await?;
    let broker = BrokerFactory::create_broker(BrokerConfig {
        broker_type: broker_type.clone(),
        api_key,
        secret_key,
        passphrase,
        is_testnet,
        onchain: None,
        gmx_chain_id: None,
    })
    .map_err(|e| anyhow!(e.to_string()))?;

    Ok((bot, broker_type, broker))
}

/// Construct an OnChain broker for a bot. Reads chain config from env, looks up the user's
/// linked wallet from `user_wallets`, and pre-registers the bot's symbol as a trading pair.
async fn build_onchain_broker(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot: &BotExecRow,
) -> Result<Arc<dyn Broker>> {
    use crate::web3::{ChainOnChainConfig, OnChainBroker};
    use ethers::types::Address;
    use std::str::FromStr;

    let chain = bot
        .chain
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("On-chain bot has no chain configured"))?;

    let chain_cfg = ChainOnChainConfig::load(chain)
        .with_context(|| format!("loading on-chain config for {chain}"))?;

    let wallet_str = lookup_user_wallet(cassandra, user_id, chain)
        .await?
        .ok_or_else(|| anyhow!(
            "user {} has not linked a wallet for chain {} - have them approve allowances in the dashboard first",
            user_id, chain
        ))?;
    let user_wallet = Address::from_str(wallet_str.trim())
        .map_err(|_| anyhow!("invalid wallet address stored for user {}", user_id))?;

    let broker = OnChainBroker::new(
        chain_cfg.config.clone(),
        &chain_cfg.owner_private_key,
        user_wallet,
    )
    .await
    .with_context(|| format!("initializing OnChainBroker for {chain}"))?;

    let pair = chain_cfg.trading_pair(&bot.symbol)?;
    broker.add_trading_pair(&bot.symbol, pair).await;

    Ok(Arc::new(broker))
}

async fn lookup_user_wallet(
    cassandra: &CassandraClient,
    user_id: Uuid,
    chain: &str,
) -> Result<Option<String>> {
    #[derive(DeserializeRow)]
    struct WalletRow {
        wallet_address: String,
    }
    let chain = chain.trim().to_ascii_lowercase();
    let rows: Vec<WalletRow> = cassandra
        .execute_typed(
            "SELECT wallet_address FROM user_wallets WHERE user_id = ? AND chain = ?",
            (user_id, &chain),
            Consistency::One,
        )
        .await
        .map_err(|e| anyhow!("Failed to lookup user wallet: {}", e))?;
    Ok(rows.into_iter().next().map(|r| r.wallet_address))
}

pub async fn execute_market_order(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    side: OrderSide,
    quantity: Decimal,
) -> Result<OrderResponse> {
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    // Signal entry/exit on a bar close — not urgent, so try to earn the maker fee.
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, quantity, true).await
}

pub async fn execute_market_order_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    side: OrderSide,
) -> Result<OrderResponse> {
    execute_market_order_for_bot_symbol(cassandra, user_id, bot_id, None, side, None).await
}

/// Place a market order for a bot, optionally targeting a specific watchlist
/// `symbol_override` instead of the bot's primary `symbol`. Multi-pair bots (the
/// automatic risk distributor) use this to trade whichever pair fired the
/// signal; `None` preserves the legacy "trade the primary symbol" behavior.
///
/// The override is applied by swapping `bot.symbol`, so every downstream step —
/// market data, position sizing (incl. the per-pair risk weight), pre-trade risk
/// checks, order placement and trade recording — operates on the chosen pair
/// uniformly. The full watchlist is retained on the row so the risk distributor
/// can still compute weights across all pairs.
pub async fn execute_market_order_for_bot_symbol(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    symbol_override: Option<String>,
    side: OrderSide,
    quantity_override: Option<Decimal>,
) -> Result<OrderResponse> {
    let (mut bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    if let Some(sym) = symbol_override {
        let sym = sym.trim();
        if !sym.is_empty() && !sym.eq_ignore_ascii_case(&bot.symbol) {
            bot.symbol = sym.to_string();
        }
    }
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    let market_data = broker
        .get_market_data(&venue_symbol)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    // A caller-supplied quantity (the spot signal gate sizes a closing SELL to
    // the exact held position) takes precedence over the risk-based sizing so
    // the round-trip closes cleanly. Falls back to the normal sizing otherwise.
    let quantity = match quantity_override {
        Some(q) if q > Decimal::ZERO => q,
        _ => compute_bot_order_quantity(&bot, &broker, broker_type, side, market_data.price).await?,
    };
    tracing::info!(
        %bot_id,
        %user_id,
        side = ?side,
        symbol = %bot.symbol,
        market_price = %market_data.price,
        computed_quantity = %quantity,
        "execute_market_order_for_bot: computed order quantity — handing off to place_market_order"
    );
    if quantity <= Decimal::ZERO {
        tracing::warn!(
            %bot_id,
            side = ?side,
            computed_quantity = %quantity,
            "execute_market_order_for_bot: computed quantity is zero/negative — order will not produce a fill and nothing will be recorded (check position sizing / balance allocation)"
        );
    }
    // Signal entry/exit on a bar close — not urgent, so try to earn the maker fee.
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, quantity, true).await
}

/// True if the bot currently holds a trend-gate position. Used to reconstruct
/// the in-memory in-cash flag after a process restart (the flag lives only in
/// `EngineState.trend_gate_cash`, so without this a restarted bot would assume
/// cash and re-enter, DOUBLING an existing position). Spot: the base balance is
/// worth more than a $1 dust floor at `ref_price`. Perp/margin: there is a live
/// position for the symbol. Errors propagate so the caller can retry rather than
/// guess.
pub async fn trend_gate_is_holding(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    ref_price: Decimal,
) -> Result<bool> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    if is_spot_broker(broker_type) {
        let (base_asset, _quote) = split_symbol_assets(&bot.symbol);
        let Some(base_asset) = base_asset else {
            return Ok(false);
        };
        let balances = broker
            .get_balances()
            .await
            .map_err(|e| anyhow!("trend-gate holding check: failed to load balances: {e}"))?;
        let base_free = balance_free_for_asset(&balances, &base_asset).unwrap_or(Decimal::ZERO);
        // Dust floor: a sub-$1 residual balance must not suppress a legitimate
        // entry, so it does not count as "holding".
        Ok(base_free * ref_price > Decimal::ONE)
    } else {
        let positions = broker
            .get_positions()
            .await
            .map_err(|e| anyhow!("trend-gate holding check: failed to load positions: {e}"))?;
        Ok(positions
            .iter()
            .any(|p| p.symbol == venue_symbol && p.size > Decimal::ZERO))
    }
}

/// The subset of a bot's pairs (primary `symbol` + `watchlist`) that currently
/// hold a live position (perp: `size > 0`) or a non-dust base balance (spot:
/// worth more than \$1). Used by the risk distributor's `max_concurrent_pairs`
/// gate to decide whether a *new* pair may be opened. Returns the symbols in the
/// bot's own symbol form (matching the engine's keys), de-duplicated.
///
/// One broker round-trip for perps (a single `get_positions`); for spot it reads
/// balances once and then values each candidate symbol with a single market-data
/// call only for the assets that actually carry a balance, so dust doesn't
/// over-count. Errors propagate so the caller can fail closed.
pub async fn held_watchlist_pairs(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
) -> Result<Vec<String>> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;

    let mut symbols: Vec<String> = vec![bot.symbol.clone()];
    if let Some(list) = &bot.watchlist {
        for s in list {
            let s = s.trim();
            if !s.is_empty() && !symbols.iter().any(|u| u.eq_ignore_ascii_case(s)) {
                symbols.push(s.to_string());
            }
        }
    }

    let mut held: Vec<String> = Vec::new();
    if is_spot_broker(broker_type) {
        let balances = broker
            .get_balances()
            .await
            .map_err(|e| anyhow!("held-pairs check: failed to load balances: {e}"))?;
        for sym in &symbols {
            let (base_asset, _quote) = split_symbol_assets(sym);
            let Some(base_asset) = base_asset else { continue };
            let base_free = balance_free_for_asset(&balances, &base_asset).unwrap_or(Decimal::ZERO);
            if base_free <= Decimal::ZERO {
                continue;
            }
            // Value the balance to apply the same $1 dust floor as the trend gate.
            let venue = crate::brokers::canonical_broker_symbol(broker_type, sym);
            match broker.get_market_data(&venue).await {
                Ok(md) if base_free * md.price > Decimal::ONE => held.push(sym.clone()),
                Ok(_) => {}
                Err(e) => {
                    // Can't value it — count it as held (conservative for a cap).
                    tracing::debug!(symbol = %sym, error = %e, "held-pairs: price fetch failed; counting balance as held");
                    held.push(sym.clone());
                }
            }
        }
    } else {
        let positions = broker
            .get_positions()
            .await
            .map_err(|e| anyhow!("held-pairs check: failed to load positions: {e}"))?;
        for sym in &symbols {
            let venue = crate::brokers::canonical_broker_symbol(broker_type, sym);
            if positions
                .iter()
                .any(|p| p.symbol == venue && p.size > Decimal::ZERO)
            {
                held.push(sym.clone());
            }
        }
    }
    Ok(held)
}

/// Exit to cash: market-SELL the entire free base balance (spot) or flatten the
/// open perp position (leveraged/margin) for the bot's symbol. Used by the
/// slow-trend gate (`indicator_config.trend_filter_ma_bars`) when price closes
/// below the trend MA. Returns `Ok(None)` when there's nothing to exit (already
/// flat) so the caller can mark itself in-cash without churning failed orders.
/// The engine calls this once per above→below transition, never every bar.
pub async fn execute_full_exit_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
) -> Result<Option<OrderResponse>> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    if !is_spot_broker(broker_type) {
        // Leveraged/perp trend-gate bot: "exit to cash" means flattening the
        // open perp position. Previously this returned Ok(None) — a silent
        // no-op — so the engine marked itself in-cash while the leveraged long
        // stayed open forever. flatten_perp_for_symbol is idempotent (Ok(None)
        // when already flat) and records a FAILED row on close failure.
        return flatten_perp_for_symbol(cassandra, user_id, bot_id, &bot.symbol).await;
    }
    let (base_asset, _quote) = split_symbol_assets(&bot.symbol);
    let Some(base_asset) = base_asset else { return Ok(None) };
    let balances = broker
        .get_balances()
        .await
        .map_err(|e| anyhow!("trend-gate exit: failed to load balances: {e}"))?;
    let base_free = balance_free_for_asset(&balances, &base_asset).unwrap_or(Decimal::ZERO);
    if base_free <= Decimal::ZERO {
        return Ok(None); // already flat — nothing to sell
    }
    tracing::info!(
        %bot_id, %user_id, symbol = %bot.symbol, base_free = %base_free,
        "trend-gate exit: price below trend MA — selling full base balance to cash"
    );
    // Full exit: fill now, taker.
    place_market_order(cassandra, user_id, bot_id, bot, broker, OrderSide::Sell, base_free, false)
        .await
        .map(Some)
}

// ── Drawdown-breaker attribution ────────────────────────────────────────────

/// The exchange-account scope a LIVE bot trades on (`None` for paper bots —
/// they have no real account to value).
fn bot_account_scope(bot: &BotExecRow) -> Option<Uuid> {
    if bot.simulation_mode {
        return None;
    }
    Some(crate::risk::account_scope_id(
        bot.user_id,
        &bot.broker,
        bot.credential_id,
        bot.api_key_encrypted.as_deref(),
    ))
}

/// Every symbol a bot may hold: its primary symbol plus its watchlist.
fn bot_symbols(bot: &BotExecRow) -> Vec<String> {
    let mut out = vec![bot.symbol.clone()];
    for s in bot.watchlist.iter().flatten() {
        if !out.iter().any(|o| symbols_match(o, s)) {
            out.push(s.clone());
        }
    }
    out
}

/// Does a venue-reported position symbol refer to this bot symbol? Tolerates
/// separators (`BTC-USDT` vs `BTCUSDT`) and venues that address perps by coin
/// (Hyperliquid reports positions as `BTC-USDC` but orders by `BTC`).
fn position_matches_symbol(position_symbol: &str, venue_symbol: &str, bot_symbol: &str) -> bool {
    if symbols_match(position_symbol, venue_symbol) || symbols_match(position_symbol, bot_symbol) {
        return true;
    }
    // Coin-addressed venue symbol (no quote): compare base assets.
    if crate::brokers::symbols::split_symbol(venue_symbol).is_none() {
        if let Some((base, _)) = crate::brokers::symbols::split_symbol(position_symbol) {
            return symbols_match(&base, venue_symbol);
        }
    }
    false
}

/// Cumulative realized PnL the bot has booked (`bot_performance_metrics`).
async fn bot_realized_pnl(cassandra: &CassandraClient, bot_id: Uuid) -> Result<Decimal> {
    use rust_decimal::prelude::FromPrimitive;
    #[derive(DeserializeRow)]
    struct Row {
        total_profit_loss: Option<f64>,
    }
    let rows: Vec<Row> = cassandra
        .execute_typed(
            "SELECT total_profit_loss FROM bot_performance_metrics WHERE bot_id = ?",
            (bot_id,),
            Consistency::One,
        )
        .await
        .map_err(|e| anyhow!("bot realized pnl: {e}"))?;
    Ok(rows
        .first()
        .and_then(|r| r.total_profit_loss)
        .and_then(Decimal::from_f64)
        .unwrap_or(Decimal::ZERO))
}

/// The bot's own mark-to-market PnL: booked realized PnL plus the unrealized
/// PnL on what IT holds — never the rest of the shared account.
///   * live perp bots: Σ venue `unrealized_pnl` of positions on the bot's symbols
///   * spot (and paper) bots: open FIFO lots from the bot's own fills, marked
///     at the current price (`trading_history` has no symbol column, so lots are
///     marked at the primary symbol's price)
async fn bot_mark_pnl(
    cassandra: &CassandraClient,
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    account: Option<&crate::risk::AccountSnapshot>,
) -> Result<Decimal> {
    let realized = bot_realized_pnl(cassandra, bot.bot_id).await?;
    let broker_type = broker.get_type();

    if !is_spot_broker(broker_type) && !bot.simulation_mode {
        let account = account.ok_or_else(|| anyhow!("perp bot mark-to-market needs an account snapshot"))?;
        let symbols = bot_symbols(bot);
        let unrealized: Decimal = account
            .positions
            .iter()
            .filter(|p| {
                symbols.iter().any(|s| {
                    position_matches_symbol(&p.symbol, &crate::brokers::canonical_broker_symbol(broker_type, s), s)
                })
            })
            .map(|p| p.unrealized_pnl)
            .sum();
        return Ok(realized + unrealized);
    }

    let lots = match crate::trading::trade_recording::load_open_cost_basis_lots(cassandra, bot.bot_id).await {
        Ok(l) => l,
        // An over-sold history (opening fills predate recording) can't be
        // matched; treat as flat rather than invent a position.
        Err(e) => {
            tracing::debug!(bot_id = %bot.bot_id, error = %e, "bot mark-to-market: cost basis unavailable, treating as flat");
            Vec::new()
        }
    };
    let qty: Decimal = lots.iter().map(|l| l.remaining_quantity).sum();
    if qty <= Decimal::ZERO {
        return Ok(realized);
    }
    let cost: Decimal = lots.iter().map(|l| l.remaining_cost).sum();
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker_type, &bot.symbol);
    let mark = broker
        .get_market_data(&venue_symbol)
        .await
        .map_err(|e| anyhow!("bot mark-to-market: price for {venue_symbol} unavailable: {e}"))?
        .price;
    if mark <= Decimal::ZERO {
        return Err(anyhow!("bot mark-to-market: non-positive price for {venue_symbol}"));
    }
    Ok(realized + qty * mark - cost)
}

/// Capital a bot's drawdown is measured against, used only on its first
/// observation (then frozen in `risk_equity_state.capital_base`):
/// the Fund-tier AUM cap → the paper bankroll → `balance_allocation_pct` of the
/// account → the whole account.
fn bot_capital_base_candidate(bot: &BotExecRow, account: Option<&crate::risk::AccountSnapshot>) -> Option<Decimal> {
    use rust_decimal::prelude::FromPrimitive;
    if let Some(cap) = sizing_equity_cap(bot) {
        return Some(cap);
    }
    if bot.simulation_mode {
        return Decimal::from_f64(PAPER_BANKROLL_USD);
    }
    let equity = account.map(|a| a.valuation.equity).filter(|e| *e > Decimal::ZERO)?;
    let pct = bot
        .balance_allocation_pct
        .clone()
        .and_then(|d| from_cassandra_decimal(d).ok())
        .filter(|p| *p > Decimal::ZERO && *p <= Decimal::ONE);
    Some(pct.map(|p| equity * p).unwrap_or(equity))
}

/// Feed the drawdown breakers for one bot: its own PnL curve, and (live bots)
/// the exchange account it trades on. Shared by the order path and the idle
/// risk monitor so both measure the same thing.
async fn evaluate_bot_breakers(
    risk_service: &RiskService,
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    account: Option<&crate::risk::AccountSnapshot>,
    thresholds: &crate::risk::BreakerThresholds,
) -> Result<Vec<crate::risk::EquityEvaluation>> {
    let cassandra = risk_service.cassandra();
    let account_scope = bot_account_scope(bot);
    let mut out = Vec::with_capacity(2);

    if let (Some(acct_id), Some(acct)) = (account_scope, account) {
        out.push(
            risk_service
                .evaluate_account_equity(bot.user_id, acct_id, acct.valuation.equity, thresholds)
                .await?,
        );
    } else if account_scope.is_some() {
        return Err(anyhow!("live bot breaker evaluation needs an account snapshot"));
    }

    let pnl = bot_mark_pnl(cassandra, bot, broker, account).await?;
    let base = bot_capital_base_candidate(bot, account).unwrap_or(Decimal::ZERO);
    out.push(
        risk_service
            .evaluate_bot_equity(bot.user_id, bot.bot_id, account_scope, pnl, base, thresholds)
            .await?,
    );
    Ok(out)
}

/// Idle-time drawdown-breaker check for one bot (the risk-monitor worker's unit
/// of work). Resolves the bot's effective breaker thresholds; if none are set,
/// returns immediately without touching the network. Otherwise it values the
/// bot's exchange account and the bot's own PnL, feeds both curves to the
/// tiered breakers, and — while a halt window is in force and the scope's
/// `breaker_action` is `auto_liquidate` — flattens the bot's positions. This
/// is what catches a drawdown when the strategy has stopped trading and the
/// order path is therefore never exercised.
pub async fn run_breaker_check_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
) -> Result<()> {
    let risk_service = RiskService::new(cassandra.clone());
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let effective = risk_service
        .effective_limits_for_bot(bot.org_id, user_id, Some(bot_id), bot.strategy_id)
        .await?;
    let thresholds = breaker_thresholds_from(&effective);
    if thresholds.is_empty() {
        return Ok(());
    }
    let account = if bot.simulation_mode { None } else { Some(crate::risk::poll_account(&broker).await?) };
    let evals = evaluate_bot_breakers(&risk_service, &bot, &broker, account.as_ref(), &thresholds).await?;

    let auto_liquidate =
        effective.breaker_action.as_deref() == Some(crate::risk::BREAKER_ACTION_AUTO_LIQUIDATE);
    if let Some(halt) = evals.iter().find(|e| e.halted) {
        if auto_liquidate {
            tracing::warn!(%bot_id, reason = ?halt.outcome.reason,
                "risk monitor: breaker halt with auto_liquidate — flattening bot positions");
            liquidate_bot_positions(cassandra, user_id, bot_id).await?;
        }
    }
    Ok(())
}

/// Flatten everything a bot holds, for the breaker's `auto_liquidate` action.
///
/// * Perp venues: closes the open position on EVERY bot symbol (primary +
///   watchlist), both long and short, matching venue position symbols
///   tolerantly (see [`position_matches_symbol`]).
/// * Spot venues: sells, per symbol, the bot's own recorded open quantity
///   capped at the free base balance — not the whole account's balance of that
///   asset, which may belong to other bots or to the user. A multi-pair spot
///   bot's fills can't be split by symbol, so for those the free balance of
///   each pair is sold (logged).
///
/// Every symbol is attempted; failures are collected and returned together so
/// one bad leg can't leave the rest open. Idempotent: a flat bot is a no-op,
/// and the monitor retries on its next pass while the halt stands.
pub async fn liquidate_bot_positions(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
) -> Result<Vec<OrderResponse>> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let symbols = bot_symbols(&bot);
    let mut filled = Vec::new();
    let mut errors = Vec::new();

    if !is_spot_broker(broker_type) {
        for symbol in &symbols {
            match flatten_perp_for_symbol(cassandra, user_id, bot_id, symbol).await {
                Ok(Some(resp)) => filled.push(resp),
                Ok(None) => {}
                Err(e) => errors.push(format!("{symbol}: {e}")),
            }
        }
    } else {
        let own_qty = crate::trading::trade_recording::net_open_position_quantity(cassandra, bot_id)
            .await
            .unwrap_or(Decimal::ZERO);
        let balances = if bot.simulation_mode {
            Vec::new()
        } else {
            broker
                .get_balances()
                .await
                .map_err(|e| anyhow!("liquidation: failed to load balances: {e}"))?
        };
        let multi_pair = symbols.len() > 1;
        if multi_pair {
            tracing::warn!(%bot_id, ?symbols,
                "liquidation: multi-pair spot bot — fills can't be split by symbol, selling each pair's free balance");
        }
        for symbol in &symbols {
            let (base_asset, _) = split_symbol_assets(symbol);
            let Some(base_asset) = base_asset else { continue };
            let qty = if bot.simulation_mode {
                if multi_pair { Decimal::ZERO } else { own_qty }
            } else {
                let free = balance_free_for_asset(&balances, &base_asset).unwrap_or(Decimal::ZERO);
                if multi_pair { free } else { free.min(own_qty) }
            };
            if qty <= Decimal::ZERO {
                continue;
            }
            let mut leg = bot.clone();
            leg.symbol = symbol.clone();
            match place_market_order(cassandra, user_id, bot_id, leg, broker.clone(), OrderSide::Sell, qty, false).await {
                Ok(resp) => filled.push(resp),
                Err(e) => errors.push(format!("{symbol}: {e}")),
            }
        }
    }

    if errors.is_empty() {
        Ok(filled)
    } else {
        tracing::error!(%bot_id, ?errors, "liquidation: one or more legs FAILED — exposure may remain open");
        Err(anyhow!("liquidation incomplete: {}", errors.join("; ")))
    }
}

// ── Live protective exit (stop-loss / take-profit / trailing / partial / …) ──

/// Live order placement for protective exits is gated behind this flag, exactly
/// like the other money-moving strategies here. Simulation bots always paper.
fn stop_loss_live_enabled() -> bool {
    std::env::var("STOP_LOSS_LIVE_ENABLED")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn exec_pg_pool() -> Result<sqlx::PgPool> {
    let database_url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/agontrade".to_string());
    crate::database::create_pool_disabled(&database_url)
}

/// Parse a bot's protective-exit config off its `indicator_config` JSON.
/// Returns `None` unless it is present, enabled, and carries at least one
/// trigger — so bots without it never pay for the position poll.
fn parse_protective_exit(bot: &BotExecRow) -> Option<crate::trading::protective_exit::ProtectiveExitConfig> {
    let raw = bot.indicator_config.as_ref()?;
    let v: serde_json::Value = serde_json::from_str(raw).ok()?;
    let cfg: crate::trading::protective_exit::ProtectiveExitConfig =
        serde_json::from_value(v.get("protective_exit")?.clone()).ok()?;
    (cfg.enabled && cfg.has_any_trigger()).then_some(cfg)
}

/// Loose symbol match tolerant of separators (`BTC-USDT` vs `BTCUSDT`).
fn symbols_match(a: &str, b: &str) -> bool {
    let norm = |s: &str| s.chars().filter(|c| c.is_ascii_alphanumeric()).collect::<String>().to_ascii_uppercase();
    norm(a) == norm(b)
}

/// Read the bot's current open position as `(side, quantity, entry_price)`.
/// Spot: the free base balance, always Long, no venue entry price (the caller
/// seeds entry from the current price on first sight). Perp: the matching
/// position's signed size + venue entry price.
async fn read_open_position(
    broker: &Arc<dyn Broker>,
    broker_type: BrokerType,
    bot: &BotExecRow,
) -> Result<(crate::trading::protective_exit::ExitSide, Decimal, Option<Decimal>)> {
    use crate::trading::protective_exit::ExitSide;
    if is_spot_broker(broker_type) {
        let (base_asset, _quote) = split_symbol_assets(&bot.symbol);
        let Some(base_asset) = base_asset else { return Ok((ExitSide::Long, Decimal::ZERO, None)) };
        let balances = broker.get_balances().await.map_err(|e| anyhow!("protective exit: balances: {e}"))?;
        let qty = balance_free_for_asset(&balances, &base_asset).unwrap_or(Decimal::ZERO);
        Ok((ExitSide::Long, qty, None))
    } else {
        let positions = broker.get_positions().await.map_err(|e| anyhow!("protective exit: positions: {e}"))?;
        for p in &positions {
            if symbols_match(&p.symbol, &bot.symbol) && p.size != Decimal::ZERO {
                let side = if p.size < Decimal::ZERO { ExitSide::Short } else { ExitSide::Long };
                let qty = if p.size < Decimal::ZERO { -p.size } else { p.size };
                let entry = (p.entry_price > Decimal::ZERO).then_some(p.entry_price);
                return Ok((side, qty, entry));
            }
        }
        Ok((ExitSide::Long, Decimal::ZERO, None))
    }
}

/// Evaluate the protective-exit triggers for one bot and act on any exit.
///
/// Called both from the engine's per-bar tick (`advance_bar = true`, so the
/// time-stop bar counter advances) and from the stop-loss monitor worker
/// (`advance_bar = false`). Returns `true` when it closed (or paper-closed)
/// something. A no-op when the bot has no protective-exit config or is flat.
pub async fn run_protective_exit_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    price_hint: Option<Decimal>,
    advance_bar: bool,
) -> Result<bool> {
    use crate::trading::protective_exit as pe;
    use rust_decimal::prelude::ToPrimitive;

    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    // Never run the generic protective-exit engine on a strategy that manages its
    // own positions/exits — it would flatten a leg out from under the strategy's
    // own tracking and fight its drawdown logic (e.g. Funding Fade + OFI).
    if is_self_managed_strategy(&bot) {
        return Ok(false);
    }
    let Some(cfg) = parse_protective_exit(&bot) else { return Ok(false) };
    let pool = exec_pg_pool()?;

    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    let current_price = match price_hint {
        Some(p) if p > Decimal::ZERO => p,
        _ => broker
            .get_market_data(&venue_symbol)
            .await
            .map(|m| m.price)
            .unwrap_or(Decimal::ZERO),
    };
    if current_price <= Decimal::ZERO {
        return Ok(false);
    }

    let (side, qty, entry_hint) = read_open_position(&broker, broker_type, &bot).await?;
    if qty <= Decimal::ZERO {
        // Flat → clear any stale state so the next entry starts a fresh stop.
        let _ = pe::delete_exit_state(&pool, user_id, bot_id, &bot.symbol).await;
        return Ok(false);
    }

    let cur_f = current_price.to_f64().unwrap_or(0.0);
    let now_ms = chrono::Utc::now().timestamp_millis();
    let existing = pe::load_exit_state(&pool, user_id, bot_id, &bot.symbol).await.ok().flatten();
    let mut bars_held = pe::load_bars_held(&pool, user_id, bot_id, &bot.symbol).await;
    let state = existing.unwrap_or_else(|| {
        let entry = entry_hint.and_then(|d| d.to_f64()).filter(|v| *v > 0.0).unwrap_or(cur_f);
        pe::ExitState::opened(entry, now_ms)
    });
    if advance_bar {
        bars_held = bars_held.saturating_add(1);
    }
    let age_secs = ((now_ms - state.entry_time_ms).max(0) / 1000) as u64;

    let eval = pe::evaluate(&cfg, side, cur_f, &state, bars_held, age_secs);
    let _ = pe::save_exit_state(&pool, user_id, bot_id, &bot.symbol, side, &eval.state, bars_held).await;

    match eval.action {
        pe::ExitAction::Hold => Ok(false),
        pe::ExitAction::Close { fraction, reason } => {
            let fraction_dec = Decimal::from_f64_retain(fraction).unwrap_or(Decimal::ONE);
            execute_protective_exit(
                cassandra, &pool, user_id, bot_id, &bot, &broker, broker_type, qty, fraction_dec, &reason,
            )
            .await?;
            Ok(true)
        }
    }
}

/// Close all-or-part of a bot's position for a protective-exit trigger.
/// Paper-gated: a real (non-simulation) bot only places live orders when
/// `STOP_LOSS_LIVE_ENABLED` is set — otherwise the intended exit is logged and
/// recorded as a `protective_exit`/`paper` lifecycle event, nothing is sent.
#[allow(clippy::too_many_arguments)]
async fn execute_protective_exit(
    cassandra: &Arc<CassandraClient>,
    pool: &sqlx::PgPool,
    user_id: Uuid,
    bot_id: Uuid,
    bot: &BotExecRow,
    broker: &Arc<dyn Broker>,
    broker_type: BrokerType,
    position_qty: Decimal,
    fraction: Decimal,
    reason: &str,
) -> Result<()> {
    use crate::trading::protective_exit as pe;

    let live_ok = bot.simulation_mode || stop_loss_live_enabled();
    if !live_ok {
        tracing::info!(%bot_id, %reason, %fraction,
            "protective exit (PAPER): would close position but STOP_LOSS_LIVE_ENABLED is off — no live order placed");
        let lifecycle = OrderLifecycleService::new();
        let _ = lifecycle
            .record_event(
                user_id,
                bot.org_id,
                "protective_exit",
                "paper",
                Some(reason),
                json!({ "bot_id": bot_id.to_string(), "symbol": bot.symbol, "fraction": fraction.to_string() }),
            )
            .await;
        // A full paper-exit still clears the state so the paper position is
        // considered closed for the stop's bookkeeping.
        if fraction >= Decimal::ONE {
            let _ = pe::delete_exit_state(pool, user_id, bot_id, &bot.symbol).await;
        }
        return Ok(());
    }

    let full = fraction >= Decimal::ONE;
    // Perp partials are not yet supported by a reduce-only primitive here, so a
    // partial on a perp is rounded UP to a full flatten (never leaves a
    // mis-tracked residual). Spot partials sell exactly the fraction.
    if full || !is_spot_broker(broker_type) {
        if !full {
            tracing::warn!(%bot_id, %reason,
                "protective exit: perp partial not supported — flattening the whole position instead");
        }
        tracing::info!(%bot_id, %reason, "protective exit: full close");
        execute_full_exit_for_bot(cassandra, user_id, bot_id).await?;
        let _ = pe::delete_exit_state(pool, user_id, bot_id, &bot.symbol).await;
        return Ok(());
    }

    // Spot partial: sell `fraction` of the held base quantity.
    let qty_to_close = position_qty * fraction;
    if qty_to_close <= Decimal::ZERO {
        return Ok(());
    }
    tracing::info!(%bot_id, %reason, %qty_to_close, "protective exit: partial spot close");
    // Protective exit (stop / take-profit): fill now, taker.
    place_market_order(cassandra, user_id, bot_id, bot.clone(), broker.clone(), OrderSide::Sell, qty_to_close, false).await?;
    Ok(())
}

/// Agon risk desk, levels 4–5: close `fraction` of one bot's open position.
///
/// Reuses the protective-exit close path, so the same paper gate applies: a
/// live bot only sends an order when `STOP_LOSS_LIVE_ENABLED` is set. Callers
/// (the desk's reducer) must already have checked the readiness unlock and the
/// user's own opt-in. Returns a short outcome for the reducer's ledger.
///
/// Skipped, never approximated:
/// * self-managed strategies (funding fade, cash-carry, grid, market making):
///   two-leg or inventory-managed, and closing one leg alone adds directional
///   risk;
/// * a partial reduction on a perp: the protective path would round it up to a
///   full flatten, which is a stronger action than the one granted.
pub async fn run_agon_reduction_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    fraction: Decimal,
    reason: &str,
) -> Result<String> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    if is_self_managed_strategy(&bot) {
        return Ok("skipped: self-managed strategy (multi-leg or own risk logic)".into());
    }
    let full = fraction >= Decimal::ONE;
    if !full && !is_spot_broker(broker_type) {
        return Ok("skipped: partial reduction on a perp is not supported".into());
    }
    let (_side, qty, _) = read_open_position(&broker, broker_type, &bot).await?;
    if qty <= Decimal::ZERO {
        return Ok("flat: nothing to close".into());
    }
    let pool = exec_pg_pool()?;
    execute_protective_exit(cassandra, &pool, user_id, bot_id, &bot, &broker, broker_type, qty, fraction.min(Decimal::ONE), reason)
        .await?;
    Ok(if bot.simulation_mode {
        "paper bot: simulated close".into()
    } else if stop_loss_live_enabled() {
        "live: close order sent".into()
    } else {
        "paper: STOP_LOSS_LIVE_ENABLED is off, no live order".into()
    })
}

/// Rebalance a SPOT bot to hold `target_weight` (0..1) of its account equity in
/// the base asset, trading ONLY the delta vs current holdings. This is the
/// "Balanced Shield" primitive: the trend gate targets a full position above the
/// trend and a partial one (e.g. 50%) below it, rather than all-or-nothing. Skips
/// deltas inside a 2%-of-equity (min $5) band to avoid fee churn / min-notional
/// rejects. Spot-only; returns `Ok(None)` when no trade is needed. Called only on
/// trend crossings, so turnover stays low.
///
/// Starting paper cash for a SIMULATION trend-gate bot. Real bots read their
/// venue balance; paper bots have no account, so they rebalance against this
/// fixed virtual bankroll (and the position they've built up in their own
/// recorded synthetic fills).
pub const PAPER_BANKROLL_USD: f64 = 10_000.0;

/// Reconstruct a paper bot's spot holdings — `(base_free, quote_free)` — from
/// its recorded synthetic fills in `trading_history`, starting from a fixed
/// quote bankroll. FAILED rows are skipped (they never filled). This lets the
/// equity-driven rebalance produce real (paper) trades for simulation Drawdown /
/// Balanced Shield bots instead of bailing on a zero balance.
async fn simulated_spot_holdings(
    cassandra: &Arc<CassandraClient>,
    bot_id: Uuid,
) -> Result<(f64, f64)> {
    #[derive(DeserializeRow)]
    struct SimFillRow {
        order_type: String,
        quantity: CqlDecimal,
        total_amount: CqlDecimal,
        status: Option<String>,
    }
    let query = "SELECT order_type, quantity, total_amount, status \
                 FROM trading_history WHERE bot_id = ? LIMIT ?";
    let rows: Vec<SimFillRow> = cassandra
        .execute_typed(query, (bot_id, 5000_i32), Consistency::Quorum)
        .await
        .map_err(|e| anyhow!("simulated holdings: {e}"))?;
    let to_f = |d: CqlDecimal| from_cassandra_decimal(d).map(|v| v.to_string().parse::<f64>().unwrap_or(0.0)).unwrap_or(0.0);
    let mut base = 0.0_f64;
    let mut quote = PAPER_BANKROLL_USD;
    for r in rows {
        if crate::trading::trade_recording::is_failed_status(r.status.as_deref()) {
            continue;
        }
        let qty = to_f(r.quantity);
        let amt = to_f(r.total_amount);
        if r.order_type.eq_ignore_ascii_case("BUY") {
            base += qty;
            quote -= amt;
        } else if r.order_type.eq_ignore_ascii_case("SELL") {
            base -= qty;
            quote += amt;
        }
    }
    Ok((base.max(0.0), quote.max(0.0)))
}

pub async fn rebalance_to_target_weight_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    target_weight: f64,
) -> Result<Option<OrderResponse>> {
    rebalance_to_target_weight_limited(cassandra, user_id, bot_id, target_weight, true).await
}

/// [`rebalance_to_target_weight_for_bot`], optionally only allowed to reduce
/// exposure (used while an entry hold is in force: sells still go through,
/// buys wait without filling the history with refused orders).
pub async fn rebalance_to_target_weight_limited(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    target_weight: f64,
    allow_increase: bool,
) -> Result<Option<OrderResponse>> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    if !is_spot_broker(broker_type) {
        return Ok(None);
    }
    let tw = target_weight.clamp(0.0, 1.0);
    let (base_asset, quote_asset) = split_symbol_assets(&bot.symbol);
    let Some(base_asset) = base_asset else { return Ok(None) };
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    let price = broker
        .get_market_data(&venue_symbol)
        .await
        .map_err(|e| anyhow!("rebalance: market data failed: {e}"))?
        .price;
    let price_f = price.to_string().parse::<f64>().unwrap_or(0.0);
    if !(price_f > 0.0) {
        return Ok(None);
    }
    // Spot exposure (base) + cash (quote). In SIMULATION there's no real account
    // to read, so a paper bot would compute equity = 0 and never trade (the
    // exact "no history" symptom for paper Drawdown/Balanced Shield bots).
    // Reconstruct a virtual portfolio from the bot's own recorded synthetic
    // fills against a fixed paper bankroll instead. LIVE bots (incl. testnet)
    // read the real venue balances.
    let (base_free, quote_free) = if bot.simulation_mode {
        simulated_spot_holdings(cassandra, bot_id).await?
    } else {
        let balances = broker
            .get_balances()
            .await
            .map_err(|e| anyhow!("rebalance: balances failed: {e}"))?;
        let to_f =
            |d: Option<Decimal>| d.map(|v| v.to_string().parse::<f64>().unwrap_or(0.0)).unwrap_or(0.0);
        let base_free = to_f(balance_free_for_asset(&balances, &base_asset));
        let quote_free =
            to_f(quote_asset.as_deref().and_then(|q| balance_free_for_asset(&balances, q)));
        (base_free, quote_free)
    };
    let base_val = base_free * price_f;
    let equity = base_val + quote_free;
    if equity <= 0.0 {
        return Ok(None);
    }
    let delta_val = tw * equity - base_val;
    let band = (equity * 0.02).max(5.0);
    if delta_val.abs() < band {
        return Ok(None); // already within band — no churn
    }
    if delta_val > 0.0 && !allow_increase {
        return Ok(None); // an entry hold is in force: no buying for now
    }
    let (side, qty_f) = if delta_val > 0.0 {
        (OrderSide::Buy, (delta_val.min(quote_free * 0.99)) / price_f)
    } else {
        (OrderSide::Sell, ((-delta_val) / price_f).min(base_free))
    };
    let qty = Decimal::from_f64_retain(qty_f).unwrap_or(Decimal::ZERO);
    if qty <= Decimal::ZERO {
        return Ok(None);
    }
    tracing::info!(
        %bot_id, %user_id, symbol = %bot.symbol, target_weight = tw, side = ?side, qty = %qty,
        "trend-gate rebalance: moving toward target exposure"
    );
    // Rebalance toward a target weight: not urgent, maker first.
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, qty, true)
        .await
        .map(Some)
}

/// Outcome of re-querying the venue for a pending order whose local
/// settle/record never completed (crash, restart, or a settle-stage error).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileOutcome {
    /// The order had filled on the venue — the fill has now been recorded.
    Filled,
    /// The order is terminal-not-filled (rejected/canceled/expired) — a FAILED
    /// row was recorded. Carries a short reason.
    Failed(String),
    /// The venue couldn't be reached / the bot/broker couldn't be loaded right
    /// now. Leave the row pending and try again next tick.
    StillPending,
}

/// Re-query the venue for the true outcome of a pending order and reconcile the
/// books accordingly. This is the crash-recovery half of the in-flight order
/// ledger: a genuine fill that we never got to record is recovered here (so PnL
/// and counters stay honest), and an order that died on the venue is recorded
/// as FAILED. A still-resting market order past its grace window is canceled to
/// avoid leaking a resting order. Transient errors return `StillPending` so the
/// worker retries; the worker caps attempts to avoid hammering dead rows.
pub async fn reconcile_pending_order(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    org_id: Option<Uuid>,
    venue_symbol: &str,
    venue_order_id: &str,
    client_order_id: Option<&str>,
    side_str: &str,
    quantity: Decimal,
) -> ReconcileOutcome {
    let side = if side_str.eq_ignore_ascii_case("sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };

    let (bot, _broker_type, broker) = match load_bot_and_broker(cassandra, user_id, bot_id).await {
        Ok(triple) => triple,
        Err(err) => {
            tracing::warn!(%bot_id, error = %err, "reconcile_pending_order: cannot load bot/broker yet");
            return ReconcileOutcome::StillPending;
        }
    };

    // Prefer the venue order id; fall back to the client id when the submit ACK
    // was lost so we never recorded a venue id. If we have neither, there is
    // nothing to query — leave it pending for a manual check.
    let lookup = if !venue_order_id.is_empty() {
        broker.get_order(venue_symbol, venue_order_id).await
    } else if let Some(cid) = client_order_id.filter(|c| !c.is_empty()) {
        broker.get_order_by_client_id(venue_symbol, cid).await
    } else {
        tracing::warn!(%bot_id, "reconcile_pending_order: row has neither venue nor client order id — leaving pending");
        return ReconcileOutcome::StillPending;
    };
    let resp = match lookup {
        Ok(resp) => resp,
        Err(err) => {
            tracing::warn!(
                %bot_id,
                venue_order_id,
                error = %err,
                "reconcile_pending_order: venue lookup failed — will retry"
            );
            return ReconcileOutcome::StillPending;
        }
    };

    match resp.status {
        OrderStatus::Filled | OrderStatus::PartiallyFilled if resp.filled_quantity > Decimal::ZERO => {
            // A still-`PartiallyFilled` order past the grace window has a LIVE
            // remainder resting on the venue. Recording the fill and resolving
            // the row (as the old code did) would orphan that remainder — it
            // stays on the book, untracked, and can fill later against a
            // position the bot believes is closed. Cancel the remainder first;
            // record only the confirmed fill afterward.
            if matches!(resp.status, OrderStatus::PartiallyFilled) {
                let cancel_id = if venue_order_id.is_empty() { resp.id.as_str() } else { venue_order_id };
                if cancel_id.is_empty() {
                    tracing::warn!(%bot_id, "reconcile_pending_order: partial fill with no venue id to cancel remainder — manual cleanup");
                } else if let Err(err) = broker.cancel_order(venue_symbol, cancel_id).await {
                    tracing::warn!(%bot_id, cancel_id, error = %err,
                        "reconcile_pending_order: failed to cancel partial-fill remainder — manual venue cleanup may be needed");
                }
            }
            tracing::warn!(
                %bot_id,
                venue_order_id,
                filled_quantity = %resp.filled_quantity,
                "reconcile_pending_order: recovered an UNRECORDED fill — recording now"
            );
            record_filled_trade(
                cassandra,
                user_id,
                org_id,
                bot_id,
                broker.get_type(),
                bot.chain.as_deref(),
                &resp,
            )
            .await;
            ReconcileOutcome::Filled
        }
        OrderStatus::Rejected | OrderStatus::Canceled | OrderStatus::Expired => {
            let reason = format!("reconciliation: venue status {:?}", resp.status);
            let _ = crate::trading::trade_recording::record_failed_trade(
                cassandra,
                bot_id,
                side,
                quantity,
                Decimal::ZERO,
                &reason,
            )
            .await;
            ReconcileOutcome::Failed(reason)
        }
        // Still New (or a zero-fill partial) past the grace window: anomalous
        // for a market order. Cancel to avoid leaking a resting order, then
        // record the attempt as failed.
        _ => {
            // When the row was recovered via client id the param is empty — use
            // the venue id the lookup returned so the cancel can target the order.
            let cancel_id = if venue_order_id.is_empty() { resp.id.as_str() } else { venue_order_id };
            if cancel_id.is_empty() {
                tracing::warn!(%bot_id, "reconcile_pending_order: stuck order has no venue id to cancel — manual cleanup");
            } else if let Err(err) = broker.cancel_order(venue_symbol, cancel_id).await {
                tracing::warn!(
                    %bot_id,
                    cancel_id,
                    error = %err,
                    "reconcile_pending_order: cancel of stuck order failed — manual venue cleanup may be needed"
                );
            }
            let reason = "reconciliation: stuck unfilled past grace window, canceled".to_string();
            let _ = crate::trading::trade_recording::record_failed_trade(
                cassandra,
                bot_id,
                side,
                quantity,
                Decimal::ZERO,
                &reason,
            )
            .await;
            ReconcileOutcome::Failed(reason)
        }
    }
}

/// Place a limit order for a bot at a specific price and quantity. Used by the grid runner,
/// which already knows the exact level price + base quantity it wants to deploy. Goes through
/// the same risk + simulation + lifecycle path as market orders.
pub async fn place_limit_order_for_bot(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot_id: Uuid,
    side: OrderSide,
    price: Decimal,
    quantity: Decimal,
) -> Result<OrderResponse> {
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;

    let risk_service = RiskService::new(Arc::new(cassandra.clone()));
    let effective_limits = risk_service
        .effective_limits_for_bot(bot.org_id, user_id, Some(bot_id), bot.strategy_id)
        .await?;

    // Drawdown "reduce" tier: grid / market-making are self-managed and size
    // their ladders themselves, so the generic reduce multiplier is NOT applied
    // (it would fight the strategy's own inventory math). Exempt here.
    let quantity = if matches!(side, OrderSide::Buy) && !is_self_managed_strategy(&bot) {
        // An Agon risk-desk hold refuses the entry with its own reason
        // (instead of shrinking it to zero and failing on lot size).
        let agon_mult = match crate::risk::agon_overlay::entry_verdict(user_id, &bot.broker, &bot.symbol).await {
            crate::risk::agon_overlay::AgonVerdict::Block { reason } => {
                record_risk_reject(user_id, bot.org_id, bot_id, &bot.symbol, "pre_trade_agon", &reason).await;
                return Err(anyhow!("Risk check failed: {}", reason));
            }
            crate::risk::agon_overlay::AgonVerdict::Scale { mult, .. } => mult,
            crate::risk::agon_overlay::AgonVerdict::Pass => Decimal::ONE,
        };
        let mult = breaker_reduce_multiplier(&risk_service, &effective_limits, user_id, bot_id)
            .await
            .min(agon_mult);
        if mult < Decimal::ONE {
            let scaled = quantity * mult;
            tracing::info!(%bot_id, original = %quantity, %mult, scaled = %scaled,
                "risk breaker / agon desk: reduce tier active — scaling resting limit entry down");
            scaled
        } else {
            quantity
        }
    } else {
        quantity
    };

    let notional = quantity * price;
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
            tracing::warn!(%bot_id, %reason, "pre-trade risk check DENIED — no trade executed, no trading_history row written");
            let lifecycle = OrderLifecycleService::new();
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

    // Same cross-bot aggregate exposure gate as the market-order path. Grid
    // bots are the canonical case where this matters: a runaway grid that
    // ladders new buys on every tick could quietly accumulate exposure that
    // no per-order cap catches. `effective_limits` was resolved above.
    let agg = check_aggregate_exposure(
        &broker,
        &bot.symbol,
        notional,
        effective_limits.max_aggregate_notional,
        effective_limits.max_symbol_notional,
    )
    .await?;
    if let RiskDecision::Deny { reason } = agg.decision {
        let lifecycle = OrderLifecycleService::new();
        let _ = lifecycle
            .record_event(
                user_id,
                bot.org_id,
                "pre_trade_aggregate",
                "rejected",
                Some(&reason),
                json!({
                    "bot_id": bot_id.to_string(),
                    "symbol": bot.symbol,
                    "current_aggregate": agg.current_aggregate.to_string(),
                    "current_symbol": agg.current_symbol.to_string(),
                    "projected_aggregate": agg.projected_aggregate.to_string(),
                    "projected_symbol": agg.projected_symbol.to_string(),
                }),
            )
            .await;
        return Err(anyhow!("Aggregate exposure check failed: {}", reason));
    }

    // Same "Risk Management Layer" entry gates the market-order path runs, so a
    // grid / market-making bot is held to the identical limits. A resting BUY is
    // the entry; the paired SELL unwinds inventory and is never gated.
    if matches!(side, OrderSide::Buy) {
        risk_management_entry_gates(
            &risk_service,
            &effective_limits,
            &broker,
            &bot,
            user_id,
            bot_id,
            &bot.symbol,
            notional,
        )
        .await?;
    }

    if bot.simulation_mode {
        tracing::info!(
            %bot_id,
            side = ?side,
            %price,
            %quantity,
            "place_limit_order_for_bot: SIMULATION resting order (grid) — recorded as a fill only when poll_and_record_fills detects it; a simulated limit order that never fills produces no trading_history row"
        );
        return Ok(OrderResponse {
            id: format!("sim-grid-{}", uuid::Uuid::new_v4()),
            symbol: bot.symbol,
            side,
            quantity,
            filled_quantity: Decimal::ZERO,
            price,
            quoted_price: Some(price),
            execution_fee_cost: None,
            network_cost: None,
            status: crate::brokers::traits::OrderStatus::New,
            created_at: chrono::Utc::now(),
        });
    }

    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    let order = OrderRequest {
        symbol: venue_symbol,
        side,
        order_type: OrderType::Limit,
        quantity,
        price: Some(price),
        stop_price: None,
        time_in_force: Some(TimeInForce::GTC),
        leverage: None,
        contract_type: crate::brokers::traits::ContractType::Spot,
        margin_mode: None,
        collateral: None,
        client_order_id: None,
        maker_first: false,
    };

    // NOTE: Err-branch lifecycle capture is the caller's responsibility for
    // limit orders. Today the only caller is `apply_grid_actions`, which
    // records a "rejected" event with `level_index` metadata before bubbling
    // up. If a new direct caller is added, mirror that pattern (or move the
    // failure recorder here).
    let response = broker
        .place_order(order)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;

    let lifecycle = OrderLifecycleService::new();
    let _ = lifecycle
        .record_event(
            user_id,
            bot.org_id,
            &response.id,
            &format!("{:?}", response.status).to_lowercase(),
            None,
            json!({
                "bot_id": bot_id.to_string(),
                "symbol": response.symbol,
                "side": format!("{:?}", response.side).to_lowercase(),
                "order_type": "limit",
                "price": price.to_string(),
                "quantity": response.quantity.to_string(),
            }),
        )
        .await;

    Ok(response)
}

/// Look up an order's current status — used by the grid runner to detect fills.
pub async fn get_order_status_for_bot(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot_id: Uuid,
    order_id: &str,
) -> Result<OrderResponse> {
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    broker
        .get_order(&venue_symbol, order_id)
        .await
        .map_err(|e| anyhow!(e.to_string()))
}

/// Cancel an order for a bot.
pub async fn cancel_order_for_bot(
    cassandra: &CassandraClient,
    user_id: Uuid,
    bot_id: Uuid,
    order_id: &str,
) -> Result<()> {
    let (bot, _broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    broker
        .cancel_order(&venue_symbol, order_id)
        .await
        .map_err(|e| anyhow!(e.to_string()))
}

#[cfg(test)]
mod sizing_cap_tests {
    use super::cap_collateral;
    use rust_decimal::Decimal;

    #[test]
    fn no_cap_passes_collateral_through() {
        let wallet = Decimal::new(100_000, 0);
        assert_eq!(cap_collateral(wallet, None), wallet);
    }

    #[test]
    fn cap_below_wallet_limits_to_allocation() {
        // Client wallet holds 100k but only 20k was allocated → size against 20k.
        let wallet = Decimal::new(100_000, 0);
        let alloc = Decimal::new(20_000, 0);
        assert_eq!(cap_collateral(wallet, Some(alloc)), alloc);
    }

    #[test]
    fn cap_above_wallet_uses_actual_balance() {
        // Allocation exceeds what's actually in the wallet → can't trade money
        // that isn't there; use the real balance.
        let wallet = Decimal::new(5_000, 0);
        let alloc = Decimal::new(20_000, 0);
        assert_eq!(cap_collateral(wallet, Some(alloc)), wallet);
    }

    #[test]
    fn spot_unleveraged_is_long_only() {
        use super::is_long_only_spot;
        // A plain spot bot (no leverage, or leverage 1) is long-only: the SELL
        // gate must apply so it can't sell what it doesn't hold.
        assert!(is_long_only_spot("binance_spot", None));
        assert!(is_long_only_spot("binance_spot", Some(1)));
        assert!(is_long_only_spot("coinbase", Some(0)));
    }

    #[test]
    fn futures_or_leverage_can_short() {
        use super::is_long_only_spot;
        // Derivatives venues, or any leverage > 1, may open a short — the gate
        // must NOT suppress their SELLs.
        assert!(!is_long_only_spot("binance_futures", None));
        assert!(!is_long_only_spot("binance_spot", Some(3)));
    }

    #[test]
    fn unknown_venue_defaults_to_gated() {
        use super::is_long_only_spot;
        // Fail safe: an unparseable broker string is treated as spot so the
        // position gate still applies rather than letting an unbacked SELL through.
        assert!(is_long_only_spot("totally_unknown_venue", None));
    }
}

/// Order-settlement money-path tests. These exercise the poll/confirm/cancel
/// logic that decides whether a live order is treated as filled, retried, or
/// canceled — the exact path where a bug costs a customer real money — using a
/// scriptable in-memory broker (no network, no DB).
#[cfg(test)]
mod settle_money_path_tests {
    use super::*;
    use crate::brokers::traits::{
        AccountBalance, Broker, BrokerType, Kline, MarketData, OrderRequest, OrderResponse,
        OrderSide, OrderStatus, Position, WebSocketSignal,
    };
    use async_trait::async_trait;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use tokio::sync::broadcast;

    fn order_resp(id: &str, status: OrderStatus, filled: Decimal) -> OrderResponse {
        OrderResponse {
            id: id.to_string(),
            symbol: "BTCUSDT".to_string(),
            side: OrderSide::Buy,
            quantity: Decimal::new(1, 0),
            filled_quantity: filled,
            price: Decimal::new(50_000, 0),
            quoted_price: Some(Decimal::new(50_000, 0)),
            execution_fee_cost: None,
            network_cost: None,
            status,
            created_at: chrono::Utc::now(),
        }
    }

    /// In-memory broker whose `get_order` plays back a scripted sequence of
    /// statuses (the last one repeats), so we can simulate "resolves on the 2nd
    /// poll" and "never resolves" deterministically.
    struct MockBroker {
        statuses: Mutex<VecDeque<OrderStatus>>,
        cancel_called: AtomicBool,
        cancel_should_fail: AtomicBool,
    }

    impl MockBroker {
        fn new(statuses: Vec<OrderStatus>) -> Self {
            Self {
                statuses: Mutex::new(statuses.into()),
                cancel_called: AtomicBool::new(false),
                cancel_should_fail: AtomicBool::new(false),
            }
        }

        fn set_cancel_should_fail(&self, v: bool) {
            self.cancel_should_fail.store(v, Ordering::SeqCst);
        }
    }

    type BrokerErr = Box<dyn std::error::Error + Send + Sync>;

    #[async_trait]
    impl Broker for MockBroker {
        fn get_type(&self) -> BrokerType {
            BrokerType::BinanceSpot
        }
        async fn get_symbols(&self) -> Result<Vec<String>, BrokerErr> {
            Err("unused".into())
        }
        async fn get_market_data(&self, _symbol: &str) -> Result<MarketData, BrokerErr> {
            Err("unused".into())
        }
        async fn place_order(&self, _order: OrderRequest) -> Result<OrderResponse, BrokerErr> {
            Err("unused".into())
        }
        async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> Result<(), BrokerErr> {
            self.cancel_called.store(true, Ordering::SeqCst);
            if self.cancel_should_fail.load(Ordering::SeqCst) {
                Err("cancel failed".into())
            } else {
                Ok(())
            }
        }
        async fn get_order(&self, _symbol: &str, order_id: &str) -> Result<OrderResponse, BrokerErr> {
            let status = {
                let mut q = self.statuses.lock().unwrap();
                if q.len() > 1 {
                    q.pop_front().unwrap()
                } else {
                    q.front().cloned().unwrap_or(OrderStatus::New)
                }
            };
            let filled = if matches!(status, OrderStatus::Filled) {
                Decimal::new(1, 0)
            } else {
                Decimal::ZERO
            };
            Ok(order_resp(order_id, status, filled))
        }
        async fn get_balances(&self) -> Result<Vec<AccountBalance>, BrokerErr> {
            Err("unused".into())
        }
        async fn get_positions(&self) -> Result<Vec<Position>, BrokerErr> {
            Err("unused".into())
        }
        async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
        async fn get_klines(
            &self,
            _symbol: &str,
            _interval: &str,
            _limit: Option<u32>,
        ) -> Result<Vec<Kline>, BrokerErr> {
            Err("unused".into())
        }
        async fn start_kline_websocket(
            &self,
            _symbol: &str,
            _timeframe: &str,
            _bot_id: uuid::Uuid,
            _signal_sender: broadcast::Sender<WebSocketSignal>,
        ) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
        async fn stop_kline_websocket(&self, _bot_id: uuid::Uuid) -> Result<(), BrokerErr> {
            Err("unused".into())
        }
    }

    #[tokio::test]
    async fn already_filled_returns_immediately_without_polling() {
        let broker: Arc<dyn Broker> = Arc::new(MockBroker::new(vec![OrderStatus::New]));
        let submitted = order_resp("o1", OrderStatus::Filled, Decimal::new(1, 0));
        let out = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted)
            .await
            .expect("definitive status should pass through");
        assert_eq!(out.status, OrderStatus::Filled);
    }

    #[tokio::test]
    async fn resolves_to_filled_after_polling() {
        // First poll still New, second poll Filled.
        let broker: Arc<dyn Broker> =
            Arc::new(MockBroker::new(vec![OrderStatus::New, OrderStatus::Filled]));
        let submitted = order_resp("o2", OrderStatus::New, Decimal::ZERO);
        let out = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted)
            .await
            .expect("should resolve to a filled order");
        assert_eq!(out.status, OrderStatus::Filled);
        assert_eq!(out.filled_quantity, Decimal::new(1, 0));
    }

    #[tokio::test]
    async fn stuck_order_is_canceled_and_errs() {
        // Always New → settle must cancel to avoid leaking a resting order.
        let mock = Arc::new(MockBroker::new(vec![OrderStatus::New]));
        let broker: Arc<dyn Broker> = mock.clone();
        let submitted = order_resp("o3", OrderStatus::New, Decimal::ZERO);
        let result = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted).await;
        assert!(result.is_err(), "a never-resolving order must error");
        assert!(
            mock.cancel_called.load(Ordering::SeqCst),
            "a stuck order must be canceled"
        );
    }

    #[tokio::test]
    async fn empty_order_id_errors() {
        let broker: Arc<dyn Broker> = Arc::new(MockBroker::new(vec![OrderStatus::New]));
        let submitted = order_resp("", OrderStatus::New, Decimal::ZERO);
        let result = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted).await;
        assert!(result.is_err(), "an empty broker order id can't be polled");
    }

    #[tokio::test]
    async fn stuck_then_cancel_succeeds_marks_order_resolved() {
        // Always New, cancel succeeds → order is provably gone, so the caller
        // may resolve the safety-net row.
        let broker: Arc<dyn Broker> = Arc::new(MockBroker::new(vec![OrderStatus::New]));
        let submitted = order_resp("o5", OrderStatus::New, Decimal::ZERO);
        let failure = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted)
            .await
            .expect_err("a never-resolving order must error");
        assert!(
            failure.order_resolved,
            "a successfully-canceled order is resolved"
        );
    }

    #[tokio::test]
    async fn stuck_then_cancel_fails_leaves_order_unresolved() {
        // Always New AND cancel fails, and the extra re-query is still New →
        // outcome is unknown, so the safety-net row must stay armed.
        let mock = Arc::new(MockBroker::new(vec![OrderStatus::New]));
        mock.set_cancel_should_fail(true);
        let broker: Arc<dyn Broker> = mock;
        let submitted = order_resp("o6", OrderStatus::New, Decimal::ZERO);
        let failure = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted)
            .await
            .expect_err("unknown outcome must error");
        assert!(
            !failure.order_resolved,
            "an unknown outcome must NOT be marked resolved so reconciliation runs"
        );
    }

    #[tokio::test]
    async fn cancel_failure_but_order_actually_filled_returns_ok() {
        // The classic race: cancel fails because the order just filled. Keep
        // it New across the whole 8-poll budget, then Filled on the
        // post-cancel re-query — settle must surface the fill, not an error.
        let mut seq = vec![OrderStatus::New; 8];
        seq.push(OrderStatus::Filled);
        let mock = Arc::new(MockBroker::new(seq));
        mock.set_cancel_should_fail(true);
        let broker: Arc<dyn Broker> = mock;
        let submitted = order_resp("o7", OrderStatus::New, Decimal::ZERO);
        let out = settle_ioc_or_market_order(&broker, "BTCUSDT", submitted)
            .await
            .expect("a fill discovered after a failed cancel must be reported");
        assert_eq!(out.status, OrderStatus::Filled);
    }

    #[test]
    fn terminal_unfilled_is_not_executed() {
        for status in [OrderStatus::Rejected, OrderStatus::Expired, OrderStatus::Canceled] {
            let resp = order_resp("t", status.clone(), Decimal::ZERO);
            assert!(
                !settled_order_executed(&resp),
                "{status:?} with zero fill is not an execution"
            );
        }
    }

    #[test]
    fn partial_or_filled_is_executed() {
        assert!(settled_order_executed(&order_resp(
            "f",
            OrderStatus::Filled,
            Decimal::new(1, 0)
        )));
        // Even a Canceled order that partially filled moved money.
        assert!(settled_order_executed(&order_resp(
            "p",
            OrderStatus::Canceled,
            Decimal::new(5, 1)
        )));
    }

    #[test]
    fn adverse_slippage_is_directional_and_ignores_missing_prices() {
        let quote = Decimal::new(100, 0);
        assert_eq!(
            adverse_fill_slippage_bps(OrderSide::Buy, quote, Decimal::new(101, 0)),
            Some(Decimal::new(100, 0))
        );
        assert_eq!(
            adverse_fill_slippage_bps(OrderSide::Sell, quote, Decimal::new(99, 0)),
            Some(Decimal::new(100, 0))
        );
        assert_eq!(
            adverse_fill_slippage_bps(OrderSide::Buy, quote, Decimal::new(99, 0)),
            Some(Decimal::ZERO)
        );
        assert_eq!(
            adverse_fill_slippage_bps(OrderSide::Sell, quote, Decimal::new(101, 0)),
            Some(Decimal::ZERO)
        );
        assert_eq!(adverse_fill_slippage_bps(OrderSide::Buy, Decimal::ZERO, quote), None);
        assert_eq!(adverse_fill_slippage_bps(OrderSide::Buy, quote, Decimal::ZERO), None);
    }
}

#[cfg(test)]
mod liquidation_match_tests {
    use super::position_matches_symbol;

    #[test]
    fn exact_and_separator_tolerant_matches() {
        assert!(position_matches_symbol("BTCUSDT", "BTCUSDT", "BTC/USDT"));
        assert!(position_matches_symbol("BTC-USDT", "BTCUSDT", "BTCUSDT"));
    }

    #[test]
    fn coin_addressed_venue_matches_its_position_symbol() {
        // Hyperliquid: orders by coin, reports positions as COIN-USDC. The old
        // exact compare returned "already flat" here and never closed.
        assert!(position_matches_symbol("BTC-USDC", "BTC", "BTC-USDC"));
        assert!(position_matches_symbol("BTC-USDC", "BTC", "BTCUSDT"));
    }

    #[test]
    fn different_assets_or_quotes_do_not_match() {
        assert!(!position_matches_symbol("ETHUSDT", "BTCUSDT", "BTCUSDT"));
        assert!(!position_matches_symbol("ETH-USDC", "BTC", "BTC-USDC"));
        // A quoted venue symbol never falls back to base-only matching.
        assert!(!position_matches_symbol("BTCUSDC", "BTCUSDT", "BTCUSDT"));
    }
}
