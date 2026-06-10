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
/// this order). `New` is the only transient state — every other variant
/// means the order has either filled, been canceled, been rejected, or
/// expired, all of which are safe to surface to the caller.
fn order_status_is_definitive(status: &OrderStatus) -> bool {
    !matches!(status, OrderStatus::New)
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
/// This helper polls `get_order` up to 5× with 40 ms between calls
/// (≤200 ms total budget). Breaks as soon as we see a definitive status.
/// If the order is still `New` after the budget runs out, cancels it
/// explicitly so we don't leak a resting order, then returns `Err`. A cancel
/// failure here is logged via `tracing::warn!` so an operator can chase it
/// down — *that's* the leak case worth investigating.
///
/// Only call this for orders that are expected to resolve immediately
/// (IOC / market). Don't call it for GTC limits like a grid bot's resting
/// orders — they're *supposed* to sit at `New`.
async fn settle_ioc_or_market_order(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    submitted: OrderResponse,
) -> std::result::Result<OrderResponse, String> {
    if order_status_is_definitive(&submitted.status) {
        return Ok(submitted);
    }
    if submitted.id.is_empty() {
        return Err("broker ack had empty order id — cannot poll status".to_string());
    }

    let mut latest = submitted.clone();
    let mut last_err: Option<String> = None;
    for _ in 0..5 {
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        match broker.get_order(symbol, &submitted.id).await {
            Ok(refreshed) => {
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
                latest.execution_fee_cost = refreshed
                    .execution_fee_cost
                    .or(latest.execution_fee_cost);
                latest.status = refreshed.status;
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
        tracing::warn!(
            "settle_ioc_or_market_order: order {} stuck at New, cancel also failed: {}. \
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
use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::database::cassandra::CassandraClient;
use crate::models::PositionSizingMode;
use crate::models::trading_bot::IndicatorConfig;
use crate::trading::vol_targeting;
use crate::observability::OrderLifecycleService;
use crate::risk::{check_aggregate_exposure, check_correlation_adjusted_exposure, RiskDecision, RiskService};
use crate::security::crypto::decrypt_api_key;
use crate::security::vault::VaultService;

#[derive(Debug, DeserializeRow)]
struct BotExecRow {
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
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
        "pancakeswap" => Some(BrokerType::PancakeSwap),
        "sushiswap" => Some(BrokerType::SushiSwap),
        "onchain" => Some(BrokerType::OnChain),
        _ => None,
    }
}

async fn load_credentials(
    _cassandra: &CassandraClient,
    user_id: Uuid,
    bot: &BotExecRow,
) -> Result<(String, String, Option<String>)> {
    if matches!(
        broker_type_from_str(&bot.broker),
        Some(BrokerType::PancakeSwap | BrokerType::SushiSwap | BrokerType::OnChain)
    ) {
        return Ok((String::new(), String::new(), None));
    }

    // Simulation bots never reach an authenticated broker call — `place_market_order`
    // short-circuits to a synthetic OrderResponse, and `get_market_data` uses public
    // endpoints. Skip credential loading entirely so preset/demo bots without keys
    // don't spam "Missing API key" on every kline tick.
    if bot.simulation_mode && bot.credential_id.is_none() && bot.api_key_encrypted.is_none() {
        return Ok((String::new(), String::new(), None));
    }

    if let Some(credential_id) = bot.credential_id {
        let vault = VaultService::new();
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

fn parse_position_sizing_mode(raw: Option<&str>) -> PositionSizingMode {
    match raw.unwrap_or("fixed_quantity") {
        "percent_of_equity" => PositionSizingMode::PercentOfEquity,
        "risk_per_trade" => PositionSizingMode::RiskPerTrade,
        "vol_targeted" => PositionSizingMode::VolTargeted,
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
) -> Result<OrderResponse> {
    let result =
        place_market_order_inner(cassandra, user_id, bot_id, bot, broker, side, quantity).await;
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
) -> Result<OrderResponse> {
    let venue_symbol =
        crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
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

    let notional = quantity * market_data.price;
    let risk_service = RiskService::new(cassandra.clone());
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
    // `max_symbol_notional` are NULL.
    let effective_limits = risk_service
        .effective_limits_for_bot(bot.org_id, user_id, Some(bot_id), bot.strategy_id)
        .await?;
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
    let order = OrderRequest {
        symbol: venue_symbol.clone(),
        side,
        order_type: OrderType::Market,
        quantity,
        price: None,
        stop_price: None,
        time_in_force: Some(TimeInForce::GTC),
        leverage: bot.leverage.map(|l| l as u32),
        contract_type,
        margin_mode,
        collateral: None,
    };

    // Single lifecycle handle reused across this order's submit / settle /
    // record path (it owns its own pool).
    let lifecycle = OrderLifecycleService::new();

    // Submit with a bounded retry that ONLY resubmits on provably pre-send-safe
    // failures (connection refused / DNS / TLS). Timeouts, resets, and 5xx are
    // *ambiguous* — the order may already be live on the venue — so we never
    // blindly resubmit them; they're recorded as `unknown` and the
    // reconciliation worker verifies the true outcome against the venue.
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
                    // `unknown` for ambiguous outcomes (downstream alerting +
                    // ops can flag for venue verification); `rejected` for hard
                    // business errors and exhausted safe retries.
                    let status_label = if matches!(
                        class,
                        crate::trading::order_errors::OrderErrorClass::Ambiguous
                    ) {
                        "unknown"
                    } else {
                        "rejected"
                    };
                    let _ = lifecycle
                        .record_event(
                            user_id,
                            bot.org_id,
                            &format!("market-{}-{}", bot_id, chrono::Utc::now().timestamp_millis()),
                            status_label,
                            Some(&reason),
                            serde_json::json!({
                                "bot_id": bot_id.to_string(),
                                "symbol": venue_symbol,
                                "side": format!("{:?}", side).to_lowercase(),
                                "order_type": "market",
                                "quantity": quantity.to_string(),
                                "error_class": format!("{:?}", class),
                                "submit_attempts": attempt + 1,
                            }),
                        )
                        .await;
                    return Err(anyhow!(reason));
                }
            }
        }
    };

    // Safety net: record the in-flight order the instant the venue accepts it,
    // BEFORE we poll/settle. If the process dies between here and fill
    // recording, the reconciliation worker re-queries the venue so a real fill
    // is never silently lost. Best-effort — never blocks the trade.
    let pending_id: Option<Uuid> = if submitted.id.is_empty() {
        None
    } else {
        match lifecycle
            .record_pending_order(
                user_id,
                bot.org_id,
                bot_id,
                &format!("{:?}", broker.get_type()),
                &venue_symbol,
                &submitted.id,
                &format!("{:?}", side),
                quantity,
            )
            .await
        {
            Ok(id) => Some(id),
            Err(err) => {
                tracing::warn!(%bot_id, error = %err, "place_market_order: failed to record pending order (continuing)");
                None
            }
        }
    };

    // Market orders return status=New from the broker layer for ~ms while the
    // venue resolves; poll-and-confirm before reporting back, and cancel any
    // order that stays stuck at New so we don't leak a resting order.
    let response = match settle_ioc_or_market_order(&broker, &venue_symbol, submitted).await {
        Ok(resp) => resp,
        Err(reason) => {
            // settle_ioc_or_market_order cancels stuck orders, so the order is
            // no longer live — resolve the pending row so reconciliation skips it.
            if let Some(pid) = pending_id {
                let _ = lifecycle.resolve_pending_order(pid, "canceled").await;
            }
            let _ = lifecycle
                .record_event(
                    user_id,
                    bot.org_id,
                    &format!("market-{}-{}", bot_id, chrono::Utc::now().timestamp_millis()),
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
    };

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

    // Fill is confirmed and recorded — clear the in-flight safety-net row.
    if let Some(pid) = pending_id {
        let _ = lifecycle.resolve_pending_order(pid, "filled").await;
    }

    Ok(response)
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
    let filled = if response.filled_quantity > Decimal::ZERO {
        response.filled_quantity
    } else {
        response.quantity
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
        SELECT user_id, bot_id, broker, symbol, simulation_mode, is_active, quantity,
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

    let (api_key, secret_key, passphrase) = load_credentials(cassandra, user_id, &bot).await?;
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
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, quantity).await
}

pub async fn execute_market_order_for_bot(
    cassandra: &Arc<CassandraClient>,
    user_id: Uuid,
    bot_id: Uuid,
    side: OrderSide,
) -> Result<OrderResponse> {
    let (bot, broker_type, broker) = load_bot_and_broker(cassandra, user_id, bot_id).await?;
    let venue_symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &bot.symbol);
    let market_data = broker
        .get_market_data(&venue_symbol)
        .await
        .map_err(|e| anyhow!(e.to_string()))?;
    let quantity = compute_bot_order_quantity(&bot, &broker, broker_type, side, market_data.price).await?;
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
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, quantity).await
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

    let resp = match broker.get_order(venue_symbol, venue_order_id).await {
        Ok(resp) => resp,
        Err(err) => {
            tracing::warn!(
                %bot_id,
                venue_order_id,
                error = %err,
                "reconcile_pending_order: venue get_order failed — will retry"
            );
            return ReconcileOutcome::StillPending;
        }
    };

    match resp.status {
        OrderStatus::Filled | OrderStatus::PartiallyFilled if resp.filled_quantity > Decimal::ZERO => {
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
            if let Err(err) = broker.cancel_order(venue_symbol, venue_order_id).await {
                tracing::warn!(
                    %bot_id,
                    venue_order_id,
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

    let notional = quantity * price;
    let risk_service = RiskService::new(Arc::new(cassandra.clone()));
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
    // no per-order cap catches.
    let effective_limits = risk_service
        .effective_limits_for_bot(bot.org_id, user_id, Some(bot_id), bot.strategy_id)
        .await?;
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
        cancel_should_fail: bool,
    }

    impl MockBroker {
        fn new(statuses: Vec<OrderStatus>) -> Self {
            Self {
                statuses: Mutex::new(statuses.into()),
                cancel_called: AtomicBool::new(false),
                cancel_should_fail: false,
            }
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
            if self.cancel_should_fail {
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
}
