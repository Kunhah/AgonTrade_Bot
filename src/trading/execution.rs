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
                &submitted.id,
                &format!("{:?}", side),
                quantity,
            )
            .await
            .ok()
    };
    let response = match settle_ioc_or_market_order(&broker, &venue_symbol, submitted).await {
        Ok(r) => r,
        Err(reason) => {
            if let Some(pid) = pending_id {
                let _ = lifecycle.resolve_pending_order(pid, "canceled").await;
            }
            return Err(anyhow!(reason));
        }
    };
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
    let pos = match positions
        .into_iter()
        .find(|p| p.symbol == venue_symbol && p.size > Decimal::ZERO)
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
                &submitted.id,
                &format!("{:?}", close_side),
                pos.size,
            )
            .await
            .ok()
    };
    let response = match settle_ioc_or_market_order(&broker, &venue_symbol, submitted).await {
        Ok(r) => r,
        Err(reason) => {
            if let Some(pid) = pending_id {
                let _ = lifecycle.resolve_pending_order(pid, "canceled").await;
            }
            record_failed_perp_trade(cassandra, bot_id, close_side, pos.size, &reason).await;
            return Err(anyhow!(reason));
        }
    };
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
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, quantity).await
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
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, quantity).await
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
    place_market_order(cassandra, user_id, bot_id, bot, broker, OrderSide::Sell, base_free)
        .await
        .map(Some)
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
const PAPER_BANKROLL_USD: f64 = 10_000.0;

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
    place_market_order(cassandra, user_id, bot_id, bot, broker, side, qty)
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
