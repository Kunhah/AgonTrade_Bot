//! Portfolio-level percentage limits ("Risk Management Layer" §1) and the
//! account mark-to-market valuation the drawdown breakers track.
//!
//! Where [`crate::risk::exposure`] caps *absolute* dollar notional, this module
//! caps exposure as a *fraction of the account's own equity*, which is what the
//! risk layer really wants to bound: "keep ≥20% in cash", "no single name over
//! 15%", "never more than 1.25× leverage", "at most 5 open positions".
//!
//! ## Valuation
//!
//! One balances + positions poll is turned into an [`AccountValuation`]:
//!   * **cash**            — free+locked balance across recognised stablecoins
//!   * **holdings value**  — every *non-stable* balance (spot BTC, ETH, …, or
//!                           non-stable collateral) × its current price
//!   * **unrealized PnL**  — Σ `Position::unrealized_pnl` over open derivative
//!                           positions, signed by the venue (a losing short is
//!                           negative). Skipped when the venue's balance already
//!                           folds it in ([`Broker::balances_include_unrealized_pnl`]).
//!   * **equity**          — cash + holdings value + unrealized PnL
//!
//! Equity is deliberately NOT `cash + Σ position notional`: on a derivatives
//! venue the margin already sits in the wallet balance (so adding notional
//! double-counts it), and a short's notional grows when price rises while its
//! value falls. Spot venues surface holdings only as balances (their
//! `get_positions` is empty), so those must be priced explicitly or a spot
//! account's equity would ignore everything it holds.
//!
//! ## Price failures
//!
//! A holding that silently drops out of equity looks exactly like a crash and
//! would trip the drawdown breakers. So prices are cached process-wide per
//! (venue, asset): a failed lookup falls back to the last good price for up to
//! [`PRICE_STALE_TTL`]; past that the whole valuation errors (callers skip the
//! evaluation rather than act on a wrong number). An asset that has *never*
//! been priceable (delisted dust, earn receipts) is consistently excluded and
//! reported in `unpriced_assets`, so its absence can't create a jump.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Result;
use rust_decimal::Decimal;

use crate::brokers::traits::{AccountBalance, Broker, BrokerType, Position};
use crate::risk::RiskDecision;

/// Recognised stablecoins treated as "cash" for the equity base.
const STABLES: &[&str] = &["USDT", "USDC", "BUSD", "USD", "DAI", "TUSD", "FDUSD", "USDP"];

/// Quote currencies tried, in order, when pricing a non-stable holding.
const PRICE_QUOTES: &[&str] = &["USDT", "USDC", "USD"];

/// How long a cached price may stand in for a failed lookup.
pub const PRICE_STALE_TTL: Duration = Duration::from_secs(60 * 60);

/// How long an asset that has never priced is left alone before retrying.
const UNPRICEABLE_RETRY: Duration = Duration::from_secs(60 * 60);

/// Spot holdings worth less than this are dust: they count toward equity but
/// not as an open position for the concurrent-positions cap.
pub const DUST_USD: Decimal = Decimal::from_parts(10, 0, 0, false, 0);

/// The percentage caps this module enforces. All `None` = no enforcement (and
/// the broker poll is skipped entirely).
#[derive(Debug, Clone, Default)]
pub struct PortfolioLimits {
    /// Max total exposure as a fraction of equity (e.g. `0.80`).
    pub max_total_exposure_pct: Option<Decimal>,
    /// Max single-symbol exposure as a fraction of equity (`0.15`).
    pub max_single_position_pct: Option<Decimal>,
    /// Max number of concurrently open positions (distinct symbols/assets).
    pub max_concurrent_positions: Option<i32>,
    /// Max portfolio leverage as a decimal multiple (`gross exposure / equity`).
    pub max_portfolio_leverage: Option<Decimal>,
}

impl PortfolioLimits {
    pub fn is_empty(&self) -> bool {
        self.max_total_exposure_pct.is_none()
            && self.max_single_position_pct.is_none()
            && self.max_concurrent_positions.is_none()
            && self.max_portfolio_leverage.is_none()
    }
}

/// One non-stable balance and its mark value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holding {
    pub asset: String,
    pub quantity: Decimal,
    pub value: Decimal,
}

/// Mark-to-market valuation of one exchange account. See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountValuation {
    pub cash: Decimal,
    pub holdings: Vec<Holding>,
    pub holdings_value: Decimal,
    pub unrealized_pnl: Decimal,
    pub equity: Decimal,
    /// Non-stable assets with a positive balance that have no price and were
    /// therefore excluded from equity.
    pub unpriced_assets: Vec<String>,
}

/// A polled account: its valuation plus the raw positions (for exposure).
#[derive(Debug, Clone, Default)]
pub struct AccountSnapshot {
    pub valuation: AccountValuation,
    pub positions: Vec<Position>,
}

/// Snapshot of the account derived from one poll, plus the limit decision.
/// Carried out so callers can log the context on a breach.
#[derive(Debug, Clone)]
pub struct PortfolioSnapshot {
    pub cash: Decimal,
    /// Gross exposure: Σ |derivative notional| + Σ spot holdings value.
    pub exposure: Decimal,
    /// Account equity (see [`AccountValuation::equity`]).
    pub portfolio_value: Decimal,
    pub symbol_exposure: Decimal,
    pub open_positions: i32,
    /// True when the target symbol is not currently an open position, so this
    /// order would *add* to the concurrent-position count.
    pub opens_new_symbol: bool,
    pub decision: RiskDecision,
}

pub(crate) fn is_stable(asset: &str) -> bool {
    let a = asset.trim().to_ascii_uppercase();
    STABLES.iter().any(|s| *s == a)
}

fn position_notional(p: &Position) -> Decimal {
    let mark = if p.mark_price > Decimal::ZERO { p.mark_price } else { p.entry_price };
    (mark * p.size).abs()
}

/// Pure valuation. `prices` maps upper-case asset → quote price; a non-stable
/// asset missing from it is excluded and listed in `unpriced_assets`.
pub fn value_account(
    balances: &[AccountBalance],
    positions: &[Position],
    prices: &HashMap<String, Decimal>,
    balances_include_unrealized_pnl: bool,
) -> AccountValuation {
    let mut cash = Decimal::ZERO;
    let mut by_asset: HashMap<String, Decimal> = HashMap::new();
    for b in balances {
        let qty = b.free + b.locked;
        if qty <= Decimal::ZERO {
            continue;
        }
        let asset = b.asset.trim().to_ascii_uppercase();
        if is_stable(&asset) {
            cash += qty;
        } else {
            *by_asset.entry(asset).or_default() += qty;
        }
    }

    let mut holdings = Vec::new();
    let mut unpriced_assets = Vec::new();
    let mut holdings_value = Decimal::ZERO;
    let mut assets: Vec<_> = by_asset.into_iter().collect();
    assets.sort_by(|a, b| a.0.cmp(&b.0));
    for (asset, quantity) in assets {
        match prices.get(&asset).filter(|p| **p > Decimal::ZERO) {
            Some(price) => {
                let value = quantity * *price;
                holdings_value += value;
                holdings.push(Holding { asset, quantity, value });
            }
            None => unpriced_assets.push(asset),
        }
    }

    let unrealized_pnl = if balances_include_unrealized_pnl {
        Decimal::ZERO
    } else {
        positions.iter().map(|p| p.unrealized_pnl).sum()
    };

    AccountValuation {
        cash,
        holdings,
        holdings_value,
        unrealized_pnl,
        equity: cash + holdings_value + unrealized_pnl,
        unpriced_assets,
    }
}

// ── Price cache ─────────────────────────────────────────────────────────────

#[derive(Clone, Copy)]
enum PriceEntry {
    Price(Decimal, Instant),
    Unpriceable(Instant),
}

type PriceKey = (BrokerType, String);

fn price_cache() -> &'static Mutex<HashMap<PriceKey, PriceEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<PriceKey, PriceEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// What to do with a holding given a fresh lookup result and the cache.
#[derive(Debug, PartialEq, Eq)]
enum PriceResolution {
    Use(Decimal),
    /// Never priced → exclude consistently.
    Exclude,
    /// Previously priced, now failing past the TTL → don't trust any total.
    Fail,
}

fn resolve_price(fresh: Option<Decimal>, cached: Option<PriceEntry>, now: Instant) -> PriceResolution {
    if let Some(p) = fresh {
        return PriceResolution::Use(p);
    }
    match cached {
        Some(PriceEntry::Price(p, at)) if now.duration_since(at) <= PRICE_STALE_TTL => PriceResolution::Use(p),
        Some(PriceEntry::Price(..)) => PriceResolution::Fail,
        Some(PriceEntry::Unpriceable(_)) | None => PriceResolution::Exclude,
    }
}

async fn fetch_price(broker: &Arc<dyn Broker>, asset: &str) -> Option<Decimal> {
    for quote in PRICE_QUOTES {
        let symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &format!("{asset}{quote}"));
        if let Ok(md) = broker.get_market_data(&symbol).await {
            if md.price > Decimal::ZERO {
                return Some(md.price);
            }
        }
    }
    None
}

/// Price every non-stable balance, honouring the cache rules above.
async fn price_holdings(
    broker: &Arc<dyn Broker>,
    balances: &[AccountBalance],
) -> Result<HashMap<String, Decimal>> {
    let venue = broker.get_type();
    let mut assets: Vec<String> = balances
        .iter()
        .filter(|b| b.free + b.locked > Decimal::ZERO && !is_stable(&b.asset))
        .map(|b| b.asset.trim().to_ascii_uppercase())
        .collect();
    assets.sort();
    assets.dedup();

    let mut prices = HashMap::new();
    for asset in assets {
        let key = (venue, asset.clone());
        let cached = price_cache().lock().ok().and_then(|c| c.get(&key).copied());
        // Don't hammer the venue for assets known to have no market.
        if let Some(PriceEntry::Unpriceable(at)) = cached {
            if at.elapsed() < UNPRICEABLE_RETRY {
                continue;
            }
        }
        let fresh = fetch_price(broker, &asset).await;
        let now = Instant::now();
        match resolve_price(fresh, cached, now) {
            PriceResolution::Use(p) => {
                if let (Some(fp), Ok(mut c)) = (fresh, price_cache().lock()) {
                    c.insert(key, PriceEntry::Price(fp, now));
                }
                prices.insert(asset, p);
            }
            PriceResolution::Exclude => {
                if let Ok(mut c) = price_cache().lock() {
                    c.insert(key, PriceEntry::Unpriceable(now));
                }
            }
            PriceResolution::Fail => {
                return Err(anyhow::anyhow!(
                    "account valuation: {asset} could not be priced and its last good price is older than {}s — refusing to value the account without it",
                    PRICE_STALE_TTL.as_secs()
                ));
            }
        }
    }
    Ok(prices)
}

/// Poll balances + positions and value the account.
pub async fn poll_account(broker: &Arc<dyn Broker>) -> Result<AccountSnapshot> {
    let balances = broker
        .get_balances()
        .await
        .map_err(|e| anyhow::anyhow!("account valuation: get_balances failed: {}", e))?;
    let positions = broker
        .get_positions()
        .await
        .map_err(|e| anyhow::anyhow!("account valuation: get_positions failed: {}", e))?;
    let prices = price_holdings(broker, &balances).await?;
    let valuation = value_account(&balances, &positions, &prices, broker.balances_include_unrealized_pnl());
    if !valuation.unpriced_assets.is_empty() {
        tracing::debug!(venue = ?broker.get_type(), unpriced = ?valuation.unpriced_assets,
            "account valuation: excluded assets with no market price");
    }
    Ok(AccountSnapshot { valuation, positions })
}

/// The account's mark-to-market equity — the reference the account-scope
/// drawdown breakers track.
pub async fn poll_portfolio_equity(broker: &Arc<dyn Broker>) -> Result<Decimal> {
    Ok(poll_account(broker).await?.valuation.equity)
}

fn base_asset_of(symbol: &str) -> Option<String> {
    crate::brokers::symbols::split_symbol(symbol).map(|(b, _)| b)
}

fn normalize(s: &str) -> String {
    s.chars().filter(|c| c.is_ascii_alphanumeric()).collect::<String>().to_ascii_uppercase()
}

/// Pure percentage-cap evaluation against a polled account.
pub fn evaluate_portfolio_limits(
    account: &AccountSnapshot,
    symbol: &str,
    additional_notional: Decimal,
    limits: &PortfolioLimits,
) -> PortfolioSnapshot {
    let v = &account.valuation;
    let target = normalize(symbol);
    let target_base = base_asset_of(symbol);

    let mut exposure = Decimal::ZERO;
    let mut symbol_exposure = Decimal::ZERO;
    let mut open_positions = 0i32;
    let mut symbol_already_open = false;

    for pos in &account.positions {
        let notional = position_notional(pos);
        if notional <= Decimal::ZERO {
            continue;
        }
        exposure += notional;
        open_positions += 1;
        if normalize(&pos.symbol) == target {
            symbol_exposure += notional;
            symbol_already_open = true;
        }
    }
    for h in &v.holdings {
        exposure += h.value;
        let is_target = target_base.as_deref() == Some(h.asset.as_str());
        if is_target {
            symbol_exposure += h.value;
        }
        if h.value >= DUST_USD {
            open_positions += 1;
            if is_target {
                symbol_already_open = true;
            }
        }
    }

    let portfolio_value = v.equity;
    let projected_exposure = exposure + additional_notional;
    let projected_symbol = symbol_exposure + additional_notional;
    let opens_new_symbol = !symbol_already_open;
    let shown_symbol = symbol.trim().to_ascii_uppercase();

    let snap = |decision: RiskDecision| PortfolioSnapshot {
        cash: v.cash,
        exposure,
        portfolio_value,
        symbol_exposure,
        open_positions,
        opens_new_symbol,
        decision,
    };
    let deny = |reason: String| snap(RiskDecision::Deny { reason });

    let any_pct_cap = limits.max_single_position_pct.is_some()
        || limits.max_total_exposure_pct.is_some()
        || limits.max_portfolio_leverage.is_some();
    if any_pct_cap && portfolio_value <= Decimal::ZERO {
        // Percentage caps are meaningless against zero/negative equity, and an
        // underwater account must not keep adding exposure.
        return deny(format!(
            "Portfolio caps: account equity is ${:.2} — no new exposure allowed",
            portfolio_value
        ));
    }

    // Single-position cap: this symbol's projected exposure vs % of equity.
    if let Some(pct) = limits.max_single_position_pct {
        if projected_symbol > pct * portfolio_value {
            return deny(format!(
                "Single-position cap: {} would be {:.1}% of the ${:.2} portfolio (limit {:.1}%)",
                shown_symbol,
                ratio_pct(projected_symbol, portfolio_value),
                portfolio_value,
                pct * Decimal::from(100),
            ));
        }
    }

    // Total-exposure cap: gross projected exposure vs % of equity (the
    // "keep ≥ (1-pct) in cash" rule).
    if let Some(pct) = limits.max_total_exposure_pct {
        if projected_exposure > pct * portfolio_value {
            return deny(format!(
                "Total-exposure cap: projected exposure would be {:.1}% of the ${:.2} portfolio (limit {:.1}%)",
                ratio_pct(projected_exposure, portfolio_value),
                portfolio_value,
                pct * Decimal::from(100),
            ));
        }
    }

    // Concurrent-positions cap: only a *new* symbol adds to the count.
    if let Some(max_open) = limits.max_concurrent_positions {
        if opens_new_symbol && open_positions >= max_open {
            return deny(format!(
                "Concurrent-positions cap: already holding {} positions (limit {}); {} is a new symbol",
                open_positions, max_open, shown_symbol
            ));
        }
    }

    // Portfolio-leverage cap: gross projected exposure vs equity.
    if let Some(max_lev) = limits.max_portfolio_leverage {
        let lev = projected_exposure / portfolio_value;
        if lev > max_lev {
            return deny(format!(
                "Portfolio-leverage cap: projected {:.2}× exceeds limit {:.2}× (exposure ${:.2} / equity ${:.2})",
                lev, max_lev, projected_exposure, portfolio_value
            ));
        }
    }

    snap(RiskDecision::Allow)
}

/// Poll the account and enforce the percentage caps against
/// `current + additional_notional`. Returns `Allow` (without polling) when no
/// cap is configured.
pub async fn check_portfolio_limits(
    broker: &Arc<dyn Broker>,
    symbol: &str,
    additional_notional: Decimal,
    limits: &PortfolioLimits,
) -> Result<PortfolioSnapshot> {
    if limits.is_empty() {
        return Ok(PortfolioSnapshot {
            cash: Decimal::ZERO,
            exposure: Decimal::ZERO,
            portfolio_value: Decimal::ZERO,
            symbol_exposure: Decimal::ZERO,
            open_positions: 0,
            opens_new_symbol: true,
            decision: RiskDecision::Allow,
        });
    }
    let account = poll_account(broker).await?;
    Ok(evaluate_portfolio_limits(&account, symbol, additional_notional, limits))
}

fn ratio_pct(numer: Decimal, denom: Decimal) -> Decimal {
    if denom <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        (numer / denom) * Decimal::from(100)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::traits::OrderSide;

    fn dec(v: &str) -> Decimal {
        v.parse().unwrap()
    }

    fn bal(asset: &str, free: &str) -> AccountBalance {
        AccountBalance { asset: asset.into(), free: dec(free), locked: Decimal::ZERO }
    }

    fn perp(symbol: &str, side: OrderSide, size: &str, entry: &str, mark: &str) -> Position {
        let (size_d, entry_d, mark_d) = (dec(size), dec(entry), dec(mark));
        let sign = if matches!(side, OrderSide::Buy) { Decimal::ONE } else { -Decimal::ONE };
        Position {
            symbol: symbol.into(),
            side,
            size: size_d,
            entry_price: entry_d,
            mark_price: mark_d,
            unrealized_pnl: sign * (mark_d - entry_d) * size_d,
            leverage: Some(5),
        }
    }

    fn prices(pairs: &[(&str, &str)]) -> HashMap<String, Decimal> {
        pairs.iter().map(|(a, p)| (a.to_string(), dec(p))).collect()
    }

    fn account(balances: &[AccountBalance], positions: Vec<Position>, px: &[(&str, &str)]) -> AccountSnapshot {
        AccountSnapshot { valuation: value_account(balances, &positions, &prices(px), false), positions }
    }

    #[test]
    fn is_empty_skips_when_no_caps() {
        assert!(PortfolioLimits::default().is_empty());
    }

    // ── Spot: holdings must count ──

    #[test]
    fn spot_equity_includes_priced_holdings() {
        // $1000 USDT + 0.5 BTC @ 40k = $21,000.
        let v = value_account(&[bal("USDT", "1000"), bal("BTC", "0.5")], &[], &prices(&[("BTC", "40000")]), false);
        assert_eq!(v.cash, dec("1000"));
        assert_eq!(v.holdings_value, dec("20000"));
        assert_eq!(v.equity, dec("21000"));
    }

    #[test]
    fn spot_entry_does_not_look_like_a_loss() {
        // Before: 10k USDT. After buying 0.25 BTC @ 40k: 0 USDT + 0.25 BTC.
        let before = value_account(&[bal("USDT", "10000")], &[], &prices(&[("BTC", "40000")]), false);
        let after = value_account(&[bal("USDT", "0"), bal("BTC", "0.25")], &[], &prices(&[("BTC", "40000")]), false);
        assert_eq!(before.equity, after.equity);
    }

    #[test]
    fn spot_crash_while_holding_is_visible() {
        let pre = value_account(&[bal("BTC", "0.25")], &[], &prices(&[("BTC", "40000")]), false);
        let post = value_account(&[bal("BTC", "0.25")], &[], &prices(&[("BTC", "24000")]), false);
        assert_eq!(pre.equity, dec("10000"));
        assert_eq!(post.equity, dec("6000")); // a 40% drawdown the breaker can now see
    }

    #[test]
    fn unpriced_assets_are_excluded_and_reported() {
        let v = value_account(&[bal("USDT", "100"), bal("LDBTC", "1")], &[], &HashMap::new(), false);
        assert_eq!(v.equity, dec("100"));
        assert_eq!(v.unpriced_assets, vec!["LDBTC".to_string()]);
    }

    // ── Derivatives: wallet + uPnL, never + notional ──

    #[test]
    fn perp_long_equity_is_wallet_plus_upnl() {
        // 1000 USDT wallet, 1 BTC long 5× from 20k, mark 21k → +1000 uPnL.
        let pos = perp("BTCUSDT", OrderSide::Buy, "1", "20000", "21000");
        let v = value_account(&[bal("USDT", "1000")], &[pos], &HashMap::new(), false);
        assert_eq!(v.equity, dec("2000"), "not 1000 + 21000 notional");
    }

    #[test]
    fn perp_short_loses_equity_when_price_rises() {
        let flat = perp("BTCUSDT", OrderSide::Sell, "1", "20000", "20000");
        let up = perp("BTCUSDT", OrderSide::Sell, "1", "20000", "21000");
        let e0 = value_account(&[bal("USDT", "5000")], &[flat], &HashMap::new(), false).equity;
        let e1 = value_account(&[bal("USDT", "5000")], &[up], &HashMap::new(), false).equity;
        assert_eq!(e0, dec("5000"));
        assert_eq!(e1, dec("4000"), "a short must lose value as price rises");
    }

    #[test]
    fn venue_balance_with_upnl_is_not_double_counted() {
        // Hyperliquid-style: accountValue (balance) already includes the +1000.
        let pos = perp("BTC-USDC", OrderSide::Buy, "1", "20000", "21000");
        let v = value_account(&[bal("USDC", "2000")], &[pos], &HashMap::new(), true);
        assert_eq!(v.equity, dec("2000"));
    }

    // ── Price cache resolution ──

    #[test]
    fn price_resolution_rules() {
        let now = Instant::now();
        let fresh_cache = Some(PriceEntry::Price(dec("100"), now));
        assert_eq!(resolve_price(Some(dec("101")), fresh_cache, now), PriceResolution::Use(dec("101")));
        assert_eq!(resolve_price(None, fresh_cache, now), PriceResolution::Use(dec("100")));
        assert_eq!(resolve_price(None, None, now), PriceResolution::Exclude);
        assert_eq!(
            resolve_price(None, Some(PriceEntry::Price(dec("100"), now)), now + PRICE_STALE_TTL + Duration::from_secs(1)),
            PriceResolution::Fail,
            "a holding we used to price must not silently vanish from equity"
        );
    }

    // ── Percentage caps ──

    #[test]
    fn single_position_cap_uses_equity() {
        // equity = 10000 USDT + 5 ETH*1000 = 15000; 15% = 2250; buying $3000 BTC breaches.
        let acct = account(&[bal("USDT", "10000"), bal("ETH", "5")], vec![], &[("ETH", "1000")]);
        let limits = PortfolioLimits { max_single_position_pct: Some(dec("0.15")), ..Default::default() };
        let snap = evaluate_portfolio_limits(&acct, "BTCUSDT", dec("3000"), &limits);
        assert_eq!(snap.portfolio_value, dec("15000"));
        assert!(matches!(snap.decision, RiskDecision::Deny { .. }));
    }

    #[test]
    fn spot_holdings_bind_symbol_and_count_caps() {
        // Holding $5000 BTC already; adding $1000 more → $6000 of $10000 = 60% > 50%.
        let acct = account(&[bal("USDT", "5000"), bal("BTC", "0.125")], vec![], &[("BTC", "40000")]);
        let limits = PortfolioLimits { max_single_position_pct: Some(dec("0.5")), ..Default::default() };
        let snap = evaluate_portfolio_limits(&acct, "BTCUSDT", dec("1000"), &limits);
        assert_eq!(snap.symbol_exposure, dec("5000"));
        assert!(!snap.opens_new_symbol);
        assert!(matches!(snap.decision, RiskDecision::Deny { .. }));
    }

    #[test]
    fn dust_does_not_count_as_open_position() {
        let acct = account(&[bal("USDT", "1000"), bal("DOGE", "10")], vec![], &[("DOGE", "0.1")]);
        let limits = PortfolioLimits { max_concurrent_positions: Some(1), ..Default::default() };
        let snap = evaluate_portfolio_limits(&acct, "BTCUSDT", dec("100"), &limits);
        assert_eq!(snap.open_positions, 0);
        assert!(matches!(snap.decision, RiskDecision::Allow));
    }

    #[test]
    fn leverage_is_exposure_over_equity() {
        // 1000 wallet, flat-PnL 1 BTC long @ 20k → equity 1000, exposure 20000 → 20×.
        let pos = perp("BTCUSDT", OrderSide::Buy, "1", "20000", "20000");
        let acct = account(&[bal("USDT", "1000")], vec![pos], &[]);
        let limits = PortfolioLimits { max_portfolio_leverage: Some(dec("10")), ..Default::default() };
        let snap = evaluate_portfolio_limits(&acct, "ETHUSDT", dec("0"), &limits);
        assert!(matches!(snap.decision, RiskDecision::Deny { .. }));
        // A fully-invested 1× spot account is NOT leveraged.
        let spot = account(&[bal("BTC", "0.25")], vec![], &[("BTC", "40000")]);
        let ok = evaluate_portfolio_limits(&spot, "ETHUSDT", dec("0"), &PortfolioLimits {
            max_portfolio_leverage: Some(dec("1.25")),
            ..Default::default()
        });
        assert!(matches!(ok.decision, RiskDecision::Allow));
    }

    #[test]
    fn underwater_account_denies_pct_caps() {
        let pos = perp("BTCUSDT", OrderSide::Buy, "1", "20000", "18000"); // −2000 uPnL
        let acct = account(&[bal("USDT", "1000")], vec![pos], &[]);
        let limits = PortfolioLimits { max_total_exposure_pct: Some(dec("0.8")), ..Default::default() };
        let snap = evaluate_portfolio_limits(&acct, "ETHUSDT", dec("10"), &limits);
        assert!(matches!(snap.decision, RiskDecision::Deny { .. }));
    }
}
