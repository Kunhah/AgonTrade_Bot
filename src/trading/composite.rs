//! Composite strategy: several directional strategies act as SIGNALS feeding
//! one position.
//!
//! Each member is one of the catalog's long-or-cash rules and votes a target
//! exposure in `[0, 1]` on every closed bar. The bot holds the equal-weight
//! average of the votes, optionally scaled down by a volatility target, and
//! moves there through the same target-weight rebalance the trend gate and the
//! Agon AI trader use.
//!
//! Members are long-or-cash on purpose. The market-neutral and order-ladder
//! strategies (funding fade, cash-and-carry, grid, market making) do not reduce
//! to a buy signal: netting them into one position would remove what makes
//! them work, so they stay as their own bot types and combine at the capital
//! level (see the `diversified_book` template).
//!
//! Weights are fixed and equal so there is nothing to fit. Bar counts are
//! calibrated for 1h bars, like the catalog templates they mirror.
//!
//! Everything here is pure (no IO): the live engine and the backtest call the
//! same [`step`] on consecutive bars, so a backtest of this module is a
//! backtest of the live behaviour.

use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::brokers::Kline;
use crate::regime::{classify_current, Regime, RegimeRuntimeState, RegimeThresholds};
use crate::trading::vol_targeting::realized_annualized_vol;

/// ADX period used by the live regime filter (`engine.rs` regime classifier).
const REGIME_ADX_PERIOD: usize = 14;
/// The live regime classifier never uses fewer than this many bars.
const REGIME_MIN_WINDOW: usize = 50;

/// One voting member. Each mirrors the decision rule of a catalog strategy.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MemberSpec {
    /// Drawdown Shield rule: fully long while the close is at or above the
    /// simple moving average of `bars` closes, cash below it.
    ///
    /// `confirm_days` (default 0 = flip on the first bar) makes the member
    /// switch only after the close has stayed on the new side of the average
    /// for that many days in a row (Hui & Chan's confirmation wait). On 1h bars
    /// an unconfirmed 200/400-bar average is crossed ~200–300 times a year, and
    /// the fees on that churn cost more than the signal earns.
    TrendMa {
        bars: usize,
        #[serde(default, skip_serializing_if = "is_zero")]
        confirm_days: u32,
    },
    /// Trend Participation rule: long while the confirmed (hysteresis-
    /// filtered) market regime is bull-trending, cash in any other regime.
    RegimeBull {
        window_bars: usize,
        adx_trending: f64,
        vol_high: f64,
        hysteresis_days: u32,
    },
    /// Long-only Donchian channel breakout: go long when the close breaks the
    /// highest high of the previous `entry_period` bars, exit when it breaks
    /// the lowest low of the previous `exit_period` bars.
    Donchian { entry_period: usize, exit_period: usize },
}

fn is_zero(v: &u32) -> bool {
    *v == 0
}

impl MemberSpec {
    /// Bars of history this member needs before it can vote.
    pub fn required_bars(&self) -> usize {
        match self {
            MemberSpec::TrendMa { bars, .. } => *bars,
            MemberSpec::RegimeBull { window_bars, .. } => {
                (*window_bars).max(REGIME_MIN_WINDOW).max(REGIME_ADX_PERIOD * 2 + 4)
            }
            MemberSpec::Donchian { entry_period, exit_period } => {
                (*entry_period).max(*exit_period) + 1
            }
        }
    }

    /// Short human label for the decision log.
    pub fn label(&self) -> String {
        match self {
            MemberSpec::TrendMa { bars, confirm_days: 0 } => format!("{bars}-bar trend"),
            MemberSpec::TrendMa { bars, confirm_days } => format!("{bars}-bar trend ({confirm_days}d confirm)"),
            MemberSpec::RegimeBull { .. } => "bull regime".to_string(),
            MemberSpec::Donchian { entry_period, exit_period } => {
                format!("Donchian {entry_period}/{exit_period}")
            }
        }
    }

    fn validate(&self) -> Result<(), String> {
        match self {
            MemberSpec::TrendMa { bars, confirm_days } => {
                if *bars < 2 {
                    Err("trend_ma.bars must be at least 2".into())
                } else if *confirm_days > 30 {
                    Err("trend_ma.confirm_days must not exceed 30".into())
                } else {
                    Ok(())
                }
            }
            MemberSpec::RegimeBull { window_bars, adx_trending, vol_high, .. } => {
                if *window_bars < 10 {
                    return Err("regime_bull.window_bars must be at least 10".into());
                }
                if !(adx_trending.is_finite() && *adx_trending > 0.0) {
                    return Err("regime_bull.adx_trending must be > 0".into());
                }
                if !(vol_high.is_finite() && *vol_high > 0.0) {
                    return Err("regime_bull.vol_high must be > 0".into());
                }
                Ok(())
            }
            MemberSpec::Donchian { entry_period, exit_period } => {
                if *entry_period < 2 || *exit_period < 2 {
                    Err("donchian periods must be at least 2".into())
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }
    }
}

/// Config for a `bot_type == "composite"` bot. Rides on the
/// `indicator_config` JSON column like the other sub-configs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct CompositeConfig {
    /// The voting members. Each gets an equal share of the position.
    pub members: Vec<MemberSpec>,
    /// Scale the averaged vote down so the position's realized volatility
    /// targets this annualized level (never scales up past `max_weight`).
    /// `None` disables vol scaling.
    pub target_annualized_vol: Option<f64>,
    /// Lookback (bars) for the realized volatility estimate.
    pub vol_lookback_bars: usize,
    /// Only rebalance when the target moved at least this much (fraction of
    /// equity) since the last applied target. Exits to zero always go through.
    pub rebalance_band: f64,
    /// Hard cap on the final target weight.
    pub max_weight: f64,
}

impl Default for CompositeConfig {
    /// The catalog's directional rules at their catalog defaults: Drawdown
    /// Shield (400), Drawdown Shield fast (200), Trend Participation's regime
    /// filter, and a 20/10-day Donchian channel; vol target 70% over 168 bars
    /// like the shield templates.
    fn default() -> Self {
        Self {
            members: vec![
                MemberSpec::TrendMa { bars: 400, confirm_days: 0 },
                MemberSpec::TrendMa { bars: 200, confirm_days: 0 },
                MemberSpec::RegimeBull {
                    window_bars: 84,
                    adx_trending: 24.0,
                    vol_high: 0.85,
                    hysteresis_days: 2,
                },
                MemberSpec::Donchian { entry_period: 480, exit_period: 240 },
            ],
            target_annualized_vol: Some(0.70),
            vol_lookback_bars: 168,
            rebalance_band: 0.10,
            max_weight: 1.0,
        }
    }
}

impl CompositeConfig {
    /// Bars of history needed before the composite can produce a target.
    pub fn required_bars(&self) -> usize {
        let members = self.members.iter().map(MemberSpec::required_bars).max().unwrap_or(0);
        let vol = if self.target_annualized_vol.is_some() { self.vol_lookback_bars + 1 } else { 0 };
        members.max(vol).max(2)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.members.is_empty() {
            return Err("composite_config.members must not be empty".into());
        }
        if self.members.len() > 16 {
            return Err("composite_config.members must not exceed 16".into());
        }
        for m in &self.members {
            m.validate()?;
        }
        if let Some(v) = self.target_annualized_vol {
            if !(v.is_finite() && v > 0.0) {
                return Err("composite_config.target_annualized_vol must be > 0".into());
            }
            if self.vol_lookback_bars < 3 {
                return Err("composite_config.vol_lookback_bars must be at least 3".into());
            }
        }
        if !(0.0..=1.0).contains(&self.rebalance_band) {
            return Err("composite_config.rebalance_band must be within [0, 1]".into());
        }
        if !(self.max_weight > 0.0 && self.max_weight <= 1.0) {
            return Err("composite_config.max_weight must be within (0, 1]".into());
        }
        // The live stream buffer holds 2000 bars; keep room to prime state.
        if self.required_bars() > 1_500 {
            return Err("composite_config needs more than 1500 bars of history".into());
        }
        Ok(())
    }
}

/// Timeframe facts the members need.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    pub bars_per_day: u32,
    pub bars_per_year: f64,
}

impl Clock {
    pub fn for_timeframe(timeframe: &str) -> Self {
        Self {
            bars_per_day: crate::regime::bars_per_day_for_timeframe(timeframe),
            bars_per_year: crate::trading::vol_targeting::bars_per_year(timeframe),
        }
    }
}

/// Per-member memory (only the stateful members use it).
#[derive(Debug, Clone, Default)]
struct MemberState {
    regime: Option<RegimeRuntimeState>,
    long: bool,
    /// Whether the member has voted yet (the trend member starts on the side
    /// of its first bar instead of waiting out a confirmation from cash).
    started: bool,
    /// Consecutive bars the raw signal has disagreed with `long`.
    pending: u32,
}

/// Composite memory across bars. Rebuilt from history by [`prime`] after a
/// restart, so it does not need to be persisted.
#[derive(Debug, Clone, Default)]
pub struct CompositeState {
    pub primed: bool,
    members: Vec<MemberState>,
    /// Last target the engine actually applied (drives the rebalance band).
    pub last_applied: Option<f64>,
}

/// One member's vote on the current bar.
#[derive(Debug, Clone, PartialEq)]
pub struct Vote {
    pub label: String,
    pub weight: f64,
}

/// The composite's output on the current bar.
#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    pub votes: Vec<Vote>,
    /// Equal-weight average of the votes, before vol scaling.
    pub average: f64,
    /// Multiplier from the vol target (1.0 when disabled or vol is low).
    pub vol_scale: f64,
    /// Final target exposure in `[0, max_weight]`.
    pub target: f64,
}

impl Decision {
    /// One-line explanation for the decision journal.
    pub fn summary(&self) -> String {
        let long = self.votes.iter().filter(|v| v.weight > 0.0).count();
        let parts: Vec<String> = self
            .votes
            .iter()
            .map(|v| format!("{} {}", v.label, if v.weight > 0.0 { "long" } else { "cash" }))
            .collect();
        let mut s = format!(
            "{long} of {} signals long ({}) → {:.0}% target",
            self.votes.len(),
            parts.join(", "),
            self.target * 100.0
        );
        if self.vol_scale < 0.999 {
            s.push_str(&format!(" (vol scale {:.2})", self.vol_scale));
        }
        s
    }
}

fn close_f(k: &Kline) -> f64 {
    k.close.to_f64().unwrap_or(0.0)
}

fn high_f(k: &Kline) -> f64 {
    k.high.to_f64().unwrap_or_else(|| close_f(k))
}

fn low_f(k: &Kline) -> f64 {
    k.low.to_f64().unwrap_or_else(|| close_f(k))
}

/// Advance one member to the last bar of `bars` and return its vote, or
/// `None` while it lacks history.
fn member_vote(spec: &MemberSpec, st: &mut MemberState, bars: &[Kline], clock: Clock) -> Option<f64> {
    let n = bars.len();
    if n < spec.required_bars() {
        return None;
    }
    let close = close_f(&bars[n - 1]);
    match spec {
        MemberSpec::TrendMa { bars: len, confirm_days } => {
            let sum: f64 = bars[n - len..].iter().map(close_f).sum();
            let sma = sum / *len as f64;
            let raw = close >= sma;
            let confirm_bars = confirm_days.saturating_mul(clock.bars_per_day);
            if !st.started {
                st.started = true;
                st.long = raw;
                st.pending = 0;
            } else if raw == st.long {
                st.pending = 0;
            } else {
                st.pending += 1;
                if st.pending >= confirm_bars.max(1) {
                    st.long = raw;
                    st.pending = 0;
                }
            }
            Some(if st.long { 1.0 } else { 0.0 })
        }
        MemberSpec::RegimeBull { window_bars, adx_trending, vol_high, hysteresis_days } => {
            let take = (*window_bars).max(REGIME_MIN_WINDOW).min(n);
            let thr = RegimeThresholds { adx_trending: *adx_trending, vol_high: *vol_high };
            let raw = classify_current(&bars[n - take..], REGIME_ADX_PERIOD, &thr, clock.bars_per_year)?;
            let hysteresis_bars = hysteresis_days.saturating_mul(clock.bars_per_day);
            match st.regime.as_mut() {
                Some(r) => {
                    r.observe(raw, hysteresis_bars);
                }
                None => st.regime = Some(RegimeRuntimeState::new(raw)),
            }
            let active = st.regime.as_ref().map(|r| r.active_regime)?;
            Some(if active == Regime::BullTrending { 1.0 } else { 0.0 })
        }
        MemberSpec::Donchian { entry_period, exit_period } => {
            let prev = &bars[..n - 1];
            let entry_high = prev[prev.len() - entry_period..]
                .iter()
                .map(high_f)
                .fold(f64::MIN, f64::max);
            let exit_low = prev[prev.len() - exit_period..]
                .iter()
                .map(low_f)
                .fold(f64::MAX, f64::min);
            if !st.long && close > entry_high {
                st.long = true;
            } else if st.long && close < exit_low {
                st.long = false;
            }
            Some(if st.long { 1.0 } else { 0.0 })
        }
    }
}

/// Evaluate the composite on the last bar of `bars`, advancing member state.
/// Call it on consecutive bars. Returns `None` while warming up.
pub fn step(cfg: &CompositeConfig, bars: &[Kline], clock: Clock, state: &mut CompositeState) -> Option<Decision> {
    if bars.len() < cfg.required_bars() {
        return None;
    }
    if state.members.len() != cfg.members.len() {
        state.members = vec![MemberState::default(); cfg.members.len()];
    }
    let mut votes = Vec::with_capacity(cfg.members.len());
    let mut ready = true;
    for (spec, st) in cfg.members.iter().zip(state.members.iter_mut()) {
        // Advance every member even when another is not ready, so stateful
        // members never skip a bar.
        match member_vote(spec, st, bars, clock) {
            Some(w) => votes.push(Vote { label: spec.label(), weight: w }),
            None => ready = false,
        }
    }
    if !ready {
        return None;
    }
    let average = votes.iter().map(|v| v.weight).sum::<f64>() / votes.len() as f64;
    let vol_scale = match cfg.target_annualized_vol {
        Some(target) => {
            let n = bars.len();
            let closes: Vec<f64> = bars[n - (cfg.vol_lookback_bars + 1)..].iter().map(close_f).collect();
            match realized_annualized_vol(&closes, clock.bars_per_year) {
                Some(vol) if vol > 0.0 => (target / vol).min(1.0),
                _ => 1.0,
            }
        }
        None => 1.0,
    };
    let target = (average * vol_scale).clamp(0.0, cfg.max_weight);
    Some(Decision { votes, average, vol_scale, target })
}

/// Rebuild member state from history after a (re)start: replay [`step`] over
/// every bar except the last, so the next `step(bars)` call continues as if
/// the composite had been running all along (as far as `bars` reaches back).
pub fn prime(cfg: &CompositeConfig, bars: &[Kline], clock: Clock, state: &mut CompositeState) {
    state.members = vec![MemberState::default(); cfg.members.len()];
    let start = cfg.required_bars().max(1);
    for end in start..bars.len() {
        let _ = step(cfg, &bars[..end], clock, state);
    }
    state.primed = true;
}

/// Whether the engine should move the position from `last` to `target`.
pub fn should_rebalance(last: Option<f64>, target: f64, band: f64) -> bool {
    match last {
        None => true,
        Some(prev) => {
            (target <= 0.0 && prev > 0.0) || (target - prev).abs() >= band.max(1e-9)
        }
    }
}

/// Backtest result for one symbol.
#[derive(Debug, Clone, Serialize)]
pub struct BacktestReport {
    pub bars: usize,
    pub total_return: f64,
    pub cagr: f64,
    pub sharpe: f64,
    pub max_drawdown: f64,
    pub avg_exposure: f64,
    pub rebalances: usize,
    pub turnover: f64,
    pub hold_total_return: f64,
    pub hold_cagr: f64,
    pub hold_sharpe: f64,
    pub hold_max_drawdown: f64,
}

fn stats(rets: &[f64], bars_per_year: f64) -> (f64, f64, f64, f64) {
    let mut eq = 1.0_f64;
    let mut peak = 1.0_f64;
    let mut mdd = 0.0_f64;
    for r in rets {
        eq *= 1.0 + r;
        peak = peak.max(eq);
        mdd = mdd.max(1.0 - eq / peak);
    }
    let n = rets.len().max(1) as f64;
    let years = n / bars_per_year;
    let cagr = if years > 0.0 && eq > 0.0 { eq.powf(1.0 / years) - 1.0 } else { 0.0 };
    let mean = rets.iter().sum::<f64>() / n;
    let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0).max(1.0);
    let sharpe = if var > 0.0 { mean / var.sqrt() * bars_per_year.sqrt() } else { 0.0 };
    (eq - 1.0, cagr, sharpe, mdd)
}

/// Bar-by-bar backtest using the live decision path: the target decided on
/// bar `i`'s close is held over bar `i+1`, rebalances respect the band, and
/// each rebalance pays `fee_bps` on the traded fraction of equity. Weights
/// drift with price between rebalances, like a real spot position.
pub fn backtest(cfg: &CompositeConfig, bars: &[Kline], clock: Clock, fee_bps: f64) -> BacktestReport {
    backtest_with_cash_yield(cfg, bars, clock, fee_bps, 0.0)
}

/// [`backtest`] where the uninvested share of equity earns `cash_yield_annual`
/// (e.g. 0.03 = 3%/yr, compounded per bar). This is an ASSUMPTION about what
/// idle cash could earn (exchange savings, a permanent cash-and-carry), not
/// something the live engine does today; the buy-and-hold side holds no cash.
pub fn backtest_with_cash_yield(
    cfg: &CompositeConfig,
    bars: &[Kline],
    clock: Clock,
    fee_bps: f64,
    cash_yield_annual: f64,
) -> BacktestReport {
    let cash_r = (1.0 + cash_yield_annual).powf(1.0 / clock.bars_per_year) - 1.0;
    let mut state = CompositeState::default();
    let fee = fee_bps / 10_000.0;
    let mut w = 0.0_f64; // current weight in the asset
    let mut strat = Vec::with_capacity(bars.len());
    let mut hold = Vec::with_capacity(bars.len());
    let mut exposure_sum = 0.0;
    let mut rebalances = 0;
    let mut turnover = 0.0;
    let start = cfg.required_bars();
    for i in start..bars.len() {
        if let Some(d) = step(cfg, &bars[..=i], clock, &mut state) {
            if should_rebalance(state.last_applied, d.target, cfg.rebalance_band) {
                let traded = (d.target - w).abs();
                // Mirror the live 2%-of-equity no-churn band.
                if traded >= 0.02 || (d.target == 0.0 && w > 0.0) {
                    turnover += traded;
                    rebalances += 1;
                    w = d.target;
                    strat.push(-traded * fee);
                } else {
                    strat.push(0.0);
                }
                state.last_applied = Some(d.target);
            } else {
                strat.push(0.0);
            }
        } else {
            strat.push(0.0);
        }
        // Hold `w` over the next bar.
        if i + 1 < bars.len() {
            let r = close_f(&bars[i + 1]) / close_f(&bars[i]) - 1.0;
            let last = strat.len() - 1;
            strat[last] += w * r + (1.0 - w) * cash_r;
            hold.push(r);
            exposure_sum += w;
            // Drift the weight with the price move (and the cash accrual).
            let eq = 1.0 + w * r + (1.0 - w) * cash_r;
            if eq > 0.0 {
                w = w * (1.0 + r) / eq;
            }
        }
    }
    let n = hold.len();
    strat.truncate(n);
    let (tr, cagr, sharpe, mdd) = stats(&strat, clock.bars_per_year);
    let (htr, hcagr, hsharpe, hmdd) = stats(&hold, clock.bars_per_year);
    BacktestReport {
        bars: n,
        total_return: tr,
        cagr,
        sharpe,
        max_drawdown: mdd,
        avg_exposure: if n > 0 { exposure_sum / n as f64 } else { 0.0 },
        rebalances,
        turnover,
        hold_total_return: htr,
        hold_cagr: hcagr,
        hold_sharpe: hsharpe,
        hold_max_drawdown: hmdd,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal::prelude::FromPrimitive;

    fn bar(i: usize, c: f64) -> Kline {
        let d = Decimal::from_f64(c).unwrap();
        Kline {
            open_time: i as i64 * 3_600_000,
            open: d,
            high: Decimal::from_f64(c * 1.001).unwrap(),
            low: Decimal::from_f64(c * 0.999).unwrap(),
            close: d,
            volume: Decimal::ONE,
            close_time: i as i64 * 3_600_000 + 3_600_000,
        }
    }

    fn series(f: impl Fn(usize) -> f64, n: usize) -> Vec<Kline> {
        (0..n).map(|i| bar(i, f(i))).collect()
    }

    fn clock() -> Clock {
        Clock::for_timeframe("1h")
    }

    fn simple_cfg() -> CompositeConfig {
        CompositeConfig {
            members: vec![MemberSpec::TrendMa { bars: 20, confirm_days: 0 }, MemberSpec::Donchian { entry_period: 10, exit_period: 5 }],
            target_annualized_vol: None,
            ..CompositeConfig::default()
        }
    }

    #[test]
    fn default_config_is_valid() {
        CompositeConfig::default().validate().unwrap();
    }

    #[test]
    fn warms_up_then_votes() {
        let cfg = simple_cfg();
        let bars = series(|i| 100.0 + i as f64, 30);
        let mut st = CompositeState::default();
        assert!(step(&cfg, &bars[..15], clock(), &mut st).is_none());
        let mut st = CompositeState::default();
        prime(&cfg, &bars, clock(), &mut st);
        let d = step(&cfg, &bars, clock(), &mut st).unwrap();
        assert_eq!(d.target, 1.0, "steady uptrend: both members long");
    }

    #[test]
    fn downtrend_goes_to_cash() {
        let cfg = simple_cfg();
        let bars = series(|i| 200.0 - i as f64, 40);
        let mut st = CompositeState::default();
        prime(&cfg, &bars, clock(), &mut st);
        let d = step(&cfg, &bars, clock(), &mut st).unwrap();
        assert_eq!(d.target, 0.0);
    }

    #[test]
    fn split_vote_averages() {
        // Steady rise, then a pullback to 125: still above the 20-bar SMA
        // (~119.5) but below the 5-bar SMA (~127.7), so the votes split.
        let mut closes: Vec<f64> = (0..30).map(|i| 100.0 + i as f64).collect();
        closes.push(129.5);
        closes.push(125.0);
        let cfg = CompositeConfig {
            members: vec![MemberSpec::TrendMa { bars: 20, confirm_days: 0 }, MemberSpec::TrendMa { bars: 5, confirm_days: 0 }],
            target_annualized_vol: None,
            ..CompositeConfig::default()
        };
        let bars: Vec<Kline> = closes.iter().enumerate().map(|(i, c)| bar(i, *c)).collect();
        let mut st = CompositeState::default();
        prime(&cfg, &bars, clock(), &mut st);
        let d = step(&cfg, &bars, clock(), &mut st).unwrap();
        assert_eq!(d.average, 0.5);
        assert!(d.summary().contains("1 of 2 signals long"));
    }

    #[test]
    fn prime_matches_continuous_run() {
        let cfg = simple_cfg();
        let bars = series(|i| 100.0 + 10.0 * ((i as f64) / 7.0).sin() + i as f64 * 0.1, 200);
        let mut live = CompositeState::default();
        let mut last = None;
        for end in cfg.required_bars()..=bars.len() {
            last = step(&cfg, &bars[..end], clock(), &mut live);
        }
        let mut restarted = CompositeState::default();
        prime(&cfg, &bars, clock(), &mut restarted);
        let after = step(&cfg, &bars, clock(), &mut restarted);
        assert_eq!(last, after);
    }

    #[test]
    fn rebalance_band() {
        assert!(should_rebalance(None, 0.3, 0.1));
        assert!(!should_rebalance(Some(0.5), 0.55, 0.1));
        assert!(should_rebalance(Some(0.5), 0.75, 0.1));
        assert!(should_rebalance(Some(0.05), 0.0, 0.1), "exits to cash always go through");
    }

    #[test]
    fn vol_scale_caps_exposure() {
        let mut cfg = simple_cfg();
        cfg.target_annualized_vol = Some(0.05);
        cfg.vol_lookback_bars = 20;
        // Choppy uptrend → realized vol far above 5% annualized.
        let bars = series(|i| 100.0 + i as f64 + if i % 2 == 0 { 2.0 } else { -2.0 }, 60);
        let mut st = CompositeState::default();
        prime(&cfg, &bars, clock(), &mut st);
        let d = step(&cfg, &bars, clock(), &mut st).unwrap();
        assert!(d.vol_scale < 1.0);
        assert!(d.target <= d.average);
    }

    #[test]
    fn backtest_uptrend_tracks_hold_and_downtrend_avoids_loss() {
        let cfg = simple_cfg();
        let up = series(|i| 100.0 * 1.001_f64.powi(i as i32), 500);
        let r = backtest(&cfg, &up, clock(), 10.0);
        assert!(r.total_return > 0.0);
        assert!(r.total_return <= r.hold_total_return + 1e-9);
        let down = series(|i| 100.0 * 0.999_f64.powi(i as i32), 500);
        let r = backtest(&cfg, &down, clock(), 10.0);
        assert!(r.total_return > r.hold_total_return);
        assert!(r.max_drawdown < r.hold_max_drawdown);
    }

    fn ma_only(confirm_days: u32) -> CompositeConfig {
        CompositeConfig {
            members: vec![MemberSpec::TrendMa { bars: 20, confirm_days }],
            target_annualized_vol: None,
            ..CompositeConfig::default()
        }
    }

    /// Uptrend that then whipsaws around its 20-bar average for a while.
    fn whipsaw() -> Vec<Kline> {
        series(
            |i| if i < 60 { 100.0 + i as f64 } else { 150.0 + if (i / 3) % 2 == 0 { 6.0 } else { -6.0 } },
            600,
        )
    }

    #[test]
    fn confirmation_wait_cuts_whipsaw_trades() {
        let bars = whipsaw();
        let fast = backtest(&ma_only(0), &bars, clock(), 10.0);
        let slow = backtest(&ma_only(1), &bars, clock(), 10.0);
        assert!(fast.rebalances > 50, "unconfirmed MA should churn: {}", fast.rebalances);
        assert!(slow.rebalances * 10 < fast.rebalances, "{} vs {}", slow.rebalances, fast.rebalances);
    }

    #[test]
    fn confirmation_wait_still_exits_a_real_downtrend() {
        let mut closes: Vec<f64> = (0..60).map(|i| 100.0 + i as f64).collect();
        closes.extend((0..60).map(|i| 159.0 - 2.0 * i as f64));
        let bars: Vec<Kline> = closes.iter().enumerate().map(|(i, c)| bar(i, *c)).collect();
        let cfg = ma_only(1); // 1 day = 24 bars on 1h
        let mut st = CompositeState::default();
        let mut first_cash = None;
        for end in cfg.required_bars()..=bars.len() {
            if let Some(d) = step(&cfg, &bars[..end], clock(), &mut st) {
                if d.target == 0.0 && first_cash.is_none() {
                    first_cash = Some(end);
                }
            }
        }
        let first_cash = first_cash.expect("must exit");
        // The close drops below the 20-bar SMA a few bars into the decline;
        // the member waits 24 more bars before leaving.
        assert!(first_cash >= 60 + 24 && first_cash <= 60 + 40, "exited at {first_cash}");
    }

    #[test]
    fn confirm_days_zero_matches_old_rule_and_old_json() {
        let old: MemberSpec = serde_json::from_str(r#"{"kind":"trend_ma","bars":400}"#).unwrap();
        assert_eq!(old, MemberSpec::TrendMa { bars: 400, confirm_days: 0 });
        assert_eq!(serde_json::to_string(&old).unwrap(), r#"{"kind":"trend_ma","bars":400}"#);
        let with: MemberSpec = serde_json::from_str(r#"{"kind":"trend_ma","bars":400,"confirm_days":2}"#).unwrap();
        assert_eq!(with, MemberSpec::TrendMa { bars: 400, confirm_days: 2 });
        assert!(MemberSpec::TrendMa { bars: 400, confirm_days: 31 }.validate().is_err());
    }

    #[test]
    fn cash_yield_only_accrues_on_cash() {
        let cfg = simple_cfg();
        // Steady decline: both members sit in cash all year, so the cash leg
        // earns roughly the full 3%.
        let down = series(|i| 100.0 * 0.9999_f64.powi(i as i32), 24 * 365 + 40);
        let r0 = backtest(&cfg, &down, clock(), 0.0);
        let r3 = backtest_with_cash_yield(&cfg, &down, clock(), 0.0, 0.03);
        assert!(r3.total_return > r0.total_return + 0.025, "{} vs {}", r3.total_return, r0.total_return);
        let up = series(|i| 100.0 * 1.001_f64.powi(i as i32), 500);
        let a = backtest(&cfg, &up, clock(), 10.0);
        let b = backtest_with_cash_yield(&cfg, &up, clock(), 10.0, 0.03);
        // Fully invested in a steady uptrend: the yield barely matters.
        assert!((b.total_return - a.total_return).abs() < 0.01);
    }

    #[test]
    fn config_roundtrips_json() {
        let cfg = CompositeConfig::default();
        let s = serde_json::to_string(&cfg).unwrap();
        assert!(s.contains("\"kind\":\"trend_ma\""));
        assert!(!s.contains("confirm_days"), "default presets keep their exact JSON");
        let back: CompositeConfig = serde_json::from_str(&s).unwrap();
        assert_eq!(cfg, back);
    }
}
