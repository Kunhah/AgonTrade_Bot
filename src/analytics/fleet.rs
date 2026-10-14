//! Pure fleet analytics for the bot terminal: what a fill stream says about
//! holding behaviour and open inventory, and how a bot's realized equity
//! compares with simply holding its pair over the same days.
//!
//! [`TradePoint`](super::performance::TradePoint) carries no quantity or price,
//! so the inventory functions here take a [`Fill`], which does. Like the rest of
//! `analytics` these functions have no DB or async dependency.
//!
//! Inventory is modelled long-only and FIFO, matching how `trading_history`
//! records spot and one-way perp bots: BUY opens or extends, SELL closes the
//! oldest lots first. A SELL larger than the open inventory closes what is
//! there and the excess is ignored rather than turned into a short.

use std::collections::{BTreeMap, VecDeque};

use chrono::{Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};

pub const MS_PER_DAY: i64 = 86_400_000;

/// Inventory below this many base units is treated as flat (rounding residue).
const QTY_EPSILON: f64 = 1e-12;

/// One recorded fill with the quantity and price the inventory model needs.
#[derive(Debug, Clone, Copy)]
pub struct Fill {
    pub timestamp_ms: i64,
    pub is_sell: bool,
    /// Base-asset quantity, positive.
    pub quantity: f64,
    pub price: f64,
}

/// Holding behaviour over a window.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HoldStats {
    /// Quantity-weighted mean time a closed unit was held, in days, over closes
    /// inside the window. `None` when nothing closed in the window.
    pub avg_hold_days: Option<f64>,
    /// Share of the window with non-zero inventory, 0–100.
    pub time_in_market_pct: f64,
}

/// What is still open after every fill: FIFO lots summed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenPosition {
    pub quantity: f64,
    /// Quantity-weighted entry price of the remaining lots; `0.0` when flat.
    pub avg_entry: f64,
}

impl OpenPosition {
    pub fn is_open(&self) -> bool {
        self.quantity > QTY_EPSILON
    }

    /// Unrealized P&L at `mark`, quote currency. `None` when flat.
    pub fn unrealized(&self, mark: f64) -> Option<f64> {
        self.is_open().then(|| self.quantity * (mark - self.avg_entry))
    }
}

fn sorted(fills: &[Fill]) -> Vec<Fill> {
    let mut v: Vec<Fill> = fills
        .iter()
        .copied()
        .filter(|f| f.quantity > 0.0 && f.quantity.is_finite())
        .collect();
    v.sort_by_key(|f| f.timestamp_ms);
    v
}

/// Average hold and time in market over `[window_start_ms, now_ms]`.
///
/// Fills before the window still matter: a lot bought before the window and
/// sold inside it counts its full age, and inventory carried into the window
/// counts as time in market from the window start.
pub fn hold_stats(fills: &[Fill], window_start_ms: i64, now_ms: i64) -> HoldStats {
    let window = (now_ms - window_start_ms).max(1);
    let mut lots: VecDeque<(i64, f64)> = VecDeque::new();
    let mut held_qty_ms = 0.0_f64;
    let mut closed_qty = 0.0_f64;
    let mut in_market_ms: i64 = 0;
    // When inventory last went from flat to open; `None` while flat.
    let mut open_since: Option<i64> = None;

    let add_exposure = |from: i64, to: i64, acc: &mut i64| {
        let a = from.max(window_start_ms);
        let b = to.min(now_ms);
        if b > a {
            *acc += b - a;
        }
    };

    for f in sorted(fills) {
        if f.is_sell {
            let mut remaining = f.quantity;
            while remaining > QTY_EPSILON {
                let Some(front) = lots.front_mut() else { break };
                let take = remaining.min(front.1);
                if f.timestamp_ms >= window_start_ms {
                    held_qty_ms += take * (f.timestamp_ms - front.0) as f64;
                    closed_qty += take;
                }
                front.1 -= take;
                remaining -= take;
                if front.1 <= QTY_EPSILON {
                    lots.pop_front();
                }
            }
            if lots.is_empty() {
                if let Some(since) = open_since.take() {
                    add_exposure(since, f.timestamp_ms, &mut in_market_ms);
                }
            }
        } else {
            if lots.is_empty() {
                open_since = Some(f.timestamp_ms);
            }
            lots.push_back((f.timestamp_ms, f.quantity));
        }
    }
    if let Some(since) = open_since {
        add_exposure(since, now_ms, &mut in_market_ms);
    }

    HoldStats {
        avg_hold_days: (closed_qty > QTY_EPSILON)
            .then(|| held_qty_ms / closed_qty / MS_PER_DAY as f64),
        time_in_market_pct: (in_market_ms as f64 / window as f64 * 100.0).clamp(0.0, 100.0),
    }
}

/// Inventory left after replaying every fill FIFO.
pub fn open_position(fills: &[Fill]) -> OpenPosition {
    let mut lots: VecDeque<(f64, f64)> = VecDeque::new(); // (qty, price)
    for f in sorted(fills) {
        if f.is_sell {
            let mut remaining = f.quantity;
            while remaining > QTY_EPSILON {
                let Some(front) = lots.front_mut() else { break };
                let take = remaining.min(front.0);
                front.0 -= take;
                remaining -= take;
                if front.0 <= QTY_EPSILON {
                    lots.pop_front();
                }
            }
        } else {
            lots.push_back((f.quantity, f.price));
        }
    }
    let quantity: f64 = lots.iter().map(|l| l.0).sum();
    if quantity <= QTY_EPSILON {
        return OpenPosition::default();
    }
    let cost: f64 = lots.iter().map(|l| l.0 * l.1).sum();
    OpenPosition {
        quantity,
        avg_entry: cost / quantity,
    }
}

/// UTC midnight at or before `ms`.
pub fn day_floor(ms: i64) -> i64 {
    ms.div_euclid(MS_PER_DAY) * MS_PER_DAY
}

/// Realized P&L per UTC day for `days` days starting at `start_day_ms`
/// (a [`day_floor`]ed timestamp). `daily` maps day-start ms → P&L; days with
/// nothing recorded are zero.
pub fn daily_series(daily: &BTreeMap<i64, f64>, start_day_ms: i64, days: usize) -> Vec<f64> {
    (0..days)
        .map(|i| {
            daily
                .get(&(start_day_ms + i as i64 * MS_PER_DAY))
                .copied()
                .unwrap_or(0.0)
        })
        .collect()
}

/// Equity relative to the start of the window, as a multiple (`1.0` = flat),
/// from per-day realized P&L on a capital base.
pub fn relative_equity(daily_pnl: &[f64], capital_base: f64) -> Vec<f64> {
    let mut eq = 1.0;
    daily_pnl
        .iter()
        .map(|p| {
            if capital_base > 0.0 {
                eq += p / capital_base;
            }
            eq
        })
        .collect()
}

/// Percent drawdown series (≤ 0) of a relative-equity curve.
pub fn drawdown_series(equity: &[f64]) -> Vec<f64> {
    let mut peak = f64::MIN;
    equity
        .iter()
        .map(|e| {
            peak = peak.max(*e);
            if peak > 0.0 {
                ((e - peak) / peak * 100.0).min(0.0)
            } else {
                0.0
            }
        })
        .collect()
}

/// Return and risk of a daily realized-P&L series on a capital base.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SeriesStats {
    pub return_pct: Option<f64>,
    pub sharpe: Option<f64>,
    pub sortino: Option<f64>,
    /// Deepest peak-to-trough of the relative equity, percent (≤ 0).
    pub max_drawdown_pct: Option<f64>,
    /// Where equity sits now against its running peak, percent (≤ 0).
    pub current_drawdown_pct: Option<f64>,
}

/// Annualized (365-day) stats of `daily_pnl` measured against `capital_base`.
/// Every day of the window counts, including days with no closes, so a bot
/// that sat flat is not credited with a Sharpe built from its trading days
/// only. Everything is `None` without a positive capital base.
pub fn series_stats(daily_pnl: &[f64], capital_base: f64) -> SeriesStats {
    if capital_base <= 0.0 || daily_pnl.is_empty() {
        return SeriesStats::default();
    }
    let equity = relative_equity(daily_pnl, capital_base);
    let dd = drawdown_series(&equity);
    // Daily returns on the equity at the start of each day.
    let mut prev = 1.0;
    let rets: Vec<f64> = equity
        .iter()
        .map(|e| {
            let r = if prev > 0.0 { e / prev - 1.0 } else { 0.0 };
            prev = *e;
            r
        })
        .collect();
    let n = rets.len() as f64;
    let mean = rets.iter().sum::<f64>() / n;
    let sd = (rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / n).sqrt();
    let dsd = (rets.iter().map(|r| r.min(0.0).powi(2)).sum::<f64>() / n).sqrt();
    let ann = 365f64.sqrt();
    SeriesStats {
        return_pct: equity.last().map(|e| (e - 1.0) * 100.0),
        sharpe: (rets.len() >= 2 && sd > 0.0).then(|| mean / sd * ann),
        sortino: (rets.len() >= 2 && dsd > 0.0).then(|| mean / dsd * ann),
        max_drawdown_pct: dd.iter().copied().reduce(f64::min),
        current_drawdown_pct: dd.last().copied(),
    }
}

/// Daily closes keyed by day-start ms.
pub type Closes = BTreeMap<i64, f64>;

/// The close on `day_ms`, or the most recent one before it.
pub fn close_at_or_before(closes: &Closes, day_ms: i64) -> Option<f64> {
    closes.range(..=day_ms).next_back().map(|(_, c)| *c)
}

/// Buy-and-hold return, percent, from the close before `start_day_ms` (the
/// price you could have bought at when the window opened) to the latest close.
pub fn hold_return_pct(closes: &Closes, start_day_ms: i64) -> Option<f64> {
    let entry = close_at_or_before(closes, start_day_ms - MS_PER_DAY)
        .or_else(|| closes.range(start_day_ms..).next().map(|(_, c)| *c))?;
    let last = closes.values().next_back().copied()?;
    (entry > 0.0).then(|| (last / entry - 1.0) * 100.0)
}

/// Hold equity as a multiple, aligned to the same days as a bot's series.
pub fn hold_relative(closes: &Closes, start_day_ms: i64, days: usize) -> Vec<f64> {
    let entry = close_at_or_before(closes, start_day_ms - MS_PER_DAY)
        .or_else(|| closes.range(start_day_ms..).next().map(|(_, c)| *c));
    let Some(entry) = entry.filter(|e| *e > 0.0) else {
        return Vec::new();
    };
    (0..days)
        .map(|i| {
            close_at_or_before(closes, start_day_ms + i as i64 * MS_PER_DAY)
                .map(|c| c / entry)
                .unwrap_or(1.0)
        })
        .collect()
}

/// One calendar month of a bot against holding its pair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MonthCell {
    /// `YYYY-MM`.
    pub period: String,
    /// Realized return on the capital base, percent. `None` before the bot
    /// existed in that month.
    pub bot_pct: Option<f64>,
    pub hold_pct: Option<f64>,
    /// The window cuts into this month (first or current month).
    pub partial: bool,
}

/// Month-by-month realized return vs holding, over the days of the window.
/// `active_from_day_ms` is the bot's creation day; months entirely before it
/// get `bot_pct: None`.
pub fn monthly_vs_hold(
    daily_pnl: &[f64],
    start_day_ms: i64,
    capital_base: f64,
    closes: &Closes,
    active_from_day_ms: i64,
) -> Vec<MonthCell> {
    let mut months: Vec<(String, i64, i64, f64, bool)> = Vec::new(); // period, first, last, pnl, active
    for (i, pnl) in daily_pnl.iter().enumerate() {
        let day = start_day_ms + i as i64 * MS_PER_DAY;
        let Some(dt) = Utc.timestamp_millis_opt(day).single() else { continue };
        let period = format!("{:04}-{:02}", dt.year(), dt.month());
        let active = day >= active_from_day_ms;
        match months.last_mut() {
            Some(m) if m.0 == period => {
                m.2 = day;
                m.3 += pnl;
                m.4 |= active;
            }
            _ => months.push((period, day, day, *pnl, active)),
        }
    }
    let n = months.len();
    months
        .into_iter()
        .enumerate()
        .map(|(i, (period, first, last, pnl, active))| {
            let hold_pct = match (
                close_at_or_before(closes, first - MS_PER_DAY),
                close_at_or_before(closes, last),
            ) {
                (Some(a), Some(b)) if a > 0.0 => Some((b / a - 1.0) * 100.0),
                _ => None,
            };
            let first_dt = Utc.timestamp_millis_opt(first).single();
            let starts_mid_month = first_dt.map(|d| d.day() != 1).unwrap_or(false);
            MonthCell {
                period,
                bot_pct: (active && capital_base > 0.0).then(|| pnl / capital_base * 100.0),
                hold_pct,
                partial: (i == 0 && starts_mid_month) || i + 1 == n,
            }
        })
        .collect()
}

/// Simple daily returns of the closes on or after `from_day_ms`, in day order.
pub fn daily_returns(closes: &Closes, from_day_ms: i64) -> Vec<(i64, f64)> {
    let mut prev: Option<f64> = close_at_or_before(closes, from_day_ms - MS_PER_DAY);
    let mut out = Vec::new();
    for (day, c) in closes.range(from_day_ms..) {
        if let Some(p) = prev.filter(|p| *p > 0.0) {
            out.push((*day, c / p - 1.0));
        }
        prev = Some(*c);
    }
    out
}

/// Annualized volatility of daily returns, percent (crypto: 365 days).
pub fn annualized_vol_pct(returns: &[(i64, f64)]) -> Option<f64> {
    if returns.len() < 2 {
        return None;
    }
    let n = returns.len() as f64;
    let mean = returns.iter().map(|r| r.1).sum::<f64>() / n;
    let var = returns.iter().map(|r| (r.1 - mean).powi(2)).sum::<f64>() / (n - 1.0);
    Some(var.sqrt() * 365f64.sqrt() * 100.0)
}

/// Pearson correlation over the days both series have. `None` with fewer than
/// 20 shared days or a constant series.
pub fn correlation(a: &[(i64, f64)], b: &[(i64, f64)]) -> Option<f64> {
    let bm: BTreeMap<i64, f64> = b.iter().copied().collect();
    let pairs: Vec<(f64, f64)> = a
        .iter()
        .filter_map(|(d, x)| bm.get(d).map(|y| (*x, *y)))
        .collect();
    if pairs.len() < 20 {
        return None;
    }
    let n = pairs.len() as f64;
    let mx = pairs.iter().map(|p| p.0).sum::<f64>() / n;
    let my = pairs.iter().map(|p| p.1).sum::<f64>() / n;
    let (mut sxy, mut sx, mut sy) = (0.0, 0.0, 0.0);
    for (x, y) in &pairs {
        sxy += (x - mx) * (y - my);
        sx += (x - mx).powi(2);
        sy += (y - my).powi(2);
    }
    let d = (sx * sy).sqrt();
    (d > 0.0).then(|| (sxy / d).clamp(-1.0, 1.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = MS_PER_DAY;

    fn buy(day: i64, qty: f64, px: f64) -> Fill {
        Fill { timestamp_ms: day * DAY, is_sell: false, quantity: qty, price: px }
    }
    fn sell(day: i64, qty: f64, px: f64) -> Fill {
        Fill { timestamp_ms: day * DAY, is_sell: true, quantity: qty, price: px }
    }

    #[test]
    fn fifo_hold_is_quantity_weighted() {
        // 1 unit held 2 days, 1 unit held 4 days → mean 3 days.
        let fills = [buy(0, 1.0, 10.0), buy(2, 1.0, 12.0), sell(2, 1.0, 13.0), sell(6, 1.0, 11.0)];
        let s = hold_stats(&fills, 0, 10 * DAY);
        assert!((s.avg_hold_days.unwrap() - 3.0).abs() < 1e-9);
        // Open from day 0 to day 6 of a 10-day window.
        assert!((s.time_in_market_pct - 60.0).abs() < 1e-9);
    }

    #[test]
    fn inventory_carried_into_window_counts_from_window_start() {
        let fills = [buy(0, 1.0, 10.0)];
        let s = hold_stats(&fills, 5 * DAY, 10 * DAY);
        assert_eq!(s.avg_hold_days, None);
        assert!((s.time_in_market_pct - 100.0).abs() < 1e-9);
    }

    #[test]
    fn closes_before_window_do_not_count_toward_hold() {
        let fills = [buy(0, 1.0, 10.0), sell(1, 1.0, 11.0)];
        let s = hold_stats(&fills, 5 * DAY, 10 * DAY);
        assert_eq!(s.avg_hold_days, None);
        assert_eq!(s.time_in_market_pct, 0.0);
    }

    #[test]
    fn oversized_sell_goes_flat_not_short() {
        let p = open_position(&[buy(0, 1.0, 10.0), sell(1, 3.0, 11.0)]);
        assert!(!p.is_open());
        assert_eq!(p.unrealized(20.0), None);
    }

    #[test]
    fn open_position_averages_remaining_lots() {
        let p = open_position(&[buy(0, 1.0, 10.0), buy(1, 1.0, 20.0), sell(2, 1.0, 15.0)]);
        // The 10.0 lot closed first; the 20.0 lot remains.
        assert!((p.quantity - 1.0).abs() < 1e-12);
        assert!((p.avg_entry - 20.0).abs() < 1e-12);
        assert!((p.unrealized(25.0).unwrap() - 5.0).abs() < 1e-12);
    }

    #[test]
    fn hold_return_buys_at_the_close_before_the_window() {
        let closes: Closes = [(0, 100.0), (DAY, 110.0), (2 * DAY, 121.0)].into_iter().collect();
        // Window opens day 1: entry is day 0's close.
        assert!((hold_return_pct(&closes, DAY).unwrap() - 21.0).abs() < 1e-9);
        let rel = hold_relative(&closes, DAY, 2);
        assert!((rel[0] - 1.1).abs() < 1e-9 && (rel[1] - 1.21).abs() < 1e-9);
    }

    #[test]
    fn equity_and_drawdown() {
        let eq = relative_equity(&[10.0, -20.0, 5.0], 100.0);
        for (got, want) in eq.iter().zip([1.1, 0.9, 0.95]) {
            assert!((got - want).abs() < 1e-9);
        }
        let dd = drawdown_series(&eq);
        assert!((dd[1] - (0.9 / 1.1 - 1.0) * 100.0).abs() < 1e-9);
    }

    #[test]
    fn series_stats_counts_flat_days() {
        let s = series_stats(&[10.0, 0.0, -20.0, 0.0], 100.0);
        assert!((s.return_pct.unwrap() - (-10.0)).abs() < 1e-9);
        assert!((s.max_drawdown_pct.unwrap() - (0.9 / 1.1 - 1.0) * 100.0).abs() < 1e-9);
        assert_eq!(s.max_drawdown_pct, s.current_drawdown_pct);
        assert!(s.sharpe.unwrap() < 0.0 && s.sortino.unwrap() < 0.0);
        assert_eq!(series_stats(&[1.0], 0.0), SeriesStats::default());
    }

    #[test]
    fn monthly_splits_on_calendar_months() {
        // 2026-01-30 .. 2026-02-02 (4 days).
        let start = Utc.with_ymd_and_hms(2026, 1, 30, 0, 0, 0).unwrap().timestamp_millis();
        let closes: Closes = (-1..4).map(|i| (start + i * DAY, 100.0 + i as f64)).collect();
        let cells = monthly_vs_hold(&[1.0, 1.0, 2.0, 2.0], start, 100.0, &closes, start);
        assert_eq!(cells.len(), 2);
        assert_eq!(cells[0].period, "2026-01");
        assert!((cells[0].bot_pct.unwrap() - 2.0).abs() < 1e-9);
        assert!(cells[0].partial && cells[1].partial);
        // Jan: close before 01-30 is 99 → close 01-31 is 101.
        assert!((cells[0].hold_pct.unwrap() - (101.0 / 99.0 - 1.0) * 100.0).abs() < 1e-9);
    }

    #[test]
    fn months_before_the_bot_existed_have_no_bot_return() {
        let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap().timestamp_millis();
        let closes: Closes = (-1..40).map(|i| (start + i * DAY, 100.0)).collect();
        let pnl = vec![0.0; 40];
        let cells = monthly_vs_hold(&pnl, start, 100.0, &closes, start + 35 * DAY);
        assert_eq!(cells[0].bot_pct, None);
        assert!(cells[1].bot_pct.is_some());
    }

    #[test]
    fn correlation_of_identical_series_is_one() {
        let r: Vec<(i64, f64)> = (0..30).map(|i| (i * DAY, ((i * 7) % 5) as f64 - 2.0)).collect();
        assert!((correlation(&r, &r).unwrap() - 1.0).abs() < 1e-9);
        assert_eq!(correlation(&r[..10], &r[..10]), None);
    }
}
