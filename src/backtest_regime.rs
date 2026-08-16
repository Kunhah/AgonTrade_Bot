//! Shared regime / calendar slicing for the offline strategy backtests
//! (`market_making_backtest`, `grid_backtest`, `donchian_backtest`,
//! `options_offline_verdict`).
//!
//! The pooled verdicts answer "is this an edge on average?" — but a strategy can
//! be regime-dependent (a grid wants a range, a trend-follower wants a trend, a
//! short-vol book wants calm). These helpers tag each bar with a calendar year,
//! a trailing-return TREND label, and a trailing realized-vol label so a backtest
//! can slice strategy-vs-buy&hold by market condition.

use chrono::{Datelike, TimeZone, Utc};

/// Calendar (UTC) year of a millisecond timestamp.
pub fn year_of(open_time_ms: i64) -> i32 {
    Utc.timestamp_millis_opt(open_time_ms)
        .single()
        .map(|d| d.year())
        .unwrap_or(0)
}

/// Trend label at bar `i` from the trailing return over `look` bars:
/// `"uptrend"` if it rose more than `thr` (fraction), `"downtrend"` if it fell
/// more than `thr`, else `"range"`. `"warmup"` before enough history.
pub fn trend_label(closes: &[f64], i: usize, look: usize, thr: f64) -> &'static str {
    if i < look || closes[i - look] <= 0.0 {
        return "warmup";
    }
    let r = closes[i] / closes[i - look] - 1.0;
    if r > thr {
        "uptrend"
    } else if r < -thr {
        "downtrend"
    } else {
        "range"
    }
}

/// Per-bar realized-vol labels: `"calm"` / `"turbulent"` split at the MEDIAN of
/// the trailing-`win`-bar realized-vol series (so it's a within-series relative
/// label, comparable across assets). O(n) via a running window; `"warmup"`
/// before the window fills. `win >= 2`.
pub fn vol_labels(closes: &[f64], win: usize) -> Vec<&'static str> {
    let n = closes.len();
    let mut out = vec!["warmup"; n];
    if n < win + 2 || win < 2 {
        return out;
    }
    // Log returns.
    let mut r = vec![0.0f64; n];
    for i in 1..n {
        if closes[i - 1] > 0.0 && closes[i] > 0.0 {
            r[i] = (closes[i] / closes[i - 1]).ln();
        }
    }
    // Rolling std of the trailing `win` returns (running sum / sum-of-squares).
    let mut vol = vec![f64::NAN; n];
    let mut sum = 0.0;
    let mut sumsq = 0.0;
    for i in 1..n {
        sum += r[i];
        sumsq += r[i] * r[i];
        if i > win {
            let old = r[i - win];
            sum -= old;
            sumsq -= old * old;
        }
        if i >= win {
            let m = sum / win as f64;
            let v = (sumsq / win as f64 - m * m).max(0.0);
            vol[i] = v.sqrt();
        }
    }
    let mut finite: Vec<f64> = vol.iter().copied().filter(|x| x.is_finite()).collect();
    if finite.is_empty() {
        return out;
    }
    finite.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let med = finite[finite.len() / 2];
    for i in 0..n {
        if vol[i].is_finite() {
            out[i] = if vol[i] < med { "calm" } else { "turbulent" };
        }
    }
    out
}

/// Accumulates strategy-vs-buy&hold performance within one bucket (year or
/// regime). Uses ARITHMETIC means of per-bar returns, not compounded growth:
/// the bars tagged to a regime are NOT contiguous (and are pooled across
/// symbols), so compounding `(1+r)` products is meaningless and explodes. The
/// mean per-bar return, annualized, is the correct comparable statistic —
/// "conditional on being in this regime, what does each earn per unit time?".
#[derive(Clone, Copy, Default)]
pub struct Bucket {
    pub sum_strat: f64,
    pub sum_bh: f64,
    pub bars: usize,
}

impl Bucket {
    /// Fold one bar's strategy and buy&hold returns.
    pub fn push(&mut self, strat_r: f64, bh_r: f64) {
        self.sum_strat += strat_r;
        self.sum_bh += bh_r;
        self.bars += 1;
    }
    /// Annualized mean strategy return (fraction/yr) at `ppy` periods/year.
    pub fn strat_ann(&self, ppy: f64) -> f64 {
        if self.bars == 0 { 0.0 } else { self.sum_strat / self.bars as f64 * ppy }
    }
    /// Annualized mean buy&hold return (fraction/yr) at `ppy` periods/year.
    pub fn bh_ann(&self, ppy: f64) -> f64 {
        if self.bars == 0 { 0.0 } else { self.sum_bh / self.bars as f64 * ppy }
    }
}
