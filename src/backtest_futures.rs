//! Futures (perpetual-swap) support for the offline strategy backtests.
//!
//! The spot backtests are long-only by construction. To test the same strategies
//! as FUTURES — where you can go short, and where holding a position costs (or
//! earns) funding every 8 hours — two things are needed:
//!
//!   1. **A short side.** Handled by each strategy's own config/logic.
//!   2. **Funding.** A perp long PAYS the funding rate when it's positive and
//!      RECEIVES it when negative; a short is the mirror. Ignoring it flatters
//!      any futures backtest, especially a long-biased one in a bull market
//!      (funding is persistently positive when longs are crowded). This module
//!      loads the real historical rates from `past_data/{SYM}/funding/` and
//!      converts them to a per-bar cost series.
//!
//! DATA NOTE: only BTC/ETH/SOL have true `perp_5m` klines on disk, but 18
//! symbols have funding history. The backtests therefore trade the SPOT price
//! series as a perp proxy (spot–perp basis is small relative to the moves being
//! tested) while charging the REAL funding. That approximation is stated in the
//! results doc; it makes the futures test slightly optimistic on basis and
//! honest on the dominant perp-specific cost.

use anyhow::{anyhow, Result};

/// One funding observation: (timestamp ms, rate as a fraction of notional).
pub type FundingPoint = (i64, f64);

/// Load `past_data/{symbol}/funding/{symbol}-funding.csv`
/// (header `fundingTime_ms,fundingRate`), oldest first.
pub fn load_funding(data_dir: &str, symbol: &str) -> Result<Vec<FundingPoint>> {
    let path = format!("{data_dir}/{symbol}/funding/{symbol}-funding.csv");
    let text = std::fs::read_to_string(&path).map_err(|e| anyhow!("read {path}: {e}"))?;
    let mut out = Vec::new();
    for line in text.lines().skip(1) {
        let mut it = line.split(',');
        let (Some(ts), Some(rate)) = (it.next(), it.next()) else { continue };
        if let (Ok(t), Ok(r)) = (ts.trim().parse::<i64>(), rate.trim().parse::<f64>()) {
            if r.is_finite() {
                out.push((t, r));
            }
        }
    }
    if out.is_empty() {
        return Err(anyhow!("no funding rows parsed for {symbol}"));
    }
    out.sort_by_key(|(t, _)| *t);
    Ok(out)
}

/// Total funding rate applying to each bar: the SUM of every funding event whose
/// timestamp falls in `[open_time, open_time + bar_ms)`. Returned aligned 1:1
/// with `bar_open_times`.
///
/// Interpretation: a LONG of notional `N` held across bar `i` pays
/// `N * series[i]` (negative rate ⇒ the long is paid); a SHORT pays `-N * series[i]`.
/// Use [`funding_cost`] to get the signed cost directly.
pub fn per_bar_funding(funding: &[FundingPoint], bar_open_times: &[i64], bar_ms: i64) -> Vec<f64> {
    let mut out = vec![0.0; bar_open_times.len()];
    if funding.is_empty() || bar_ms <= 0 {
        return out;
    }
    let mut fi = 0usize;
    for (i, &open) in bar_open_times.iter().enumerate() {
        let end = open + bar_ms;
        // Skip funding events before this bar (bars are ascending).
        while fi < funding.len() && funding[fi].0 < open {
            fi += 1;
        }
        let mut j = fi;
        let mut sum = 0.0;
        while j < funding.len() && funding[j].0 < end {
            sum += funding[j].1;
            j += 1;
        }
        out[i] = sum;
    }
    out
}

/// Signed funding cost (in quote currency) for holding `signed_notional` across a
/// bar with total funding rate `rate`. Positive result = a cost you pay.
///
/// A long (`signed_notional > 0`) pays when `rate > 0`; a short pays when `rate < 0`.
#[inline]
pub fn funding_cost(signed_notional: f64, rate: f64) -> f64 {
    signed_notional * rate
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_bar_funding_buckets_events_into_bars() {
        // Two events inside bar 0, one inside bar 2, none in bar 1.
        let f = vec![(0i64, 0.0001), (100, 0.0002), (2_500, 0.0003)];
        let bars = vec![0i64, 1_000, 2_000];
        let s = per_bar_funding(&f, &bars, 1_000);
        assert!((s[0] - 0.0003).abs() < 1e-12, "bar0 sums both events");
        assert!((s[1] - 0.0).abs() < 1e-12, "bar1 has none");
        assert!((s[2] - 0.0003).abs() < 1e-12, "bar2 gets the third");
    }

    #[test]
    fn long_pays_positive_funding_short_receives() {
        // Long 1000 notional at +1bp funding pays 0.10; short is paid 0.10.
        assert!((funding_cost(1000.0, 0.0001) - 0.1).abs() < 1e-12);
        assert!((funding_cost(-1000.0, 0.0001) + 0.1).abs() < 1e-12);
    }
}
