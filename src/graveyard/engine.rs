//! Price series, the rules under test, and the replay engine.
//!
//! The rules are AgonTrade's published shield presets, replayed the way the live engine
//! runs them (fixed size between crossings, signal on the bar's close), plus a breakout
//! rule as a common long-tail strategy. Long-tail specifics added here:
//! - Orders only fill in hours that had real swaps; otherwise they wait.
//! - A pool that stops trading for `dead_after` hours before the end is dead: whatever is
//!   held at that point is valued at `recovery` × last price (default 0: you can't sell).
//! - Each fill pays the pool fee plus a price-impact estimate from that day's volume.

use super::coingecko::Candle;

pub struct Series {
    pub ts: Vec<i64>,
    pub close: Vec<f64>,
    pub vol24: Vec<f64>,
    pub traded: Vec<bool>,
    /// Last bar a holder could still sell at (end of series if alive).
    pub last_exit: usize,
    pub dead: bool,
    /// Candles dropped as bad prints (see `drop_bad_prints`).
    pub bad_prints: usize,
    pub bars_per_year: f64,
}

impl Series {
    /// Hour (or day) grid from the first candle up to `end_ts`. Missing bars carry the last
    /// close with zero volume. Returns None if there are no usable candles.
    ///
    /// Death: a pool is dead when less than `dead_volume_usd` traded over the final
    /// `dead_after_secs` of the window (dust trades don't keep it alive). The holder's last
    /// chance to sell (`last_exit`) is the last bar at which that much had traded over the
    /// preceding window; if that never happened, only the first bar.
    pub fn build(candles: &[Candle], step: i64, end_ts: i64, dead_after_secs: i64, dead_volume_usd: f64) -> Option<Series> {
        let raw: Vec<Candle> = candles.iter().filter(|c| (c[0] as i64) <= end_ts && c[4] > 0.0 && c[4].is_finite()).copied().collect();
        let (clean, bad_prints) = drop_bad_prints(raw);
        let c: Vec<&Candle> = clean.iter().collect();
        let first = c.first()?[0] as i64;
        let end = end_ts - end_ts.rem_euclid(step);
        if end < first {
            return None;
        }
        let n = ((end - first) / step + 1) as usize;
        let (mut ts, mut close, mut vol, mut traded) = (vec![0; n], vec![0.0; n], vec![0.0; n], vec![false; n]);
        let mut j = 0;
        let mut last_close = c[0][4];
        for i in 0..n {
            let t = first + i as i64 * step;
            ts[i] = t;
            while j < c.len() && (c[j][0] as i64) < t {
                j += 1;
            }
            if j < c.len() && c[j][0] as i64 == t {
                last_close = c[j][4];
                vol[i] = c[j][5].max(0.0);
                traded[i] = vol[i] > 0.0;
            }
            close[i] = last_close;
        }
        let rolling = |w: usize| -> Vec<f64> {
            let mut out = vec![0.0; n];
            let mut acc = 0.0;
            for i in 0..n {
                acc += vol[i];
                if i >= w {
                    acc -= vol[i - w];
                }
                out[i] = acc.max(0.0);
            }
            out
        };
        let per_day = (86_400 / step).max(1) as usize;
        // Before a full day exists, scale the partial day up instead of treating it as a thin day.
        let vol24: Vec<f64> = rolling(per_day)
            .into_iter()
            .enumerate()
            .map(|(i, v)| if i + 1 < per_day { v * per_day as f64 / (i + 1) as f64 } else { v })
            .collect();
        let w = ((dead_after_secs / step).max(1)) as usize;
        let vol_w = rolling(w);
        let dead = n > w && vol_w[n - 1] < dead_volume_usd;
        let last_exit = if dead {
            (0..n).rev().find(|&i| traded[i] && vol_w[i] >= dead_volume_usd).unwrap_or(0)
        } else {
            n - 1
        };
        Some(Series { ts, close, vol24, traded, last_exit, dead, bad_prints, bars_per_year: 365.0 * 86_400.0 / step as f64 })
    }

    pub fn len(&self) -> usize {
        self.close.len()
    }

    /// The price a holder can be valued at: after death, last price × recovery.
    pub fn mark(&self, t: usize, recovery: f64) -> f64 {
        if self.dead && t > self.last_exit {
            self.close[self.last_exit] * recovery
        } else {
            self.close[t]
        }
    }

    fn can_trade(&self, t: usize) -> bool {
        self.traded[t] && !(self.dead && t > self.last_exit)
    }
}

/// A close that jumps more than 50% away from the previous close and comes back to within
/// 15% of it within 3 candles is a bad print (or a sandwich nobody could trade at). Those
/// candles are dropped, so no rule can buy or sell at them.
pub const SPIKE: f64 = 1.5;
const REVERT_WITHIN: usize = 3;
const REVERT_TOL: f64 = 0.15;

fn drop_bad_prints(c: Vec<Candle>) -> (Vec<Candle>, usize) {
    let mut keep = vec![true; c.len()];
    let mut i = 1;
    while i < c.len() {
        let base = c[i - 1][4];
        let ratio = c[i][4] / base;
        if ratio > SPIKE || ratio < 1.0 / SPIKE {
            if let Some(k) = (i + 1..(i + 1 + REVERT_WITHIN).min(c.len())).find(|&k| (c[k][4] / base - 1.0).abs() <= REVERT_TOL) {
                for f in keep.iter_mut().take(k).skip(i) {
                    *f = false;
                }
                i = k;
                continue;
            }
        }
        i += 1;
    }
    let dropped = keep.iter().filter(|k| !**k).count();
    (c.into_iter().zip(keep).filter(|(_, k)| *k).map(|(c, _)| c).collect(), dropped)
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct Costs {
    /// Pool fee per fill (fraction).
    pub fee: f64,
    /// Price impact = impact_k × sqrt(order USD / 24h volume USD), capped.
    pub impact_k: f64,
    pub impact_cap: f64,
    /// Account size the impact is computed for.
    pub capital_usd: f64,
    /// Fraction of the last price recovered from a position stuck in a dead pool.
    pub recovery: f64,
}

impl Costs {
    pub fn rate(&self, notional_usd: f64, vol24_usd: f64) -> f64 {
        let impact = if notional_usd <= 0.0 {
            0.0
        } else {
            (self.impact_k * (notional_usd / vol24_usd.max(1.0)).sqrt()).min(self.impact_cap)
        };
        self.fee + impact
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub enum Kind {
    Hold,
    /// SMA trend gate. Above: long, sized min(1, vol_target / realized vol) if set; below: `below`.
    Shield { ma_hours: usize, vol_target: Option<f64>, below: f64 },
    /// Long on a new `entry_hours` closing high, flat on a new `exit_hours` closing low.
    Breakout { entry_hours: usize, exit_hours: usize },
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct Rule {
    pub id: &'static str,
    pub label: &'static str,
    pub kind: Kind,
}

const VOL_WINDOW_HOURS: usize = 168;

pub fn rules() -> Vec<Rule> {
    vec![
        Rule {
            id: "drawdown_shield",
            label: "Drawdown Shield (400h trend gate, 70% vol target)",
            kind: Kind::Shield { ma_hours: 400, vol_target: Some(0.70), below: 0.0 },
        },
        Rule {
            id: "balanced_shield",
            label: "Balanced Shield (800h trend gate, 100% / 50%)",
            kind: Kind::Shield { ma_hours: 800, vol_target: None, below: 0.5 },
        },
        Rule {
            id: "breakout",
            label: "Breakout (buy 20-day high, sell 10-day low)",
            kind: Kind::Breakout { entry_hours: 480, exit_hours: 240 },
        },
    ]
}

impl Rule {
    pub fn hold() -> Rule {
        Rule { id: "hold", label: "Buy and hold", kind: Kind::Hold }
    }

    /// Bars of history the rule needs before its first decision (hourly bars).
    pub fn warmup(&self, bars_per_hour: f64) -> usize {
        let h = match self.kind {
            Kind::Hold => 0,
            Kind::Shield { ma_hours, vol_target, .. } => {
                if vol_target.is_some() { ma_hours.max(VOL_WINDOW_HOURS + 1) } else { ma_hours }
            }
            Kind::Breakout { entry_hours, exit_hours } => entry_hours.max(exit_hours) + 1,
        };
        (h as f64 * bars_per_hour).ceil() as usize
    }
}

pub struct Run {
    /// Equity from `start`, starting at 1.0.
    pub eq: Vec<f64>,
    /// Exposure held over bar t → t+1.
    pub weight: Vec<f64>,
    /// Rule state (in trend / out) per bar.
    pub state: Vec<bool>,
    /// Fees + impact paid, as a fraction of starting capital.
    pub costs_paid: f64,
    pub fills: usize,
}

pub fn max_dd(eq: &[f64]) -> f64 {
    let mut peak = f64::MIN;
    let mut dd: f64 = 0.0;
    for &e in eq {
        peak = peak.max(e);
        if peak > 0.0 {
            dd = dd.max(1.0 - e / peak);
        }
    }
    dd
}

/// Replays `rule` on `s` from bar `start` with 1.0 of capital.
pub fn replay(rule: &Rule, s: &Series, start: usize, costs: &Costs) -> Run {
    let n = s.len();
    let bph = s.bars_per_year / 8760.0;
    let close = &s.close;
    let m = n - start;
    let (mut eq, mut weight, mut state_v) = (vec![1.0; m], vec![0.0; m], vec![false; m]);
    // Indicators
    let sma = match rule.kind {
        Kind::Shield { ma_hours, .. } => rolling_mean(close, ((ma_hours as f64) * bph).round().max(1.0) as usize),
        _ => vec![],
    };
    let vol_w = ((VOL_WINDOW_HOURS as f64) * bph).round().max(2.0) as usize;
    let mut cash = 1.0;
    let mut units = 0.0;
    let mut state: Option<bool> = None;
    let mut breakout_in = false;
    let mut costs_paid = 0.0;
    let mut fills = 0;
    for t in start..n {
        let p = close[t];
        let desired = match rule.kind {
            Kind::Hold => true,
            Kind::Shield { .. } => p >= sma[t],
            Kind::Breakout { entry_hours, exit_hours } => {
                let e = ((entry_hours as f64) * bph).round() as usize;
                let x = ((exit_hours as f64) * bph).round() as usize;
                let hi = close[t.saturating_sub(e)..t].iter().cloned().fold(f64::MIN, f64::max);
                let lo = close[t.saturating_sub(x)..t].iter().cloned().fold(f64::MAX, f64::min);
                if !breakout_in && t >= e && p > hi {
                    breakout_in = true;
                } else if breakout_in && t >= x && p < lo {
                    breakout_in = false;
                }
                breakout_in
            }
        };
        if Some(desired) != state && s.can_trade(t) {
            let target = match rule.kind {
                Kind::Shield { vol_target: Some(vt), .. } if desired => {
                    let v = realized_vol(close, t, vol_w, s.bars_per_year);
                    if v > 0.0 { (vt / v).clamp(0.01, 1.0) } else { vt.min(1.0) }
                }
                Kind::Shield { below, .. } => if desired { 1.0 } else { below },
                _ => if desired { 1.0 } else { 0.0 },
            };
            let value = cash + units * p;
            let want = target * value / p;
            let delta = want - units;
            let notional = (delta * p).abs();
            let rate = costs.rate(notional * costs.capital_usd, s.vol24[t]);
            let cost = notional * rate;
            if delta > 0.0 {
                // Buy: spend cash, receive fewer units after fee and impact.
                let spend = (delta * p).min(cash.max(0.0));
                units += spend * (1.0 - rate) / p;
                cash -= spend;
            } else if delta < 0.0 {
                units += delta;
                cash += -delta * p * (1.0 - rate);
            }
            costs_paid += cost;
            fills += 1;
            state = Some(desired);
        }
        let i = t - start;
        let mark = s.mark(t, costs.recovery);
        eq[i] = cash + units * mark;
        state_v[i] = state.unwrap_or(false);
        weight[i] = if eq[i] > 0.0 { units * mark / eq[i] } else { 0.0 };
    }
    Run { eq, weight, state: state_v, costs_paid, fills }
}

fn rolling_mean(x: &[f64], w: usize) -> Vec<f64> {
    let mut out = vec![f64::NAN; x.len()];
    let mut acc = 0.0;
    for i in 0..x.len() {
        acc += x[i];
        if i >= w {
            acc -= x[i - w];
        }
        if i + 1 >= w {
            out[i] = acc / w as f64;
        }
    }
    out
}

fn realized_vol(close: &[f64], t: usize, w: usize, bars_per_year: f64) -> f64 {
    if t < w {
        return 0.0;
    }
    let r: Vec<f64> = (t + 1 - w..=t).map(|i| (close[i] / close[i - 1]).ln()).collect();
    let mean = r.iter().sum::<f64>() / r.len() as f64;
    let var = r.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (r.len() as f64 - 1.0);
    (var.sqrt()) * bars_per_year.sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn costs() -> Costs {
        Costs { fee: 0.0025, impact_k: 0.0, impact_cap: 0.5, capital_usd: 1000.0, recovery: 0.0 }
    }

    /// Hourly candles with a given close path and constant volume.
    fn candles(closes: &[f64], vol: f64) -> Vec<Candle> {
        closes.iter().enumerate().map(|(i, &c)| [(i * 3600) as f64, c, c, c, c, vol]).collect()
    }

    #[test]
    fn dead_pool_traps_the_holder() {
        // 100 liquid hours, then 300 hours with only dust trades.
        let mut cs = candles(&vec![1.0; 100], 500.0);
        cs.extend((100..400).map(|i| [(i * 3600) as f64, 1.0, 1.0, 1.0, 1.0, 0.01]));
        let s = Series::build(&cs, 3600, 399 * 3600, 7 * 86_400, 1000.0).unwrap();
        assert!(s.dead);
        assert!(s.last_exit < 100 + 168);
        let run = replay(&Rule::hold(), &s, 0, &costs());
        assert_eq!(*run.eq.last().unwrap(), 0.0, "a stuck position is worth the recovery value");
    }

    #[test]
    fn bad_prints_are_dropped_but_real_moves_kept() {
        let mut closes = vec![1.0; 50];
        closes[10] = 7.8; // one-bar spike that reverts
        for x in closes.iter_mut().skip(30) {
            *x = 3.0; // a real move that stays
        }
        let s = Series::build(&candles(&closes, 1e6), 3600, 49 * 3600, 7 * 86_400, 1000.0).unwrap();
        assert_eq!(s.bad_prints, 1);
        assert_eq!(s.close[10], 1.0);
        assert_eq!(s.close[40], 3.0);
    }

    #[test]
    fn liquid_pool_is_alive() {
        let s = Series::build(&candles(&vec![1.0; 400], 500.0), 3600, 399 * 3600, 7 * 86_400, 1000.0).unwrap();
        assert!(!s.dead);
        assert_eq!(s.last_exit, 399);
    }

    #[test]
    fn no_look_ahead_in_shield() {
        // Changing prices after bar t must not change equity up to bar t.
        let base: Vec<f64> = (0..1500).map(|i| 1.0 + 0.3 * ((i as f64) / 50.0).sin()).collect();
        let mut alt = base.clone();
        for x in alt.iter_mut().skip(1000) {
            *x *= 3.0;
        }
        let rule = &rules()[0];
        let s1 = Series::build(&candles(&base, 1e6), 3600, 1499 * 3600, 7 * 86_400, 1000.0).unwrap();
        let s2 = Series::build(&candles(&alt, 1e6), 3600, 1499 * 3600, 7 * 86_400, 1000.0).unwrap();
        let a = replay(rule, &s1, 400, &costs());
        let b = replay(rule, &s2, 400, &costs());
        assert_eq!(a.eq[..599], b.eq[..599]);
    }

    #[test]
    fn orders_wait_for_a_traded_bar() {
        // Hold wants to buy at bar 0, but the first swap is at bar 5: it pays bar 5's price.
        let mut cs = candles(&[1.0, 1.0, 1.0, 1.0, 1.0, 2.0, 2.0, 4.0], 1e6);
        for c in cs.iter_mut().skip(1).take(4) {
            c[5] = 0.0;
        }
        let s = Series::build(&cs, 3600, 7 * 3600, 86_400, 0.0).unwrap();
        let run = replay(&Rule::hold(), &s, 0, &costs());
        // Bought at bar 0 (it traded), so 4x minus one fee.
        assert!((run.eq[7] - 4.0 * (1.0 - 0.0025)).abs() < 1e-9);
        let run2 = replay(&Rule::hold(), &s, 1, &costs());
        // From bar 1 the next swap is bar 5 at 2.0, so 2x minus one fee.
        assert!((run2.eq.last().unwrap() - 2.0 * (1.0 - 0.0025)).abs() < 1e-9);
    }
}
