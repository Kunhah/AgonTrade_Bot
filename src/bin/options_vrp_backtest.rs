//! Real-data backtest of the 25Δ VRP short-strangle edge.
//!
//! Pulls ~2 years of REAL Deribit history (BTC/ETH perp closes + the DVOL
//! implied-vol index), then replays the strategy day by day:
//!   * signal: VRP z-score (DVOL implied vs 30d realized), same as the live path
//!   * entry: when z >= enter_short, SELL a 25Δ strangle at the 30d horizon
//!   * legs priced with Black-Scholes at that day's DVOL (single ATM vol — see
//!     CAVEATS); held to expiry; optionally delta-hedged daily with the perp
//!   * P&L at expiry = premium collected − terminal payoff + hedge P&L − fees
//!
//! Reports four configs so you can see whether the z-gate and the delta-hedge
//! actually add value, vs. just always selling vol.
//!
//! Usage: cargo run --release --bin options_vrp_backtest -- [BTC|ETH] [days]
//!
//! CAVEATS (read before trusting the number):
//!   * Both legs priced off the ATM DVOL — IGNORES SKEW. Crypto puts trade at a
//!     higher IV than ATM, so a real seller collects MORE put premium than this
//!     shows (the edge is likely understated for the short side).
//!   * No bid/ask spread on the option wings (real fills are worse).
//!   * Daily granularity — intraday gap/gamma risk is understated.
//!   * Fees are a flat approximation (4 × 0.03% of spot per round trip).
//! Treat the output as INDICATIVE of the edge's sign and rough magnitude, not a
//! precise expected return.

use anyhow::Result;
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::trading::options_pricer::{bs_call, bs_put, call_delta, put_delta};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};

const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const HORIZON_DAYS: usize = 30;
const ENTER_SHORT_Z: f64 = 1.5;
const TARGET_DELTA: f64 = 0.25;
const FEE_RATE: f64 = 0.0003; // per leg per side, fraction of spot
const ANNUALIZE: f64 = 365.0;

fn realized_vol_series(closes: &[f64], window: usize) -> Vec<Option<f64>> {
    // Returns annualized trailing RV aligned to `closes` (None until warmed up).
    let mut out = vec![None; closes.len()];
    let rets: Vec<f64> = closes
        .windows(2)
        .map(|w| if w[0] > 0.0 && w[1] > 0.0 { (w[1] / w[0]).ln() } else { 0.0 })
        .collect();
    for i in window..=rets.len() {
        let slice = &rets[i - window..i];
        let mean = slice.iter().sum::<f64>() / window as f64;
        let var = slice.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (window as f64 - 1.0);
        // rets[i-1] ends at close[i]; align RV to close index i.
        out[i] = Some(var.sqrt() * ANNUALIZE.sqrt());
    }
    out
}

fn find_strike_by_delta(s: f64, t: f64, iv: f64, target: f64, is_call: bool) -> f64 {
    let mut best_k = s;
    let mut best_err = f64::INFINITY;
    let mut k = s * 0.40;
    while k <= s * 2.50 {
        let d = if is_call {
            call_delta(s, k, t, 0.0, iv)
        } else {
            put_delta(s, k, t, 0.0, iv)
        };
        let err = (d - target).abs();
        if err < best_err {
            best_err = err;
            best_k = k;
        }
        k += s * 0.0025;
    }
    best_k
}

struct Trade {
    pnl: f64,
    spot: f64,
}

fn run(
    closes: &[f64],
    iv: &[f64],
    z: &[Option<f64>],
    gated: bool,
    hedged: bool,
) -> Vec<Trade> {
    let n = closes.len();
    let mut trades = Vec::new();
    let mut i = RV_WINDOW + VRP_CAPACITY; // after warmup
    while i + HORIZON_DAYS < n {
        let enter = if gated {
            z[i].map(|z| z >= ENTER_SHORT_Z).unwrap_or(false)
        } else {
            true
        };
        if !enter {
            i += 1;
            continue;
        }
        let s0 = closes[i];
        let iv0 = iv[i];
        let t0 = HORIZON_DAYS as f64 / ANNUALIZE;
        let kc = find_strike_by_delta(s0, t0, iv0, TARGET_DELTA, true);
        let kp = find_strike_by_delta(s0, t0, iv0, -TARGET_DELTA, false);
        let premium = bs_call(s0, kc, t0, 0.0, iv0) + bs_put(s0, kp, t0, 0.0, iv0);

        let mut hedge_pnl = 0.0;
        if hedged {
            for d in 0..HORIZON_DAYS {
                let day = i + d;
                let tt = ((HORIZON_DAYS - d) as f64 / ANNUALIZE).max(1e-6);
                let s = closes[day];
                let ivv = iv[day];
                // Long-strangle delta = units of underlying to hold to be flat.
                let hedge_units =
                    call_delta(s, kc, tt, 0.0, ivv) + put_delta(s, kp, tt, 0.0, ivv);
                let ds = closes[day + 1] - closes[day];
                hedge_pnl += hedge_units * ds;
            }
        }

        let st = closes[i + HORIZON_DAYS];
        let payoff = (st - kc).max(0.0) + (kp - st).max(0.0);
        let fee = 4.0 * FEE_RATE * s0; // 2 legs × (entry + exit)
        let pnl = premium - payoff + hedge_pnl - fee;
        trades.push(Trade { pnl, spot: s0 });
        i += HORIZON_DAYS; // non-overlapping: next entry after this expires
    }
    trades
}

fn report(label: &str, trades: &[Trade]) {
    if trades.is_empty() {
        println!("{label:<34} no trades (signal never fired)");
        return;
    }
    let n = trades.len();
    let wins = trades.iter().filter(|t| t.pnl > 0.0).count();
    let total: f64 = trades.iter().map(|t| t.pnl).sum();
    let avg = total / n as f64;
    // Return per trade as % of spot (rough return-on-notional).
    let avg_ret_pct =
        trades.iter().map(|t| t.pnl / t.spot * 100.0).sum::<f64>() / n as f64;
    // Max drawdown on the cumulative P&L curve.
    let mut cum = 0.0_f64;
    let mut peak = 0.0_f64;
    let mut max_dd = 0.0_f64;
    for t in trades {
        cum += t.pnl;
        peak = peak.max(cum);
        max_dd = max_dd.max(peak - cum);
    }
    // Per-trade Sharpe-ish (mean/stdev of per-trade % returns), annualized to
    // ~12 monthly trades.
    let rets: Vec<f64> = trades.iter().map(|t| t.pnl / t.spot).collect();
    let mean = rets.iter().sum::<f64>() / n as f64;
    let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n as f64).max(1.0);
    let sharpe = if var > 0.0 {
        mean / var.sqrt() * (12.0_f64).sqrt()
    } else {
        0.0
    };
    println!(
        "{label:<34} trades={n:<3} win={:>4.0}%  totalUSD/BTC={total:>10.0}  avg/trade={avg:>8.0} ({avg_ret_pct:+.2}% of spot)  maxDD={max_dd:>8.0}  Sharpe~={sharpe:+.2}",
        wins as f64 / n as f64 * 100.0
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let underlying = args
        .get(1)
        .map(|s| s.to_ascii_uppercase())
        .filter(|s| s == "BTC" || s == "ETH")
        .unwrap_or_else(|| "BTC".to_string());
    let days: i64 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(760);

    let broker = DeribitBroker::new();
    let dvol = broker.fetch_dvol_history(&underlying, days).await?;
    let closes = broker.fetch_index_history(&underlying, days).await?;
    let n = dvol.len().min(closes.len());
    anyhow::ensure!(n > 90, "not enough history ({n} aligned daily points)");
    let dvol = &dvol[dvol.len() - n..];
    let closes = &closes[closes.len() - n..];
    let iv: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();

    // VRP z-score per day (replayed through the same tracker the live path uses).
    let rv = realized_vol_series(closes, RV_WINDOW);
    let mut tracker = VrpTracker::new(VRP_CAPACITY);
    let mut z: Vec<Option<f64>> = vec![None; n];
    for i in 0..n {
        if let Some(rv_i) = rv[i] {
            let snap = tracker.observe(iv[i], rv_i);
            z[i] = snap.zscore;
        }
    }

    let span_days = n;
    println!("== 25Δ VRP short-strangle backtest — {underlying} ==");
    println!(
        "history: {span_days} daily points (~{:.1} years), real Deribit DVOL + perp closes",
        span_days as f64 / 365.0
    );
    let rich_days = z.iter().filter(|z| z.map_or(false, |z| z >= ENTER_SHORT_Z)).count();
    println!("days with z >= {ENTER_SHORT_Z}: {rich_days} ({:.0}%)", rich_days as f64 / n as f64 * 100.0);
    let last_iv = iv[n - 1] * 100.0;
    let last_rv = rv[n - 1].map(|v| v * 100.0).unwrap_or(0.0);
    println!("latest: IV(DVOL)={last_iv:.1}%  RV={last_rv:.1}%  spread={:+.1}pts\n", last_iv - last_rv);

    println!("Config                              results (P&L per 1 BTC of notional, USD)");
    println!("------------------------------------------------------------------------------------------");
    report("z-gated, delta-hedged", &run(closes, &iv, &z, true, true));
    report("z-gated, UNhedged", &run(closes, &iv, &z, true, false));
    report("always-on, delta-hedged", &run(closes, &iv, &z, false, true));
    report("always-on, UNhedged", &run(closes, &iv, &z, false, false));
    println!("------------------------------------------------------------------------------------------");
    println!(
        "Note: legs priced off ATM DVOL (no skew, no bid/ask) — indicative of the edge's sign,\n\
         not a precise return. Skew makes the real SHORT put richer, i.e. tends to HELP the seller."
    );
    Ok(())
}
