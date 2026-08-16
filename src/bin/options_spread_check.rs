//! Validate the backtest's COST assumption against LIVE Deribit order books.
//!
//! The +4%/yr estimate assumes the bid/ask on the put-skew condor legs is ~10%
//! of premium (SPREAD_FRAC) and that limit-at-mid captures ~70% of it. This
//! measures the REAL current bid/ask on the actual legs (30Δ put / 20Δ call /
//! 10Δ wings at ~30 DTE) from public book data — no credentials, no orders, no
//! risk — and reports the true spread cost vs. the modelled one.
//!
//! Usage: cargo run --release --bin options_spread_check

use anyhow::Result;
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::brokers::options::{OptionInstrument, OptionKind, OptionQuote, OptionsMarketData};
use epochalquant::trading::options_pricer::{call_delta, put_delta};
use epochalquant::trading::options_strategy::pick_expiry;
use epochalquant::trading::vrp::iv_from_deribit_mark_iv;

const MS_PER_YEAR: f64 = 365.0 * 86_400_000.0;
// Backtest assumptions we're checking:
const ASSUMED_SPREAD_FRAC: f64 = 0.10; // full spread as fraction of premium
const ASSUMED_LIMIT_CAPTURE: f64 = 0.70; // limit-at-mid captures 70% of the spread

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// Pick the instrument whose BS delta (from its own mark IV) is nearest `target`.
fn nearest<'a>(insts: &'a [OptionInstrument], q: &[OptionQuote], spot: f64, t: f64, target: f64, is_call: bool) -> Option<&'a OptionInstrument> {
    insts.iter().filter_map(|i| {
        let iv = q.iter().find(|x| x.instrument_name == i.instrument_name).and_then(|x| x.mark_iv).map(iv_from_deribit_mark_iv)?;
        if iv <= 0.0 { return None; }
        let d = if is_call { call_delta(spot, i.strike, t, 0.0, iv) } else { put_delta(spot, i.strike, t, 0.0, iv) };
        Some((i, (d - target).abs()))
    }).min_by(|a, b| a.1.partial_cmp(&b.1).unwrap()).map(|(i, _)| i)
}

fn quote<'a>(q: &'a [OptionQuote], name: &str) -> Option<&'a OptionQuote> {
    q.iter().find(|x| x.instrument_name == name)
}

async fn run(broker: &DeribitBroker, u: &str) -> Result<()> {
    let insts = broker.fetch_instruments(u).await?;
    let quotes = broker.fetch_book_summary(u).await?;
    let spot = broker.fetch_spot_price(u).await?;
    let expiry = pick_expiry(&insts, now_ms(), 30).ok_or_else(|| anyhow::anyhow!("no expiry"))?;
    let t = ((expiry - now_ms()) as f64 / MS_PER_YEAR).max(1e-6);
    let calls: Vec<_> = insts.iter().filter(|i| i.expiration_ms == expiry && i.kind == OptionKind::Call).cloned().collect();
    let puts: Vec<_> = insts.iter().filter(|i| i.expiration_ms == expiry && i.kind == OptionKind::Put).cloned().collect();

    // Live put-skew condor legs.
    let legs = [
        ("SELL body put 30Δ", nearest(&puts, &quotes, spot, t, -0.30, false)),
        ("SELL body call 20Δ", nearest(&calls, &quotes, spot, t, 0.20, true)),
        ("BUY wing put 10Δ", nearest(&puts, &quotes, spot, t, -0.10, false)),
        ("BUY wing call 10Δ", nearest(&calls, &quotes, spot, t, 0.10, true)),
    ];

    println!("\n================ {u}  spot ${spot:.0}, ~{:.0}d expiry ================", t * 365.0);
    println!("  {:<22}{:<16}{:<10}{:<10}{:<10}{:<12}", "leg", "instrument", "bid", "ask", "mid", "spread%ofmid");
    let mut total_half_spread_coin = 0.0; // per condor, one-way (entry) in coin
    let mut credit_coin = 0.0; // net condor credit at mid (coin)
    let mut missing = 0;
    for (label, inst) in legs {
        let Some(inst) = inst else { println!("  {label:<22} (no delta match)"); missing += 1; continue; };
        let Some(qq) = quote(&quotes, &inst.instrument_name) else { println!("  {label:<22}{} (no quote)", inst.instrument_name); missing += 1; continue; };
        match (qq.bid_price, qq.ask_price) {
            (Some(b), Some(a)) if a > 0.0 && a >= b => {
                let mid = (a + b) / 2.0;
                let sp = (a - b) / mid * 100.0;
                println!("  {label:<22}{:<16}{:<10.4}{:<10.4}{:<10.4}{:<12.1}", inst.instrument_name, b, a, mid, sp);
                total_half_spread_coin += (a - b) / 2.0;
                let sign = if label.starts_with("SELL") { 1.0 } else { -1.0 };
                credit_coin += sign * mid;
            }
            _ => {
                let mid = qq.mark_price.unwrap_or(0.0);
                println!("  {label:<22}{:<16}{:<10}{:<10}{:<10.4}{:<12}", inst.instrument_name,
                    qq.bid_price.map(|x| format!("{x:.4}")).unwrap_or_else(|| "—".into()),
                    qq.ask_price.map(|x| format!("{x:.4}")).unwrap_or_else(|| "—".into()),
                    mid, "no 2-sided");
                missing += 1;
            }
        }
    }

    if missing > 0 {
        println!("  ⚠ {missing} leg(s) had no two-sided market — illiquid wings mean WORSE real fills than modelled.");
    }
    if credit_coin > 0.0 {
        // Round-trip (entry + exit) market cost = 2 × one-way half-spread total = full spread total.
        let market_cost_rt = 2.0 * total_half_spread_coin;
        let market_cost_pct_of_credit = market_cost_rt / credit_coin * 100.0;
        let market_cost_pct_of_spot = market_cost_rt / (spot) * 100.0; // coin premium / coin spot... premiums are in coin already
        // Implied spread fraction vs the backtest's 10% assumption:
        let implied_spread_frac = (2.0 * total_half_spread_coin) / credit_coin; // full spread / credit-ish
        println!("  ── condor: net credit ≈ {credit_coin:.4} (coin), round-trip MARKET spread cost ≈ {market_cost_rt:.4} (coin)");
        println!("     = {market_cost_pct_of_credit:.0}% of credit  ({market_cost_pct_of_spot:.2}% of spot per round trip)");
        println!("     backtest assumed spread ≈ {:.0}% of premium; live implied ≈ {:.0}% of credit.", ASSUMED_SPREAD_FRAC * 100.0, implied_spread_frac * 100.0);
        let limit_cost = market_cost_rt * (1.0 - ASSUMED_LIMIT_CAPTURE);
        println!("     limit-at-mid (capture {:.0}%) would cost ≈ {limit_cost:.4} coin = {:.2}% of spot — vs the ~+4%/yr gross edge.", ASSUMED_LIMIT_CAPTURE * 100.0, limit_cost / spot * 100.0);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("== LIVE order-book spread check for the put-skew condor (validates the cost model) ==");
    let broker = DeribitBroker::new();
    for u in ["BTC", "ETH"] {
        if let Err(e) = run(&broker, u).await { println!("{u}: {e}"); }
    }
    println!("\nIf real spreads are MUCH wider than the modelled ~10% (or legs are one-sided), the +4%/yr");
    println!("shrinks or vanishes — that's the execution risk. Tighter/liquid = the edge holds.");
    Ok(())
}
