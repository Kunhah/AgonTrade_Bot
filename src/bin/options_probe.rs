//! Standalone smoke test for the options trading path — no DB / auth stack.
//!
//! Exercises the SAME library code the `/api/options/*` handlers use, directly
//! against live Deribit, so you can confirm the feature works end-to-end before
//! standing up the full server.
//!
//! Usage:
//!   cargo run --bin options_probe                 # BTC signal + chain + intent
//!   cargo run --bin options_probe ETH             # same, for ETH
//!   cargo run --bin options_probe BTC --order     # also place an ATM-call order
//!                                                  # (paper unless DERIBIT creds set)
//!
//! Env for live order routing (otherwise a paper fill at the live mark):
//!   DERIBIT_CLIENT_ID, DERIBIT_CLIENT_SECRET
//!   DERIBIT_BASE_URL=https://test.deribit.com/api/v2   # testnet (recommended first)

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use epochalquant::api::options::{execute_multi_leg, LegSpec};
use epochalquant::brokers::deribit::DeribitBroker;
use epochalquant::brokers::options::{nearest_strike, OptionKind, OptionsMarketData};
use epochalquant::trading::options_strategy::{
    evaluate_vrp_strangle, pick_expiry, OptionAction, VolDirection, VrpStraddleParams,
};
use epochalquant::trading::options_pricer::{call_delta, put_delta};
use epochalquant::trading::vrp::{iv_from_deribit_mark_iv, VrpTracker};

const HISTORY_DAYS: i64 = 90;
const RV_WINDOW: usize = 30;
const VRP_CAPACITY: usize = 30;
const ANNUALIZE: f64 = 365.0;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn realized_vol_series(closes: &[f64], window: usize) -> Vec<f64> {
    if closes.len() < window + 1 {
        return Vec::new();
    }
    let rets: Vec<f64> = closes
        .windows(2)
        .filter(|w| w[0] > 0.0 && w[1] > 0.0)
        .map(|w| (w[1] / w[0]).ln())
        .collect();
    if rets.len() < window {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(rets.len() - window + 1);
    for i in window..=rets.len() {
        let slice = &rets[i - window..i];
        let mean = slice.iter().sum::<f64>() / window as f64;
        let var = slice.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (window as f64 - 1.0);
        out.push(var.sqrt() * ANNUALIZE.sqrt());
    }
    out
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let underlying = args
        .get(1)
        .map(|s| s.to_ascii_uppercase())
        .filter(|s| s == "BTC" || s == "ETH")
        .unwrap_or_else(|| "BTC".to_string());
    let place_order = args.iter().any(|a| a == "--order");
    let place_straddle = args.iter().any(|a| a == "--straddle");

    let broker = DeribitBroker::from_env();
    println!("== EpochalQuant options probe ==");
    println!("underlying       : {underlying}");
    println!(
        "deribit base url : {}",
        std::env::var("DERIBIT_BASE_URL").unwrap_or_else(|_| "https://www.deribit.com/api/v2 (default)".into())
    );
    println!(
        "live credentials : {}",
        if broker.has_live_credentials() { "YES (orders route live)" } else { "no (orders fill on paper)" }
    );
    println!();

    /* ---- 1. VRP signal ---- */
    let dvol = broker.fetch_dvol_history(&underlying, HISTORY_DAYS).await?;
    let closes = broker.fetch_index_history(&underlying, HISTORY_DAYS).await?;
    let iv_series: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();
    let rv_series = realized_vol_series(&closes, RV_WINDOW);
    let n = iv_series.len().min(rv_series.len());
    anyhow::ensure!(n >= 2, "not enough aligned IV/RV samples (got {n})");
    let iv_tail = &iv_series[iv_series.len() - n..];
    let rv_tail = &rv_series[rv_series.len() - n..];
    let mut tracker = VrpTracker::new(VRP_CAPACITY);
    let mut snap = None;
    for i in 0..n {
        snap = Some(tracker.observe(iv_tail[i], rv_tail[i]));
    }
    let snap = snap.unwrap();
    let params = VrpStraddleParams::default();
    let verdict = match snap.zscore {
        Some(z) if z >= params.enter_short_zscore => "RICH (sell vol)",
        Some(z) if z <= params.enter_long_zscore => "CHEAP (buy vol)",
        _ => "neutral (no signal)",
    };
    println!("--- VRP signal ({n} samples) ---");
    println!("IV (DVOL)   : {:.2}%", snap.iv * 100.0);
    println!("RV (30d c2c): {:.2}%", snap.rv * 100.0);
    println!("spread      : {:+.2} vol pts", snap.spread * 100.0);
    match snap.zscore {
        Some(z) => println!("z-score     : {z:+.2}σ  -> {verdict}"),
        None => println!("z-score     : warming up -> {verdict}"),
    }
    println!();

    /* ---- 2. Chain (ATM at nearest 30d expiry) ---- */
    let instruments = broker.fetch_instruments(&underlying).await?;
    let quotes = broker.fetch_book_summary(&underlying).await?;
    let spot = broker.fetch_spot_price(&underlying).await?;
    let expiry = pick_expiry(&instruments, now_ms(), params.target_expiry_days)
        .ok_or_else(|| anyhow::anyhow!("no future expiry on the live chain"))?;
    let calls: Vec<_> = instruments
        .iter()
        .filter(|i| i.expiration_ms == expiry && i.kind == OptionKind::Call)
        .cloned()
        .collect();
    let puts: Vec<_> = instruments
        .iter()
        .filter(|i| i.expiration_ms == expiry && i.kind == OptionKind::Put)
        .cloned()
        .collect();
    println!("--- Chain ---");
    println!("spot        : ${spot:.0}");
    println!(
        "near expiry : {} ms ({} calls / {} puts)",
        expiry,
        calls.len(),
        puts.len()
    );
    let atm_call = nearest_strike(&calls, spot);
    let atm_put = nearest_strike(&puts, spot);
    if let Some(c) = atm_call {
        println!("ATM call    : {} (strike {})", c.instrument_name, c.strike);
    }
    if let Some(p) = atm_put {
        println!("ATM put     : {} (strike {})", p.instrument_name, p.strike);
    }

    // Show the 25Δ strangle legs the strategy WOULD pick at this expiry, even
    // when the signal is flat — so the strike selection is testable live.
    let t_years = ((expiry - now_ms()) as f64 / (365.0 * 86_400_000.0)).max(1e-9);
    let iv_of = |name: &str| -> Option<f64> {
        quotes
            .iter()
            .find(|q| q.instrument_name == name)
            .and_then(|q| q.mark_iv)
            .map(iv_from_deribit_mark_iv)
            .filter(|iv| *iv > 0.0)
    };
    let pick = |cands: &[_], target: f64, is_call: bool| -> Option<(String, f64, f64)> {
        cands
            .iter()
            .filter_map(|i: &epochalquant::brokers::options::OptionInstrument| {
                let iv = iv_of(&i.instrument_name)?;
                let d = if is_call {
                    call_delta(spot, i.strike, t_years, 0.0, iv)
                } else {
                    put_delta(spot, i.strike, t_years, 0.0, iv)
                };
                Some((i.instrument_name.clone(), i.strike, d))
            })
            .min_by(|a, b| (a.2 - target).abs().partial_cmp(&(b.2 - target).abs()).unwrap())
    };
    if let Some((name, k, d)) = pick(&calls, 0.25, true) {
        println!("25Δ call    : {name} (strike {k}, delta {d:+.3})");
    }
    if let Some((name, k, d)) = pick(&puts, -0.25, false) {
        println!("25Δ put     : {name} (strike {k}, delta {d:+.3})");
    }
    println!();

    /* ---- 3. Strategy intent (25Δ VRP strangle — the Volatility-Vibes edge) ---- */
    println!("--- Strategy intent (25Δ VRP strangle) ---");
    match evaluate_vrp_strangle(&snap, &params, &instruments, &quotes, spot, now_ms(), 0.25) {
        Some(intent) => {
            let dir = match intent.direction {
                VolDirection::Short => "SHORT strangle",
                VolDirection::Long => "LONG strangle",
            };
            println!("signal: {dir}");
            for leg in &intent.legs {
                let act = match leg.action {
                    OptionAction::Buy => "BUY",
                    OptionAction::Sell => "SELL",
                };
                println!("  {act} {} x{}", leg.instrument_name, leg.quantity);
            }
            println!("reason: {}", intent.reason);
        }
        None => println!("no signal — strategy stays flat (z-score between thresholds or warming up)"),
    }
    println!();

    /* ---- 4. Optional order (ATM call, buy 1) ---- */
    if place_order {
        let inst = atm_call
            .map(|c| c.instrument_name.clone())
            .ok_or_else(|| anyhow::anyhow!("no ATM call to order"))?;
        println!("--- Placing order: BUY 1 {inst} (market) ---");
        if broker.has_live_credentials() {
            let r = broker.place_live_order(&inst, "buy", 1.0, "market", None).await?;
            println!(
                "LIVE fill: {} {} x{} @ {} [{}] order_id={}",
                r.direction, r.instrument_name, r.filled_amount, r.average_price, r.order_state, r.order_id
            );
        } else {
            let t = broker.fetch_ticker(&inst).await?;
            println!(
                "PAPER fill at live mark: BUY 1 {inst} @ {:.6} (set DERIBIT_CLIENT_ID/SECRET for live)",
                t.mark_price
            );
        }
    }

    /* ---- 5. Optional atomic straddle (short ATM call + ATM put) ---- */
    if place_straddle {
        let call = atm_call
            .map(|c| c.instrument_name.clone())
            .ok_or_else(|| anyhow::anyhow!("no ATM call for straddle"))?;
        let put = atm_put
            .map(|p| p.instrument_name.clone())
            .ok_or_else(|| anyhow::anyhow!("no ATM put for straddle"))?;
        println!("--- Placing ATOMIC short straddle (SELL 1 {call} + SELL 1 {put}) ---");
        let specs = vec![
            LegSpec {
                instrument_name: call,
                side: "sell".to_string(),
                quantity: 1.0,
                order_type: "market".to_string(),
                price: None,
            },
            LegSpec {
                instrument_name: put,
                side: "sell".to_string(),
                quantity: 1.0,
                order_type: "market".to_string(),
                price: None,
            },
        ];
        let outcome = execute_multi_leg(&broker, &specs).await;
        println!(
            "success={} paper={}  {}",
            outcome.success, outcome.paper, outcome.message
        );
        for f in &outcome.legs {
            println!(
                "  [{}] {} {} x{} @ {:.6}",
                f.status, f.side, f.instrument_name, f.filled_amount, f.average_price
            );
        }
    }

    println!("\nOK — options path is live.");
    Ok(())
}
