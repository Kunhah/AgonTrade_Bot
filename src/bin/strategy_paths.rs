//! Per-bar exposure and return paths for the publication gate
//! (`scripts/research/buy_and_hold_study/catalog_gate_round2.py`).
//!
//! Usage: strategy_paths <bars.csv> <fee_bps> <out_dir>
//!
//! `bars.csv` has a header and columns `t,h,l,c` (t = epoch ms, 1h bars).
//! Runs the default composite and each of its members alone (a one-member
//! composite with the same vol target and band), using the SAME
//! `composite::step` the live engine calls and the same rebalance rules as
//! `composite::backtest`. Writes `<out_dir>/<run>.csv` with columns
//! `t,w,r,hold`: `w` is the weight held over the NEXT bar (after drift and
//! any rebalance on this bar), `r` the strategy return of the bar that ends at
//! `t` (net of fees), and `hold` the asset's return over that bar.

use agontrade::brokers::Kline;
use agontrade::trading::composite::{should_rebalance, step, Clock, CompositeConfig, CompositeState};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use std::io::Write;

fn close_f(k: &Kline) -> f64 {
    k.close.to_f64().unwrap_or(0.0)
}

fn run(cfg: &CompositeConfig, bars: &[Kline], start: usize, fee: f64) -> Vec<(i64, f64, f64, f64)> {
    let clock = Clock::for_timeframe("1h");
    let mut state = CompositeState::default();
    let mut w = 0.0_f64;
    let mut out = Vec::with_capacity(bars.len());
    let mut pending_r = 0.0_f64; // return earned over the bar ending at i
    let mut pending_h = 0.0_f64;
    for i in start..bars.len() {
        let mut r_bar = pending_r;
        if let Some(d) = step(cfg, &bars[..=i], clock, &mut state) {
            if should_rebalance(state.last_applied, d.target, cfg.rebalance_band) {
                let traded = (d.target - w).abs();
                if traded >= 0.02 || (d.target == 0.0 && w > 0.0) {
                    r_bar -= traded * fee;
                    w = d.target;
                }
                state.last_applied = Some(d.target);
            }
        }
        out.push((bars[i].close_time, w, r_bar, pending_h));
        if i + 1 < bars.len() {
            let r = close_f(&bars[i + 1]) / close_f(&bars[i]) - 1.0;
            pending_r = w * r;
            pending_h = r;
            let eq = 1.0 + w * r;
            if eq > 0.0 {
                w = w * (1.0 + r) / eq;
            }
        }
    }
    out
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    anyhow::ensure!(args.len() == 4, "usage: strategy_paths <bars.csv> <fee_bps> <out_dir>");
    let fee = args[2].parse::<f64>()? / 10_000.0;
    let out_dir = std::path::Path::new(&args[3]);
    std::fs::create_dir_all(out_dir)?;

    let mut rdr = csv::Reader::from_path(&args[1])?;
    let mut bars = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        let t: i64 = rec[0].parse::<f64>()? as i64;
        let d = |i: usize| -> anyhow::Result<Decimal> {
            Decimal::from_f64(rec[i].parse::<f64>()?).ok_or_else(|| anyhow::anyhow!("bad number"))
        };
        let (h, l, c) = (d(1)?, d(2)?, d(3)?);
        bars.push(Kline { open_time: t, open: c, high: h, low: l, close: c, volume: Decimal::ZERO, close_time: t });
    }

    let base = CompositeConfig::default();
    let mut runs = vec![("composite".to_string(), base.clone())];
    for m in &base.members {
        let name = m.label().replace([' ', '/'], "_");
        runs.push((name, CompositeConfig { members: vec![m.clone()], ..base.clone() }));
    }
    // Every run starts on the same bar so all paths cover identical dates.
    let start = base.required_bars();
    for (name, cfg) in runs {
        cfg.validate().map_err(|e| anyhow::anyhow!(e))?;
        let path = run(&cfg, &bars, start, fee);
        let mut f = std::io::BufWriter::new(std::fs::File::create(out_dir.join(format!("{name}.csv")))?);
        writeln!(f, "t,w,r,hold")?;
        for (t, w, r, h) in path {
            writeln!(f, "{t},{w},{r},{h}")?;
        }
    }
    Ok(())
}
