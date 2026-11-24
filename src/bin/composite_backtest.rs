//! Backtest the composite strategy (`trading::composite`) on one symbol.
//!
//! Usage: composite_backtest <bars.csv> [timeframe=1h] [fee_bps=10] [config.json|default] [cash_yield=0]
//!
//! `bars.csv` has a header and columns `t,h,l,c` (t = epoch ms). The run uses
//! the same `composite::step` the live engine calls, so the report reflects
//! live behaviour. With no config the default composite runs, followed by each
//! member on its own (as a one-member composite with the same vol target and
//! band), so the combination can be compared with its parts. Prints one JSON
//! object per line: `{"name": ..., "report": {...}}`.
//!
//! `cash_yield` (e.g. 0.03) credits the uninvested share of equity with that
//! annual rate: an assumption about idle cash, not live behaviour.

use agontrade::brokers::Kline;
use agontrade::trading::composite::{backtest_with_cash_yield, Clock, CompositeConfig};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = args.get(1).ok_or_else(|| anyhow::anyhow!("usage: composite_backtest <bars.csv> [timeframe] [fee_bps] [config.json]"))?;
    let timeframe = args.get(2).map(String::as_str).unwrap_or("1h");
    let fee_bps: f64 = args.get(3).map(|s| s.parse()).transpose()?.unwrap_or(10.0);
    let custom = args.get(4).filter(|p| p.as_str() != "default");
    let cfg: CompositeConfig = match custom {
        Some(p) => serde_json::from_str(&std::fs::read_to_string(p)?)?,
        None => CompositeConfig::default(),
    };
    let cash_yield: f64 = args.get(5).map(|s| s.parse()).transpose()?.unwrap_or(0.0);
    cfg.validate().map_err(|e| anyhow::anyhow!(e))?;

    let mut rdr = csv::Reader::from_path(path)?;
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

    let clock = Clock::for_timeframe(timeframe);
    let mut runs = vec![("composite".to_string(), cfg.clone())];
    if custom.is_none() {
        for m in &cfg.members {
            runs.push((m.label(), CompositeConfig { members: vec![m.clone()], ..cfg.clone() }));
        }
    }
    // Score every run over the same bars: start all at the composite's warm-up.
    let skip = cfg.required_bars().saturating_sub(1);
    for (name, run_cfg) in runs {
        let pad = skip.saturating_sub(run_cfg.required_bars().saturating_sub(1));
        let report = backtest_with_cash_yield(&run_cfg, &bars[pad..], clock, fee_bps, cash_yield);
        println!("{}", serde_json::json!({ "name": name, "report": report }));
    }
    Ok(())
}
