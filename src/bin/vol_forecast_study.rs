//! Is the ML volatility forecast a better SIZING input than free estimates?
//!
//! Usage: vol_forecast_study <bars.csv> [fee_bps=15] [horizon=24]
//!
//! `bars.csv` has a header and columns `t,h,l,c,v` on 1h bars (t = epoch ms,
//! v = quote volume). For one symbol this:
//!
//! 1. Walk-forward trains the ML forecaster (`trading::ml`, MLP on the same
//!    13 price/volume features as `ml_test --wf`) to predict realized vol over
//!    the next `horizon` bars. Rolling windows: train on the previous 360 days,
//!    test on the next 90 days, retrain, repeat. Training labels end `horizon`
//!    bars before the test window starts, so no label sees test data.
//! 2. Scores each estimator's out-of-sample forecast of next-`horizon`-bar vol
//!    (QLIKE loss, the standard robust loss for vol forecasts, and R²):
//!    `trailing` (168-bar realized vol, what the composite uses today),
//!    `ewma` (RiskMetrics-style, λ = 0.97 fixed in advance, ~1-day half-life),
//!    `ml`, and `ml_floor` = max(ml, trailing) (the production-safe form noted
//!    in `vol_targeting::floor_protected_vol`).
//! 3. Runs the DEFAULT composite (`CompositeConfig::default()`, the config the
//!    gate-tested presets are built from) over the test windows four times,
//!    once per estimator as the vol-scaling input, with the same band, fees and
//!    position-drift accounting as `composite::backtest`.
//!
//! Prints JSON lines: `{"kind":"fold",...}` per fold and
//! `{"kind":"sizing","estimator":...,"report":{...}}` per estimator, plus a
//! `{"kind":"check",...}` line confirming the `trailing` run reproduces the
//! live composite's targets exactly.

use agontrade::brokers::Kline;
use agontrade::models::trading_bot::MlConfig;
use agontrade::research::{build_trading_bot, HistoricalRunnerConfig};
use agontrade::trading::composite::{self, Clock, CompositeConfig, CompositeState};
use agontrade::trading::ml;
use agontrade::trading::vol_targeting::realized_annualized_vol;
use anyhow::{Context, Result};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use serde_json::json;

const ESTIMATORS: [&str; 4] = ["trailing", "ewma", "ml", "ml_floor"];
const EWMA_LAMBDA: f64 = 0.97;
const TRAIN_BARS: usize = 360 * 24;
const TEST_BARS: usize = 90 * 24;
const FEATURES: [&str; 13] = [
    "ema_short", "ema_long", "rsi", "macd_hist", "bollinger_pct", "vwap", "atr", "momentum",
    "roc", "adx", "return", "volume", "volume_osc",
];

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = args.get(1).context("usage: vol_forecast_study <bars.csv> [fee_bps] [horizon]")?;
    let fee_bps: f64 = args.get(2).map(|s| s.parse()).transpose()?.unwrap_or(15.0);
    let k: usize = args.get(3).map(|s| s.parse()).transpose()?.unwrap_or(24).max(1);

    let bars = load_bars(path)?;
    let n = bars.len();
    let closes: Vec<f64> = bars.iter().map(|b| b.close.to_f64().unwrap_or(0.0)).collect();
    let clock = Clock::for_timeframe("1h");
    let ann = clock.bars_per_year.sqrt();

    // ── ML features, aligned to bars ──────────────────────────────────────
    let base_path = format!("{}/config/historical_test_config.full.json", env!("CARGO_MANIFEST_DIR"));
    let runner = HistoricalRunnerConfig::from_path(&base_path).context("loading base config")?;
    let bot = build_trading_bot(&runner)?;
    let indicator_cfg = bot.indicator_config.clone().context("bot has no indicator_config")?;
    let keys: Vec<String> = FEATURES.iter().map(|s| s.to_string()).collect();
    let mut ml_cfg: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    ml_cfg.enabled = true;
    ml_cfg.feature_keys = keys.clone();
    ml_cfg.walk_forward_folds = Some(0);
    ml_cfg.feature_importance = Some(false);
    ml_cfg.model_type = Some("mlp".to_string());
    let label_clip = ml_cfg.label_clip.unwrap_or(0.2);
    let candles: Vec<ml::MlCandleInput> = bars
        .iter()
        .map(|b| ml::MlCandleInput::from_ohlcv(b.open, b.high, b.low, b.close, b.volume))
        .collect();
    let (features, _, idx) =
        ml::build_dataset_from_candles_indexed(&candles, &bot, &indicator_cfg, &keys, 1, label_clip);
    let mut row_of: Vec<Option<usize>> = vec![None; n];
    for (row, &b) in idx.iter().enumerate() {
        row_of[b] = Some(row);
    }

    // ── Per-bar log returns, forward realized vol (per bar, not annualized) ─
    let mut r = vec![0.0; n];
    for j in 1..n {
        r[j] = (closes[j] / closes[j - 1]).ln();
    }
    let fwd = |b: usize| -> Option<f64> {
        if b + k >= n {
            return None;
        }
        let s: f64 = r[b + 1..=b + k].iter().map(|x| x * x).sum();
        Some((s / k as f64).sqrt())
    };

    // ── Free estimators (annualized), causal: use returns up to bar b ──────
    let cfg = CompositeConfig::default();
    let lookback = cfg.vol_lookback_bars;
    let trailing: Vec<Option<f64>> = (0..n)
        .map(|b| (b >= lookback).then(|| realized_annualized_vol(&closes[b - lookback..=b], clock.bars_per_year)).flatten())
        .collect();
    let mut ewma = vec![None; n];
    if n > lookback {
        let mut var = r[1..=lookback].iter().map(|x| x * x).sum::<f64>() / lookback as f64;
        for b in lookback + 1..n {
            var = EWMA_LAMBDA * var + (1.0 - EWMA_LAMBDA) * r[b] * r[b];
            ewma[b] = Some(var.sqrt() * ann);
        }
    }

    // ── Walk-forward ML forecasts ─────────────────────────────────────────
    let warm = cfg.required_bars().max(lookback + 1);
    let mut ml_fc: Vec<Option<f64>> = vec![None; n];
    let mut fold = 0;
    let mut test_lo = warm + TRAIN_BARS;
    let first_test = test_lo;
    let mut last_test = test_lo;
    while test_lo + k < n {
        let test_hi = (test_lo + TEST_BARS).min(n);
        let train_lo = test_lo - TRAIN_BARS;
        let mut tf = Vec::new();
        let mut tl = Vec::new();
        for b in train_lo..test_lo.saturating_sub(k) {
            if let (Some(row), Some(y)) = (row_of[b], fwd(b)) {
                tf.push(features[row].clone());
                tl.push(y);
            }
        }
        if tf.len() < 1000 {
            test_lo = test_hi;
            continue;
        }
        let model = ml::train_model_from_dataset(tf, tl, keys.clone(), &ml_cfg)?;
        for b in test_lo..test_hi {
            if let Some(row) = row_of[b] {
                if let Some(p) = model.predict_from_raw_features(&features[row]) {
                    ml_fc[b] = Some(p.max(1e-6) * ann);
                }
            }
        }

        // Accuracy on this fold: bars where every estimator and the target exist.
        let mut acc: Vec<(f64, [f64; 4])> = Vec::new();
        for b in test_lo..test_hi {
            let (Some(a), Some(t), Some(e), Some(m)) = (fwd(b), trailing[b], ewma[b], ml_fc[b]) else { continue };
            acc.push((a * ann, [t, e, m, m.max(t)]));
        }
        if acc.len() >= 200 {
            let mut qlike = [0.0; 4];
            let mut r2v = [0.0; 4];
            let actual: Vec<f64> = acc.iter().map(|x| x.0).collect();
            let mean_a = actual.iter().sum::<f64>() / actual.len() as f64;
            let ss_tot: f64 = actual.iter().map(|a| (a - mean_a).powi(2)).sum();
            for e in 0..4 {
                let mut q = 0.0;
                let mut ss_res = 0.0;
                for (a, f) in &acc {
                    let ratio = (a * a) / (f[e] * f[e]).max(1e-12);
                    q += ratio - ratio.max(1e-12).ln() - 1.0;
                    ss_res += (a - f[e]).powi(2);
                }
                qlike[e] = q / acc.len() as f64;
                r2v[e] = if ss_tot > 0.0 { 1.0 - ss_res / ss_tot } else { 0.0 };
            }
            let obj = |v: [f64; 4]| json!({ "trailing": v[0], "ewma": v[1], "ml": v[2], "ml_floor": v[3] });
            println!("{}", json!({ "kind": "fold", "fold": fold, "bars": acc.len(), "qlike": obj(qlike), "r2": obj(r2v) }));
        }
        fold += 1;
        last_test = test_hi;
        test_lo = test_hi;
    }
    if fold == 0 {
        anyhow::bail!("not enough history for one walk-forward fold ({n} bars)");
    }

    // ── Composite member votes over the whole series (state needs history) ─
    let mut no_vol = cfg.clone();
    no_vol.target_annualized_vol = None;
    let target_vol = cfg.target_annualized_vol.unwrap_or(0.70);
    let mut st_avg = CompositeState::default();
    let mut st_live = CompositeState::default();
    let mut avg = vec![None; n];
    let mut mismatches = 0usize;
    let mut checked = 0usize;
    for i in cfg.required_bars()..last_test.min(n) {
        let d = composite::step(&no_vol, &bars[..=i], clock, &mut st_avg).map(|d| d.average);
        avg[i] = d;
        if i >= first_test {
            // Harness check: average × trailing scaling == the live composite.
            let live = composite::step(&cfg, &bars[..=i], clock, &mut st_live).map(|d| d.target);
            if let (Some(a), Some(l)) = (d, live) {
                let vol = trailing[i].filter(|v| *v > 0.0);
                let mine = (a * vol.map(|v| (target_vol / v).min(1.0)).unwrap_or(1.0)).clamp(0.0, cfg.max_weight);
                checked += 1;
                if (mine - l).abs() > 1e-9 {
                    mismatches += 1;
                }
            }
        } else {
            let _ = composite::step(&cfg, &bars[..=i], clock, &mut st_live);
        }
    }
    println!("{}", json!({ "kind": "check", "checked": checked, "mismatches": mismatches }));

    // ── Sizing backtests over the test windows ─────────────────────────────
    for (e, name) in ESTIMATORS.iter().enumerate() {
        let est = |b: usize| -> Option<f64> {
            match e {
                0 => trailing[b],
                1 => ewma[b],
                2 => ml_fc[b],
                _ => match (ml_fc[b], trailing[b]) {
                    (Some(m), Some(t)) => Some(m.max(t)),
                    _ => None,
                },
            }
        };
        let report = sizing_backtest(&closes, &avg, est, first_test, last_test, target_vol, &cfg, fee_bps, clock.bars_per_year);
        println!("{}", json!({ "kind": "sizing", "estimator": name, "report": report }));
    }
    Ok(())
}

/// Same accounting as `composite::backtest`: target decided on bar i's close is
/// held over bar i+1, the rebalance band and 2% no-churn floor apply, fees are
/// paid on the traded fraction, and the weight drifts with price.
#[allow(clippy::too_many_arguments)]
fn sizing_backtest(
    closes: &[f64],
    avg: &[Option<f64>],
    est: impl Fn(usize) -> Option<f64>,
    lo: usize,
    hi: usize,
    target_vol: f64,
    cfg: &CompositeConfig,
    fee_bps: f64,
    bars_per_year: f64,
) -> serde_json::Value {
    let fee = fee_bps / 10_000.0;
    let mut w = 0.0_f64;
    let mut last: Option<f64> = None;
    let (mut strat, mut hold) = (Vec::new(), Vec::new());
    let (mut turnover, mut rebalances, mut exposure) = (0.0, 0usize, 0.0);
    let mut scales = Vec::new();
    for i in lo..hi.min(closes.len() - 1) {
        let mut ret = 0.0;
        if let Some(a) = avg[i] {
            let scale = est(i).filter(|v| *v > 0.0).map(|v| (target_vol / v).min(1.0)).unwrap_or(1.0);
            scales.push(scale);
            let target = (a * scale).clamp(0.0, cfg.max_weight);
            if composite::should_rebalance(last, target, cfg.rebalance_band) {
                let traded = (target - w).abs();
                if traded >= 0.02 || (target == 0.0 && w > 0.0) {
                    turnover += traded;
                    rebalances += 1;
                    w = target;
                    ret -= traded * fee;
                }
                last = Some(target);
            }
        }
        let r = closes[i + 1] / closes[i] - 1.0;
        ret += w * r;
        strat.push(ret);
        hold.push(r);
        exposure += w;
        let eq = 1.0 + w * r;
        if eq > 0.0 {
            w = w * (1.0 + r) / eq;
        }
    }
    let (tr, cagr, sharpe, mdd) = stats(&strat, bars_per_year);
    let (htr, hcagr, hsharpe, hmdd) = stats(&hold, bars_per_year);
    let years = strat.len() as f64 / bars_per_year;
    json!({
        "bars": strat.len(),
        "total_return": tr, "cagr": cagr, "sharpe": sharpe, "max_drawdown": mdd,
        "avg_exposure": exposure / strat.len().max(1) as f64,
        "rebalances_per_year": rebalances as f64 / years.max(1e-9),
        "turnover_per_year": turnover / years.max(1e-9),
        "mean_vol_scale": scales.iter().sum::<f64>() / scales.len().max(1) as f64,
        "hold_total_return": htr, "hold_cagr": hcagr, "hold_sharpe": hsharpe, "hold_max_drawdown": hmdd,
    })
}

fn stats(rets: &[f64], bars_per_year: f64) -> (f64, f64, f64, f64) {
    let (mut eq, mut peak, mut mdd) = (1.0_f64, 1.0_f64, 0.0_f64);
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

fn load_bars(path: &str) -> Result<Vec<Kline>> {
    let mut rdr = csv::Reader::from_path(path)?;
    let mut bars: Vec<Kline> = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        let t: i64 = rec[0].parse::<f64>()? as i64;
        let d = |i: usize| -> Result<Decimal> {
            Decimal::from_f64(rec[i].parse::<f64>()?).context("bad number")
        };
        let (h, l, c, v) = (d(1)?, d(2)?, d(3)?, d(4)?);
        // No opens in the cache: use the previous close (gap-free 1h crypto).
        let open = bars.last().map(|b| b.close).unwrap_or(c);
        bars.push(Kline { open_time: t, open, high: h, low: l, close: c, volume: v, close_time: t + 3_600_000 });
    }
    Ok(bars)
}
