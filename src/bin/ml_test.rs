//! Standalone harness to answer one question: *does the ML model actually
//! help?* For each requested symbol it trains the model on the first 70% of
//! the loaded candles and replays the held-out 30% twice — once with the
//! strategy alone (baseline) and once with the trained model wired in. It then
//! prints the train-time diagnostics (R², directional accuracy), the two
//! backtests side by side, and buy-and-hold over the same test slice so the
//! numbers have context.
//!
//! Usage:
//!   cargo run --release --bin ml_test --target-dir target-local -- \
//!       [SYMBOL ...] [--candles N] [--train-frac F] [--timeframe TF] [MODE]
//!   (run with `--help` to print the mode list at runtime)
//!
//! Defaults: ETHUSDT BTCUSDT SOLUSDT DOGEUSDT ADAUSDT, 20000 candles, 0.7 split.
//!
//! Research modes (pick one; default = the ML-help backtest comparison):
//!   --ic            per-feature walk-forward Information Coefficient screen
//!   --permtest      --ic + circular-shift permutation p-value (noise floor)
//!   --xgb           gradient-boosted-tree OOS signal search across 36 coins
//!                   (nonlinear model; real vs shuffled IC + feature importance)
//!   --study         can the net learn direction / volatility / variance?
//!   --volsize       vol-forecast position-sizing overlay comparison
//!   --wf            rolling walk-forward of the vol forecaster
//!   --validate      one-call train+validate gate for a bot
//!   --ddtest        trend-gate drawdown test (strategy, full-period)
//!   --ddwf          DRAWDOWN-SHIELD walk-forward vs buy&hold (cash<MA +
//!                   vol-target), universe-wide; the risk-managed-hold product
//!   --presetwf      curated strategy-library presets, OOS vs buy&hold
//!   --xmom          cross-sectional momentum ranker (+ skip-recent decomp,
//!                   risk-parity weighting, vol-target overlay)
//!   --xfund         cross-sectional market-neutral funding book
//!   --carry         cash-and-carry funding-harvest yield
//!   --fmodel / --fsweep / --fpool / --fequity / --fdiag / --ftrend / --fpersist
//!                   funding-signal model / sweeps / pooled book / diagnostics
//!   --ofilter-locked  one-shot Apr-2026+ check of an event-driven
//!                     funding-fade + OFI-divergence candidate
//!
//! Mode knobs: --horizon N (forward bars), --trend-bars N (MA length; days for
//!   --ddwf, bars elsewhere), --ml-weight F, --threshold F, --epochs N, --year Y.

use std::env;

use anyhow::{Context, Result};
use epochalquant::models::trading_bot::MlConfig;
use epochalquant::research::{
    BacktestRules, HistoricalRunnerConfig, MlBacktestReport, build_trading_bot,
    load_klines_from_runner_config, resolve_costs_from_config,
    run_strategy_backtest_on_klines_with_rules, train_and_backtest_ml_for_bot,
};

const INITIAL_BALANCE: f64 = 10_000.0;

/// Printed by `--help` / `-h`. Mirrors the module-doc mode list so the harness
/// is discoverable from the terminal without reading the source.
const HELP: &str = "\
ml_test — ML / strategy research harness\n\
\n\
USAGE:\n\
  ml_test [SYMBOL ...] [--candles N] [--train-frac F] [--timeframe TF] [MODE]\n\
  Defaults: ETHUSDT BTCUSDT SOLUSDT DOGEUSDT ADAUSDT, 20000 candles, 0.7 split, 5m.\n\
  With no MODE: trains the model and backtests baseline vs ML vs buy&hold.\n\
\n\
RESEARCH MODES (pick one):\n\
  --ic         per-feature walk-forward Information Coefficient screen\n\
  --permtest   --ic + circular-shift permutation p-value (hard noise floor)\n\
  --xgb        gradient-boosted-tree (XGBoost-style) OOS signal search across\n\
               the 36-coin universe: real vs shuffled IC + feature importance\n\
  --study      can the net learn direction / volatility / variance?\n\
  --volsize    vol-forecast position-sizing overlay comparison\n\
  --wf         rolling walk-forward of the vol forecaster\n\
  --validate   one-call train+validate gate for a bot\n\
  --ddtest     trend-gate drawdown test (strategy, full-period)\n\
  --ddwf       DRAWDOWN-SHIELD walk-forward vs buy&hold across the universe\n\
               (cash below MA + vol-target the held leg; the risk-managed-hold product)\n\
  --presetwf   curated strategy-library presets, OOS vs buy&hold\n\
  --xmom       cross-sectional momentum ranker (skip-recent decomp, risk-parity,\n\
               vol-target overlay, rolling WF vs equal-weight hold)\n\
  --xfund      cross-sectional market-neutral funding book\n\
  --carry      cash-and-carry funding-harvest yield\n\
  --fmodel --fsweep --fpool --fequity --fdiag --ftrend --fpersist\n\
               funding-signal model / sweeps / pooled book / diagnostics\n\
  --ofilter-locked  one-shot Apr-2026+ event-driven funding-fade + OFI-divergence check\n\
\n\
MODE KNOBS:\n\
  --horizon N      forward-return horizon in bars\n\
  --trend-bars N   trend-MA length (DAYS for --ddwf, bars elsewhere)\n\
  --ml-weight F  --threshold F  --epochs N  --year Y\n\
\n\
EXAMPLES:\n\
  ml_test --ddwf                      # drawdown-shield vs buy&hold, 18-coin universe\n\
  ml_test --ddwf --trend-bars 100     # 100-day trend MA instead of 200\n\
  ml_test --xmom BTCUSDT ETHUSDT SOLUSDT ...   # momentum on your own universe\n\
  ml_test --permtest BTCUSDT          # IC + significance floor for one symbol\n";

fn main() -> Result<()> {
    let mut symbols: Vec<String> = Vec::new();
    let mut max_candles: usize = 20_000;
    let mut train_frac: f64 = 0.7;
    let mut timeframe: String = "5m".to_string();
    // Overrides that let us actually exercise the model. With the shipped
    // config (ml_weight=0, threshold=0.2%) the ML can never influence a trade,
    // so these knobs force it to participate for a genuine "can it help?" test.
    let mut ml_weight: Option<f64> = None;
    let mut threshold: Option<f64> = None;
    let mut horizon: Option<usize> = None;
    let mut epochs: Option<usize> = None;
    // Study mode: instead of the backtest comparison, train the SAME network on
    // several prediction targets (direction / volatility / variance) and report
    // which ones it can actually learn. Answers "can the ML extract any useful
    // signal at all?" independent of how it's wired into trading.
    let mut study = false;
    // Vol-sizing mode: train a forward-volatility forecaster, then compare
    // position-sizing overlays (constant vs trailing-realized-vol vs ML
    // forecast-vol) on the held-out slice. Shows whether the forecast improves
    // risk-adjusted returns — the concrete "ML helps the trade" payoff.
    let mut volsize = false;
    // Rolling multi-fold walk-forward validation of the vol forecaster. Trains
    // on a sliding window, tests on the next unseen chunk, repeated across the
    // whole history so every regime (bear/chop/bull) is a held-out test. The
    // gate before any real use; also compares against the free trailing-vol
    // baseline to see if the ML is worth it at all.
    let mut wf = false;
    // IC mode: before training anything, score every candidate feature by its
    // walk-forward Information Coefficient (rank correlation with the forward
    // return). Answers "which variables contain ANY predictive information?" —
    // the gate that belongs before model selection. Includes funding-rate
    // features (level / z-score / cumulative) alongside the price indicators so
    // we can see whether derivatives data carries signal the indicators don't.
    let mut ic = false;
    // Permutation-test add-on to --ic: when set, every feature's walk-forward IC
    // is compared against a null distribution built by circularly shifting the
    // target (preserving its autocorrelation). Turns "the IC looks like 0.03"
    // into "p=0.21, i.e. noise this data makes all the time" or "p<0.005, real".
    // The hard statistical floor every other signal should clear before we model
    // it. Implies --ic.
    let mut permtest = false;
    // Funding-model mode: the follow-up to --ic. Once the IC screen flags
    // funding_z as a stable, non-price signal on the majors, this trains a small
    // ridge regression combining funding_z with the price-reversion features at a
    // multi-day horizon, walk-forward, and asks two questions the IC screen
    // can't: does COMBINING the independent axes beat the best single feature
    // out-of-sample, and does fading crowded funding actually make money net of
    // costs? Defaults to horizon=288 (24h at 5m) where funding's edge lives.
    let mut fmodel = false;
    // Funding holding-time sweep: the follow-up to --fmodel. Sweeps the deployable
    // "fade funding" rule across holding horizons (12h..7d) × conviction gates at
    // realistic maker/taker fees, to answer "does holding longer let the edge
    // clear real costs?".
    let mut fsweep = false;
    // Funding-fade POOL: treat all given symbols as one book. Pools their gated
    // fade-funding trades (time-aligned WF folds) at a single holding horizon
    // into one significance test, and reports the equal-weight portfolio's own
    // per-fold returns. The "pool the majors" lever — more trades tighten the
    // t-stat; combining BTC (long-hold edge) with ETH (short-hold edge)
    // diversifies regime exposure. Honest caveat: BTC/ETH 24h returns are highly
    // correlated, so pooling mainly buys significance, not full diversification.
    let mut fpool = false;
    // Funding-fade EQUITY curve: take the deployable config (equal-weight
    // BTC+ETH, conviction-gated fade-funding, fixed hold) and compound it into an
    // actual equity curve net of taker fees, so we can read total return / CAGR /
    // max drawdown vs buy-and-hold. Answers "how much can it profit?" rather than
    // just per-trade significance. 1x notional (no leverage), cash earns 0.
    let mut fequity = false;
    // Funding-fade per-year trade autopsy: dump every trade in a chosen calendar
    // year (default 2025, the year the book LOST) for the deployable config, with
    // win rate, per-asset / per-month P&L, a conviction-vs-outcome correlation
    // (did extreme-funding trades lose more = signal inverted?), and the worst
    // trades. Answers "why did 2025 fail?".
    let mut fdiag = false;
    let mut diag_year: i32 = 2025;
    // Trend-filtered fade-funding: the 2025 fix. Skip the fade when recent price
    // has moved strongly AGAINST the intended position (price still trending in
    // the crowded direction — the 96%-of-2025-losses failure mode). Sweeps the
    // filter's lookback × adverse-move threshold and reports per-year so we can
    // see if it rescues 2025 without killing the 2022/2026 liquidation winners.
    let mut ftrend = false;
    // Funding-persistence filter: the free alternative to OI for the 2025 fix.
    // Distinguish a TRANSIENT funding spike (fresh crowding → tends to revert →
    // fade) from SUSTAINED crowding (cumulative funding has been strongly in the
    // crowded direction for many days → structural trend → don't fade). Sweeps
    // the cumulative window × skip-percentile and reports per-year.
    let mut fpersist = false;
    // Cross-sectional market-NEUTRAL funding book: each rebalance, long the most-
    // underfunded coins and short the most-overfunded, dollar-balanced. Near-zero
    // market beta → an absolute-return product that ISN'T compared to buy&hold.
    // The "diversify into something sellable" lever. Reports beta-to-BTC to prove
    // neutrality. Defaults to the 18-coin funding universe.
    let mut xfund = false;
    // Cross-sectional momentum mode: the "which coin outperforms?" question
    // instead of "will BTC go up?". Each rebalance it ranks the universe by
    // trailing return and goes long the top fraction / short the bottom, holding
    // one period. Reports a market-neutral long-short sleeve AND a long-only
    // top-decile book benchmarked against equal-weight buy&hold — the only
    // honest yardstick — with rolling walk-forward fold stability so a single
    // bull-run artifact can't masquerade as an edge.
    let mut xmom = false;
    // XGBoost-style gradient-boosted-tree mode: the "can a NONLINEAR model find
    // signal the linear IC screen and the neural net miss?" probe. Trains a
    // from-scratch histogram GBRT walk-forward per coin, reports out-of-sample IC
    // vs a shuffled-target noise floor + feature importance, aggregated across the
    // whole 36-coin universe. The honest "have we exhausted the ML?" test.
    let mut xgb = false;
    // Cash-and-carry funding harvest: long spot / short perp (delta-neutral) to
    // COLLECT the funding longs pay. Prediction-free, market-neutral by
    // construction, not survivorship-prone — the genuinely sellable uncorrelated
    // yield. Delta-neutral → per-settlement return ≈ funding rate collected, so
    // it's estimable straight from the funding history. Reports annualized yield,
    // Sharpe, drawdown (from negative-funding stretches), per-year, pooled.
    let mut carry = false;
    // Drawdown-gate test: run the real strategy backtest with vs without the
    // slow-trend exposure gate (cash below the N-bar MA) and compare return /
    // max drawdown / Sharpe. The reactive risk-management improvement.
    let mut ddtest = false;
    let mut trend_bars: Option<usize> = None;
    // Drawdown-shield walk-forward: the deployable "risk-managed buy&hold". An
    // overlay on holding the asset — cash out below a slow MA AND vol-target the
    // held exposure — rebalanced daily, walk-forwarded fold-by-fold against plain
    // buy&hold across the whole universe. This is the honest product: not beating
    // hold on return, but cutting the 75% drawdown to something holdable. The
    // validated drawdown-shield from prototype, promoted to a first-class harness.
    let mut ddwf = false;
    let mut bandit = false;
    let mut osweep = false;
    let mut ofilter = false;
    let mut ofilter_locked = false;
    let mut fregime = false;
    let mut book = false;
    let mut fstack = false;
    // Preset walk-forward: run the curated strategy-library presets
    // (trend_participation / regime_defensive / vol_gated_mean_reversion) through
    // the real regime-filtered engine over sequential OOS windows vs buy&hold.
    let mut presetwf = false;
    // Exercise the new one-call train+validate pipeline (both targets + verdict).
    let mut validate = false;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print!("{HELP}");
                return Ok(());
            }
            "--candles" => {
                max_candles = args
                    .next()
                    .context("--candles needs a value")?
                    .parse()
                    .context("--candles must be an integer")?;
            }
            "--train-frac" => {
                train_frac = args
                    .next()
                    .context("--train-frac needs a value")?
                    .parse()
                    .context("--train-frac must be a float")?;
            }
            "--timeframe" => {
                timeframe = args.next().context("--timeframe needs a value")?;
            }
            "--ml-weight" => {
                ml_weight = Some(
                    args.next()
                        .context("--ml-weight needs a value")?
                        .parse()
                        .context("--ml-weight must be a float")?,
                );
            }
            "--threshold" => {
                threshold = Some(
                    args.next()
                        .context("--threshold needs a value")?
                        .parse()
                        .context("--threshold must be a float")?,
                );
            }
            "--horizon" => {
                horizon = Some(
                    args.next()
                        .context("--horizon needs a value")?
                        .parse()
                        .context("--horizon must be an integer")?,
                );
            }
            "--epochs" => {
                epochs = Some(
                    args.next()
                        .context("--epochs needs a value")?
                        .parse()
                        .context("--epochs must be an integer")?,
                );
            }
            "--study" => study = true,
            "--volsize" => volsize = true,
            "--wf" => wf = true,
            "--ddtest" => ddtest = true,
            "--ddwf" => ddwf = true,
            "--bandit" => bandit = true,
            "--osweep" => osweep = true,
            "--ofilter" => ofilter = true,
            "--ofilter-locked" => ofilter_locked = true,
            "--fregime" => fregime = true,
            "--book" => book = true,
            "--fstack" => fstack = true,
            "--presetwf" => presetwf = true,
            "--validate" => validate = true,
            "--trend-bars" => {
                trend_bars = Some(
                    args.next()
                        .context("--trend-bars needs a value")?
                        .parse()
                        .context("--trend-bars must be an integer")?,
                );
            }
            "--ic" => ic = true,
            "--permtest" => {
                ic = true;
                permtest = true;
            }
            "--fmodel" => fmodel = true,
            "--fsweep" => fsweep = true,
            "--fpool" => fpool = true,
            "--fequity" => fequity = true,
            "--fdiag" => fdiag = true,
            "--ftrend" => ftrend = true,
            "--fpersist" => fpersist = true,
            "--xfund" => xfund = true,
            "--xmom" => xmom = true,
            "--xgb" => xgb = true,
            "--carry" => carry = true,
            "--year" => {
                diag_year = args
                    .next()
                    .context("--year needs a value")?
                    .parse()
                    .context("--year must be an integer")?;
            }
            other => symbols.push(other.to_string()),
        }
    }
    let overrides = Overrides {
        ml_weight,
        threshold,
        horizon,
        epochs,
    };

    // Whether the user named symbols explicitly — cross-sectional/carry modes use
    // this to decide between the user's list and their built-in broad universe
    // (the auto-default below would otherwise masquerade as a user choice).
    let user_syms = !symbols.is_empty();
    if symbols.is_empty() {
        symbols = ["ETHUSDT", "BTCUSDT", "SOLUSDT", "DOGEUSDT", "ADAUSDT"]
            .iter()
            .map(|s| s.to_string())
            .collect();
    }

    let base_config_path = format!(
        "{}/config/historical_test_config.full.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let base_config = HistoricalRunnerConfig::from_path(&base_config_path)
        .with_context(|| format!("loading base config from {base_config_path}"))?;

    println!(
        "ML evaluation — timeframe={timeframe}, candles<={max_candles}, train_fraction={train_frac:.2}, \
         initial_balance=${INITIAL_BALANCE:.0}"
    );
    println!(
        "overrides: ml_weight={:?} threshold={:?} horizon={:?} epochs={:?}",
        overrides.ml_weight, overrides.threshold, overrides.horizon, overrides.epochs
    );
    println!(
        "Model trains on the first {:.0}% of candles only; all numbers below are on the held-out tail.\n",
        train_frac * 100.0
    );

    // --fpool runs once over ALL symbols as a single book, before the per-symbol loop.
    if fpool {
        let configs: Vec<HistoricalRunnerConfig> = symbols
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_fpool(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("POOL SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if fequity {
        let configs: Vec<HistoricalRunnerConfig> = symbols
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_fequity(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("EQUITY SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if fdiag {
        let configs: Vec<HistoricalRunnerConfig> = symbols
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_fdiag(&configs, &overrides, diag_year) {
            Ok(()) => {}
            Err(err) => println!("DIAG SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if ftrend {
        let configs: Vec<HistoricalRunnerConfig> = symbols
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_ftrend(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("TREND SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if fpersist {
        let configs: Vec<HistoricalRunnerConfig> = symbols
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_fpersist(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("PERSIST SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if xfund {
        // A cross-sectional book needs a broad universe; default to the full
        // 18-coin funding set unless the user passed their own ≥6 symbols.
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            [
                "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
                "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT", "ATOMUSDT", "NEARUSDT",
                "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_xfund(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("XFUND SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if xmom {
        // Same broad universe as --xfund: cross-sectional ranking needs breadth,
        // not just the majors. The user's own ≥6 symbols override the default.
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            [
                "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
                "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT", "ATOMUSDT", "NEARUSDT",
                "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_xmom(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("XMOM SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if xgb {
        // Full 36-coin universe on disk — the point is breadth, so default to
        // everything under past_data unless the user named their own symbols.
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            all_past_data_symbols(&base_config.data_dir).unwrap_or_else(|_| {
                [
                    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
                    "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT", "ATOMUSDT", "NEARUSDT",
                    "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
                ]
                .iter()
                .map(|s| s.to_string())
                .collect()
            })
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_xgb(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("XGB SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if ddwf {
        // Broad universe so the DD claim is tested across many alts, not just BTC.
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            [
                "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
                "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT", "ATOMUSDT", "NEARUSDT",
                "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_ddwf(&configs, trend_bars) {
            Ok(()) => {}
            Err(err) => println!("DDWF SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if osweep {
        // OFI validated on the majors — pool BTC+ETH by default (funding too,
        // for the combine-gain test); --symbols to override.
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            ["BTCUSDT", "ETHUSDT"].iter().map(|s| s.to_string()).collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_osweep(&configs) {
            Ok(()) => {}
            Err(err) => println!("OSWEEP SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if book || fstack {
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            ["BTCUSDT", "ETHUSDT"].iter().map(|s| s.to_string()).collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        let r = if fstack { run_fstack(&configs) } else { run_book(&configs) };
        if let Err(err) = r {
            println!("{} SKIPPED: {err:#}", if fstack { "FSTACK" } else { "BOOK" });
        }
        return Ok(());
    }

    if fregime {
        // Full universe so the alt-basket dominance proxy is meaningful; the fade
        // itself still only trades BTC+ETH funding.
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            [
                "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
                "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT", "ATOMUSDT", "NEARUSDT",
                "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_fregime(&configs) {
            Ok(()) => {}
            Err(err) => println!("FREGIME SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if ofilter {
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            ["BTCUSDT", "ETHUSDT"].iter().map(|s| s.to_string()).collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_ofilter(&configs) {
            Ok(()) => {}
            Err(err) => println!("OFILTER SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if ofilter_locked {
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            ["BTCUSDT", "ETHUSDT"].iter().map(|s| s.to_string()).collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                // This evaluation needs all of the historical prefix plus the
                // sealed post-March window, not the usual trailing 20k bars.
                c.max_candles = None;
                c
            })
            .collect();
        match run_ofilter_locked(&configs) {
            Ok(()) => {}
            Err(err) => println!("OFILTER LOCKED SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if bandit {
        // Single instrument, several strategies competing for the same capital —
        // the cleanest test of "let realized P&L allocate, don't classify the
        // regime". Default BTCUSDT (has funding on disk); --symbols <SYM> to swap.
        let sym = if user_syms { symbols[0].clone() } else { "BTCUSDT".to_string() };
        let mut c = base_config.clone();
        c.symbol = sym;
        c.timeframe = timeframe.clone();
        c.data_timeframe = Some("5m".to_string());
        c.max_candles = Some(max_candles);
        match run_bandit(&c) {
            Ok(()) => {}
            Err(err) => println!("BANDIT SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    if carry {
        let universe: Vec<String> = if user_syms {
            symbols.clone()
        } else {
            [
                "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
                "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT", "ATOMUSDT", "NEARUSDT",
                "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect()
        };
        let configs: Vec<HistoricalRunnerConfig> = universe
            .iter()
            .map(|s| {
                let mut c = base_config.clone();
                c.symbol = s.clone();
                c.timeframe = timeframe.clone();
                c.data_timeframe = Some("5m".to_string());
                c.max_candles = Some(max_candles);
                c
            })
            .collect();
        match run_carry(&configs, &overrides) {
            Ok(()) => {}
            Err(err) => println!("CARRY SKIPPED: {err:#}"),
        }
        return Ok(());
    }

    let mut summary: Vec<(String, f64, f64, f64)> = Vec::new();

    for symbol in &symbols {
        let mut config = base_config.clone();
        config.symbol = symbol.clone();
        config.timeframe = timeframe.clone();
        // On-disk data is 5m; the loader resamples up to the requested
        // timeframe. Without this, a 1h request would look for nonexistent 1h
        // files instead of aggregating the 5m candles.
        config.data_timeframe = Some("5m".to_string());
        config.max_candles = Some(max_candles);

        if study {
            match run_target_study(&config, train_frac, &overrides) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if volsize {
            match run_volsize(&config, train_frac, &overrides) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if wf {
            match run_walk_forward(&config, &overrides) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if ddtest {
            match run_ddtest(&config, trend_bars) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if presetwf {
            match run_preset_wf(&base_config, symbol) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if validate {
            match run_validate(&config) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if ic {
            match run_ic(&config, &overrides, permtest) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if fmodel {
            match run_fmodel(&config, &overrides) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        if fsweep {
            match run_fsweep(&config, &overrides) {
                Ok(()) => {}
                Err(err) => println!("=== {symbol} ===\n  SKIPPED: {err:#}\n"),
            }
            continue;
        }

        match evaluate_symbol(&config, train_frac, &overrides) {
            Ok((report, buy_hold_pct)) => {
                print_report(&report, buy_hold_pct);
                summary.push((
                    symbol.clone(),
                    report.baseline.return_pct,
                    report.ml_enabled.return_pct,
                    buy_hold_pct,
                ));
            }
            Err(err) => {
                println!("=== {symbol} ===");
                println!("  SKIPPED: {err:#}\n");
            }
        }
    }

    print_summary(&summary);
    Ok(())
}

struct Overrides {
    ml_weight: Option<f64>,
    threshold: Option<f64>,
    horizon: Option<usize>,
    epochs: Option<usize>,
}

/// Exercise the production train+validate pipeline (ml::train_and_validate_for_bot)
/// for BOTH targets, printing the honest verdict — the same data the API returns.
fn run_validate(config: &HistoricalRunnerConfig) -> Result<()> {
    use epochalquant::trading::ml;

    let bot = build_trading_bot(config)?;
    let indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;
    let rich: Vec<String> = [
        "ema_short", "ema_long", "rsi", "macd_hist", "bollinger_pct", "vwap", "atr", "momentum",
        "roc", "adx", "return", "volume", "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    println!("=== {} {} train + validate ===", bot.symbol, bot.timeframe);
    for target in ["direction", "volatility"] {
        let mut ml = MlConfig::default();
        ml.enabled = true;
        ml.target = Some(target.to_string());
        ml.feature_keys = rich.clone();
        ml.model_type = Some("mlp".to_string());
        ml.horizon = Some(if target == "volatility" { 12 } else { 1 });
        ml.epochs = Some(40);
        ml.walk_forward_folds = Some(0);
        ml.feature_importance = Some(false);
        match ml::train_and_validate_for_bot(&bot, &indicator_cfg, &ml, 5) {
            Ok((_model, report)) => {
                let dir = report
                    .median_directional_accuracy
                    .map(|d| format!("  dir_acc={:.0}%", d * 100.0))
                    .unwrap_or_default();
                println!(
                    "  [{target:<10}] verdict={:<9} deployable={}  median_R²={:+.3}{dir}  ({} folds)",
                    report.verdict, report.deployable, report.median_oos_r2, report.n_folds
                );
                println!("    → {}", report.verdict_text);
            }
            Err(e) => println!("  [{target:<10}] SKIPPED: {e:#}"),
        }
    }
    println!();
    Ok(())
}

/// Apply a strategy-library preset to a base runner config (mirrors
/// strategy_library.rs). Only the regime/strategy-mode knobs differ; all base
/// trade params stay equal so the comparison is apples-to-apples.
fn apply_preset(base: &HistoricalRunnerConfig, preset: &str) -> HistoricalRunnerConfig {
    use epochalquant::regime::RegimeFilterConfig;
    let rf = |bull, bear, calm, vol| RegimeFilterConfig {
        enabled: true,
        hysteresis_days: 2,
        adx_trending_threshold: 24.0,
        vol_high_threshold: 0.85,
        classification_window_bars: 84,
        trade_bull_trending: bull,
        trade_bear_trending: bear,
        trade_choppy_low_vol: calm,
        trade_choppy_high_vol: vol,
    };
    let mut c = base.clone();
    c.bot.indicator_config.adx_filter_min = None;
    c.bot.indicator_config.adx_filter_max = None;
    match preset {
        "trend_participation" => {
            c.bot.indicator_config.strategy_mode = Some("adaptive".to_string());
            c.bot.regime_filter = rf(true, false, false, false);
        }
        "regime_defensive" => {
            c.bot.indicator_config.strategy_mode = Some("adaptive".to_string());
            c.bot.regime_filter = rf(true, false, true, false);
        }
        "vol_gated_mean_reversion" => {
            c.bot.indicator_config.strategy_mode = Some("mean_reversion".to_string());
            c.bot.indicator_config.adx_filter_min = Some(0.0);
            c.bot.indicator_config.adx_filter_max = Some(22.0);
            c.bot.position_sizing_mode = "vol_targeted".to_string();
            c.bot.regime_filter.enabled = false;
        }
        _ => {}
    }
    c
}

/// Walk-forward the curated presets through the real regime-filtered engine:
/// sequential out-of-sample 1h windows, fixed config (no per-fold tuning, so
/// every window is OOS by construction), benchmarked vs buy & hold.
fn run_preset_wf(base: &HistoricalRunnerConfig, symbol: &str) -> Result<()> {
    use epochalquant::regime::run_regime_filtered_backtest_from_config;
    use rust_decimal::prelude::ToPrimitive;

    let mut cfg0 = base.clone();
    cfg0.symbol = symbol.to_string();
    cfg0.timeframe = "1h".to_string();
    cfg0.data_timeframe = Some("5m".to_string());
    let klines = load_klines_from_runner_config(&cfg0)?;
    let n = klines.len();
    let win = 180 * 24; // 180 days of 1h bars
    if n < win * 2 {
        return Err(anyhow::anyhow!("not enough 1h bars ({n}) for preset walk-forward"));
    }
    let mut windows: Vec<(usize, usize)> = Vec::new();
    let mut s = 0;
    while s + win <= n {
        windows.push((s, s + win));
        s += win;
    }

    // Buy & hold per window (benchmark).
    let bh: Vec<(f64, f64)> = windows
        .iter()
        .map(|&(a, b)| {
            let seg = &klines[a..b];
            let f = seg.first().map(|k| k.close.to_f64().unwrap_or(0.0)).unwrap_or(0.0);
            let l = seg.last().map(|k| k.close.to_f64().unwrap_or(0.0)).unwrap_or(0.0);
            let ret = if f > 0.0 { (l / f - 1.0) * 100.0 } else { 0.0 };
            let mut peak = f;
            let mut dd = 0.0_f64;
            for k in seg {
                let cl = k.close.to_f64().unwrap_or(0.0);
                peak = peak.max(cl);
                if peak > 0.0 {
                    dd = dd.max((peak - cl) / peak);
                }
            }
            (ret, dd * 100.0)
        })
        .collect();

    println!(
        "=== {symbol} 1h preset walk-forward ({} OOS windows × 180d) ===",
        windows.len()
    );
    println!(
        "  {:<28} {:>9} {:>9} {:>7} {:>9}",
        "preset", "mean_ret%", "mean_DD%", "%pos", "%beatBH"
    );

    let presets = [
        "buy&hold",
        "trend_participation",
        "regime_defensive",
        "vol_gated_mean_reversion",
    ];
    for preset in presets {
        let (rets, dds): (Vec<f64>, Vec<f64>) = if preset == "buy&hold" {
            (bh.iter().map(|x| x.0).collect(), bh.iter().map(|x| x.1).collect())
        } else {
            let cfg = apply_preset(&cfg0, preset);
            let mut r = Vec::new();
            let mut d = Vec::new();
            for &(a, b) in &windows {
                match run_regime_filtered_backtest_from_config(&cfg, &klines[a..b]) {
                    Ok(rep) => {
                        r.push(rep.return_pct);
                        d.push(rep.max_drawdown * 100.0);
                    }
                    Err(_) => {
                        r.push(0.0);
                        d.push(0.0);
                    }
                }
            }
            (r, d)
        };
        let m = rets.len().max(1) as f64;
        let mean_ret = rets.iter().sum::<f64>() / m;
        let mean_dd = dds.iter().sum::<f64>() / m;
        let pos = rets.iter().filter(|x| **x > 0.0).count();
        let beat = (0..rets.len()).filter(|&i| rets[i] > bh[i].0).count();
        println!(
            "  {:<28} {:>+8.1} {:>8.1} {:>7} {:>9}",
            preset,
            mean_ret,
            mean_dd,
            format!("{}/{}", pos, rets.len()),
            format!("{}/{}", beat, rets.len()),
        );
    }
    println!();
    Ok(())
}

/// Run the real strategy backtest on the full series WITH and WITHOUT the
/// slow-trend drawdown gate, and compare. The gate goes to cash when price is
/// below its N-bar SMA (default: 200 days for the config timeframe). This proves
/// the validated drawdown reduction on the actual bot strategy, not just a long.
fn run_ddtest(config: &HistoricalRunnerConfig, trend_bars: Option<usize>) -> Result<()> {
    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let costs = resolve_costs_from_config(config);

    // Default to a 200-day MA expressed in bars of the config timeframe.
    let bars_per_day = (infer_bars_per_year(&config.timeframe) / 365.0).round() as usize;
    let n_bars = trend_bars.unwrap_or((200 * bars_per_day).max(2));
    if klines.len() < n_bars + 200 {
        return Err(anyhow::anyhow!(
            "not enough candles ({}) for a {n_bars}-bar trend filter",
            klines.len()
        ));
    }

    let base_rules = BacktestRules::default();
    let gated_rules = BacktestRules {
        trend_filter_ma_bars: Some(n_bars),
        ..BacktestRules::default()
    };

    let off = run_strategy_backtest_on_klines_with_rules(
        &bot.symbol,
        &bot.timeframe,
        &klines,
        &bot,
        INITIAL_BALANCE,
        costs,
        base_rules,
    )?;
    let on = run_strategy_backtest_on_klines_with_rules(
        &bot.symbol,
        &bot.timeframe,
        &klines,
        &bot,
        INITIAL_BALANCE,
        costs,
        gated_rules,
    )?;

    println!(
        "=== {} {} drawdown gate (trend MA = {n_bars} bars ≈ {} days) ===",
        config.symbol,
        config.timeframe,
        n_bars / bars_per_day.max(1)
    );
    let line = |label: &str, r: &epochalquant::research::BacktestReport| {
        let sharpe = r
            .sharpe_ratio
            .map(|s| format!("{s:.2}"))
            .unwrap_or_else(|| "n/a".into());
        println!(
            "  {label:<14} return={:+.1}%  maxDD={:.1}%  sharpe={sharpe}  trades={}  final=${:.0}",
            r.return_pct,
            r.max_drawdown * 100.0,
            r.total_trades,
            r.final_balance,
        );
    };
    line("no gate", &off);
    line("trend gate", &on);
    println!(
        "  -> drawdown {:+.1} pts, return {:+.1} pts\n",
        (on.max_drawdown - off.max_drawdown) * 100.0,
        on.return_pct - off.return_pct,
    );
    Ok(())
}

/// Drawdown-shield walk-forward: the "risk-managed buy&hold" product, tested
/// honestly. The shield is a causal overlay on simply holding the asset:
///
///   exposure_d = [close_d > MA_d] · clamp(target_vol / realised_vol_d, 0, 1)
///
/// i.e. go to **cash below the slow MA** (the trend gate that historically dodges
/// the worst bear legs) AND **scale the held position down when realised vol runs
/// hot** (vol-targeting, never levering past 1×). Decisions use only data up to
/// day d and are applied to day d→d+1's return, rebalanced daily, net of turnover
/// cost. We then walk it forward fold-by-fold against plain buy&hold across the
/// whole universe and ask the only question that matters for this product: does
/// it cut the drawdown in a MAJORITY of folds while keeping a comparable Sharpe?
/// It is NOT expected to beat hold on raw return — the honest cost is lagging in
/// rips. The selling point is survivability: turning a −75% hold into something
/// an actual human will keep holding.
/// HARDEN the funding fade: do its two independent filters STACK? The persistence
/// filter (skip when trailing cumulative funding is sustained in the crowded
/// direction = structural trend) and the OFI divergence filter (only fade when
/// live flow OPPOSES the crowd) attack the same 2025 failure mode from different
/// angles. Test baseline / persistence-only / ofi-only / BOTH, pooled BTC+ETH,
/// with per-fold sign-stability and the per-year 2025 rescue.
fn run_fstack(configs: &[HistoricalRunnerConfig]) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;
    use std::collections::BTreeMap;

    struct Sym {
        name: String,
        close: Vec<f64>,
        times: Vec<i64>,
        fz: Vec<f64>,
        cum: Vec<f64>, // 7d cumulative funding (persistence)
        ofi_z: Vec<f64>,
    }
    let mut syms: Vec<Sym> = Vec::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) => k,
            Err(_) => continue,
        };
        if klines.len() < 6_000 {
            continue;
        }
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => p,
            _ => continue,
        };
        let fz = ic::align_funding(&times, &funding, 30, 8).zscore;
        let cum = ic::align_funding(&times, &funding, 30, 21).cumulative; // ~7d at 8h
        let base_tf = config.data_timeframe.as_deref().unwrap_or(&config.timeframe).to_string();
        let target_ms = epochalquant::research::bar_duration_ms(&config.timeframe);
        let ofi_z = match ic::load_taker_flow_csv(&config.data_dir, &config.symbol, &base_tf, target_ms) {
            Ok(p) if !p.is_empty() => ic::align_taker_flow(&times, &p, 96, 8).ofi_z,
            _ => continue,
        };
        syms.push(Sym {
            name: config.symbol.trim_end_matches("USDT").to_string(),
            close,
            times,
            fz,
            cum,
            ofi_z,
        });
    }
    if syms.is_empty() {
        anyhow::bail!("need BTC/ETH funding + taker-flow");
    }
    let names: Vec<&str> = syms.iter().map(|s| s.name.as_str()).collect();

    let taker_rt = 0.0010;
    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    const NF: usize = 8;
    // Variants: (label, use_persistence, use_ofi_divergence).
    let variants: [(&str, bool, bool); 4] =
        [("baseline", false, false), ("persist", true, false), ("ofi-div", false, true), ("BOTH", true, true)];

    println!("=== funding-fade FILTER STACKING [pooled {}] ===", names.join("+"));
    println!(
        "  baseline = top50 |funding_z| fade. persist = skip sustained-crowding (7d cum > train p75).\n  \
         ofi-div = only fade when sign(ofi_z) != sign(funding_z). BOTH = stack them."
    );
    println!(
        "  {:>5} {:>9} {:>7} {:>10} {:>7} {:>9} {:>6} {:>7}",
        "hold", "variant", "trades", "net/trade", "t_stat", "netShrp10", "%kept", "folds+"
    );

    for &hm in &[1440.0_f64, 2880.0] {
        let h = (hm / bar_min).round() as usize;
        if h == 0 {
            continue;
        }
        // Accumulate per-variant: per-fold nets + per-year nets.
        let mut fold_nets: Vec<Vec<Vec<f64>>> = vec![vec![Vec::new(); NF]; variants.len()];
        let mut yr_nets: Vec<BTreeMap<i32, (f64, usize)>> = vec![BTreeMap::new(); variants.len()];
        let mut base_count = 0usize;
        let mut test_bars = 0usize;
        for s in &syms {
            let n = s.close.len();
            let last = n.saturating_sub(h);
            if last <= 5_000 {
                continue;
            }
            for (fi, &(lo, hi)) in ic::equal_folds(n, NF).iter().enumerate() {
                if lo < 5_000 || fi >= NF {
                    continue;
                }
                let mut tz: Vec<f64> = (0..lo).filter(|&i| s.fz[i].is_finite()).map(|i| s.fz[i].abs()).collect();
                let mut tc: Vec<f64> = (0..lo)
                    .filter(|&i| s.cum[i].is_finite())
                    .map(|i| (s.cum[i] * s.fz[i].signum()).max(0.0))
                    .collect();
                if tz.len() < 100 || tc.len() < 100 {
                    continue;
                }
                tz.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                tc.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let gate = quantile(&tz, 0.50);
                let pthr = quantile(&tc, 0.75);
                let test_hi = hi.min(last);
                if test_hi > lo {
                    test_bars += test_hi - lo;
                }
                let mut i = lo;
                while i < test_hi {
                    let z = s.fz[i];
                    if z.is_finite() && z.abs() >= gate && z != 0.0 {
                        let (c0, c1) = (s.close[i], s.close[i + h]);
                        if c0 > 0.0 && c1 > 0.0 {
                            let net = -z.signum() * (c1 / c0 - 1.0) - taker_rt;
                            let yr = DateTime::<Utc>::from_timestamp_millis(s.times[i])
                                .map(|d| d.year())
                                .unwrap_or(0);
                            // Persistence skip: sustained crowding in the crowded direction.
                            let persist_skip = s.cum[i].is_finite() && s.cum[i] * z.signum() >= pthr;
                            // OFI divergence: keep only if flow opposes the crowd.
                            let o = s.ofi_z[i];
                            let ofi_keep = o.is_finite() && o != 0.0 && o.signum() != z.signum();
                            for (vi, (_, use_p, use_o)) in variants.iter().enumerate() {
                                if *use_p && persist_skip {
                                    continue;
                                }
                                if *use_o && !ofi_keep {
                                    continue;
                                }
                                fold_nets[vi][fi].push(net);
                                let e = yr_nets[vi].entry(yr).or_insert((0.0, 0));
                                e.0 += net;
                                e.1 += 1;
                                if vi == 0 {
                                    base_count += 1;
                                }
                            }
                        }
                    }
                    i += h;
                }
            }
        }
        let test_years = (test_bars as f64 * bar_min) / minutes_per_year / syms.len().max(1) as f64;
        for (vi, (label, _, _)) in variants.iter().enumerate() {
            let pooled: Vec<f64> = fold_nets[vi].iter().flatten().copied().collect();
            if pooled.len() < 30 {
                println!("  {:>5} {label:>9} {:>7}  (too few)", fmt_hold(hm), pooled.len());
                continue;
            }
            let m = mean(&pooled);
            let sd = stdev(&pooled);
            let t = if sd > 0.0 { m / (sd / (pooled.len() as f64).sqrt()) } else { 0.0 };
            let tpy = if test_years > 0.0 { pooled.len() as f64 / test_years } else { 0.0 };
            let nsh = if sd > 0.0 { (m / sd) * tpy.sqrt() } else { 0.0 };
            let fm: Vec<f64> = fold_nets[vi].iter().filter(|f| f.len() >= 10).map(|f| mean(f)).collect();
            let pos = fm.iter().filter(|x| **x > 0.0).count();
            let real = t.abs() >= 2.0 && !fm.is_empty() && pos as f64 / fm.len() as f64 >= 0.75;
            println!(
                "  {:>5} {label:>9} {:>7} {:>+9.4}% {:>+7.2} {:>9.2} {:>5.0}% {:>4}/{}{}",
                fmt_hold(hm),
                pooled.len(),
                100.0 * m,
                t,
                nsh,
                100.0 * pooled.len() as f64 / base_count.max(1) as f64,
                pos,
                fm.len(),
                if real { "  <-- real" } else { "" },
            );
        }
        // Per-year (net-return sum) for the 2025 story.
        let years: [i32; 5] = [2022, 2023, 2024, 2025, 2026];
        print!("    per-year net (hold={}):  {:>9}", fmt_hold(hm), "");
        for y in years {
            print!(" {y:>7}");
        }
        println!();
        for (vi, (label, _, _)) in variants.iter().enumerate() {
            print!("    {:>9}", label);
            for y in years {
                let (s, _) = yr_nets[vi].get(&y).copied().unwrap_or((0.0, 0));
                print!(" {:>+6.0}%", 100.0 * s);
            }
            println!();
        }
        println!();
    }
    println!(
        "  read: filters STACK usefully only if BOTH lifts net/trade + netShrp over each filter alone\n        \
         AND keeps the 2025 rescue — without cutting so many trades that idle capital sinks the Sharpe."
    );
    Ok(())
}

/// The honest MULTI-SLEEVE BOOK: allocate one capital pool across the strategies
/// that actually survived validation — the funding fade, cash-and-carry yield,
/// and the drawdown shield — using the bandit allocator, and ask whether adaptive
/// allocation beats equal-weight and each sleeve alone. This is productisation of
/// the "diversify + risk layer" thesis (NOT new alpha): the sellable pitch is a
/// smoother, uncorrelated book, not a market-beater.
///
/// Daily BTC+ETH-pooled return streams, causal:
///   * fade   — top-50% |funding_z| fade, 1-day hold (daily proxy of the validated
///     bot), cash when ungated. Direction-agnostic.
///   * carry  — cash-and-carry: short-perp collects each day's funding, minus an
///     op-drag haircut. Delta-neutral. HONEST CAVEAT: gross of basis mark-to-market
///     risk, so its backtested vol is UNREALISTICALLY low → a naive Sharpe
///     allocator will over-weight it. Flagged, not hidden.
///   * shield — hold above the 200d MA, cash below, vol-targeted (the validated DD
///     reducer). This is the long-exposure / "beta" sleeve.
fn run_book(configs: &[HistoricalRunnerConfig]) -> Result<()> {
    use epochalquant::data_sources::binance_funding::load_funding_csv;
    use epochalquant::portfolio::bandit_allocator::{allocate, AllocPolicy};
    use epochalquant::research::ic;
    use epochalquant::trading::vol_targeting;
    use rust_decimal::prelude::ToPrimitive;
    use std::collections::HashMap;

    let ann = 365.0_f64;
    let taker = 0.0010;
    let carry_cost_daily = 3.0e-4 / 365.0 * 3.0; // ~0.3%/mo op drag on the carry leg
    let bpd = (infer_bars_per_year(&configs[0].timeframe) / 365.0).round().max(1.0) as usize;

    // Reference daily grid = BTCUSDT; ETH looked up on the same timestamps.
    let mut btc_dc: Vec<f64> = Vec::new();
    let mut dts: Vec<i64> = Vec::new();
    let mut eth_map: HashMap<i64, f64> = HashMap::new();
    let mut fund: HashMap<String, Vec<epochalquant::data_sources::binance_funding::FundingPoint>> =
        HashMap::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) => k,
            Err(_) => continue,
        };
        if let Ok(p) = load_funding_csv(&config.data_dir, &config.symbol) {
            fund.insert(config.symbol.clone(), p);
        }
        if config.symbol == "BTCUSDT" {
            let mut i = 0;
            while i < klines.len() {
                let c = klines[i].close.to_f64().unwrap_or(0.0);
                if c > 0.0 {
                    btc_dc.push(c);
                    dts.push(klines[i].open_time);
                }
                i += bpd;
            }
        } else if config.symbol == "ETHUSDT" {
            eth_map = klines.iter().map(|k| (k.open_time, k.close.to_f64().unwrap_or(0.0))).collect();
        }
    }
    if btc_dc.is_empty() || eth_map.is_empty() {
        anyhow::bail!("need BTCUSDT + ETHUSDT klines for the book");
    }
    let d = btc_dc.len();
    let eth_dc: Vec<f64> = dts.iter().map(|t| eth_map.get(t).copied().unwrap_or(f64::NAN)).collect();

    // Funding z + per-day funding sum, per symbol, on the daily grid.
    let fz = |sym: &str| -> Vec<f64> {
        match fund.get(sym) {
            Some(p) if !p.is_empty() => ic::align_funding(&dts, p, 30, 8).zscore,
            _ => vec![f64::NAN; d],
        }
    };
    let fz_btc = fz("BTCUSDT");
    let fz_eth = fz("ETHUSDT");
    // Sum of funding settlements within each day (carry income for a short perp).
    let day_funding = |sym: &str| -> Vec<f64> {
        let mut out = vec![0.0; d];
        if let Some(p) = fund.get(sym) {
            let mut j = 0usize;
            let day_ms = 86_400_000i64;
            for t in 0..d {
                let (lo, hi) = (dts[t], dts[t] + day_ms);
                while j < p.len() && p[j].time_ms < lo {
                    j += 1;
                }
                let mut k = j;
                let mut s = 0.0;
                while k < p.len() && p[k].time_ms < hi {
                    s += p[k].rate;
                    k += 1;
                }
                out[t] = s;
            }
        }
        out
    };
    let cf_btc = day_funding("BTCUSDT");
    let cf_eth = day_funding("ETHUSDT");

    let ma_days = 200usize;
    let vol_days = 30usize;
    let target_vol = 0.50;
    let cap = 1.0;
    let warmup = ma_days.max(vol_days).max(60);
    if d < warmup + 120 {
        anyhow::bail!("not enough daily history ({d})");
    }

    // Per-symbol trailing top-50 |funding_z| gate + fade day return.
    let mut fade = Vec::new();
    let mut carry = Vec::new();
    let mut shield = Vec::new();
    let (mut prev_exp_b, mut prev_exp_e) = (0.0_f64, 0.0_f64);
    let (mut zabs_b, mut zabs_e): (Vec<f64>, Vec<f64>) = (Vec::new(), Vec::new());
    for t in warmup..d - 1 {
        // FADE (pooled, cash when ungated).
        let fade_leg = |z: f64, hist: &[f64], c0: f64, c1: f64| -> f64 {
            if hist.len() < 30 || !(c0 > 0.0 && c1 > 0.0) || !z.is_finite() {
                return 0.0;
            }
            let mut w = hist.to_vec();
            w.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let gate = quantile(&w, 0.50);
            if z.abs() >= gate && z != 0.0 {
                -z.signum() * (c1 / c0 - 1.0) - taker
            } else {
                0.0
            }
        };
        let fb = fade_leg(fz_btc[t], &zabs_b, btc_dc[t], btc_dc[t + 1]);
        let fe = fade_leg(fz_eth[t], &zabs_e, eth_dc[t], eth_dc[t + 1]);
        fade.push(0.5 * fb + 0.5 * fe);
        if fz_btc[t].is_finite() {
            zabs_b.push(fz_btc[t].abs());
        }
        if fz_eth[t].is_finite() {
            zabs_e.push(fz_eth[t].abs());
        }

        // CARRY (short perp earns the day's funding; delta-neutral).
        carry.push(0.5 * cf_btc[t] + 0.5 * cf_eth[t] - carry_cost_daily);

        // SHIELD (pooled hold-above-MA + vol-target).
        let shield_leg = |dc: &[f64], prev: &mut f64| -> f64 {
            if dc[t].is_nan() || dc[t + 1].is_nan() {
                return 0.0;
            }
            let ma = dc[t + 1 - ma_days..=t].iter().filter(|x| x.is_finite()).sum::<f64>() / ma_days as f64;
            let rv = vol_targeting::realized_annualized_vol(&dc[t + 1 - vol_days..=t], ann);
            let vs = rv.filter(|v| *v > 0.0).map(|v| (target_vol / v).min(cap)).unwrap_or(cap);
            let exp = if dc[t] > ma { vs } else { 0.0 };
            let r = exp * (dc[t + 1] / dc[t] - 1.0) - taker * (exp - *prev).abs();
            *prev = exp;
            r
        };
        let sb = shield_leg(&btc_dc, &mut prev_exp_b);
        let se = shield_leg(&eth_dc, &mut prev_exp_e);
        shield.push(0.5 * sb + 0.5 * se);
    }

    let arms: Vec<(&str, &Vec<f64>)> = vec![("fade", &fade), ("carry", &carry), ("shield", &shield)];
    let series: Vec<&Vec<f64>> = arms.iter().map(|(_, s)| *s).collect();
    let m = fade.len();
    let k = series.len();

    let stats = |r: &[f64]| -> (f64, f64, f64) {
        let (mut eq, mut peak, mut dd) = (1.0_f64, 1.0_f64, 0.0_f64);
        for &x in r {
            eq *= 1.0 + x;
            peak = peak.max(eq);
            if peak > 0.0 {
                dd = dd.max((peak - eq) / peak);
            }
        }
        let yrs = r.len() as f64 / ann;
        let cagr = if yrs > 0.0 && eq > 0.0 { eq.powf(1.0 / yrs) - 1.0 } else { -1.0 };
        let sd = stdev(r);
        let sh = if sd > 0.0 { (mean(r) / sd) * ann.sqrt() } else { 0.0 };
        (cagr, sh, dd)
    };

    println!("=== MULTI-SLEEVE BOOK [BTC+ETH, {m} daily obs] ===");
    println!("  sleeves standalone:");
    for (n, s) in &arms {
        let (c, sh, dd) = stats(s);
        println!("    {:<7} CAGR {:+6.0}%  maxDD {:3.0}%  Sharpe {:6.2}", n, 100.0 * c, 100.0 * dd, sh);
    }
    // Correlations (diversification check).
    let corr = |a: &[f64], b: &[f64]| ic::pearson(a, b);
    println!(
        "  pairwise corr: fade/carry {:+.2}  fade/shield {:+.2}  carry/shield {:+.2}",
        corr(&fade, &carry),
        corr(&fade, &shield),
        corr(&carry, &shield)
    );

    let alloc_warmup = 30usize;
    let run_policy = |policy: AllocPolicy| -> Vec<f64> {
        let mut port = Vec::with_capacity(m);
        let mut prev_w = vec![1.0 / k as f64; k];
        for t in 0..m {
            let w = if t < alloc_warmup {
                vec![1.0 / k as f64; k]
            } else {
                let hist: Vec<&[f64]> = series.iter().map(|s| &s[..t]).collect();
                allocate(policy, &hist, ann, t as u64)
            };
            let mut r = 0.0;
            let mut turn = 0.0;
            for ai in 0..k {
                r += w[ai] * series[ai][t];
                turn += (w[ai] - prev_w[ai]).abs();
            }
            r -= taker * turn;
            prev_w = w;
            port.push(r);
        }
        port
    };

    let policies: Vec<(&str, AllocPolicy)> = vec![
        ("equal-weight", AllocPolicy::EqualWeight),
        ("softmax t=3", AllocPolicy::SoftmaxSharpe { temperature: 3.0, half_life: 30.0, floor: 0.10 }),
        ("thompson", AllocPolicy::ThompsonGaussian { half_life: 30.0, floor: 0.10, seed: 0xB00C }),
    ];
    let eqw = run_policy(AllocPolicy::EqualWeight);
    let n_folds = 5usize;
    let fw = m / n_folds;
    let fold = |r: &[f64], f: usize| -> (f64, f64, f64) {
        let hi = if f + 1 == n_folds { r.len() } else { (f + 1) * fw };
        stats(&r[f * fw..hi])
    };
    println!(
        "\n  allocation policies (bar to clear = equal-weight OOS):\n  {:<14} {:>7} {:>6} {:>6} | {:>10} {:>10}",
        "policy", "CAGR", "maxDD", "Shrp", "WF Sh>=eqw", "WF C>=eqw"
    );
    for (pn, pol) in &policies {
        let port = run_policy(*pol);
        let (c, sh, dd) = stats(&port);
        let (mut sw, mut cw) = (0, 0);
        for f in 0..n_folds {
            let (pc, psh, _) = fold(&port, f);
            let (ec, esh, _) = fold(&eqw, f);
            if psh >= esh {
                sw += 1;
            }
            if pc >= ec {
                cw += 1;
            }
        }
        println!(
            "  {:<14} {:+6.0}% {:5.0}% {:6.2} | {:>8}/{} {:>8}/{}",
            pn, 100.0 * c, 100.0 * dd, sh, sw, n_folds, cw, n_folds
        );
    }
    let mut best = (f64::NEG_INFINITY, "");
    for (n, s) in &arms {
        let (_, sh, _) = stats(s);
        if sh > best.0 {
            best = (sh, n);
        }
    }
    println!(
        "\n  reference: best SINGLE sleeve = {} (Sharpe {:.2}).",
        best.1, best.0
    );
    println!(
        "  read: the honest product is the SMOOTHER, uncorrelated book (higher Sharpe / lower DD than\n        \
         the fade alone), NOT a market-beater. CAVEAT: carry's backtested Sharpe is inflated (gross of\n        \
         basis mark-to-market risk) so any Sharpe-chasing allocator over-weights it — the equal-weight\n        \
         book is the honest headline; treat carry's weight as a ceiling, not a target."
    );
    Ok(())
}

/// CROSS-SECTIONAL REGIME conditioning of the funding fade — does its edge depend
/// on the BTC-dominance / ETH-BTC regime (the axis the original advice flagged)?
/// Two regime conditioners, both causal, measured at each fade ENTRY:
///   * `ethbtc_mom` — trailing return of the ETH/BTC ratio (the canonical
///     alt-vs-BTC / "dominance" proxy; falling = BTC dominance rising).
///   * `dom_mom` — BTC's trailing return MINUS an equal-weight alt-basket's
///     (BTC outperforming the field = dominance rising) — a broader dominance
///     proxy built from the whole universe.
/// We bucket the validated fade's per-trade net returns into terciles of each
/// regime and compare net/trade + t + cadence-honest Sharpe + per-fold
/// sign-stability. A regime is only worth gating on if one tercile is clearly
/// better AND sign-stable (the multiple-testing guard — we're eyeballing buckets).
fn run_fregime(configs: &[HistoricalRunnerConfig]) -> Result<()> {
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;
    use std::collections::HashMap;

    // Load every universe symbol as time->close, plus BTC/ETH funding_z.
    let mut close_by_sym: HashMap<String, HashMap<i64, f64>> = HashMap::new();
    let mut btc_times: Vec<i64> = Vec::new();
    let mut fz_btc: Vec<f64> = Vec::new();
    let mut fz_eth: Vec<f64> = Vec::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) => k,
            Err(_) => continue,
        };
        let sym = config.symbol.clone();
        let map: HashMap<i64, f64> = klines
            .iter()
            .map(|k| (k.open_time, k.close.to_f64().unwrap_or(0.0)))
            .collect();
        if sym == "BTCUSDT" {
            btc_times = klines.iter().map(|k| k.open_time).collect();
            let f = epochalquant::data_sources::binance_funding::load_funding_csv(&config.data_dir, &sym);
            if let Ok(p) = f {
                fz_btc = ic::align_funding(&btc_times, &p, 30, 8).zscore;
            }
        }
        if sym == "ETHUSDT" {
            let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
            if let Ok(p) = epochalquant::data_sources::binance_funding::load_funding_csv(&config.data_dir, &sym) {
                // aligned to BTC grid later; keep the ETH-grid z for now, realign below
                fz_eth = ic::align_funding(&times, &p, 30, 8).zscore;
                let _ = fz_eth; // placeholder; realigned to BTC grid below
            }
        }
        close_by_sym.insert(sym, map);
    }
    if btc_times.is_empty() {
        anyhow::bail!("no BTCUSDT klines (needed as the reference grid)");
    }
    let n = btc_times.len();

    // Realign everything to the BTC timestamp grid.
    let at = |sym: &str, i: usize| -> Option<f64> {
        close_by_sym.get(sym).and_then(|m| m.get(&btc_times[i]).copied()).filter(|c| *c > 0.0)
    };
    let btc: Vec<f64> = (0..n).map(|i| at("BTCUSDT", i).unwrap_or(f64::NAN)).collect();
    let eth: Vec<f64> = (0..n).map(|i| at("ETHUSDT", i).unwrap_or(f64::NAN)).collect();
    // Re-derive ETH funding_z on the BTC grid so it lines up with the trades.
    let fz_eth_grid: Vec<f64> = {
        if let Some(cfg) = configs.iter().find(|c| c.symbol == "ETHUSDT") {
            match epochalquant::data_sources::binance_funding::load_funding_csv(&cfg.data_dir, "ETHUSDT") {
                Ok(p) if !p.is_empty() => ic::align_funding(&btc_times, &p, 30, 8).zscore,
                _ => vec![f64::NAN; n],
            }
        } else {
            vec![f64::NAN; n]
        }
    };
    let _ = &fz_eth; // ETH-grid version unused; the BTC-grid one is fz_eth_grid

    // Equal-weight alt-basket index (all non-BTC symbols; per-bar mean of the
    // available symbols' returns, compounded). BTC dominance proxy = BTC's
    // trailing return minus the basket's.
    let alt_syms: Vec<String> = close_by_sym.keys().filter(|s| *s != "BTCUSDT").cloned().collect();
    let mut alt_index = vec![f64::NAN; n];
    let mut acc = 1.0_f64;
    alt_index[0] = acc;
    for i in 1..n {
        let mut rets = Vec::new();
        for s in &alt_syms {
            if let (Some(c1), Some(c0)) = (at(s, i), at(s, i - 1)) {
                rets.push(c1 / c0 - 1.0);
            }
        }
        if !rets.is_empty() {
            acc *= 1.0 + rets.iter().sum::<f64>() / rets.len() as f64;
        }
        alt_index[i] = acc;
    }

    let w = (1440 / infer_bar_minutes(&configs[0].timeframe) as usize).max(1) * 5; // ~5-day window
    let ethbtc: Vec<f64> = (0..n)
        .map(|i| if btc[i] > 0.0 && eth[i].is_finite() { eth[i] / btc[i] } else { f64::NAN })
        .collect();
    let ethbtc_mom = |i: usize| -> f64 {
        if i >= w && ethbtc[i].is_finite() && ethbtc[i - w].is_finite() && ethbtc[i - w] > 0.0 {
            ethbtc[i] / ethbtc[i - w] - 1.0
        } else {
            f64::NAN
        }
    };
    let dom_mom = |i: usize| -> f64 {
        if i >= w && btc[i].is_finite() && btc[i - w] > 0.0 && alt_index[i].is_finite() && alt_index[i - w] > 0.0 {
            (btc[i] / btc[i - w] - 1.0) - (alt_index[i] / alt_index[i - w] - 1.0)
        } else {
            f64::NAN
        }
    };

    // Walk the validated fade (top50 |funding_z|, -sign, hold h) for BTC + ETH,
    // recording each trade's net return, fold, and the two regime values at entry.
    let taker_rt = 0.0010;
    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let legs: [(&str, &[f64], &[f64]); 2] =
        [("BTC", &btc, &fz_btc), ("ETH", &eth, &fz_eth_grid)];
    struct Trade {
        net: f64,
        fold: usize,
        ethbtc_mom: f64,
        dom_mom: f64,
    }

    for &hm in &[1440.0_f64, 2880.0] {
        let h = (hm / bar_min).round() as usize;
        if h == 0 {
            continue;
        }
        let mut trades: Vec<Trade> = Vec::new();
        let mut test_bars = 0usize;
        for (_, price, fz) in &legs {
            if price.len() < n || fz.len() < n {
                continue;
            }
            let last = n.saturating_sub(h);
            for (fi, &(lo, hi)) in ic::equal_folds(n, 8).iter().enumerate() {
                if lo < 5_000 {
                    continue;
                }
                let mut tr: Vec<f64> =
                    (0..lo).filter(|&i| fz[i].is_finite()).map(|i| fz[i].abs()).collect();
                if tr.len() < 100 {
                    continue;
                }
                tr.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let gate = quantile(&tr, 0.50);
                let test_hi = hi.min(last);
                if test_hi > lo {
                    test_bars += test_hi - lo;
                }
                let mut i = lo;
                while i < test_hi {
                    let z = fz[i];
                    if z.is_finite() && z.abs() >= gate && z != 0.0 {
                        let (c0, c1) = (price[i], price[i + h]);
                        if c0 > 0.0 && c1 > 0.0 {
                            trades.push(Trade {
                                net: -z.signum() * (c1 / c0 - 1.0) - taker_rt,
                                fold: fi,
                                ethbtc_mom: ethbtc_mom(i),
                                dom_mom: dom_mom(i),
                            });
                        }
                    }
                    i += h;
                }
            }
        }
        let test_years = (test_bars as f64 * bar_min) / minutes_per_year / 2.0; // 2 legs share the window
        let hold_label = fmt_hold(hm);

        println!("=== funding-fade REGIME conditioning [pooled BTC+ETH, hold={hold_label}] ===");
        println!(
            "  {} trades. Each bucketed into terciles of a regime measured at entry.",
            trades.len()
        );
        println!(
            "  {:>10} {:>8} {:>7} {:>10} {:>7} {:>9} {:>7}",
            "regime", "bucket", "trades", "net/trade", "t_stat", "netShrp10", "folds+"
        );

        let report = |name: &str, key: &dyn Fn(&Trade) -> f64| {
            let vals: Vec<f64> = trades.iter().map(key).filter(|x| x.is_finite()).collect();
            if vals.len() < 90 {
                println!("  {name:>10}  (too few defined-regime trades: {})", vals.len());
                return;
            }
            let mut sorted = vals.clone();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let lo_th = quantile(&sorted, 1.0 / 3.0);
            let hi_th = quantile(&sorted, 2.0 / 3.0);
            for (blabel, lo_b, hi_b) in
                [("low", f64::NEG_INFINITY, lo_th), ("mid", lo_th, hi_th), ("high", hi_th, f64::INFINITY)]
            {
                let mut nets: Vec<f64> = Vec::new();
                let mut fold_nets: Vec<Vec<f64>> = vec![Vec::new(); 8];
                for t in &trades {
                    let r = key(t);
                    if r.is_finite() && r >= lo_b && r < hi_b {
                        nets.push(t.net);
                        fold_nets[t.fold.min(7)].push(t.net);
                    }
                }
                if nets.len() < 30 {
                    println!("  {name:>10} {blabel:>8} {:>7}  (too few)", nets.len());
                    continue;
                }
                let m = mean(&nets);
                let sd = stdev(&nets);
                let t = if sd > 0.0 { m / (sd / (nets.len() as f64).sqrt()) } else { 0.0 };
                let tpy = if test_years > 0.0 { nets.len() as f64 / test_years } else { 0.0 };
                let nsh = if sd > 0.0 { (m / sd) * tpy.sqrt() } else { 0.0 };
                let fm: Vec<f64> = fold_nets.iter().filter(|f| f.len() >= 10).map(|f| mean(f)).collect();
                let pos = fm.iter().filter(|x| **x > 0.0).count();
                let real = t.abs() >= 2.0 && !fm.is_empty() && pos as f64 / fm.len() as f64 >= 0.75;
                println!(
                    "  {name:>10} {blabel:>8} {:>7} {:>+9.4}% {:>+7.2} {:>9.2} {:>4}/{}{}",
                    nets.len(),
                    100.0 * m,
                    t,
                    nsh,
                    pos,
                    fm.len(),
                    if real { "  <-- real" } else { "" },
                );
            }
        };

        report("ethbtc_mom", &|t| t.ethbtc_mom);
        report("dom_mom", &|t| t.dom_mom);
        println!();
    }
    println!(
        "  read: a regime is worth gating/sizing on only if one tercile is clearly better on\n        \
         net/trade AND netShrp AND is sign-stable (folds+ >=75%). ethbtc_mom low = ETH/BTC falling\n        \
         (BTC dominance rising / risk-off); dom_mom high = BTC outperforming the alt field."
    );
    Ok(())
}

/// OFI-as-a-FILTER on the funding fade — the honest use of a real-but-sub-cost
/// signal (`--osweep` showed OFI can't pay fees as a standalone taker trade, but
/// it carries orthogonal information). Question: does requiring the live order
/// flow to CONFIRM the funding crowd improve the validated funding fade?
///
/// Baseline = the validated fade: trade when `|funding_z|` is in the top half
/// (train-prefix gate), direction `-sign(funding_z)`, net of a 10bps taker round
/// trip, pooled BTC+ETH. Then split those trades by the contemporaneous,
/// mean-zero `ofi_z` (causal, known at entry):
///   * AGREE    — `sign(funding_z) == sign(ofi_z)` (positioning AND live flow are
///     crowded the same way → highest-conviction fade);
///   * AGREE+   — AGREE and `|ofi_z|` also in its top half (flow strongly confirms);
///   * DISAGREE — opposite signs (sanity: should be the worse subset if OFI helps).
/// A filter only helps if AGREE lifts BOTH net/trade and the cadence-honest net
/// Sharpe over baseline (fewer trades = more idle capital = lower annualised
/// Sharpe, so per-trade alone is not enough), and DISAGREE is clearly worse.
///
/// `run_ofilter_locked` below is deliberately narrower than this exploratory
/// sweep: it evaluates the execution-faithful rule — evaluate every completed
/// bar, then lock a position for its 24-hour holding period. The exploratory
/// sweep instead inherited its decision cadence from fold boundaries.
fn run_ofilter_locked(configs: &[HistoricalRunnerConfig]) -> Result<()> {
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    // The prior corpus ends on 2026-03-31. This checks the event-driven rule,
    // so entry timing is driven by the signal rather than a fold boundary.
    const CUTOFF_MS: i64 = 1_775_001_600_000; // 2026-04-01T00:00:00Z
    const HOLD_BARS: usize = 288; // 1 day at 5 minutes
    const TAKER_ROUND_TRIP: f64 = 0.0010;

    struct ResultRow {
        name: String,
        returns: Vec<f64>,
        days: f64,
    }
    let mut rows = Vec::new();

    for config in configs {
        let klines = load_klines_from_runner_config(config)
            .with_context(|| format!("loading {}", config.symbol))?;
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let close: Vec<f64> = klines
            .iter()
            .map(|k| k.close.to_f64().unwrap_or(0.0))
            .collect();
        let funding = epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        )?;
        let fz = ic::align_funding(&times, &funding, 30, 8).zscore;
        let base_tf = config.data_timeframe.as_deref().unwrap_or(&config.timeframe);
        let flow = ic::load_taker_flow_csv(
            &config.data_dir,
            &config.symbol,
            base_tf,
            epochalquant::research::bar_duration_ms(&config.timeframe),
        )?;
        let ofi_z = ic::align_taker_flow(
            &times,
            &flow,
            epochalquant::data::spec::DEFAULT_Z_WINDOW,
            epochalquant::data::spec::DEFAULT_CUM_WINDOW,
        )
        .ofi_z;

        // The conviction threshold is fitted strictly on the historical prefix.
        let mut prefix: Vec<f64> = times
            .iter()
            .enumerate()
            .filter(|(_, t)| **t < CUTOFF_MS)
            .filter_map(|(i, _)| fz[i].is_finite().then_some(fz[i].abs()))
            .collect();
        prefix.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if prefix.len() < 100 {
            anyhow::bail!("{} has insufficient pre-cutoff funding history", config.symbol);
        }
        let threshold = quantile(&prefix, 0.50);
        let start = times.iter().position(|&t| t >= CUTOFF_MS)
            .with_context(|| format!("{} has no sealed-period bars", config.symbol))?;
        let end = close.len().saturating_sub(HOLD_BARS);
        let mut returns = Vec::new();
        let mut i = start;
        while i < end {
            let z = fz[i];
            let o = ofi_z[i];
            if z.is_finite() && o.is_finite() && z != 0.0 && o != 0.0
                && z.abs() >= threshold && z.signum() != o.signum()
                && close[i] > 0.0 && close[i + HOLD_BARS] > 0.0
            {
                returns.push(-z.signum() * (close[i + HOLD_BARS] / close[i] - 1.0) - TAKER_ROUND_TRIP);
                // A filled trade locks the book for its complete holding period.
                i += HOLD_BARS;
            } else {
                // Signal is observed at every completed bar while flat.
                i += 1;
            }
        }
        let days = (times[end.saturating_sub(1)] - times[start]) as f64 / 86_400_000.0;
        rows.push(ResultRow { name: config.symbol.clone(), returns, days });
    }

    println!("=== LOCKED OFI-DIVERGENCE FUNDING FADE ===");
    println!("  sealed period: 2026-04-01 through the last available 5m bar");
    println!("  rule: BTC+ETH, event-driven 1-day hold, top-50% pre-cutoff |funding_z|,");
    println!("  fade funding only when OFI_z disagrees, 10bps taker round trip, no overlap.");
    println!("  NOTE: price leg uses the existing spot-kline proxy; perp-mark execution remains a deployment check.");
    println!("  {:>7} {:>7} {:>11} {:>8} {:>7} {:>8}", "symbol", "trades", "net/trade", "t_stat", "win%", "sum net");
    let mut pooled = Vec::new();
    let mut days = 0.0_f64;
    for row in &rows {
        let m = mean(&row.returns);
        let sd = stdev(&row.returns);
        let t = if sd > 0.0 { m / (sd / (row.returns.len() as f64).sqrt()) } else { 0.0 };
        let wins = row.returns.iter().filter(|r| **r > 0.0).count();
        println!(
            "  {:>7} {:>7} {:>+10.4}% {:>+8.2} {:>6.1}% {:>+7.2}%",
            row.name.trim_end_matches("USDT"), row.returns.len(), 100.0 * m, t,
            100.0 * wins as f64 / row.returns.len().max(1) as f64,
            100.0 * row.returns.iter().sum::<f64>(),
        );
        pooled.extend_from_slice(&row.returns);
        days = days.max(row.days);
    }
    let m = mean(&pooled);
    let sd = stdev(&pooled);
    let t = if sd > 0.0 { m / (sd / (pooled.len() as f64).sqrt()) } else { 0.0 };
    let wins = pooled.iter().filter(|r| **r > 0.0).count();
    let trades_per_year = if days > 0.0 { pooled.len() as f64 / (days / 365.0) } else { 0.0 };
    let sharpe = if sd > 0.0 { m / sd * trades_per_year.sqrt() } else { 0.0 };
    println!("  {:>7} {:>7} {:>+10.4}% {:>+8.2} {:>6.1}% {:>+7.2}%", "POOLED", pooled.len(),
        100.0 * m, t, 100.0 * wins as f64 / pooled.len().max(1) as f64,
        100.0 * pooled.iter().sum::<f64>());
    println!("  cadence-honest annualized Sharpe={sharpe:+.2}; this is a one-shot result, not a new optimization surface.");
    Ok(())
}

fn run_ofilter(configs: &[HistoricalRunnerConfig]) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;
    use std::collections::BTreeMap;

    struct Sym {
        name: String,
        close: Vec<f64>,
        ofi_z: Vec<f64>,
        fz: Vec<f64>,
        times: Vec<i64>,
    }
    let mut syms: Vec<Sym> = Vec::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) => k,
            Err(_) => continue,
        };
        let n = klines.len();
        if n < 6_000 {
            continue;
        }
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let fz = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => ic::align_funding(&times, &p, 30, 8).zscore,
            _ => {
                println!("  {}: no funding CSV, skipped", config.symbol);
                continue;
            }
        };
        let base_tf = config.data_timeframe.as_deref().unwrap_or(&config.timeframe).to_string();
        let target_ms = epochalquant::research::bar_duration_ms(&config.timeframe);
        let ofi_z = match ic::load_taker_flow_csv(&config.data_dir, &config.symbol, &base_tf, target_ms) {
            Ok(p) if !p.is_empty() => ic::align_taker_flow(
                &times,
                &p,
                epochalquant::data::spec::DEFAULT_Z_WINDOW,
                epochalquant::data::spec::DEFAULT_CUM_WINDOW,
            )
            .ofi_z,
            _ => {
                println!("  {}: no taker-flow, skipped", config.symbol);
                continue;
            }
        };
        syms.push(Sym {
            name: config.symbol.trim_end_matches("USDT").to_string(),
            close,
            ofi_z,
            fz,
            times,
        });
    }
    if syms.is_empty() {
        anyhow::bail!("no symbols with BOTH funding and taker-flow on disk");
    }
    let names: Vec<&str> = syms.iter().map(|s| s.name.as_str()).collect();

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let taker_rt = 0.0010;
    let fund_gate_q = 0.50; // the validated top-50% |funding_z| conviction gate

    println!(
        "=== OFI-as-a-filter on the funding fade [POOLED {}] ===",
        names.join("+")
    );
    println!(
        "  baseline = validated fade (top50 |funding_z|, -sign(funding_z), 10bps taker RT);\n  \
         AGREE/AGREE+/DISAGREE split each baseline trade by the contemporaneous mean-zero ofi_z"
    );
    println!(
        "  {:>5} {:>9} {:>7} {:>10} {:>7} {:>9} {:>6} {:>7}",
        "hold", "variant", "trades", "net/trade", "t_stat", "netShrp10", "%kept", "folds+"
    );

    const NF: usize = 8;
    let hold_minutes = [720.0, 1440.0, 2880.0]; // 12h, 24h (validated), 48h
    for &hm in &hold_minutes {
        let h = (hm / bar_min).round() as usize;
        if h == 0 {
            continue;
        }
        // Per-fold per-trade NET returns for each variant (fold index aligns by
        // chronological fraction across the pooled symbols), so we can report
        // sign-stability and guard against the best-of-12-cells multiple-testing trap.
        let mut base_f: Vec<Vec<f64>> = vec![Vec::new(); NF];
        let mut agree_f: Vec<Vec<f64>> = vec![Vec::new(); NF];
        let mut agree_s_f: Vec<Vec<f64>> = vec![Vec::new(); NF];
        let mut dis_f: Vec<Vec<f64>> = vec![Vec::new(); NF];
        let mut test_bars_used = 0usize;
        // Per-year sum of net per-trade returns (1x notional), to see if the
        // divergence filter rescues the funding fade's 2025 loss year.
        let mut yr_base: BTreeMap<i32, (f64, usize)> = BTreeMap::new();
        let mut yr_agree: BTreeMap<i32, (f64, usize)> = BTreeMap::new();
        let mut yr_dis: BTreeMap<i32, (f64, usize)> = BTreeMap::new();
        for s in &syms {
            let n = s.close.len();
            let last = n.saturating_sub(h);
            if last <= 5_000 {
                continue;
            }
            for (fi, &(lo, hi)) in ic::equal_folds(n, NF).iter().enumerate() {
                if lo < 5_000 || fi >= NF {
                    continue;
                }
                // Train-prefix gates: top-50% |funding_z| (entry) and |ofi_z| (confirm strength).
                let mut tf: Vec<f64> =
                    (0..lo).filter(|&i| s.fz[i].is_finite()).map(|i| s.fz[i].abs()).collect();
                let mut to: Vec<f64> =
                    (0..lo).filter(|&i| s.ofi_z[i].is_finite()).map(|i| s.ofi_z[i].abs()).collect();
                if tf.len() < 100 || to.len() < 100 {
                    continue;
                }
                tf.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                to.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let fthresh = quantile(&tf, fund_gate_q);
                let othresh = quantile(&to, 0.50);
                let test_hi = hi.min(last);
                if test_hi > lo {
                    test_bars_used += test_hi - lo;
                }
                let mut i = lo;
                while i < test_hi {
                    let z = s.fz[i];
                    if z.is_finite() && z.abs() >= fthresh && z != 0.0 {
                        let (c0, c1) = (s.close[i], s.close[i + h]);
                        if c0 > 0.0 && c1 > 0.0 {
                            let r = -z.signum() * (c1 / c0 - 1.0) - taker_rt;
                            let yr = DateTime::<Utc>::from_timestamp_millis(s.times[i])
                                .map(|d| d.year())
                                .unwrap_or(0);
                            base_f[fi].push(r);
                            let e = yr_base.entry(yr).or_insert((0.0, 0));
                            e.0 += r;
                            e.1 += 1;
                            let o = s.ofi_z[i];
                            if o.is_finite() && o != 0.0 {
                                if o.signum() == z.signum() {
                                    agree_f[fi].push(r);
                                    let e = yr_agree.entry(yr).or_insert((0.0, 0));
                                    e.0 += r;
                                    e.1 += 1;
                                    if o.abs() >= othresh {
                                        agree_s_f[fi].push(r);
                                    }
                                } else {
                                    dis_f[fi].push(r);
                                    let e = yr_dis.entry(yr).or_insert((0.0, 0));
                                    e.0 += r;
                                    e.1 += 1;
                                }
                            }
                        }
                    }
                    i += h;
                }
            }
        }
        let test_years = (test_bars_used as f64 * bar_min) / minutes_per_year;
        let base_n = base_f.iter().map(|f| f.len()).sum::<usize>().max(1);
        let row = |label: &str, folds: &[Vec<f64>]| {
            let pooled: Vec<f64> = folds.iter().flatten().copied().collect();
            if pooled.len() < 30 {
                println!("  {:>5} {label:>9} {:>7}   (too few trades)", fmt_hold(hm), pooled.len());
                return;
            }
            let m = mean(&pooled);
            let sd = stdev(&pooled);
            let t = if sd > 0.0 { m / (sd / (pooled.len() as f64).sqrt()) } else { 0.0 };
            let tpy = if test_years > 0.0 { pooled.len() as f64 / test_years } else { 0.0 };
            let nsh = if sd > 0.0 { (m / sd) * tpy.sqrt() } else { 0.0 };
            // Sign-stability across folds with enough trades to mean meaningfully.
            let fold_means: Vec<f64> =
                folds.iter().filter(|f| f.len() >= 10).map(|f| mean(f)).collect();
            let pos = fold_means.iter().filter(|x| **x > 0.0).count();
            let nfm = fold_means.len().max(1);
            let sign_stab = pos as f64 / nfm as f64;
            let real = t.abs() >= 2.0 && sign_stab >= 0.75 && fold_means.len() >= 4;
            println!(
                "  {:>5} {label:>9} {:>7} {:>+9.4}% {:>+7.2} {:>9.2} {:>5.0}% {:>4}/{}{}",
                fmt_hold(hm),
                pooled.len(),
                100.0 * m,
                t,
                nsh,
                100.0 * pooled.len() as f64 / base_n as f64,
                pos,
                nfm,
                if real { "  <-- real" } else { "" },
            );
        };
        row("baseline", &base_f);
        row("agree", &agree_f);
        row("agree+", &agree_s_f);
        row("disagree", &dis_f);

        // Per-year sum of net returns (1x notional) — the decisive 2025 test.
        let years: [i32; 5] = [2022, 2023, 2024, 2025, 2026];
        let yr_line = |label: &str, m: &BTreeMap<i32, (f64, usize)>| {
            let mut s = format!("    {:>9}", label);
            for y in years {
                let (sum, _) = m.get(&y).copied().unwrap_or((0.0, 0));
                s.push_str(&format!(" {:>+7.0}%", 100.0 * sum));
            }
            println!("{s}");
        };
        println!(
            "    per-year sum of net returns (1x, pooled) — hold={}:",
            fmt_hold(hm)
        );
        print!("    {:>9}", "");
        for y in years {
            print!(" {y:>7}");
        }
        println!();
        yr_line("baseline", &yr_base);
        yr_line("agree", &yr_agree);
        yr_line("disagree", &yr_dis);
    }
    println!(
        "  read: a row is only trustworthy if BOTH |t|≥2 AND folds+ ≥75% (the multiple-testing guard —\n        \
         we're eyeballing 12 cells). The honest hypothesis test: does DISAGREE (live flow turning\n        \
         AGAINST the crowded funding side = squeeze underway) beat baseline, while AGREE (flow still\n        \
         confirming the crowd = fading into momentum, the 2025 failure mode) is worse?"
    );
    Ok(())
}

/// OFI ("fade order flow") cost-aware holding sweep + combine-gain vs funding —
/// the same vetting the funding fade got (`--fsweep`/`--fmodel`), applied to the
/// order-flow-imbalance signal that cleared the IC/permtest screen. Answers the
/// two questions that decide whether OFI is a tradeable sleeve, not just a
/// statistically-real feature:
///   A) does `-sign(ofi_cum)` clear a real taker round trip at SOME holding
///      horizon × conviction gate (pooled across the majors, train-prefix gates,
///      non-overlapping holds, |t|≥2 + sign-stable to count as real)?
///   B) is OFI ADDITIVE to funding, or a slower proxy? Per-fold IC of ofi_cum,
///      funding_z, and their standardized sum, plus the signal correlation and an
///      "agreement-only" trade gate.
fn run_osweep(configs: &[HistoricalRunnerConfig]) -> Result<()> {
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    struct Sym {
        name: String,
        close: Vec<f64>,
        ofi: Vec<f64>,   // ofi_cum (strongest IC form, but NOT mean-zero)
        ofi_z: Vec<f64>, // ofi z-score (mean-zero → balanced long/short sign-fade)
        fz: Vec<f64>,    // funding_z (for the combine test)
    }
    let mut syms: Vec<Sym> = Vec::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) => k,
            Err(_) => continue,
        };
        let n = klines.len();
        if n < 6_000 {
            continue;
        }
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let base_tf = config.data_timeframe.as_deref().unwrap_or(&config.timeframe).to_string();
        let target_ms = epochalquant::research::bar_duration_ms(&config.timeframe);
        let (ofi, ofi_z) = match ic::load_taker_flow_csv(&config.data_dir, &config.symbol, &base_tf, target_ms) {
            Ok(p) if !p.is_empty() => {
                let f = ic::align_taker_flow(
                    &times,
                    &p,
                    epochalquant::data::spec::DEFAULT_Z_WINDOW,
                    epochalquant::data::spec::DEFAULT_CUM_WINDOW,
                );
                (f.ofi_cum, f.ofi_z)
            }
            _ => {
                println!("  {}: no taker-flow data, skipped", config.symbol);
                continue;
            }
        };
        let fz = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => ic::align_funding(&times, &p, 30, 8).zscore,
            _ => vec![f64::NAN; n],
        };
        syms.push(Sym {
            name: config.symbol.trim_end_matches("USDT").to_string(),
            close,
            ofi,
            ofi_z,
            fz,
        });
    }
    if syms.is_empty() {
        anyhow::bail!("no symbols with taker-flow data on disk");
    }
    let names: Vec<&str> = syms.iter().map(|s| s.name.as_str()).collect();

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let maker_rt = 0.0004;
    let taker_rt = 0.0010;

    // ── Part A: holding × conviction sweep, pooled across symbols ──────────────
    let hold_minutes = [60.0, 180.0, 360.0, 720.0, 1440.0, 2880.0]; // 1h..2d
    let gates: [(f64, &str); 4] = [(0.0, "all"), (0.50, "top50"), (0.75, "top25"), (0.90, "top10")];
    println!(
        "=== OFI 'fade order flow' holding × conviction sweep [POOLED {}] ===",
        names.join("+")
    );
    println!(
        "  maker=4bps taker=10bps RT; 8 folds; gate=train-prefix |signal| quantile. Two signal forms:\n  \
         ofi_cum (strongest IC, but NOT mean-zero → sign-fade is short-biased in an up-market) and\n  \
         ofi_z (mean-zero z-score → balanced long/short, the fair sign-fade like funding_z)."
    );
    let mut best: Option<(String, f64)> = None;
    // Run the same sweep for each signal form so the verdict isn't an artifact of
    // the non-mean-zero bias.
    let signal_forms: [(&str, fn(&Sym) -> &Vec<f64>); 2] =
        [("ofi_cum", |s| &s.ofi), ("ofi_z", |s| &s.ofi_z)];
    for (sig_name, pick) in signal_forms {
        println!("  -- signal = -sign({sig_name}) --");
        println!(
            "  {:>5} {:>6} {:>7} {:>10} {:>7} {:>9} {:>9} {:>9}",
            "hold", "gate", "trades", "gross/trd", "t_stat", "net@4bps", "net@10bps", "netShrp10"
        );
        for &hm in &hold_minutes {
            let h = (hm / bar_min).round() as usize;
            if h == 0 {
                continue;
            }
            for (q, glabel) in gates {
                let mut gross: Vec<f64> = Vec::new();
                let mut fold_means: Vec<f64> = Vec::new();
                let mut test_bars_used = 0usize;
                for s in &syms {
                    let sig = pick(s);
                    let n = s.close.len();
                    let last = n.saturating_sub(h);
                    if last <= 5_000 {
                        continue;
                    }
                    for &(lo, hi) in ic::equal_folds(n, 8).iter() {
                        if lo < 5_000 {
                            continue;
                        }
                        let mut tr_abs: Vec<f64> =
                            (0..lo).filter(|&i| sig[i].is_finite()).map(|i| sig[i].abs()).collect();
                        if tr_abs.len() < 100 {
                            continue;
                        }
                        tr_abs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                        let thresh = quantile(&tr_abs, q);
                        let mut fold: Vec<f64> = Vec::new();
                        let test_hi = hi.min(last);
                        let mut i = lo;
                        while i < test_hi {
                            let o = sig[i];
                            if o.is_finite() && o.abs() >= thresh && o != 0.0 {
                                let (c0, c1) = (s.close[i], s.close[i + h]);
                                if c0 > 0.0 && c1 > 0.0 {
                                    fold.push(-o.signum() * (c1 / c0 - 1.0));
                                }
                            }
                            i += h;
                        }
                        if test_hi > lo {
                            test_bars_used += test_hi - lo;
                        }
                        if !fold.is_empty() {
                            fold_means.push(mean(&fold));
                            gross.extend(fold);
                        }
                    }
                }
                if gross.len() < 30 {
                    println!("  {:>5} {glabel:>6} {:>7}   (too few trades)", fmt_hold(hm), gross.len());
                    continue;
                }
                let g_mean = mean(&gross);
                let g_sd = stdev(&gross);
                let t_stat = if g_sd > 0.0 { g_mean / (g_sd / (gross.len() as f64).sqrt()) } else { 0.0 };
                let test_years = (test_bars_used as f64 * bar_min) / minutes_per_year;
                let tpy = if test_years > 0.0 { gross.len() as f64 / test_years } else { 0.0 };
                let net_sharpe = if g_sd > 0.0 { ((g_mean - taker_rt) / g_sd) * tpy.sqrt() } else { 0.0 };
                let folds_pos = fold_means.iter().filter(|m| **m > 0.0).count();
                let sign_stab = folds_pos as f64 / fold_means.len().max(1) as f64;
                let is_real = t_stat.abs() >= 2.0 && sign_stab >= 0.75;
                if is_real && best.as_ref().map_or(true, |(_, b)| g_mean > *b) {
                    best = Some((format!("{sig_name} {} {}", fmt_hold(hm), glabel), g_mean));
                }
                println!(
                    "  {:>5} {glabel:>6} {:>7} {:>+9.4}% {:>+7.2} {:>+8.4}% {:>+8.4}% {:>9.2}{}",
                    fmt_hold(hm),
                    gross.len(),
                    100.0 * g_mean,
                    t_stat,
                    100.0 * (g_mean - maker_rt),
                    100.0 * (g_mean - taker_rt),
                    net_sharpe,
                    if is_real { "  <-- real" } else { "" },
                );
            }
        }
    }
    let verdict = match &best {
        Some((label, b)) if *b >= taker_rt => format!(
            "WORTH PURSUING on taker — best real config '{label}' clears 10bps RT ({:+.4}%/trade gross)",
            100.0 * b
        ),
        Some((label, _)) if best.as_ref().map_or(false, |(_, b)| *b >= maker_rt) => {
            format!("MAKER-ONLY — best real config '{label}' clears ~4bps maker but not taker")
        }
        Some((label, b)) => format!(
            "SUB-COST — real edge exists ('{label}', {:+.4}%/trade gross) but below maker fees",
            100.0 * b
        ),
        None => "NOT ROBUST — no config is both significant (|t|≥2) and sign-stable".to_string(),
    };
    println!("  -> sweep verdict: {verdict}");

    // ── Part B: combine-gain vs funding (additive, or a slower proxy?) ─────────
    // Per-fold Spearman IC of ofi_cum, funding_z, and their train-standardized sum
    // (both signals are contrarian, so a same-sign sum is the natural combination)
    // on the 12h-forward return, pooled over symbols that have BOTH features.
    let cmb_h = (720.0 / bar_min).round().max(1.0) as usize; // 12h forward
    let mut ic_ofi: Vec<f64> = Vec::new();
    let mut ic_fnd: Vec<f64> = Vec::new();
    let mut ic_cmb: Vec<f64> = Vec::new();
    let (mut corr_pairs_x, mut corr_pairs_y): (Vec<f64>, Vec<f64>) = (Vec::new(), Vec::new());
    // Agreement-gate trade test at 12h / top50 gate.
    let (mut net_ofi, mut net_fnd, mut net_agree): (Vec<f64>, Vec<f64>, Vec<f64>) =
        (Vec::new(), Vec::new(), Vec::new());
    let mut have_funding_syms = 0usize;
    for s in &syms {
        if !s.fz.iter().any(|z| z.is_finite()) {
            continue; // no funding for this symbol — skip the combine test
        }
        have_funding_syms += 1;
        let n = s.close.len();
        let last = n.saturating_sub(cmb_h);
        // forward return at each bar
        let fwd = |i: usize| -> Option<f64> {
            if i + cmb_h < n && s.close[i] > 0.0 && s.close[i + cmb_h] > 0.0 {
                Some(s.close[i + cmb_h] / s.close[i] - 1.0)
            } else {
                None
            }
        };
        for &(lo, hi) in ic::equal_folds(last.max(1), 8).iter() {
            if lo < 1_000 {
                continue;
            }
            // Standardize each feature on the train prefix [0, lo).
            let stats_of = |f: &dyn Fn(usize) -> f64| -> (f64, f64) {
                let col: Vec<f64> = (0..lo).map(f).filter(|v| v.is_finite()).collect();
                if col.len() < 2 {
                    return (0.0, 1.0);
                }
                let m = col.iter().sum::<f64>() / col.len() as f64;
                let v = col.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / col.len() as f64;
                (m, v.sqrt().max(1e-12))
            };
            let (mo, so) = stats_of(&|i| s.ofi[i]);
            let (mf, sf) = stats_of(&|i| s.fz[i]);
            let (mut fo, mut ff, mut fc, mut fy) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for i in lo..hi.min(last) {
                let (o, z) = (s.ofi[i], s.fz[i]);
                if let Some(r) = fwd(i) {
                    if o.is_finite() && z.is_finite() {
                        let zo = (o - mo) / so;
                        let zf = (z - mf) / sf;
                        fo.push(zo);
                        ff.push(zf);
                        fc.push(zo + zf); // same-sign combination
                        fy.push(r);
                    }
                }
            }
            if fy.len() >= 30 {
                ic_ofi.push(ic::spearman(&fo, &fy));
                ic_fnd.push(ic::spearman(&ff, &fy));
                ic_cmb.push(ic::spearman(&fc, &fy));
                corr_pairs_x.extend(fo);
                corr_pairs_y.extend(ff);
            }
        }
        // Agreement-gate trades: non-overlapping 12h holds, top50 gate on |ofi_cum|
        // and |funding_z| (train-prefix). ofi-only / funding-only / both-agree.
        let folds = ic::equal_folds(n, 8);
        for &(lo, hi) in folds.iter() {
            if lo < 5_000 {
                continue;
            }
            let mut oa: Vec<f64> = (0..lo).filter(|&i| s.ofi[i].is_finite()).map(|i| s.ofi[i].abs()).collect();
            let mut za: Vec<f64> = (0..lo).filter(|&i| s.fz[i].is_finite()).map(|i| s.fz[i].abs()).collect();
            if oa.len() < 100 || za.len() < 100 {
                continue;
            }
            oa.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            za.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let (to, tz) = (quantile(&oa, 0.50), quantile(&za, 0.50));
            let test_hi = hi.min(last);
            let mut i = lo;
            while i < test_hi {
                let (o, z) = (s.ofi[i], s.fz[i]);
                if let Some(r) = fwd(i) {
                    let o_sig = o.is_finite() && o.abs() >= to && o != 0.0;
                    let z_sig = z.is_finite() && z.abs() >= tz && z != 0.0;
                    if o_sig {
                        net_ofi.push(-o.signum() * r - taker_rt);
                    }
                    if z_sig {
                        net_fnd.push(-z.signum() * r - taker_rt);
                    }
                    // Agreement: both fire AND point the same way.
                    if o_sig && z_sig && o.signum() == z.signum() {
                        net_agree.push(-o.signum() * r - taker_rt);
                    }
                }
                i += cmb_h;
            }
        }
    }

    println!("\n=== OFI + funding combine-gain (12h forward, pooled majors w/ both signals) ===");
    if have_funding_syms == 0 || ic_ofi.is_empty() {
        println!("  (no symbol had both OFI and funding — combine test skipped)");
    } else {
        let (mo, mf, mc) = (mean(&ic_ofi), mean(&ic_fnd), mean(&ic_cmb));
        let sig_corr = ic::pearson(&corr_pairs_x, &corr_pairs_y);
        println!(
            "  mean IC: ofi_cum={mo:+.4}  funding_z={mf:+.4}  ofi+funding={mc:+.4}  (per-fold, train-standardized)"
        );
        println!(
            "  combine gain vs best single = {:+.4}   signal corr(ofi_cum, funding_z) = {sig_corr:+.3}",
            mc.abs() - mo.abs().max(mf.abs())
        );
        let net_stat = |v: &[f64], label: &str| {
            if v.len() < 30 {
                println!("    {label:<14} (too few trades: {})", v.len());
                return;
            }
            let m = mean(v);
            let sd = stdev(v);
            let t = if sd > 0.0 { m / (sd / (v.len() as f64).sqrt()) } else { 0.0 };
            println!(
                "    {label:<14} trades={:>5}  net/trade={:>+8.4}%  t={:>+5.2}",
                v.len(),
                100.0 * m,
                t
            );
        };
        println!("  net-of-taker per-trade (12h holds, top50 gate):");
        net_stat(&net_ofi, "ofi-only");
        net_stat(&net_fnd, "funding-only");
        net_stat(&net_agree, "both-agree");
        println!(
            "  read: combine gain >0 with low signal-corr ⇒ OFI is ADDITIVE to funding (a genuine 3rd sleeve).\n        \
             If 'both-agree' lifts net/trade & t over either alone, an agreement gate is the cleanest way to\n        \
             stack them. combine gain ≈0 or high corr ⇒ OFI is a faster proxy for the same crowding, not new info."
        );
    }
    Ok(())
}

/// BANDIT strategy allocator (the "monitor what's working, don't classify the
/// regime" approach). Reconstructs several DISTINCT daily strategy return-streams
/// on ONE instrument — buy&hold, drawdown-shield, a mean-reversion (range)
/// strategy, and the funding fade — then walk-forwards each allocation policy
/// (equal-weight baseline vs softmax-over-decayed-Sharpe vs Thompson sampling)
/// and asks the only honest question: does adaptive allocation beat equal-weight
/// OUT OF SAMPLE? Each arm nets its own turnover cost; the allocator additionally
/// pays for moving capital BETWEEN strategies. No look-ahead: weights at day t use
/// only returns through t-1.
fn run_bandit(config: &HistoricalRunnerConfig) -> Result<()> {
    use epochalquant::portfolio::bandit_allocator::{allocate, AllocPolicy};
    use epochalquant::trading::vol_targeting;
    use rust_decimal::prelude::ToPrimitive;

    let ann = 365.0_f64;
    let taker = 0.0010; // round-trip cost on |Δexposure| each rebalance
    let klines = load_klines_from_runner_config(config)?;
    let bpd = (infer_bars_per_year(&config.timeframe) / 365.0).round().max(1.0) as usize;

    // Daily close + timestamp series (stride-sample the loaded klines).
    let mut dc: Vec<f64> = Vec::new();
    let mut dts: Vec<i64> = Vec::new();
    let mut i = 0usize;
    while i < klines.len() {
        let c = klines[i].close.to_f64().unwrap_or(0.0);
        if c > 0.0 && c.is_finite() {
            dc.push(c);
            dts.push(klines[i].open_time);
        }
        i += bpd;
    }
    let d = dc.len();

    let ma_days = 200usize; // drawdown-shield trend gate
    let vol_days = 30usize; // realised-vol lookback for sizing
    let target_vol = 0.50; // annualised vol target for the sized legs
    let cap = 1.0; // never lever past 1×
    let mr_k = 20usize; // mean-reversion mean lookback
    let mr_dev_scale = 0.10; // 10% deviation from the mean → full reversal position
    let warmup = ma_days.max(vol_days).max(mr_k);
    if d < warmup + 120 {
        anyhow::bail!("not enough daily history ({d} days) for the bandit basket");
    }

    // Funding z aligned to the daily grid (best-effort; BTC/ETH/DOGE have CSVs).
    let funding = epochalquant::data_sources::binance_funding::load_funding_csv(
        &config.data_dir,
        &config.symbol,
    )
    .ok();
    let fz: Vec<f64> = match &funding {
        Some(pts) if !pts.is_empty() => {
            epochalquant::research::ic::align_funding(&dts, pts, 30, 8).zscore
        }
        _ => vec![f64::NAN; d],
    };
    let have_funding = fz.iter().any(|z| z.is_finite());

    // Four causal arm streams, indexed j = t - warmup.
    let mut hold: Vec<f64> = Vec::new();
    let mut shield: Vec<f64> = Vec::new();
    let mut meanrev: Vec<f64> = Vec::new();
    let mut fundfade: Vec<f64> = Vec::new();
    let (mut prev_exp, mut prev_mr, mut prev_ff) = (0.0_f64, 0.0_f64, 0.0_f64);
    let mut zabs_hist: Vec<f64> = Vec::new();
    for t in warmup..d - 1 {
        let ret = dc[t + 1] / dc[t] - 1.0;

        // Shield: hold above the MA, cash below, vol-targeted (the validated DD reducer).
        let ma = dc[t + 1 - ma_days..=t].iter().sum::<f64>() / ma_days as f64;
        let rvol = vol_targeting::realized_annualized_vol(&dc[t + 1 - vol_days..=t], ann);
        let vol_scale = rvol.filter(|v| *v > 0.0).map(|v| (target_vol / v).min(cap)).unwrap_or(cap);
        let exp = if dc[t] > ma { vol_scale } else { 0.0 };
        let scost = taker * (exp - prev_exp).abs();
        prev_exp = exp;

        // Mean-reversion (range strategy): fade the deviation from the k-day mean,
        // vol-targeted, allowed to go short rips — wins in chop, loses in trends.
        let sma = dc[t + 1 - mr_k..=t].iter().sum::<f64>() / mr_k as f64;
        let dev = if sma > 0.0 { dc[t] / sma - 1.0 } else { 0.0 };
        let mr_pos = (-dev / mr_dev_scale).clamp(-1.0, 1.0) * vol_scale;
        let mcost = taker * (mr_pos - prev_mr).abs();
        prev_mr = mr_pos;

        // Funding fade: -sign(z) when |z| is in the top half of its trailing
        // distribution (causal median gate); direction-agnostic, 1-day hold.
        let z = fz[t];
        let gate = if zabs_hist.len() >= 30 {
            let mut w = zabs_hist.clone();
            w.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            quantile(&w, 0.50)
        } else {
            f64::INFINITY
        };
        let ff_pos = if z.is_finite() && z.abs() >= gate && z != 0.0 { -z.signum() } else { 0.0 };
        let fcost = taker * (ff_pos - prev_ff).abs();
        prev_ff = ff_pos;
        if z.is_finite() {
            zabs_hist.push(z.abs());
        }

        hold.push(ret);
        shield.push(exp * ret - scost);
        meanrev.push(mr_pos * ret - mcost);
        fundfade.push(ff_pos * ret - fcost);
    }

    // Assemble the basket (drop the funding arm if there's no funding on disk).
    let mut arms: Vec<(&str, Vec<f64>)> = vec![
        ("hold", hold.clone()),
        ("shield", shield),
        ("meanrev", meanrev),
    ];
    if have_funding {
        arms.push(("fundfade", fundfade));
    }
    let series: Vec<&Vec<f64>> = arms.iter().map(|(_, s)| s).collect();
    let m = hold.len();
    let k = series.len();

    // Annualised stats for a return series.
    let stats = |rets: &[f64]| -> (f64, f64, f64) {
        let mut eq = 1.0_f64;
        let mut peak = 1.0_f64;
        let mut dd = 0.0_f64;
        for &x in rets {
            eq *= 1.0 + x;
            peak = peak.max(eq);
            if peak > 0.0 {
                dd = dd.max((peak - eq) / peak);
            }
        }
        let years = rets.len() as f64 / ann;
        let cagr = if years > 0.0 && eq > 0.0 { eq.powf(1.0 / years) - 1.0 } else { -1.0 };
        let sd = stdev(rets);
        let sharpe = if sd > 0.0 { (mean(rets) / sd) * ann.sqrt() } else { 0.0 };
        (cagr, sharpe, dd)
    };

    println!(
        "=== BANDIT strategy allocator [{}] — {} daily obs, {} arms{} ===",
        config.symbol,
        m,
        k,
        if have_funding { "" } else { " (no funding CSV → fundfade arm dropped)" }
    );
    println!("  arms standalone (each nets {}bps/turnover):", (taker * 1e4) as i64);
    for (n, s) in &arms {
        let (c, sh, dd) = stats(s);
        println!("    {:<9} CAGR {:+5.0}%   maxDD {:3.0}%   Sharpe {:5.2}", n, 100.0 * c, 100.0 * dd, sh);
    }

    // Run one allocation policy over the basket; weights at day t use returns
    // through t-1 only; the allocator pays `taker` on capital moved between arms.
    let alloc_warmup = 30usize;
    let run_policy = |policy: AllocPolicy| -> Vec<f64> {
        let mut port = Vec::with_capacity(m);
        let mut prev_w = vec![1.0 / k as f64; k];
        for t in 0..m {
            let w = if t < alloc_warmup {
                vec![1.0 / k as f64; k]
            } else {
                let hist: Vec<&[f64]> = series.iter().map(|s| &s[..t]).collect();
                allocate(policy, &hist, ann, t as u64)
            };
            let mut r = 0.0;
            let mut turn = 0.0;
            for ai in 0..k {
                r += w[ai] * series[ai][t];
                turn += (w[ai] - prev_w[ai]).abs();
            }
            r -= taker * turn;
            prev_w = w;
            port.push(r);
        }
        port
    };

    let policies: Vec<(&str, AllocPolicy)> = vec![
        ("equal-weight", AllocPolicy::EqualWeight),
        ("softmax t=2", AllocPolicy::SoftmaxSharpe { temperature: 2.0, half_life: 20.0, floor: 0.10 }),
        ("softmax t=5", AllocPolicy::SoftmaxSharpe { temperature: 5.0, half_life: 20.0, floor: 0.10 }),
        ("thompson", AllocPolicy::ThompsonGaussian { half_life: 20.0, floor: 0.10, seed: 0xB17 }),
    ];

    let eqw = run_policy(AllocPolicy::EqualWeight);
    let n_folds = 5usize;
    let fw = m / n_folds;
    let fold = |rets: &[f64], f: usize| -> (f64, f64, f64) {
        let hi = if f + 1 == n_folds { rets.len() } else { (f + 1) * fw };
        stats(&rets[f * fw..hi])
    };

    println!(
        "\n  policy comparison (walk-forward {} folds; the bar to clear is EQUAL-WEIGHT OOS):",
        n_folds
    );
    println!(
        "  {:<14} {:>7} {:>6} {:>6} | {:>10} {:>10}",
        "policy", "CAGR", "maxDD", "Shrp", "WF Sh>=eqw", "WF C>=eqw"
    );
    for (pname, pol) in &policies {
        let port = run_policy(*pol);
        let (c, sh, dd) = stats(&port);
        let (mut shw, mut cw) = (0usize, 0usize);
        for f in 0..n_folds {
            let (pc, psh, _) = fold(&port, f);
            let (ec, esh, _) = fold(&eqw, f);
            if psh >= esh {
                shw += 1;
            }
            if pc >= ec {
                cw += 1;
            }
        }
        println!(
            "  {:<14} {:+6.0}% {:5.0}% {:6.2} | {:>8}/{} {:>8}/{}",
            pname, 100.0 * c, 100.0 * dd, sh, shw, n_folds, cw, n_folds
        );
    }

    // References: best single arm with hindsight (a static picker's ceiling) + hold.
    let mut best = (f64::NEG_INFINITY, "");
    for (n, s) in &arms {
        let (_, sh, _) = stats(s);
        if sh > best.0 {
            best = (sh, n);
        }
    }
    let (hc, hsh, hdd) = stats(&hold);
    println!(
        "\n  reference: buy&hold CAGR {:+.0}% maxDD {:.0}% Sharpe {:.2}; best SINGLE arm w/ hindsight = {} (Sharpe {:.2})",
        100.0 * hc,
        100.0 * hdd,
        hsh,
        best.1,
        best.0
    );
    println!(
        "  read: an adaptive policy EARNS its complexity only if it beats EQUAL-WEIGHT out-of-sample on\n        \
         the majority of folds (equal-weight IS the 'ensemble, never switch off' baseline — a famously\n        \
         hard bar; a bandit that can't beat it is just turnover cost). Beating the best single arm too\n        \
         means the allocator adds real rotation value, not just diversification."
    );
    Ok(())
}

fn run_ddwf(configs: &[HistoricalRunnerConfig], trend_bars: Option<usize>) -> Result<()> {
    use epochalquant::trading::vol_targeting;
    use rust_decimal::prelude::ToPrimitive;

    let ma_days = trend_bars.unwrap_or(200); // slow trend MA, in days
    let vol_days = 30usize; // realised-vol lookback for sizing
    let target_vol = 0.50; // annualised vol target for the held leg
    let cap = 1.0; // never lever a hold past 1×; this is a de-risk shield
    let taker = 0.0010; // round-trip cost charged on |Δexposure| each rebalance
    let warmup = ma_days.max(vol_days);
    let ann = 365.0_f64;

    // Continuous regime throttle layered ON TOP of the baseline shield, to test
    // the "use indicators as filters, not signals" advice honestly: step fully
    // aside when realised vol is in a blow-off regime (top decile of its own
    // trailing history — the crash-volatility tell that vol-targeting only
    // damps linearly), and require the slow MA to be RISING, not merely above
    // price (a trend-strength confirmation, the close-only spirit of an ADX
    // floor). Fixed params, no sweep — we either improve the validated shield or
    // we honestly report that the extra knobs are just timing drag.
    let vol_cut_pctl = 0.90; // step aside above this trailing realised-vol percentile
    let vol_cut_lookback = 180usize; // trailing days for the percentile reference
    let slope_days = 10usize; // MA must be >= its value this many days ago to hold

    // Per-coin daily-return series for hold and shield, plus their stats.
    let stats = |rets: &[f64]| -> (f64, f64, f64) {
        let mut eq = 1.0_f64;
        let mut peak = 1.0_f64;
        let mut dd = 0.0_f64;
        for &x in rets {
            eq *= 1.0 + x;
            peak = peak.max(eq);
            if peak > 0.0 {
                dd = dd.max((peak - eq) / peak);
            }
        }
        let years = rets.len() as f64 / ann;
        let cagr = if years > 0.0 && eq > 0.0 { eq.powf(1.0 / years) - 1.0 } else { -1.0 };
        let sd = stdev(rets);
        let sharpe = if sd > 0.0 { (mean(rets) / sd) * ann.sqrt() } else { 0.0 };
        (cagr, sharpe, dd)
    };

    println!(
        "=== DRAWDOWN-SHIELD walk-forward vs buy&hold ===\n  \
         overlay on HOLD: cash below {ma_days}d MA + vol-target {:.0}% (cap {:.0}×), daily rebalance, \
         {}bps/turnover",
        target_vol * 100.0,
        cap,
        (taker * 10000.0) as i64
    );
    let n_folds = 5usize;
    println!(
        "  per coin: HOLD vs SHIELD (CAGR / maxDD / Sharpe); WF over {n_folds} folds counts\n  \
         folds where the shield CUTS drawdown and where it keeps Sharpe >= hold\n"
    );
    println!(
        "  {:<9} {:>20} {:>20} | {:>7} {:>9} {:>9}",
        "coin", "HOLD c/dd/sh", "SHIELD c/dd/sh", "ΔDD pts", "WF DD-cut", "WF Sh>=h"
    );

    // Universe aggregates.
    let mut n_coins = 0usize;
    let mut dd_cut_coins = 0usize;
    let (mut sum_hold_dd, mut sum_shield_dd) = (0.0_f64, 0.0_f64);
    let (mut sum_hold_cagr, mut sum_shield_cagr) = (0.0_f64, 0.0_f64);
    let (mut sum_hold_sh, mut sum_shield_sh) = (0.0_f64, 0.0_f64);
    let (mut fold_dd_cuts, mut fold_sh_keeps, mut fold_total) = (0usize, 0usize, 0usize);
    // Throttled-shield aggregates (regime throttle vs the BASELINE shield).
    let (mut sum_thr_dd, mut sum_thr_cagr, mut sum_thr_sh) = (0.0_f64, 0.0_f64, 0.0_f64);
    let (mut thr_dd_cut_coins, mut fold_thr_dd_cuts, mut fold_thr_sh_keeps) =
        (0usize, 0usize, 0usize);
    // Bull-vs-bear honest-cost split: classify each coin-fold by the SIGN of the
    // buy&hold return over that fold, then measure what the shield gives back when
    // holding was winning (bull lag) vs saves when holding was losing (bear save).
    let (mut bull_n, mut bear_n) = (0usize, 0usize);
    let (mut bull_ret_delta, mut bear_ret_delta) = (0.0_f64, 0.0_f64); // shield − hold, summed
    let (mut bull_hold_dd, mut bull_shield_dd) = (0.0_f64, 0.0_f64);
    let (mut bear_hold_dd, mut bear_shield_dd) = (0.0_f64, 0.0_f64);
    let cum = |s: &[f64]| -> f64 { s.iter().fold(1.0_f64, |a, &x| a * (1.0 + x)) - 1.0 };

    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) => k,
            Err(_) => continue,
        };
        // Bars per day for this timeframe, to sample a daily close series.
        let bpd = (infer_bars_per_year(&config.timeframe) / 365.0).round().max(1.0) as usize;
        let mut dc: Vec<f64> = Vec::new();
        let mut i = 0usize;
        while i < klines.len() {
            let c = klines[i].close.to_f64().unwrap_or(0.0);
            if c > 0.0 && c.is_finite() {
                dc.push(c);
            }
            i += bpd;
        }
        let d = dc.len();
        if d < warmup + 60 {
            continue; // not enough daily history for a 200d MA + folds
        }

        // Build hold, shield, and throttled-shield daily-return series from the
        // first decision day.
        let mut hold: Vec<f64> = Vec::new();
        let mut shield: Vec<f64> = Vec::new();
        let mut shield_t: Vec<f64> = Vec::new();
        let mut prev_exp = 0.0_f64; // start flat, buy in on the first in-trend day
        let mut prev_exp_t = 0.0_f64;
        let mut rvol_hist: Vec<f64> = Vec::new(); // trailing realised-vol for the percentile gate
        for t in warmup..d - 1 {
            let ret = dc[t + 1] / dc[t] - 1.0;
            let ma = dc[t + 1 - ma_days..=t].iter().sum::<f64>() / ma_days as f64;
            let rvol = vol_targeting::realized_annualized_vol(&dc[t + 1 - vol_days..=t], ann);
            let vol_scale = rvol
                .filter(|v| *v > 0.0)
                .map(|v| (target_vol / v).min(cap))
                .unwrap_or(cap);
            let exp = if dc[t] > ma { vol_scale } else { 0.0 };
            let cost = taker * (exp - prev_exp).abs();
            prev_exp = exp;
            hold.push(ret);
            shield.push(exp * ret - cost);

            // Regime throttle: cut to cash on a realised-vol blow-off (current
            // rvol above its trailing percentile) or when the trend isn't rising.
            let rv = rvol.unwrap_or(0.0);
            let vol_blowoff = if rvol_hist.len() >= 60 {
                let lo = rvol_hist.len().saturating_sub(vol_cut_lookback);
                let mut w: Vec<f64> = rvol_hist[lo..].to_vec();
                w.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                rv > quantile(&w, vol_cut_pctl)
            } else {
                false
            };
            let rising = if t >= ma_days + slope_days {
                let ma_prev = dc[t + 1 - slope_days - ma_days..=t - slope_days]
                    .iter()
                    .sum::<f64>()
                    / ma_days as f64;
                ma >= ma_prev
            } else {
                true
            };
            let exp_t = if vol_blowoff || !rising { 0.0 } else { exp };
            let cost_t = taker * (exp_t - prev_exp_t).abs();
            prev_exp_t = exp_t;
            shield_t.push(exp_t * ret - cost_t);
            rvol_hist.push(rv);
        }
        if hold.len() < n_folds * 10 {
            continue;
        }

        let (hc, hsh, hdd) = stats(&hold);
        let (sc, ssh, sdd) = stats(&shield);
        let (tc, tsh, tdd) = stats(&shield_t);

        // Rolling walk-forward: per fold, does the shield cut DD / keep Sharpe?
        let fw = hold.len() / n_folds;
        let (mut ddc, mut shk) = (0usize, 0usize);
        for f in 0..n_folds {
            let hi = if f + 1 == n_folds { hold.len() } else { (f + 1) * fw };
            let (s, e) = (f * fw, hi);
            let (_, fhsh, fhdd) = stats(&hold[s..e]);
            let (_, fssh, fsdd) = stats(&shield[s..e]);
            let (_, ftsh, ftdd) = stats(&shield_t[s..e]);
            if fsdd < fhdd {
                ddc += 1;
            }
            if fssh >= fhsh {
                shk += 1;
            }
            // Throttle vs the BASELINE shield: does the extra filter cut DD
            // further / keep Sharpe at least as high as the plain shield?
            if ftdd < fsdd {
                fold_thr_dd_cuts += 1;
            }
            if ftsh >= fssh {
                fold_thr_sh_keeps += 1;
            }
            // Bull/bear honest-cost split, keyed on the hold's fold return.
            let (h_cum, s_cum) = (cum(&hold[s..e]), cum(&shield[s..e]));
            if h_cum >= 0.0 {
                bull_n += 1;
                bull_ret_delta += s_cum - h_cum;
                bull_hold_dd += fhdd;
                bull_shield_dd += fsdd;
            } else {
                bear_n += 1;
                bear_ret_delta += s_cum - h_cum;
                bear_hold_dd += fhdd;
                bear_shield_dd += fsdd;
            }
        }

        n_coins += 1;
        if sdd < hdd {
            dd_cut_coins += 1;
        }
        sum_hold_dd += hdd;
        sum_shield_dd += sdd;
        sum_hold_cagr += hc;
        sum_shield_cagr += sc;
        sum_hold_sh += hsh;
        sum_shield_sh += ssh;
        fold_dd_cuts += ddc;
        fold_sh_keeps += shk;
        fold_total += n_folds;
        // Throttle aggregates (vs the baseline shield).
        sum_thr_dd += tdd;
        sum_thr_cagr += tc;
        sum_thr_sh += tsh;
        if tdd < sdd {
            thr_dd_cut_coins += 1;
        }

        println!(
            "  {:<9} {:>+6.0}%/{:>3.0}%/{:>4.2} {:>+6.0}%/{:>3.0}%/{:>4.2} | {:>+6.1} {:>6}/{} {:>7}/{}",
            config.symbol.trim_end_matches("USDT"),
            100.0 * hc,
            100.0 * hdd,
            hsh,
            100.0 * sc,
            100.0 * sdd,
            ssh,
            100.0 * (sdd - hdd),
            ddc,
            n_folds,
            shk,
            n_folds,
        );
    }

    if n_coins == 0 {
        return Err(anyhow::anyhow!("no coins had enough daily history"));
    }
    let nf = n_coins as f64;
    println!(
        "\n  AGGREGATE over {n_coins} coins:\n  \
         mean maxDD  hold {:.0}%  ->  shield {:.0}%   ({:+.0} pts, DD cut on {}/{} coins)\n  \
         mean CAGR   hold {:+.0}%  ->  shield {:+.0}%   (the honest give-back for the risk cut)\n  \
         mean Sharpe hold {:.2}  ->  shield {:.2}\n  \
         walk-forward: shield cut DD in {}/{} coin-folds, kept Sharpe>=hold in {}/{}",
        100.0 * sum_hold_dd / nf,
        100.0 * sum_shield_dd / nf,
        100.0 * (sum_shield_dd - sum_hold_dd) / nf,
        dd_cut_coins,
        n_coins,
        100.0 * sum_hold_cagr / nf,
        100.0 * sum_shield_cagr / nf,
        sum_hold_sh / nf,
        sum_shield_sh / nf,
        fold_dd_cuts,
        fold_total,
        fold_sh_keeps,
        fold_total,
    );
    // Regime-throttle verdict: does layering a vol-blow-off cut + rising-trend
    // confirmation on top of the plain shield actually help, or is it drag?
    println!(
        "\n  REGIME THROTTLE (vol-blowoff>p{:.0} OR MA not rising -> cash), vs the BASELINE shield:\n  \
         mean maxDD  shield {:.0}%  ->  throttled {:.0}%   ({:+.0} pts, DD cut on {}/{} coins)\n  \
         mean CAGR   shield {:+.0}%  ->  throttled {:+.0}%\n  \
         mean Sharpe shield {:.2}  ->  throttled {:.2}\n  \
         walk-forward: throttle cut DD vs shield in {}/{} coin-folds, kept Sharpe>=shield in {}/{}",
        vol_cut_pctl * 100.0,
        100.0 * sum_shield_dd / nf,
        100.0 * sum_thr_dd / nf,
        100.0 * (sum_thr_dd - sum_shield_dd) / nf,
        thr_dd_cut_coins,
        n_coins,
        100.0 * sum_shield_cagr / nf,
        100.0 * sum_thr_cagr / nf,
        sum_shield_sh / nf,
        sum_thr_sh / nf,
        fold_thr_dd_cuts,
        fold_total,
        fold_thr_sh_keeps,
        fold_total,
    );
    println!(
        "  read: only ship the throttle if it cuts DD on the MAJORITY of coins AND coin-folds vs the\n        \
         plain shield while keeping Sharpe — otherwise the extra filters are timing drag (the \"don't\n        \
         stack redundant indicators\" lesson) and the plain shield stays the product."
    );

    // Bull-vs-bear honest-cost split: the number that quantifies "lags in a bull".
    let (bn, brn) = (bull_n.max(1) as f64, bear_n.max(1) as f64);
    println!(
        "\n  HONEST COST (bull lag vs bear save), per coin-fold split by the SIGN of hold's return:\n  \
         BULL folds [{bull_n}]: shield return {:+.1} pts/fold (the give-back),  maxDD {:.0}% -> {:.0}%\n  \
         BEAR folds [{bear_n}]: shield return {:+.1} pts/fold (the save),       maxDD {:.0}% -> {:.0}%",
        100.0 * bull_ret_delta / bn,
        100.0 * bull_hold_dd / bn,
        100.0 * bull_shield_dd / bn,
        100.0 * bear_ret_delta / brn,
        100.0 * bear_hold_dd / brn,
        100.0 * bear_shield_dd / brn,
    );
    println!(
        "\n  read: the product claim is the DD line — a shield that cuts drawdown on the MAJORITY of\n        \
         coins AND coin-folds is a real, sellable 'hold crypto without the −75%' overlay, EVEN IF\n        \
         CAGR is lower (it will be — that's the honest trade). If Sharpe holds up too, it's strictly\n        \
         a better way to hold. If the shield cuts CAGR more than it cuts DD with no Sharpe gain,\n        \
         it's just timing drag — say so and don't ship it."
    );
    Ok(())
}

/// Train the SAME network on three different targets off ONE feature matrix and
/// report which the model can actually learn. `direction` is the signed return
/// (what production predicts); `volatility`/`variance` test whether the model
/// can forecast the *size* of the next move — the genuinely predictable part of
/// markets (volatility clustering).
fn run_target_study(
    config: &HistoricalRunnerConfig,
    _train_frac: f64,
    overrides: &Overrides,
) -> Result<()> {
    use epochalquant::trading::ml;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;

    // Rich feature set that INCLUDES volatility / order-flow features (atr,
    // return, volume, volume_osc) — the natural predictors of next-move size.
    let feature_keys: Vec<String> = [
        "ema_short",
        "ema_long",
        "rsi",
        "macd_hist",
        "bollinger_pct",
        "vwap",
        "atr",
        "momentum",
        "roc",
        "adx",
        "return",
        "volume",
        "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    let mut ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    ml_config.enabled = true;
    ml_config.feature_keys = feature_keys.clone();
    ml_config.walk_forward_folds = Some(0); // single chronological holdout is enough here
    ml_config.feature_importance = Some(true);
    if let Some(e) = overrides.epochs {
        ml_config.epochs = Some(e);
    }

    let label_clip = ml_config.label_clip.unwrap_or(0.2);

    let candles: Vec<ml::MlCandleInput> = klines
        .iter()
        .map(|k| ml::MlCandleInput::from_ohlcv(k.open, k.high, k.low, k.close, k.volume))
        .collect();

    // Build with horizon=1 so `ret` is the per-bar return series. We derive all
    // study targets (direction + forward realized vol over K bars) from it,
    // keeping features and labels aligned at the same bar.
    let (features, ret) =
        ml::build_dataset_from_candles(&candles, &bot, &indicator_cfg, &feature_keys, 1, label_clip);
    let n = features.len();
    let min_samples = ml_config.min_samples.unwrap_or(200);
    if n < min_samples {
        return Err(anyhow::anyhow!("insufficient samples ({n} < {min_samples})"));
    }

    println!(
        "=== {} {} === ({n} samples, {} features)",
        config.symbol,
        config.timeframe,
        feature_keys.len()
    );

    // Each task pairs a label vector with the matching feature rows. Pointwise
    // targets use all rows; forward-window targets drop the last W rows (no
    // future data to compute the label).
    struct Task {
        name: String,
        features: Vec<Vec<f64>>,
        labels: Vec<f64>,
        is_direction: bool,
        model_type: String,
    }
    let mut tasks: Vec<Task> = Vec::new();

    tasks.push(Task {
        name: "direction (signed 1-bar ret) [mlp]".to_string(),
        features: features.clone(),
        labels: ret.clone(),
        is_direction: true,
        model_type: "mlp".to_string(),
    });
    // Forward realized volatility = RMS of the next W per-bar returns. Labels
    // are RAW (~8e-4 magnitude) — the trainer now standardises the target
    // internally, so this exercises the production path directly.
    for w in [12usize, 48usize] {
        if n <= w + min_samples {
            continue;
        }
        let valid = n - w;
        let f_trim = features[..valid].to_vec();
        let raw: Vec<f64> = (0..valid)
            .map(|i| {
                let s: f64 = (1..=w).map(|j| ret[i + j] * ret[i + j]).sum();
                (s / w as f64).sqrt()
            })
            .collect();
        tasks.push(Task {
            name: format!("fwd vol ({w}-bar, raw) [linear]"),
            features: f_trim.clone(),
            labels: raw.clone(),
            is_direction: false,
            model_type: "linear".to_string(),
        });
        tasks.push(Task {
            name: format!("fwd vol ({w}-bar, raw) [mlp]"),
            features: f_trim,
            labels: raw,
            is_direction: false,
            model_type: "mlp".to_string(),
        });
    }

    for task in tasks {
        let mut task_cfg = ml_config.clone();
        task_cfg.model_type = Some(task.model_type.clone());
        // Model-free diagnostic: does ANY single feature linearly track the
        // target? If max|r| is high but the trained R² is ~0, the trainer is
        // failing to use a signal that's plainly there.
        let corr = pearson_top(&task.features, &task.labels, &feature_keys, 3);
        let lin_r2 = best_single_feature_r2(&task.features, &task.labels);

        let model = ml::train_model_from_dataset(
            task.features,
            task.labels,
            feature_keys.clone(),
            &task_cfg,
        )?;
        if let Some(m) = model.train_metrics() {
            let dir = if task.is_direction {
                format!("  dir_acc={:.1}%", m.val_directional_accuracy * 100.0)
            } else {
                String::new()
            };
            // R² > 0 means the model beats "predict the mean" on unseen data.
            let verdict = if m.val_r2 > 0.10 {
                "  <-- STRONGLY LEARNABLE"
            } else if m.val_r2 > 0.03 {
                "  <-- LEARNABLE"
            } else if m.val_r2 > 0.01 {
                "  <-- weak structure"
            } else {
                ""
            };
            println!(
                "  {:<28} val_R²={:+.4}  val_MAE={:.6}{dir}{verdict}",
                task.name, m.val_r2, m.val_mae,
            );
        }
        // best_single_feature_r2 is the R² a 1-feature linear fit would get — a
        // floor on what's learnable. If it's well above the model's val_R², the
        // network left signal on the table.
        println!(
            "    raw signal: best_linear_R²={lin_r2:+.4}  |corr| top: {corr}"
        );
        let _ = &model; // model kept only for train_metrics above
    }
    println!();
    Ok(())
}

/// Train a forward-volatility forecaster on the train slice, then compare three
/// position-sizing overlays on the held-out slice:
///   - constant (always 1x),
///   - trailing realized-vol targeting (the codebase's current VolTargeted input),
///   - ML forecast-vol targeting.
/// Vol-targeting scales exposure to hold risk constant; a *better* vol estimate
/// should keep realized vol nearer the target and cut drawdowns. Everything runs
/// in sample space (features[i] paired with the next-bar return rets[i]), so no
/// kline alignment is needed and the sizing decision at i is strictly causal.
fn run_volsize(
    config: &HistoricalRunnerConfig,
    train_frac: f64,
    overrides: &Overrides,
) -> Result<()> {
    use epochalquant::trading::ml;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;

    let feature_keys: Vec<String> = [
        "ema_short", "ema_long", "rsi", "macd_hist", "bollinger_pct", "vwap", "atr", "momentum",
        "roc", "adx", "return", "volume", "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    let mut ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    ml_config.enabled = true;
    ml_config.feature_keys = feature_keys.clone();
    ml_config.walk_forward_folds = Some(0);
    ml_config.feature_importance = Some(false);
    ml_config.model_type = Some("mlp".to_string());
    if let Some(e) = overrides.epochs {
        ml_config.epochs = Some(e);
    }

    let k = overrides.horizon.unwrap_or(12).max(1); // forecast horizon (bars ahead)
    let lookback = 100usize; // trailing realized-vol window
    let wcap = 4.0; // leverage cap so a tiny vol estimate can't blow up
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    let bars_per_year = infer_bars_per_year(&config.timeframe);

    let candles: Vec<ml::MlCandleInput> = klines
        .iter()
        .map(|kl| ml::MlCandleInput::from_ohlcv(kl.open, kl.high, kl.low, kl.close, kl.volume))
        .collect();
    let (features, rets) =
        ml::build_dataset_from_candles(&candles, &bot, &indicator_cfg, &feature_keys, 1, label_clip);
    let n = features.len();
    let margin = lookback + k + 50;
    if n < 2 * margin + 200 {
        return Err(anyhow::anyhow!("dataset too small for vol-sizing ({n} samples)"));
    }

    let split = (((n as f64) * train_frac).round() as usize).clamp(margin, n - margin);
    // Train labels = forward K-bar RMS of returns; cut off K before the split so
    // no training label peeks into the test slice.
    let train_end = split.saturating_sub(k);
    let train_features = features[..train_end].to_vec();
    let train_labels: Vec<f64> = (0..train_end).map(|i| fwd_rms(&rets, i, k)).collect();
    let model =
        ml::train_model_from_dataset(train_features, train_labels, feature_keys.clone(), &ml_config)?;
    let fc_r2 = model.train_metrics().map(|m| m.val_r2).unwrap_or(f64::NAN);

    // ---- Walk the held-out slice, building causal weights. ----
    let mut r_next: Vec<f64> = Vec::new();
    let mut trail: Vec<f64> = Vec::new();
    let mut pred: Vec<f64> = Vec::new();
    for i in split..n {
        let tv = stdev(&rets[i - lookback..i]); // returns strictly before bar i
        let pv = model
            .predict_from_raw_features(&features[i])
            .unwrap_or(tv)
            .max(0.0);
        r_next.push(rets[i]);
        trail.push(tv);
        pred.push(pv);
    }
    if r_next.len() < 100 {
        return Err(anyhow::anyhow!("test slice too small ({})", r_next.len()));
    }

    // Common target = average trailing per-bar vol, so the trailing overlay sits
    // at ~1x average leverage and all overlays aim at the same risk budget.
    let target = mean(&trail).max(1e-9);
    let floor = 0.25 * target; // don't let a near-zero vol estimate over-lever

    let constant: Vec<f64> = r_next.clone();
    let trailing: Vec<f64> = (0..r_next.len())
        .map(|i| (target / trail[i].max(floor)).min(wcap) * r_next[i])
        .collect();
    let forecast: Vec<f64> = (0..r_next.len())
        .map(|i| (target / pred[i].max(floor)).min(wcap) * r_next[i])
        .collect();
    // Asymmetric "risk-off" overlays: only ever CUT exposure (weight ≤ 1) when
    // the vol estimate is above the target; never lever up. This isolates the
    // drawdown-protection value of the forecast from the (regime-dependent)
    // lever-up behaviour that hurt full vol-targeting in this bear slice.
    let trailing_off: Vec<f64> = (0..r_next.len())
        .map(|i| (target / trail[i].max(floor)).min(1.0) * r_next[i])
        .collect();
    let forecast_off: Vec<f64> = (0..r_next.len())
        .map(|i| (target / pred[i].max(floor)).min(1.0) * r_next[i])
        .collect();

    println!(
        "=== {} {} vol-targeted sizing (K={k} forecast, L={lookback} trailing, N_test={}) ===",
        config.symbol,
        config.timeframe,
        r_next.len()
    );
    println!("  forecast model: fwd-vol val_R²={fc_r2:+.3}");
    println!(
        "  {:<20} {:>10} {:>9} {:>8} {:>8} {:>10}",
        "overlay", "annRet%", "annVol%", "Sharpe", "maxDD%", "realizVol"
    );
    let c = sizing_metrics(&constant, bars_per_year);
    let t = sizing_metrics(&trailing, bars_per_year);
    let f = sizing_metrics(&forecast, bars_per_year);
    let t_off = sizing_metrics(&trailing_off, bars_per_year);
    let f_off = sizing_metrics(&forecast_off, bars_per_year);
    print_sizing("constant (1x)", &c);
    print_sizing("trailing-vol tgt", &t);
    print_sizing("forecast-vol tgt", &f);
    print_sizing("trailing risk-off", &t_off);
    print_sizing("forecast risk-off", &f_off);
    println!(
        "  -> full vol-tgt   forecast vs trailing: Sharpe {:+.2}, maxDD {:+.1} pts",
        f.sharpe - t.sharpe,
        (f.max_dd - t.max_dd) * 100.0,
    );
    println!(
        "  -> risk-off(≤1x)  forecast vs constant:  Sharpe {:+.2}, maxDD {:+.1} pts, return {:+.1} pts",
        f_off.sharpe - c.sharpe,
        (f_off.max_dd - c.max_dd) * 100.0,
        (f_off.ann_ret - c.ann_ret) * 100.0,
    );
    println!();
    Ok(())
}

/// Rolling multi-fold walk-forward validation of the forward-vol forecaster.
/// Slides a (train → test) window across the whole history; every fold's test
/// chunk is unseen future data, so collectively they cover all regimes. For each
/// fold we report the ML forecast's out-of-sample R² AND the trailing-realized-
/// vol baseline's R² on the same target — the ML is only worth using if it beats
/// that free baseline robustly across folds.
fn run_walk_forward(config: &HistoricalRunnerConfig, overrides: &Overrides) -> Result<()> {
    use epochalquant::trading::ml;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;

    let feature_keys: Vec<String> = [
        "ema_short", "ema_long", "rsi", "macd_hist", "bollinger_pct", "vwap", "atr", "momentum",
        "roc", "adx", "return", "volume", "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    let mut ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    ml_config.enabled = true;
    ml_config.feature_keys = feature_keys.clone();
    ml_config.walk_forward_folds = Some(0);
    ml_config.feature_importance = Some(false);
    ml_config.model_type = Some("mlp".to_string());
    if let Some(e) = overrides.epochs {
        ml_config.epochs = Some(e);
    }

    let k = overrides.horizon.unwrap_or(12).max(1);
    let lookback = 100usize;
    let label_clip = ml_config.label_clip.unwrap_or(0.2);

    let candles: Vec<ml::MlCandleInput> = klines
        .iter()
        .map(|kl| ml::MlCandleInput::from_ohlcv(kl.open, kl.high, kl.low, kl.close, kl.volume))
        .collect();
    let (features, rets) =
        ml::build_dataset_from_candles(&candles, &bot, &indicator_cfg, &feature_keys, 1, label_clip);
    let n = features.len();

    // Window sizing scaled to the dataset: ~12 test chunks across the history.
    let test_window = (n / 12).clamp(1500, 40_000);
    let train_window = (test_window * 4).min(n.saturating_sub(test_window + k + lookback + 100));
    if train_window < lookback + k + 500 {
        return Err(anyhow::anyhow!("dataset too small for walk-forward ({n} samples)"));
    }

    println!(
        "=== {} {} forward-vol walk-forward (K={k}, train≈{train_window}, test≈{test_window} bars) ===",
        config.symbol, config.timeframe
    );
    println!(
        "  {:>4}  {:>9}  {:>9}  {:>9}  {:>10}",
        "fold", "ml_R²", "trail_R²", "blend_R²", "regime(b&h%)"
    );

    let mut ml_r2s: Vec<f64> = Vec::new();
    let mut blend_r2s: Vec<f64> = Vec::new();
    let mut ml_beats = 0usize;
    let mut fold = 0usize;
    let mut s = 0usize;
    while s + train_window + test_window + k < n {
        let train_lo = s;
        let train_hi = s + train_window; // train rows [lo, hi-k) to avoid label leak into test
        let train_end = train_hi.saturating_sub(k);
        let test_lo = train_hi;
        let test_hi = (train_hi + test_window).min(n.saturating_sub(k));

        let train_features: Vec<Vec<f64>> = features[train_lo..train_end].to_vec();
        let train_labels: Vec<f64> = (train_lo..train_end).map(|i| fwd_rms(&rets, i, k)).collect();
        let model =
            ml::train_model_from_dataset(train_features, train_labels, feature_keys.clone(), &ml_config)?;

        // Out-of-sample predictions vs actual forward vol on the test chunk.
        let mut preds: Vec<f64> = Vec::new();
        let mut trails: Vec<f64> = Vec::new();
        let mut actuals: Vec<f64> = Vec::new();
        for i in test_lo..test_hi {
            if i < lookback {
                continue;
            }
            let actual = fwd_rms(&rets, i, k);
            let p = model.predict_from_raw_features(&features[i]).unwrap_or(0.0).max(0.0);
            let trail = stdev(&rets[i - lookback..i]);
            actuals.push(actual);
            preds.push(p);
            trails.push(trail);
        }
        if actuals.len() < 50 {
            s += test_window;
            continue;
        }
        let ml_r2 = r2(&preds, &actuals);
        let trail_r2 = r2(&trails, &actuals);
        // Floor-protected estimate = max(forecast, trailing): the production-safe
        // form. Immune to the ML's catastrophic under-prediction during vol
        // expansions because trailing vol acts as a floor.
        let blend: Vec<f64> = (0..preds.len()).map(|i| preds[i].max(trails[i])).collect();
        let blend_r2 = r2(&blend, &actuals);
        // Regime proxy: buy & hold over the test chunk (compounded 1-bar returns).
        let bh: f64 = rets[test_lo..test_hi].iter().fold(1.0, |a, r| a * (1.0 + r)) - 1.0;

        ml_r2s.push(ml_r2);
        blend_r2s.push(blend_r2);
        if ml_r2 > trail_r2 {
            ml_beats += 1;
        }
        println!(
            "  {fold:>4}  {ml_r2:>+9.3}  {trail_r2:>+9.3}  {blend_r2:>+9.3}  {:>+9.1}",
            bh * 100.0,
        );

        fold += 1;
        s += test_window;
    }

    if ml_r2s.is_empty() {
        return Err(anyhow::anyhow!("no usable folds"));
    }
    let med = |v: &[f64]| {
        let mut s = v.to_vec();
        s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        s[s.len() / 2]
    };
    let min = |v: &[f64]| v.iter().cloned().fold(f64::INFINITY, f64::min);
    let blend_pos = blend_r2s.iter().filter(|x| **x > 0.0).count();
    println!(
        "  -> {} folds | raw ml_R²: median={:+.3} min={:+.3} beats-trailing {}/{}",
        ml_r2s.len(),
        med(&ml_r2s),
        min(&ml_r2s),
        ml_beats,
        ml_r2s.len(),
    );
    println!(
        "  -> floor-protected max(ml,trail): median={:+.3} min={:+.3} | positive {}/{}",
        med(&blend_r2s),
        min(&blend_r2s),
        blend_pos,
        blend_r2s.len(),
    );
    // The deployable form is the floor-protected one; judge usability on it.
    let verdict = if min(&blend_r2s) > 0.0 {
        "USABLE — floor-protected forecast positive in EVERY fold"
    } else if blend_pos * 5 >= blend_r2s.len() * 4 {
        "USABLE with caution — floor-protected positive in ≥80% of folds"
    } else {
        "NOT USABLE — floor-protected form still fails too often"
    };
    println!("  -> verdict: {verdict}\n");
    Ok(())
}

/// Information-Coefficient screen: for every candidate feature, compute the
/// per-fold Spearman rank correlation against the forward return, then report
/// how large and how *stable* that correlation is across walk-forward folds.
/// This is the "does this variable contain any predictive information?" gate
/// ChatGPT's quant framing puts before any model fit — run it first so you never
/// train on features that are pure noise. Funding-rate features (level, z-score,
/// cumulative) are joined in by timestamp so derivatives signal is screened on
/// the same footing as the price indicators.
/// Every `*USDT` coin directory under `data_dir`, sorted — the on-disk universe.
fn all_past_data_symbols(data_dir: &str) -> Result<Vec<String>> {
    let mut out: Vec<String> = std::fs::read_dir(data_dir)
        .with_context(|| format!("reading data dir {data_dir}"))?
        .filter_map(|e| e.ok())
        .filter(|e| e.path().is_dir())
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| n.ends_with("USDT"))
        .collect();
    out.sort();
    if out.is_empty() {
        anyhow::bail!("no *USDT coin dirs under {data_dir}");
    }
    Ok(out)
}

/// Build the feature matrix (row-major) + forward-return target for one coin, the
/// SAME price-indicator set the `--ic` screen uses, plus funding features when a
/// funding CSV is on disk. Returns (feature_names, X, y). Rows align 1:1.
fn xgb_dataset(
    config: &HistoricalRunnerConfig,
    horizon: usize,
) -> Result<(Vec<String>, Vec<Vec<f64>>, Vec<f64>)> {
    use epochalquant::trading::ml;
    use rust_decimal::prelude::ToPrimitive;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let indicator_cfg = bot.indicator_config.clone().context("bot has no indicator_config")?;

    // STATIONARY features only. The non-stationary price-LEVEL features
    // (ema_short/ema_long/vwap) are deliberately EXCLUDED: a tree keys on "price
    // was in this range during this era", which correlates with forward returns
    // purely through the era's trend — the `is_level_feature` artifact the IC
    // screen already flags. With levels IN, --xgb reported a fake +0.07 OOS IC
    // whose importance was 75% those columns. Everything kept here is scale-free
    // (oscillators / returns / flow / funding), so a positive OOS IC would be a
    // real tradeable relationship, not a level-as-time-proxy.
    let feature_keys: Vec<String> = [
        "rsi", "macd_hist", "bollinger_pct", "atr", "momentum", "roc", "adx", "return", "volume",
        "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    let ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    let label_clip = ml_config.label_clip.unwrap_or(0.2);

    let candles: Vec<ml::MlCandleInput> = klines
        .iter()
        .map(|k| ml::MlCandleInput::from_ohlcv(k.open, k.high, k.low, k.close, k.volume))
        .collect();
    let (mut features, fwd_ret, kept_idx) = ml::build_dataset_from_candles_indexed(
        &candles,
        &bot,
        &indicator_cfg,
        &feature_keys,
        horizon,
        label_clip,
    );
    if features.len() < 2_000 {
        anyhow::bail!("insufficient samples ({})", features.len());
    }
    let mut names = feature_keys;

    // Attach the FULL external axis stack through the unified data layer — the
    // same one `run_ic` uses — so the tree sees EVERYTHING on disk, not just
    // price: funding, taker-flow (OFI), open interest, spot-perp basis,
    // liquidations, AND the cross-asset / macro series (S&P, Nasdaq, VIX, dollar
    // index, 2y/10y yields, Fear&Greed, stablecoin supply, Deribit implied vol).
    // A nonlinear tree can exploit interactions among these that a per-feature
    // linear IC screen cannot — this is the honest "throw all the data at the
    // strongest model" test. Missing files just drop their columns.
    // Caveat: macro/OI are daily/coarse, so at 5m they enter as slow step
    // features — usable as regime inputs, not fine-grained predictors.
    let times_ms: Vec<i64> = kept_idx.iter().map(|&i| klines[i].open_time).collect();
    {
        use epochalquant::data::{self as dl, FeatureSpec, SeriesKind};
        let spot_close: Vec<f64> = kept_idx
            .iter()
            .map(|&i| klines[i].close.to_f64().unwrap_or(0.0))
            .collect();
        let ctx = dl::FrameContext {
            registry: dl::DataRegistry::new(config.data_dir.clone()),
            symbol: config.symbol.clone(),
            base_timeframe_dir: config
                .data_timeframe
                .clone()
                .unwrap_or_else(|| config.timeframe.clone()),
            timeframe: config.timeframe.clone(),
        };
        let mut specs: Vec<FeatureSpec> = vec![
            FeatureSpec::new(SeriesKind::Funding),
            FeatureSpec::new(SeriesKind::TakerFlow),
            FeatureSpec::new(SeriesKind::OpenInterest),
            FeatureSpec::new(SeriesKind::Basis),
            FeatureSpec::new(SeriesKind::Liquidations),
        ];
        for series in [
            "SP500", "NASDAQCOM", "VIXCLS", "DTWEXBGS", "DGS10", "DGS2", "FNG", "SSUPPLY",
            "DVOL_BTC", "DVOL_ETH",
        ] {
            specs.push(FeatureSpec {
                dataset: Some(series.to_string()),
                ..FeatureSpec::new(SeriesKind::Macro)
            });
        }
        if let Ok((ext_columns, _notes)) =
            dl::attach_columns_disk(&ctx, &times_ms, Some(&spot_close), &specs, false)
        {
            for (name, col) in ext_columns {
                for (row, v) in features.iter_mut().zip(col.iter()) {
                    row.push(*v);
                }
                names.push(name);
            }
        }
    }
    Ok((names, features, fwd_ret))
}

/// Expanding-window walk-forward out-of-sample evaluation of a GBRT on (x, y).
/// Returns (mean per-fold Spearman IC, sign stability, directional accuracy,
/// n out-of-sample rows). An `embargo` of `horizon` rows is dropped from the tail
/// of each train slice so the (overlapping) forward-return labels can't leak into
/// the test window. Accumulates split-gain feature importance into `imp` when Some.
fn xgb_wf_oos(
    x: &[Vec<f64>],
    y: &[f64],
    folds: usize,
    horizon: usize,
    params: &epochalquant::research::gbrt::GbrtParams,
    mut imp: Option<&mut [f64]>,
) -> (f64, f64, f64, usize) {
    use epochalquant::research::{gbrt::Gbrt, ic};
    let n = x.len().min(y.len());
    let chunk = n / folds;
    if chunk == 0 {
        return (0.0, 0.0, 0.0, 0);
    }
    let mut fold_ics: Vec<f64> = Vec::new();
    let (mut dir_hit, mut dir_tot) = (0usize, 0usize);
    for f in 1..folds {
        let test_lo = f * chunk;
        let test_hi = if f + 1 == folds { n } else { (f + 1) * chunk };
        let train_hi = test_lo.saturating_sub(horizon); // embargo
        if train_hi < 2 * params.min_leaf || test_hi <= test_lo {
            continue;
        }
        let xtr: Vec<Vec<f64>> = x[..train_hi].to_vec();
        let ytr = &y[..train_hi];
        let Some(model) = Gbrt::train(&xtr, ytr, params) else { continue };
        if let Some(acc) = imp.as_deref_mut() {
            for (a, v) in acc.iter_mut().zip(model.feature_importance()) {
                *a += v;
            }
        }
        let mut preds = Vec::with_capacity(test_hi - test_lo);
        let mut acts = Vec::with_capacity(test_hi - test_lo);
        for i in test_lo..test_hi {
            if y[i].is_finite() {
                preds.push(model.predict(&x[i]));
                acts.push(y[i]);
            }
        }
        if preds.len() < 20 {
            continue;
        }
        fold_ics.push(ic::spearman(&preds, &acts));
        // Directional accuracy: center predictions by their own median (the model's
        // "up vs down" call) and check the sign against the realized return.
        let mut sp = preds.clone();
        sp.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let med = sp[sp.len() / 2];
        for (p, a) in preds.iter().zip(&acts) {
            if *a != 0.0 {
                dir_tot += 1;
                if ((p - med) >= 0.0) == (*a > 0.0) {
                    dir_hit += 1;
                }
            }
        }
    }
    let k = fold_ics.len();
    if k == 0 {
        return (0.0, 0.0, 0.0, 0);
    }
    let mean = fold_ics.iter().sum::<f64>() / k as f64;
    let same = fold_ics.iter().filter(|v| v.signum() == mean.signum() && **v != 0.0).count();
    let dir_acc = if dir_tot > 0 { dir_hit as f64 / dir_tot as f64 } else { 0.0 };
    (mean, same as f64 / k as f64, dir_acc, dir_tot)
}

/// XGBoost-style gradient-boosted-tree probe across the universe. For each coin it
/// trains a from-scratch histogram GBRT walk-forward and reports the out-of-sample
/// Information Coefficient of its predictions, next to a **shuffled-target** run
/// (circular shift → same data, no real relationship) that is the noise floor. If
/// the tree's real OOS IC is not consistently above the shuffled IC — across many
/// coins — then a nonlinear model finds no more usable signal than the linear
/// screen did, and the "just use a bigger model" hope is closed off honestly.
fn run_xgb(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use epochalquant::research::gbrt::GbrtParams;

    let horizon = overrides.horizon.unwrap_or(288).max(1); // 24h at 5m by default
    let folds = 5usize;
    let max_rows = 40_000usize; // cap per coin so 36× walk-forward stays tractable
    let params = GbrtParams {
        n_trees: overrides.epochs.unwrap_or(80).max(1),
        ..GbrtParams::default()
    };

    println!(
        "=== XGBOOST-STYLE GBRT probe [horizon={horizon} bars] — nonlinear OOS signal search ===\n  \
         trees={}, depth={}, {folds}-fold expanding WF, FULL axis stack: price + funding + OFI + OI + basis + liq + macro/cross-asset\n  \
         real_IC = out-of-sample Spearman(pred, fwd_ret); shuf_IC = same on a circular-shifted target (noise floor)\n",
        params.n_trees, params.max_depth
    );
    println!(
        "  {:<8} {:>8} {:>8} {:>8} {:>8} {:>7}",
        "coin", "real_IC", "shuf_IC", "sign_st", "dir_acc", "n_oos"
    );

    let mut names_ref: Vec<String> = Vec::new();
    let mut imp_sum: Vec<f64> = Vec::new();
    let mut real_ics: Vec<f64> = Vec::new();
    let mut shuf_ics: Vec<f64> = Vec::new();
    let mut dir_accs: Vec<f64> = Vec::new();
    let mut n_coins = 0usize;

    for config in configs {
        let (names, mut x, mut y) = match xgb_dataset(config, horizon) {
            Ok(v) => v,
            Err(_) => continue,
        };
        // Keep the most recent rows so the per-coin walk-forward stays affordable.
        if x.len() > max_rows {
            let s = x.len() - max_rows;
            x = x[s..].to_vec();
            y = y[s..].to_vec();
        }
        if x.len() < 3_000 {
            continue;
        }
        if names_ref.is_empty() {
            names_ref = names.clone();
            imp_sum = vec![0.0; names.len()];
        }
        // Real target.
        let mut imp = vec![0.0_f64; names.len()];
        let (ic_real, stab, dir, noos) =
            xgb_wf_oos(&x, &y, folds, horizon, &params, Some(&mut imp));
        // Shuffled target: circular shift breaks the (row → forward-return) link
        // while preserving the target's own distribution/autocorrelation.
        let shift = y.len() / 2 + 37;
        let yshift: Vec<f64> = (0..y.len()).map(|i| y[(i + shift) % y.len()]).collect();
        let (ic_shuf, _, _, _) = xgb_wf_oos(&x, &yshift, folds, horizon, &params, None);

        if noos == 0 {
            continue;
        }
        n_coins += 1;
        real_ics.push(ic_real);
        shuf_ics.push(ic_shuf);
        dir_accs.push(dir);
        if imp_sum.len() == imp.len() {
            for (a, v) in imp_sum.iter_mut().zip(&imp) {
                *a += v;
            }
        }
        println!(
            "  {:<8} {:>+8.4} {:>+8.4} {:>7.0}% {:>7.1}% {:>7}",
            config.symbol.trim_end_matches("USDT"),
            ic_real,
            ic_shuf,
            stab * 100.0,
            dir * 100.0,
            noos,
        );
    }

    if n_coins == 0 {
        anyhow::bail!("no coins produced a usable dataset");
    }
    let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len().max(1) as f64;
    let real_pos = real_ics.iter().filter(|v| **v > 0.0).count();
    let beats_shuf = real_ics.iter().zip(&shuf_ics).filter(|(r, s)| *r > *s).count();
    println!(
        "\n  AGGREGATE over {n_coins} coins:\n  \
         mean real_IC {:+.4}   vs   mean shuf_IC {:+.4}   (real beats shuffled on {}/{} coins)\n  \
         real_IC positive on {}/{} coins   |   mean directional accuracy {:.1}%",
        mean(&real_ics),
        mean(&shuf_ics),
        beats_shuf,
        n_coins,
        real_pos,
        n_coins,
        100.0 * mean(&dir_accs),
    );

    // Feature importance (which inputs the trees leaned on), top 8.
    if !names_ref.is_empty() {
        let total: f64 = imp_sum.iter().sum();
        let mut ranked: Vec<(String, f64)> = names_ref
            .iter()
            .cloned()
            .zip(imp_sum.iter().map(|g| if total > 0.0 { g / total } else { 0.0 }))
            .collect();
        ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        print!("  feature importance (total split gain, top 8): ");
        for (name, share) in ranked.iter().take(8) {
            print!("{name} {:.0}%  ", share * 100.0);
        }
        println!();
    }
    println!(
        "\n  read: if mean real_IC ≈ mean shuf_IC and real barely beats shuffled across coins, a\n        \
         NONLINEAR tree finds no more tradeable signal than the linear screen — the 'bigger model'\n        \
         hope is closed. A real edge would show real_IC clearly > shuf_IC on a large MAJORITY of\n        \
         coins with directional accuracy convincingly above 50%. Feature importance is still useful\n        \
         even when IC≈0: it says which inputs the model *tried* to use (funding usually leads)."
    );
    Ok(())
}

fn run_ic(config: &HistoricalRunnerConfig, overrides: &Overrides, permtest: bool) -> Result<()> {
    use epochalquant::research::ic;
    use epochalquant::trading::ml;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;

    let feature_keys: Vec<String> = [
        "ema_short", "ema_long", "rsi", "macd_hist", "bollinger_pct", "vwap", "atr", "momentum",
        "roc", "adx", "return", "volume", "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();

    let ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    // Forward-return horizon in bars. Direction is the thing we're failing to
    // predict, so the IC target is the *signed* forward return at this horizon.
    let horizon = overrides.horizon.unwrap_or(12).max(1);

    let candles: Vec<ml::MlCandleInput> = klines
        .iter()
        .map(|k| ml::MlCandleInput::from_ohlcv(k.open, k.high, k.low, k.close, k.volume))
        .collect();

    let (features, fwd_ret, kept_idx) = ml::build_dataset_from_candles_indexed(
        &candles,
        &bot,
        &indicator_cfg,
        &feature_keys,
        horizon,
        label_clip,
    );
    let n = features.len();
    if n < 500 {
        return Err(anyhow::anyhow!("insufficient samples ({n} < 500)"));
    }

    // Timestamp of the bar each retained sample anchors on — the join key for
    // any external time-series (here: funding settlements).
    let times_ms: Vec<i64> = kept_idx.iter().map(|&i| klines[i].open_time).collect();

    // Candidate columns: price indicators first…
    let mut columns: Vec<(String, Vec<f64>)> = feature_keys
        .iter()
        .enumerate()
        .map(|(j, key)| (key.clone(), features.iter().map(|row| row[j]).collect()))
        .collect();

    // …then every external axis through the unified data layer: one attach
    // call replaces the per-source ad-hoc joins that used to live here
    // (funding, taker-flow, open interest, spot–perp basis, FRED macro), and
    // adds the liquidation tape where the collector has captured it.
    // Best-effort: a missing file just drops those columns and screens the
    // rest. Alignment params come from FeatureSpec::effective_params — the
    // exact values the live engine uses (train/live parity).
    //
    // Interpretation caveats that still apply: Bybit OI only reaches back ~6
    // months unless `oi_backfill` refreshed it, so OI is typically defined on
    // only the final fold(s) — read the coverage lines before trusting an OI
    // IC. Macro is meaningful only at a DAILY timeframe (`--timeframe 1d
    // --horizon 1`); at 1h it's a piecewise-constant step.
    use epochalquant::data::{self as dl, FeatureSpec, SeriesKind};
    use rust_decimal::prelude::ToPrimitive as _;
    let spot_close: Vec<f64> = kept_idx
        .iter()
        .map(|&i| klines[i].close.to_f64().unwrap_or(0.0))
        .collect();
    let ctx = dl::FrameContext {
        registry: dl::DataRegistry::new(config.data_dir.clone()),
        symbol: config.symbol.clone(),
        base_timeframe_dir: config
            .data_timeframe
            .clone()
            .unwrap_or_else(|| config.timeframe.clone()),
        timeframe: config.timeframe.clone(),
    };
    let mut specs: Vec<FeatureSpec> = vec![
        FeatureSpec::new(SeriesKind::Funding),
        FeatureSpec::new(SeriesKind::TakerFlow),
        FeatureSpec::new(SeriesKind::OpenInterest),
        FeatureSpec::new(SeriesKind::Basis),
        FeatureSpec::new(SeriesKind::Liquidations),
    ];
    for series in [
        "SP500", "NASDAQCOM", "VIXCLS", "DTWEXBGS", "DGS10", "DGS2", "FNG", "SSUPPLY",
        "DVOL_BTC", "DVOL_ETH", // Deribit implied-vol index (crypto VIX, options-implied)
    ] {
        specs.push(FeatureSpec {
            dataset: Some(series.to_string()),
            ..FeatureSpec::new(SeriesKind::Macro)
        });
    }
    let (ext_columns, mut data_notes) =
        dl::attach_columns_disk(&ctx, &times_ms, Some(&spot_close), &specs, false)?;
    let mut have_funding = ext_columns.iter().any(|(name, _)| name == "funding");
    columns.extend(ext_columns);

    // Live funding fallback (~1000-event tail) when there is no on-disk CSV —
    // through the same pure column builder, so the numbers stay comparable.
    if !have_funding {
        if let Ok(points) = fetch_funding_blocking(&config.symbol) {
            if !points.is_empty() {
                if let Ok(cols) = dl::columns_for_spec(
                    &FeatureSpec::new(SeriesKind::Funding),
                    &times_ms,
                    ctx.bar_ms(),
                    Some(&spot_close),
                    &dl::SeriesData::Funding(points),
                ) {
                    data_notes
                        .push("funding: using live binance ~1000-event tail (no CSV)".to_string());
                    columns.extend(cols);
                    have_funding = true;
                }
            }
        }
    }
    if !have_funding {
        data_notes.push("funding: unavailable — price features only".to_string());
    }

    // Coinbase premium (US institutional demand): coinbase_close / binance_close − 1
    // per day, from past_data/macro/CB_{BASE}.csv. Same-day closes (both ~00:00 UTC),
    // known at the anchor bar → causal vs the forward return. Meaningful at 1d.
    {
        use chrono::{DateTime, Utc};
        let base = config.symbol.trim_end_matches("USDT");
        let path = std::path::Path::new(&config.data_dir)
            .join("macro")
            .join(format!("CB_{base}.csv"));
        if let Ok(text) = std::fs::read_to_string(&path) {
            let mut cb: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
            for line in text.lines() {
                let mut c = line.split(',');
                if let (Some(d), Some(v)) = (c.next(), c.next()) {
                    if let Ok(val) = v.trim().parse::<f64>() {
                        cb.insert(d.trim().to_string(), val);
                    }
                }
            }
            let mut prem = vec![f64::NAN; n];
            for i in 0..n {
                if let Some(ds) = DateTime::<Utc>::from_timestamp_millis(times_ms[i])
                    .map(|d| d.format("%Y-%m-%d").to_string())
                {
                    if let (Some(&cbc), sc) = (cb.get(&ds), spot_close[i]) {
                        if sc > 0.0 {
                            prem[i] = cbc / sc - 1.0;
                        }
                    }
                }
            }
            let mut prem_z = vec![f64::NAN; n];
            for i in 0..n {
                let lo = (i + 1).saturating_sub(60);
                let w: Vec<f64> = prem[lo..=i].iter().copied().filter(|x| x.is_finite()).collect();
                if w.len() >= 2 && prem[i].is_finite() {
                    let m = w.iter().sum::<f64>() / w.len() as f64;
                    let var = w.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / (w.len() as f64 - 1.0);
                    let sd = var.sqrt();
                    prem_z[i] = if sd > 0.0 { (prem[i] - m) / sd } else { 0.0 };
                }
            }
            let defined = prem.iter().filter(|x| x.is_finite()).count();
            columns.push(("cbp".to_string(), prem));
            columns.push(("cbp_z".to_string(), prem_z));
            data_notes.push(format!("coinbase premium: defined on {defined}/{n} samples"));
        }
    }

    let n_ext = columns.len() - feature_keys.len();

    let folds = ic::equal_folds(n, 8);
    let min_per_fold = 30;

    println!(
        "=== {} {} Information Coefficient (Spearman vs signed forward return, horizon={horizon} bars) ===",
        config.symbol, config.timeframe
    );
    println!("  samples={n}, walk-forward folds={}", folds.len());
    println!("  external columns via unified data layer ({n_ext}):");
    for (name, col) in columns.iter().skip(feature_keys.len()) {
        let defined = col.iter().filter(|x| x.is_finite()).count();
        println!("    {name}: defined on {defined}/{n} samples");
    }
    for note in &data_notes {
        println!("  note: {note}");
    }

    // Number of circular-shift permutations per feature. 500 gives a p-value
    // resolution of ~0.002 (1/501), which is plenty to separate "noise" from
    // "real" without making the screen slow.
    const N_PERMS: usize = 500;

    if permtest {
        println!(
            "  permutation test ON: {N_PERMS} circular shifts/feature, null preserves target autocorrelation"
        );
        println!(
            "  {:<13} {:>9} {:>9} {:>8} {:>9} {:>7}  verdict",
            "feature", "mean_IC", "null_p95", "p_value", "sign_st", "t_stat"
        );
    } else {
        println!(
            "  {:<13} {:>9} {:>8} {:>7} {:>9} {:>8}  verdict",
            "feature", "mean_IC", "IC_std", "IR", "sign_st", "t_stat"
        );
    }

    // Compute IC (and, when requested, the permutation p-value) per feature. The
    // permutation seed is derived from the feature index so each column gets an
    // independent-but-reproducible null.
    let mut rows: Vec<(String, ic::IcSummary, Option<ic::PermIc>)> = columns
        .into_iter()
        .enumerate()
        .map(|(j, (name, col))| {
            let s = ic::rolling_ic(&col, &fwd_ret, &folds, min_per_fold);
            let p = if permtest {
                Some(ic::permutation_ic(
                    &col,
                    &fwd_ret,
                    &folds,
                    min_per_fold,
                    N_PERMS,
                    0x5EED_0000 ^ j as u64,
                ))
            } else {
                None
            };
            (name, s, p)
        })
        .collect();
    // Rank by stable strength: |mean IC| weighted by how often the sign held.
    rows.sort_by(|a, b| {
        let ka = a.1.mean_ic.abs() * a.1.sign_stability;
        let kb = b.1.mean_ic.abs() * b.1.sign_stability;
        kb.partial_cmp(&ka).unwrap_or(std::cmp::Ordering::Equal)
    });

    for (name, s, perm) in &rows {
        if s.n_folds == 0 {
            println!("  {name:<13} {:>9}  (no usable folds)", "n/a");
            continue;
        }
        if let Some(p) = perm {
            println!(
                "  {name:<13} {:>+9.4} {:>9.4} {:>8.3} {:>8.0}% {:>+7.2}  {}",
                s.mean_ic,
                p.null_p95_abs,
                p.p_value,
                s.sign_stability * 100.0,
                s.t_stat,
                perm_verdict(name, s, p),
            );
        } else {
            println!(
                "  {name:<13} {:>+9.4} {:>8.4} {:>+7.2} {:>8.0}% {:>+8.2}  {}",
                s.mean_ic,
                s.std_ic,
                s.ir,
                s.sign_stability * 100.0,
                s.t_stat,
                ic_verdict(name, s),
            );
        }
    }
    if permtest {
        println!(
            "  read: p_value = chance pure noise (autocorrelation-preserving) matches this |IC|.\n  \
             p>0.10 = indistinguishable from noise (kill it); p<0.05 = survives the floor,\n        \
             worth modelling; null_p95 is the noise CEILING — |mean_IC| under it is luck.\n        \
             Level features (price/ema/vwap) can clear the floor on a trend artifact alone,\n        \
             so a low p there still isn't a tradeable edge — cross-check the 'level?' flag.\n"
        );
    } else {
        println!(
            "  read: |mean_IC|<~0.02 with an unstable sign = no usable edge (the expected\n        \
             outcome for most price indicators); a STABLE row is worth modelling.\n  \
             NB: raw price-level features (price/ema_short/ema_long/vwap) are non-stationary,\n        \
             so a big IC there is usually a trend artifact (price drifted one way over the\n        \
             sample), NOT a tradeable edge — flagged 'level?' and never called STABLE.\n  \
             TIP: re-run with --permtest to get a hard p-value floor for each feature.\n"
        );
    }
    Ok(())
}

/// Raw price-scale features whose level wanders with the market. Their IC mostly
/// reflects the sample's net drift (price ranks high near a top that later
/// falls), so it survives walk-forward folds without being a usable signal.
fn is_level_feature(name: &str) -> bool {
    matches!(name, "price" | "ema_short" | "ema_long" | "vwap")
}

/// Walk-forward ridge model combining funding_z with the price-reversion
/// features. For each fold (train = everything before it, test = the fold), we
/// standardize on the train slice only, fit a ridge regression to the forward
/// return, predict the test slice, and measure (a) the out-of-sample IC of the
/// model's prediction vs the best single input feature, and (b) the net-of-cost
/// P&L of trading the prediction's sign on non-overlapping `horizon`-bar holds.
/// This is the "does combining independent axes beat one feature, and does it
/// make money?" gate that comes after the IC screen flags a candidate.
fn run_fmodel(config: &HistoricalRunnerConfig, overrides: &Overrides) -> Result<()> {
    use epochalquant::research::ic;
    use epochalquant::trading::ml;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;

    // Same price feature universe the IC screen uses, so column indices line up.
    let feature_keys: Vec<String> = [
        "ema_short", "ema_long", "rsi", "macd_hist", "bollinger_pct", "vwap", "atr", "momentum",
        "roc", "adx", "return", "volume", "volume_osc",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    // The model inputs: funding_z (the new non-price axis) + the two stable
    // price-reversion features. Kept deliberately small — a 3-feature linear
    // model is the honest tool for a |IC|~0.05 signal; more features just overfit.
    let model_price_keys = ["bollinger_pct", "momentum"];

    let ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    let horizon = overrides.horizon.unwrap_or(288).max(1); // 24h at 5m by default

    let candles: Vec<ml::MlCandleInput> = klines
        .iter()
        .map(|k| ml::MlCandleInput::from_ohlcv(k.open, k.high, k.low, k.close, k.volume))
        .collect();
    let (features, fwd_ret, kept_idx) = ml::build_dataset_from_candles_indexed(
        &candles,
        &bot,
        &indicator_cfg,
        &feature_keys,
        horizon,
        label_clip,
    );
    let n = features.len();
    if n < 2000 {
        return Err(anyhow::anyhow!("insufficient samples ({n} < 2000)"));
    }
    let times_ms: Vec<i64> = kept_idx.iter().map(|&i| klines[i].open_time).collect();

    // Funding z-score, joined causally (prefer full on-disk history).
    let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
        &config.data_dir,
        &config.symbol,
    ) {
        Ok(p) if !p.is_empty() => Ok(p),
        _ => fetch_funding_blocking(&config.symbol),
    };
    let points = match funding {
        Ok(p) if !p.is_empty() => p,
        _ => return Err(anyhow::anyhow!("no funding history — funding model needs it")),
    };
    let ff = ic::align_funding(&times_ms, &points, 30, 8);

    // Assemble the model matrix: [funding_z, <price keys>], dropping any row with
    // a non-finite entry (funding_z is NaN before the first settlement).
    let price_idx: Vec<usize> = model_price_keys
        .iter()
        .map(|k| feature_keys.iter().position(|f| f == k).expect("known key"))
        .collect();
    let n_feat = 1 + price_idx.len();
    let mut x: Vec<Vec<f64>> = Vec::with_capacity(n);
    let mut y: Vec<f64> = Vec::with_capacity(n);
    let mut fz_col: Vec<f64> = Vec::with_capacity(n);
    for i in 0..n {
        let mut row = Vec::with_capacity(n_feat);
        row.push(ff.zscore[i]);
        for &j in &price_idx {
            row.push(features[i][j]);
        }
        let target = fwd_ret[i];
        if row.iter().all(|v| v.is_finite()) && target.is_finite() {
            fz_col.push(row[0]);
            x.push(row);
            y.push(target);
        }
    }
    let m = x.len();
    if m < 2000 {
        return Err(anyhow::anyhow!("too few funding-defined rows ({m})"));
    }

    // Cost per round trip (enter+exit) for a perp taker, in return units. 5 bps
    // one-way → 10 bps round trip. Each non-overlapping hold is one round trip.
    let one_way_cost = 0.0005;
    let round_trip = 2.0 * one_way_cost;

    let folds = ic::equal_folds(m, 8);
    println!(
        "=== {} {} funding ridge model (WF, horizon={horizon} bars ≈ {}h) ===",
        config.symbol,
        config.timeframe,
        horizon * 5 / 60
    );
    println!(
        "  features: [funding_z, {}]  | rows={m}, folds={}",
        model_price_keys.join(", "),
        folds.len()
    );
    println!(
        "  {:>4} {:>9} {:>9} {:>10} {:>9} {:>9}",
        "fold", "model_IC", "fundz_IC", "combo_gain", "net_ret", "trades"
    );

    let mut model_ics = Vec::new();
    let mut fundz_ics = Vec::new();
    let mut all_net: Vec<f64> = Vec::new(); // per-trade net returns pooled across folds
    // Walk-forward: train on everything strictly before the fold, test on it.
    for (fi, &(lo, hi)) in folds.iter().enumerate() {
        if lo < 500 {
            // Fold 0 (and any tiny prefix) has too little train data; skip.
            println!("  {fi:>4}  (skipped — train prefix too small)");
            continue;
        }
        // Standardize features on the train prefix [0, lo) only.
        let (mut mean, mut std) = (vec![0.0; n_feat], vec![0.0; n_feat]);
        for j in 0..n_feat {
            let col: Vec<f64> = (0..lo).map(|i| x[i][j]).collect();
            mean[j] = col.iter().sum::<f64>() / lo as f64;
            let var = col.iter().map(|v| (v - mean[j]).powi(2)).sum::<f64>() / lo as f64;
            std[j] = var.sqrt().max(1e-12);
        }
        let z = |row: &[f64]| -> Vec<f64> {
            (0..n_feat).map(|j| (row[j] - mean[j]) / std[j]).collect()
        };
        // Ridge fit on the train prefix.
        let train_x: Vec<Vec<f64>> = (0..lo).map(|i| z(&x[i])).collect();
        let train_y: Vec<f64> = y[..lo].to_vec();
        let beta = ridge_fit(&train_x, &train_y, 1.0);
        // Predict the test fold.
        let pred: Vec<f64> = (lo..hi).map(|i| predict_linear(&beta, &z(&x[i]))).collect();
        let test_y: Vec<f64> = y[lo..hi].to_vec();
        let test_fz: Vec<f64> = fz_col[lo..hi].to_vec();
        let model_ic = ic::spearman(&pred, &test_y);
        let fundz_ic = ic::spearman(&test_fz, &test_y);
        model_ics.push(model_ic);
        fundz_ics.push(fundz_ic);

        // Non-overlapping trades inside the test fold: step `horizon` bars, take
        // the position implied by the prediction's sign, realize that bar's
        // forward return, charge a round trip.
        let mut fold_net: Vec<f64> = Vec::new();
        let mut i = 0usize;
        while i < pred.len() {
            let dir = pred[i].signum();
            if dir != 0.0 {
                fold_net.push(dir * test_y[i] - round_trip);
            }
            i += horizon;
        }
        let net_sum: f64 = fold_net.iter().sum();
        println!(
            "  {fi:>4} {:>+9.4} {:>+9.4} {:>+10.4} {:>+8.2}% {:>9}",
            model_ic,
            fundz_ic,
            model_ic.abs() - fundz_ic.abs(),
            net_sum * 100.0,
            fold_net.len()
        );
        all_net.extend(fold_net);
    }

    let mean_model = mean(&model_ics);
    let mean_fundz = mean(&fundz_ics);
    let trades = all_net.len();
    let gross_per: Vec<f64> = all_net.iter().map(|v| v + round_trip).collect();
    let net_mean = if trades > 0 { mean(&all_net) } else { 0.0 };
    let net_sd = if trades > 1 { stdev(&all_net) } else { 0.0 };
    // Annualize the per-trade Sharpe: trades are `horizon`-bar holds.
    let trades_per_year = (365.0 * 24.0 * 60.0) / (horizon as f64 * 5.0);
    let sharpe = if net_sd > 0.0 {
        (net_mean / net_sd) * trades_per_year.sqrt()
    } else {
        0.0
    };
    let wins = all_net.iter().filter(|v| **v > 0.0).count();
    println!("  ----");
    println!(
        "  mean model_IC={mean_model:+.4}  mean funding_z_IC={mean_fundz:+.4}  combine gain={:+.4}",
        mean_model.abs() - mean_fundz.abs()
    );
    println!(
        "  trades={trades}  win_rate={:.1}%  gross/trade={:+.4}%  net/trade={:+.4}%  net Sharpe≈{sharpe:.2}",
        if trades > 0 { 100.0 * wins as f64 / trades as f64 } else { 0.0 },
        100.0 * mean(&gross_per),
        100.0 * net_mean,
    );
    let _ = (net_mean, sharpe); // (kept for reference; the gated sweep below is the decisive test)

    // ---- Conviction-gated turnover / cost sweep ----------------------------
    // The deployable signal is the pure contrarian rule "fade funding": trade
    // direction = -sign(funding_z), conviction = |funding_z|. We gate on
    // conviction so only the extreme tails trade — fewer, higher-conviction
    // holds amortize the fee over bigger moves. The gate threshold for each fold
    // is taken from the TRAIN prefix's |funding_z| distribution (no look-ahead),
    // then applied to the test fold. We report gross/trade and the breakeven
    // round-trip cost, plus net at a maker (4 bps) and taker (10 bps) round trip,
    // so the answer holds whatever the real fee tier turns out to be.
    println!("\n  -- conviction-gated 'fade funding' sweep (signal = -funding_z) --");
    println!(
        "  {:>8} {:>7} {:>10} {:>7} {:>8} {:>9} {:>9} {:>9}",
        "gate", "trades", "gross/trd", "t_stat", "net_Shrp", "folds+", "net@4bps", "net@10bps"
    );
    let maker_rt = 0.0004; // 2 bps one-way → 4 bps round trip
    let taker_rt = 0.0010; // 5 bps one-way → 10 bps round trip
    let gates: [(f64, &str); 4] = [(0.0, "all"), (0.50, "top50%"), (0.75, "top25%"), (0.90, "top10%")];
    let trades_per_year = (365.0 * 24.0 * 60.0) / (horizon as f64 * 5.0);
    // A gate only counts as deployable if its edge is statistically real
    // (|t|≥2), sign-stable across folds (≥75% positive), AND clears the cost.
    let mut best_real_breakeven = 0.0_f64;
    for (q, label) in gates {
        let mut gross: Vec<f64> = Vec::new(); // pooled per-trade gross returns
        let mut fold_means: Vec<f64> = Vec::new(); // per-fold mean (sign stability)
        for &(lo, hi) in folds.iter() {
            if lo < 500 {
                continue;
            }
            // |funding_z| gate threshold from the train prefix only (no look-ahead).
            let mut train_abs: Vec<f64> = (0..lo).map(|i| fz_col[i].abs()).collect();
            train_abs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let thresh = quantile(&train_abs, q);
            let mut fold: Vec<f64> = Vec::new();
            let mut i = lo;
            while i < hi {
                let fz = fz_col[i];
                if fz.abs() >= thresh && fz != 0.0 {
                    fold.push(-fz.signum() * y[i]); // fade: short crowded longs
                }
                i += horizon;
            }
            if !fold.is_empty() {
                fold_means.push(mean(&fold));
                gross.extend(fold);
            }
        }
        if gross.len() < 30 {
            println!("  {label:>8} {:>7}   (too few trades)", gross.len());
            continue;
        }
        let g_mean = mean(&gross);
        let g_sd = stdev(&gross);
        let t_stat = if g_sd > 0.0 {
            g_mean / (g_sd / (gross.len() as f64).sqrt())
        } else {
            0.0
        };
        // Net Sharpe at the taker cost (the conservative figure).
        let net_sd = g_sd; // cost is a constant shift, doesn't change SD
        let net_sharpe = if net_sd > 0.0 {
            ((g_mean - taker_rt) / net_sd) * trades_per_year.sqrt()
        } else {
            0.0
        };
        let folds_pos = fold_means.iter().filter(|m| **m > 0.0).count();
        let sign_stab = folds_pos as f64 / fold_means.len().max(1) as f64;
        let is_real = t_stat.abs() >= 2.0 && sign_stab >= 0.75;
        if is_real && g_mean > best_real_breakeven {
            best_real_breakeven = g_mean;
        }
        println!(
            "  {label:>8} {:>7} {:>+9.4}% {:>+7.2} {:>8.2} {:>6}/{:<2} {:>+8.4}% {:>+8.4}%{}",
            gross.len(),
            100.0 * g_mean,
            t_stat,
            net_sharpe,
            folds_pos,
            fold_means.len(),
            100.0 * (g_mean - maker_rt),
            100.0 * (g_mean - taker_rt),
            if is_real { "  <-- real" } else { "" },
        );
    }
    println!(
        "  read: a gate is real only if |t_stat|≥2 AND folds+ ≥75% — a big gross/trade on a\n        \
         handful of trades with a low t-stat is just 24h return noise, not an edge."
    );

    let verdict = if best_real_breakeven >= taker_rt {
        "WORTH PURSUING — a statistically real gate (|t|≥2, sign-stable) clears a 10 bps taker round trip"
    } else if best_real_breakeven >= maker_rt {
        "MAKER-ONLY — a real gate clears ~4 bps maker but not taker; viable only with limit fills"
    } else if best_real_breakeven > 0.0 {
        "SUB-COST — real edge exists but below even maker fees; not deployable as a fee-paying strategy"
    } else {
        "NOT ROBUST — gross numbers may look positive but no gate is both significant (|t|≥2) and sign-stable"
    };
    println!("  -> verdict: {verdict}\n");
    Ok(())
}

/// Holding-time sweep for the deployable "fade funding" rule (signal =
/// −sign(funding_z)). For each holding horizon and each conviction gate it walks
/// the history fold-by-fold and reports the per-trade gross edge plus net at a
/// realistic maker (4 bps) and taker (10 bps) round trip. Answers the question
/// `--fmodel` can't at a single horizon: **does holding longer let the edge clear
/// real fees?** The rule needs no indicator features and no model — just funding
/// z-score and the forward return — so it's cheap enough to sweep many horizons.
///
/// Honesty notes baked in: the gate threshold each fold comes from the TRAIN
/// prefix's `|funding_z|` only (no look-ahead); a config counts as "real" only if
/// its edge is significant (|t|≥2) AND sign-stable across folds (≥75% positive);
/// net Sharpe is annualised by the ACTUAL trade cadence (so conviction gating's
/// idle time lowers it honestly, rather than assuming back-to-back holds); and
/// the maker figure assumes your limit order actually fills, which for a patient
/// multi-day entry is plausible but not guaranteed.
fn run_fsweep(config: &HistoricalRunnerConfig, _overrides: &Overrides) -> Result<()> {
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    let klines = load_klines_from_runner_config(config)?;
    let n = klines.len();
    if n < 20_000 {
        return Err(anyhow::anyhow!("need more candles for a horizon sweep ({n})"));
    }
    let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
    let times_ms: Vec<i64> = klines.iter().map(|k| k.open_time).collect();

    // Funding z-score on every candle (prefer the full on-disk history).
    let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
        &config.data_dir,
        &config.symbol,
    ) {
        Ok(p) if !p.is_empty() => Ok(p),
        _ => fetch_funding_blocking(&config.symbol),
    };
    let points = match funding {
        Ok(p) if !p.is_empty() => p,
        _ => return Err(anyhow::anyhow!("no funding history — sweep needs it")),
    };
    let fz = ic::align_funding(&times_ms, &points, 30, 8).zscore;

    let bar_min = infer_bar_minutes(&config.timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let maker_rt = 0.0004; // 2 bps one-way → 4 bps round trip (assumes limit fill)
    let taker_rt = 0.0010; // 5 bps one-way → 10 bps round trip
    // Holding horizons in bars: 12h, 24h, 48h, 4d, 7d (at this timeframe).
    let hold_minutes = [720.0, 1440.0, 2880.0, 5760.0, 10080.0];
    let gates: [(f64, &str); 4] = [(0.0, "all"), (0.50, "top50"), (0.75, "top25"), (0.90, "top10")];

    println!(
        "=== {} {} 'fade funding' holding-time × conviction sweep ===",
        config.symbol, config.timeframe
    );
    println!("  signal = -sign(funding_z); maker=4bps taker=10bps round trip; folds=8");
    println!(
        "  {:>5} {:>6} {:>7} {:>10} {:>7} {:>9} {:>9} {:>9}",
        "hold", "gate", "trades", "gross/trd", "t_stat", "net@4bps", "net@10bps", "netShrp10"
    );

    let mut best: Option<(String, f64)> = None; // (label, breakeven gross) among "real" rows
    for &hm in &hold_minutes {
        let h = (hm / bar_min).round() as usize; // horizon in bars
        if h == 0 || n <= h + 5_000 {
            continue;
        }
        let hold_label = fmt_hold(hm);

        // Candle index universe for this horizon: a sample exists at i when its
        // funding_z is known and the +h-bar forward return is in range.
        let last = n - h;
        let folds = ic::equal_folds(n, 8);

        for (q, glabel) in gates {
            let mut gross: Vec<f64> = Vec::new(); // pooled per-trade gross returns
            let mut fold_means: Vec<f64> = Vec::new();
            let mut test_bars_used = 0usize; // for honest annualisation
            for &(lo, hi) in folds.iter() {
                if lo < 5_000 {
                    continue; // need a real train prefix
                }
                // Gate threshold from the train prefix's |funding_z| (no look-ahead).
                let mut train_abs: Vec<f64> = (0..lo)
                    .filter(|&i| fz[i].is_finite())
                    .map(|i| fz[i].abs())
                    .collect();
                if train_abs.len() < 100 {
                    continue;
                }
                train_abs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let thresh = quantile(&train_abs, q);

                let mut fold: Vec<f64> = Vec::new();
                let test_hi = hi.min(last);
                let mut i = lo;
                while i < test_hi {
                    let z = fz[i];
                    if z.is_finite() && z.abs() >= thresh && z != 0.0 {
                        let c0 = close[i];
                        let c1 = close[i + h];
                        if c0 > 0.0 && c1 > 0.0 {
                            let r = c1 / c0 - 1.0;
                            fold.push(-z.signum() * r); // fade crowded side
                        }
                    }
                    i += h; // non-overlapping holds
                }
                if hi.min(last) > lo {
                    test_bars_used += hi.min(last) - lo;
                }
                if !fold.is_empty() {
                    fold_means.push(mean(&fold));
                    gross.extend(fold);
                }
            }
            if gross.len() < 30 {
                println!("  {hold_label:>5} {glabel:>6} {:>7}   (too few trades)", gross.len());
                continue;
            }
            let g_mean = mean(&gross);
            let g_sd = stdev(&gross);
            let t_stat = if g_sd > 0.0 { g_mean / (g_sd / (gross.len() as f64).sqrt()) } else { 0.0 };
            // Honest annualisation: trades actually taken per year of test time.
            let test_years = (test_bars_used as f64 * bar_min) / minutes_per_year;
            let trades_per_year = if test_years > 0.0 { gross.len() as f64 / test_years } else { 0.0 };
            let net_sharpe = if g_sd > 0.0 {
                ((g_mean - taker_rt) / g_sd) * trades_per_year.sqrt()
            } else {
                0.0
            };
            let folds_pos = fold_means.iter().filter(|m| **m > 0.0).count();
            let sign_stab = folds_pos as f64 / fold_means.len().max(1) as f64;
            let is_real = t_stat.abs() >= 2.0 && sign_stab >= 0.75;
            if is_real {
                if let Some((_, b)) = &best {
                    if g_mean > *b {
                        best = Some((format!("{hold_label} {glabel}"), g_mean));
                    }
                } else {
                    best = Some((format!("{hold_label} {glabel}"), g_mean));
                }
            }
            println!(
                "  {hold_label:>5} {glabel:>6} {:>7} {:>+9.4}% {:>+7.2} {:>+8.4}% {:>+8.4}% {:>9.2}{}",
                gross.len(),
                100.0 * g_mean,
                t_stat,
                100.0 * (g_mean - maker_rt),
                100.0 * (g_mean - taker_rt),
                net_sharpe,
                if is_real { "  <-- real" } else { "" },
            );
        }
    }

    let verdict = match &best {
        Some((label, b)) if *b >= taker_rt => format!(
            "WORTH PURSUING on taker — best real config '{label}' clears a 10 bps round trip ({:+.4}%/trade gross)",
            100.0 * b
        ),
        Some((label, b)) if *b >= maker_rt => format!(
            "MAKER-ONLY — best real config '{label}' clears ~4 bps maker but not taker; needs limit fills"
        ),
        Some((label, b)) => format!(
            "SUB-COST — best real config '{label}' is gross-positive ({:+.4}%/trade) but below even maker fees",
            100.0 * b
        ),
        None => "NOT ROBUST — no horizon/gate is both significant (|t|≥2) and sign-stable".to_string(),
    };
    println!("  -> verdict: {verdict}\n");
    Ok(())
}

/// Pool the given symbols into one fade-funding book at a single holding horizon
/// and report combined significance per conviction gate. Reuses run_fsweep's
/// exact no-look-ahead trade logic (close-to-close, non-overlapping holds, gate
/// threshold from the train prefix), but concatenates trades across symbols into
/// one significance test. See the `--fpool` flag comment for rationale.
fn run_fpool(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    if configs.is_empty() {
        return Err(anyhow::anyhow!("no symbols to pool"));
    }
    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let maker_rt = 0.0004;
    let taker_rt = 0.0010;
    // Holding horizon in bars: default 1d (the robust middle ground where both
    // majors were significant in --fsweep), overridable with --horizon.
    let h = overrides
        .horizon
        .unwrap_or((1440.0 / bar_min).round() as usize)
        .max(1);
    let gates: [(f64, &str); 4] = [(0.0, "all"), (0.50, "top50"), (0.75, "top25"), (0.90, "top10")];

    // pooled[gate][fold] = trades, accumulated across symbols (folds are
    // index-aligned, and all majors share the same 2022–2026 calendar).
    let mut pooled: Vec<Vec<Vec<f64>>> = vec![Vec::new(); gates.len()];
    let mut used: Vec<String> = Vec::new();
    let mut test_bars_total = 0usize;

    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > h + 5_000 => k,
            _ => {
                println!("  {} skipped (insufficient candles)", config.symbol);
                continue;
            }
        };
        let n = klines.len();
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times_ms: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => Ok(p),
            _ => fetch_funding_blocking(&config.symbol),
        };
        let points = match funding {
            Ok(p) if !p.is_empty() => p,
            _ => {
                println!("  {} skipped (no funding history)", config.symbol);
                continue;
            }
        };
        let fz = ic::align_funding(&times_ms, &points, 30, 8).zscore;
        let last = n - h;
        let folds = ic::equal_folds(n, 8);

        for (gi, (q, _)) in gates.iter().enumerate() {
            if pooled[gi].len() < folds.len() {
                pooled[gi].resize(folds.len(), Vec::new());
            }
            for (fi, &(lo, hi)) in folds.iter().enumerate() {
                if lo < 5_000 {
                    continue;
                }
                let mut train_abs: Vec<f64> =
                    (0..lo).filter(|&i| fz[i].is_finite()).map(|i| fz[i].abs()).collect();
                if train_abs.len() < 100 {
                    continue;
                }
                train_abs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let thresh = quantile(&train_abs, *q);
                let test_hi = hi.min(last);
                let mut i = lo;
                while i < test_hi {
                    let z = fz[i];
                    if z.is_finite() && z.abs() >= thresh && z != 0.0 {
                        let (c0, c1) = (close[i], close[i + h]);
                        if c0 > 0.0 && c1 > 0.0 {
                            pooled[gi][fi].push(-z.signum() * (c1 / c0 - 1.0));
                        }
                    }
                    i += h;
                }
            }
        }
        // Test bars (for annualisation): sum the post-train test spans once.
        for &(lo, hi) in &folds {
            if lo >= 5_000 {
                let th = hi.min(last);
                if th > lo {
                    test_bars_total += th - lo;
                }
            }
        }
        used.push(config.symbol.clone());
    }

    if used.is_empty() {
        return Err(anyhow::anyhow!("no symbols had usable funding data"));
    }

    println!(
        "=== POOLED fade-funding book [{}] hold={} ===",
        used.join("+"),
        fmt_hold(h as f64 * bar_min)
    );
    println!("  signal=-sign(funding_z); maker=4bps taker=10bps round trip; time-aligned WF folds");
    println!("  NOTE: major-coin 24h returns are correlated → pooling tightens significance more than it diversifies.");
    println!(
        "  {:>6} {:>7} {:>10} {:>7} {:>8} {:>9} {:>9} {:>9}",
        "gate", "trades", "gross/trd", "t_stat", "folds+", "net@4bps", "net@10bps", "netShrp10"
    );

    // Per-symbol calendar years (test_bars_total sums all symbols' spans).
    let test_years = (test_bars_total as f64 / used.len() as f64 * bar_min) / minutes_per_year;
    let mut best_real = 0.0_f64;
    for (gi, (_, glabel)) in gates.iter().enumerate() {
        let per_fold = &pooled[gi];
        let flat: Vec<f64> = per_fold.iter().flatten().cloned().collect();
        if flat.len() < 30 {
            println!("  {glabel:>6} {:>7}   (too few trades)", flat.len());
            continue;
        }
        let g_mean = mean(&flat);
        let g_sd = stdev(&flat);
        let t = if g_sd > 0.0 { g_mean / (g_sd / (flat.len() as f64).sqrt()) } else { 0.0 };
        let trades_per_year = if test_years > 0.0 { flat.len() as f64 / test_years } else { 0.0 };
        let net_sharpe =
            if g_sd > 0.0 { ((g_mean - taker_rt) / g_sd) * trades_per_year.sqrt() } else { 0.0 };
        let fold_means: Vec<f64> =
            per_fold.iter().filter(|f| !f.is_empty()).map(|f| mean(f)).collect();
        let folds_pos = fold_means.iter().filter(|m| **m > 0.0).count();
        let sign_stab = folds_pos as f64 / fold_means.len().max(1) as f64;
        let is_real = t.abs() >= 2.0 && sign_stab >= 0.75;
        if is_real && g_mean > best_real {
            best_real = g_mean;
        }
        println!(
            "  {glabel:>6} {:>7} {:>+9.4}% {:>+7.2} {:>6}/{:<2} {:>+8.4}% {:>+8.4}% {:>9.2}{}",
            flat.len(),
            100.0 * g_mean,
            t,
            folds_pos,
            fold_means.len(),
            100.0 * (g_mean - maker_rt),
            100.0 * (g_mean - taker_rt),
            net_sharpe,
            if is_real { "  <-- real" } else { "" },
        );
    }
    let verdict = if best_real >= taker_rt {
        "WORTH PURSUING — pooled book has a real gate clearing 10 bps taker"
    } else if best_real >= maker_rt {
        "MAKER-ONLY — pooled real gate clears ~4 bps maker but not taker"
    } else if best_real > 0.0 {
        "SUB-COST — pooled real edge is below maker fees"
    } else {
        "NOT ROBUST — no pooled gate is both significant (|t|≥2) and sign-stable"
    };
    println!("  -> verdict: {verdict}\n");
    Ok(())
}

/// Compound the deployable fade-funding book into an actual equity curve and
/// report total return / CAGR / max drawdown vs buy-and-hold. Equal-weight across
/// the given symbols, conviction-gated, fixed non-overlapping hold, net of taker
/// fees. Each symbol gets a fixed `1/N` sleeve every window; a sleeve sits in
/// cash (return 0) when its funding_z doesn't clear that fold's gate. 1x notional
/// — leverage scales both return and drawdown ~linearly. Same no-look-ahead
/// methodology as --fsweep/--fpool (per-fold train-prefix gate threshold).
fn run_fequity(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    if configs.is_empty() {
        return Err(anyhow::anyhow!("no symbols"));
    }
    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let taker_rt = 0.0010;
    let h = overrides
        .horizon
        .unwrap_or((1440.0 / bar_min).round() as usize)
        .max(1);

    // Load every symbol's close + funding_z, truncated to a common length so the
    // window indices and WF folds align across the book.
    let mut series: Vec<(String, Vec<f64>, Vec<f64>)> = Vec::new(); // (sym, close, fz)
    let mut ref_times: Vec<i64> = Vec::new(); // timestamps of the first loaded symbol
    let mut min_n = usize::MAX;
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > h + 5_000 => k,
            _ => {
                println!("  {} skipped (insufficient candles)", config.symbol);
                continue;
            }
        };
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times_ms: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => Ok(p),
            _ => fetch_funding_blocking(&config.symbol),
        };
        let points = match funding {
            Ok(p) if !p.is_empty() => p,
            _ => {
                println!("  {} skipped (no funding history)", config.symbol);
                continue;
            }
        };
        let fz = ic::align_funding(&times_ms, &points, 30, 8).zscore;
        if ref_times.is_empty() {
            ref_times = times_ms;
        }
        min_n = min_n.min(close.len());
        series.push((config.symbol.clone(), close, fz));
    }
    let a = series.len();
    if a == 0 {
        return Err(anyhow::anyhow!("no symbols had usable funding"));
    }
    let n = min_n;
    let last = n - h;
    let folds = ic::equal_folds(n, 8);
    let weight = 1.0 / a as f64;

    // Chronological list of entry windows in the OOS region + the fold each
    // belongs to (for the per-fold gate threshold).
    let mut windows: Vec<usize> = Vec::new();
    let mut win_fold: Vec<usize> = Vec::new();
    for (fi, &(lo, hi)) in folds.iter().enumerate() {
        if lo < 5_000 {
            continue;
        }
        let thi = hi.min(last);
        let mut i = lo;
        while i < thi {
            windows.push(i);
            win_fold.push(fi);
            i += h;
        }
    }
    if windows.len() < 30 {
        return Err(anyhow::anyhow!("too few OOS windows"));
    }
    let win_per_year = minutes_per_year / (h as f64 * bar_min);
    let years = windows.len() as f64 / win_per_year;

    println!(
        "=== fade-funding EQUITY [{}] hold={} | 1x notional, net of {}bps taker, equal-weight ===",
        series.iter().map(|s| s.0.clone()).collect::<Vec<_>>().join("+"),
        fmt_hold(h as f64 * bar_min),
        (taker_rt * 10000.0) as i64
    );
    println!(
        "  OOS: {:.1} years, {} windows; buy&hold over same span: {}",
        years,
        windows.len(),
        series
            .iter()
            .map(|(s, c, _)| format!("{s} {:+.0}%", 100.0 * (c[windows[windows.len() - 1] + h] / c[windows[0]] - 1.0)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!(
        "  {:>7} {:>8} {:>10} {:>9} {:>8} {:>8} {:>7}",
        "gate", "trades", "totalRet", "CAGR", "maxDD", "Sharpe", "expo%"
    );

    let gates: [(f64, &str); 4] = [(0.0, "all"), (0.50, "top50"), (0.75, "top25"), (0.90, "top10")];
    // Stash the per-window portfolio return stream for the gates we want a
    // per-year (bull-vs-bear) breakdown on.
    let mut focus: Vec<(&str, Vec<f64>)> = Vec::new();
    for (q, glabel) in gates {
        // Per-symbol, per-fold |funding_z| gate threshold from the train prefix.
        let mut thr: Vec<Vec<f64>> = vec![vec![f64::INFINITY; folds.len()]; a];
        for (ai, (_, _, fz)) in series.iter().enumerate() {
            for (fi, &(lo, _)) in folds.iter().enumerate() {
                if lo < 5_000 {
                    continue;
                }
                let mut tabs: Vec<f64> =
                    (0..lo).filter(|&i| fz[i].is_finite()).map(|i| fz[i].abs()).collect();
                if tabs.len() < 100 {
                    continue;
                }
                tabs.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                thr[ai][fi] = quantile(&tabs, q);
            }
        }
        // Per-window equal-weight portfolio return (a sleeve in cash earns 0).
        let mut port: Vec<f64> = Vec::with_capacity(windows.len());
        let mut trades = 0usize;
        let mut exposure_slots = 0usize;
        for (wi, &idx) in windows.iter().enumerate() {
            let fi = win_fold[wi];
            let mut r = 0.0;
            for (ai, (_, close, fz)) in series.iter().enumerate() {
                let z = fz[idx];
                let t = thr[ai][fi];
                if z.is_finite() && t.is_finite() && z.abs() >= t && z != 0.0 {
                    let (c0, c1) = (close[idx], close[idx + h]);
                    if c0 > 0.0 && c1 > 0.0 {
                        r += weight * (-z.signum() * (c1 / c0 - 1.0) - taker_rt);
                        trades += 1;
                        exposure_slots += 1;
                    }
                }
            }
            port.push(r);
        }
        // Compound + drawdown.
        let mut eq = 1.0_f64;
        let mut peak = 1.0_f64;
        let mut max_dd = 0.0_f64;
        for &x in &port {
            eq *= 1.0 + x;
            peak = peak.max(eq);
            if peak > 0.0 {
                max_dd = max_dd.max((peak - eq) / peak);
            }
        }
        let total_ret = eq - 1.0;
        let cagr = if years > 0.0 && eq > 0.0 { eq.powf(1.0 / years) - 1.0 } else { 0.0 };
        let sd = stdev(&port);
        let sharpe = if sd > 0.0 { (mean(&port) / sd) * win_per_year.sqrt() } else { 0.0 };
        let expo = 100.0 * exposure_slots as f64 / (windows.len() * a) as f64;
        println!(
            "  {glabel:>7} {trades:>8} {:>+9.1}% {:>+8.1}% {:>7.1}% {:>8.2} {:>6.0}%",
            100.0 * total_ret,
            100.0 * cagr,
            100.0 * max_dd,
            sharpe,
            expo,
        );
        if glabel == "top50" || glabel == "top25" {
            focus.push((glabel, port));
        }
    }
    println!(
        "  read: totalRet/CAGR are 1x-notional, cash-when-idle, taker fees. Leverage scales\n        \
         return AND max drawdown ~linearly. 'expo%' = fraction of sleeve-windows actually in a trade.\n        \
         Compare CAGR to buy&hold above — the point is the DRAWDOWN, not beating a bull market."
    );

    // ---- Per-calendar-year breakdown: strategy vs buy&hold ----------------
    // The whole-window CAGR is flattered by a net-bull sample. Splitting by year
    // exposes how the fade-funding book does in the BEAR/flat years (2022 H2,
    // 2025-26 chop) where buy&hold collapses — the real test of the
    // "direction-agnostic" claim.
    use chrono::{DateTime, Datelike, Utc};
    let year_of = |idx: usize| -> i32 {
        DateTime::<Utc>::from_timestamp_millis(ref_times.get(idx).copied().unwrap_or(0))
            .map(|d| d.year())
            .unwrap_or(0)
    };
    for (glabel, port) in &focus {
        println!("\n  per-year [{glabel} gate]  (strat = this book; bh = mean buy&hold of the symbols)");
        println!("  {:>6} {:>10} {:>10} {:>9}", "year", "strat", "bh", "edge");
        // Group chronological windows into calendar-year runs.
        let mut yr: Vec<(i32, f64, usize, usize)> = Vec::new(); // (year, compounded, first_idx, last_idx)
        for (w, &idx) in windows.iter().enumerate() {
            let y = year_of(idx);
            if yr.last().map(|e| e.0) != Some(y) {
                yr.push((y, 1.0, idx, idx));
            }
            let e = yr.last_mut().unwrap();
            e.1 *= 1.0 + port[w];
            e.3 = idx;
        }
        for (y, comp, first, last) in &yr {
            let strat = comp - 1.0;
            // Mean buy&hold of the book's symbols across this year's span.
            let mut bh_sum = 0.0;
            for (_, close, _) in &series {
                let (c0, c1) = (close[*first], close[(last + h).min(close.len() - 1)]);
                if c0 > 0.0 {
                    bh_sum += c1 / c0 - 1.0;
                }
            }
            let bh = bh_sum / a as f64;
            println!(
                "  {y:>6} {:>+9.1}% {:>+9.1}% {:>+8.1}%",
                100.0 * strat,
                100.0 * bh,
                100.0 * (strat - bh),
            );
        }
    }
    Ok(())
}

/// Per-year trade autopsy for the deployable fade-funding config (top50 gate,
/// fixed hold). Dumps every trade in `year`, plus win rate, per-asset / per-month
/// P&L, the conviction-vs-outcome correlation, and the worst trades — to explain
/// WHY a given year worked or failed. Same no-look-ahead methodology as the rest.
fn run_fdiag(configs: &[HistoricalRunnerConfig], overrides: &Overrides, year: i32) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let taker_rt = 0.0010;
    let h = overrides
        .horizon
        .unwrap_or((1440.0 / bar_min).round() as usize)
        .max(1);
    let q = 0.50; // top50 conviction gate (the headline deployable config)

    // Load each symbol; keep its own timestamps for dating trades.
    struct Sym {
        name: String,
        close: Vec<f64>,
        fz: Vec<f64>,
        times: Vec<i64>,
    }
    let mut syms: Vec<Sym> = Vec::new();
    let mut min_n = usize::MAX;
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > h + 5_000 => k,
            _ => continue,
        };
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => Ok(p),
            _ => fetch_funding_blocking(&config.symbol),
        };
        let points = match funding {
            Ok(p) if !p.is_empty() => p,
            _ => continue,
        };
        let fz = ic::align_funding(&times, &points, 30, 8).zscore;
        min_n = min_n.min(close.len());
        syms.push(Sym { name: config.symbol.clone(), close, fz, times });
    }
    if syms.is_empty() {
        return Err(anyhow::anyhow!("no symbols with funding"));
    }
    let n = min_n;
    let last = n - h;
    let folds = ic::equal_folds(n, 8);

    // Per-symbol per-fold gate threshold (train prefix only).
    let mut thr: Vec<Vec<f64>> = vec![vec![f64::INFINITY; folds.len()]; syms.len()];
    for (ai, s) in syms.iter().enumerate() {
        for (fi, &(lo, _)) in folds.iter().enumerate() {
            if lo < 5_000 {
                continue;
            }
            let mut tabs: Vec<f64> =
                (0..lo).filter(|&i| s.fz[i].is_finite()).map(|i| s.fz[i].abs()).collect();
            if tabs.len() < 100 {
                continue;
            }
            tabs.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
            thr[ai][fi] = quantile(&tabs, q);
        }
    }

    // Collect trades in `year`.
    struct Trade {
        ms: i64,
        asset: String,
        fz: f64,
        dir: f64,      // +1 long / -1 short (the fade)
        fwd_ret: f64,  // raw close-to-close
        net: f64,      // dir*fwd_ret - taker
    }
    let mut trades: Vec<Trade> = Vec::new();
    for (fi, &(lo, hi)) in folds.iter().enumerate() {
        if lo < 5_000 {
            continue;
        }
        let thi = hi.min(last);
        for (ai, s) in syms.iter().enumerate() {
            let t = thr[ai][fi];
            if !t.is_finite() {
                continue;
            }
            let mut i = lo;
            while i < thi {
                let yr = DateTime::<Utc>::from_timestamp_millis(s.times[i]).map(|d| d.year()).unwrap_or(0);
                if yr == year {
                    let z = s.fz[i];
                    if z.is_finite() && z.abs() >= t && z != 0.0 {
                        let (c0, c1) = (s.close[i], s.close[i + h]);
                        if c0 > 0.0 && c1 > 0.0 {
                            let fwd = c1 / c0 - 1.0;
                            let dir = -z.signum();
                            trades.push(Trade {
                                ms: s.times[i],
                                asset: s.name.clone(),
                                fz: z,
                                dir,
                                fwd_ret: fwd,
                                net: dir * fwd - taker_rt,
                            });
                        }
                    }
                }
                i += h;
            }
        }
    }
    if trades.is_empty() {
        return Err(anyhow::anyhow!("no trades in {year}"));
    }
    trades.sort_by_key(|t| t.ms);

    let nets: Vec<f64> = trades.iter().map(|t| t.net).collect();
    let total: f64 = nets.iter().sum();
    let wins = nets.iter().filter(|x| **x > 0.0).count();
    let mean_net = total / nets.len() as f64;

    println!(
        "=== {year} fade-funding trade autopsy [{}] top50 gate, hold={} ===",
        syms.iter().map(|s| s.name.clone()).collect::<Vec<_>>().join("+"),
        fmt_hold(h as f64 * bar_min)
    );
    println!(
        "  trades={}  win_rate={:.0}%  mean_net={:+.4}%  SUM_net={:+.1}% (≈ equal-weight book if alternating)",
        trades.len(),
        100.0 * wins as f64 / trades.len() as f64,
        100.0 * mean_net,
        100.0 * total,
    );

    // Per asset.
    for s in &syms {
        let an: Vec<f64> = trades.iter().filter(|t| t.asset == s.name).map(|t| t.net).collect();
        if an.is_empty() {
            continue;
        }
        let w = an.iter().filter(|x| **x > 0.0).count();
        println!(
            "    {:<9} n={:<4} win={:.0}%  sum_net={:+.1}%  mean={:+.4}%",
            s.name,
            an.len(),
            100.0 * w as f64 / an.len() as f64,
            100.0 * an.iter().sum::<f64>(),
            100.0 * an.iter().sum::<f64>() / an.len() as f64,
        );
    }

    // Per month.
    println!("  by month (sum net %):");
    let mut cur = (0i32, 0u32);
    let mut msum = 0.0;
    let mut mcount = 0;
    let mut flush = |y: i32, m: u32, s: f64, c: i32| {
        if c > 0 {
            println!("    {y}-{m:02}  {:+.1}%  ({c} trades)", 100.0 * s);
        }
    };
    for t in &trades {
        let d = DateTime::<Utc>::from_timestamp_millis(t.ms).unwrap();
        let key = (d.year(), d.month());
        if key != cur {
            flush(cur.0, cur.1, msum, mcount);
            cur = key;
            msum = 0.0;
            mcount = 0;
        }
        msum += t.net;
        mcount += 1;
    }
    flush(cur.0, cur.1, msum, mcount);

    // Conviction vs outcome: does a more extreme |funding_z| predict a BETTER net?
    // Positive corr = the signal works (more crowded → bigger fade payoff).
    // Negative = inverted (extreme funding kept being right = trend beat us).
    let absfz: Vec<f64> = trades.iter().map(|t| t.fz.abs()).collect();
    let conv_corr = ic::pearson(&absfz, &nets);
    // How many losers were "crowd kept winning" (we faded but price continued the
    // crowded direction): short (dir<0) while price rose, or long while it fell.
    let crowd_won = trades
        .iter()
        .filter(|t| t.net < 0.0 && ((t.dir < 0.0 && t.fwd_ret > 0.0) || (t.dir > 0.0 && t.fwd_ret < 0.0)))
        .count();
    let losers = trades.iter().filter(|t| t.net < 0.0).count();
    println!(
        "  conviction corr(|fz|, net) = {conv_corr:+.3}  ({})",
        if conv_corr < -0.05 {
            "NEGATIVE — extreme-funding trades lost MORE; the contrarian signal inverted this year"
        } else if conv_corr > 0.05 {
            "positive — more extreme funding still paid; losses are just variance"
        } else {
            "~flat — conviction had little relation to outcome"
        }
    );
    println!(
        "  of {losers} losing trades, {crowd_won} ({:.0}%) were 'faded the crowd but price kept going the crowded way' (trend/continuation beat the fade)",
        if losers > 0 { 100.0 * crowd_won as f64 / losers as f64 } else { 0.0 }
    );

    // Worst & best trades.
    let mut by_net: Vec<&Trade> = trades.iter().collect();
    by_net.sort_by(|a, b| a.net.partial_cmp(&b.net).unwrap_or(std::cmp::Ordering::Equal));
    let fmt_t = |t: &Trade| -> String {
        let d = DateTime::<Utc>::from_timestamp_millis(t.ms).unwrap();
        format!(
            "{}-{:02}-{:02} {:<8} fz={:+.2} {} fwd={:+.2}% net={:+.2}%",
            d.year(), d.month(), d.day(), t.asset, t.fz,
            if t.dir > 0.0 { "LONG " } else { "SHORT" },
            100.0 * t.fwd_ret, 100.0 * t.net,
        )
    };
    println!("  worst 6 trades:");
    for t in by_net.iter().take(6) {
        println!("    {}", fmt_t(t));
    }
    println!("  best 6 trades:");
    for t in by_net.iter().rev().take(6) {
        println!("    {}", fmt_t(t));
    }
    Ok(())
}

/// Trend-filtered fade-funding sweep. For the deployable config (top50 gate,
/// fixed hold), sweep a trend filter — skip the fade when the trailing-`W`-bar
/// return has moved more than `thresh` AGAINST the intended position (price still
/// trending in the crowded direction) — and report per-calendar-year returns plus
/// full-period CAGR/DD/Sharpe. The 2025 autopsy showed 96% of losses were fading
/// into a continuing trend; this tests whether filtering those out rescues 2025
/// without sacrificing the 2022/2026 liquidation-reversal winners.
fn run_ftrend(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let taker_rt = 0.0010;
    let h = overrides
        .horizon
        .unwrap_or((1440.0 / bar_min).round() as usize)
        .max(1);
    let q = 0.50;

    // Load symbols.
    let mut names = Vec::new();
    let mut closes: Vec<Vec<f64>> = Vec::new();
    let mut fzs: Vec<Vec<f64>> = Vec::new();
    let mut times: Vec<i64> = Vec::new();
    let mut min_n = usize::MAX;
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > h + 5_000 => k,
            _ => continue,
        };
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let tms: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let funding = match epochalquant::data_sources::binance_funding::load_funding_csv(
            &config.data_dir,
            &config.symbol,
        ) {
            Ok(p) if !p.is_empty() => Ok(p),
            _ => fetch_funding_blocking(&config.symbol),
        };
        let points = match funding {
            Ok(p) if !p.is_empty() => p,
            _ => continue,
        };
        let fz = ic::align_funding(&tms, &points, 30, 8).zscore;
        if times.is_empty() {
            times = tms;
        }
        min_n = min_n.min(close.len());
        names.push(config.symbol.clone());
        closes.push(close);
        fzs.push(fz);
    }
    let a = names.len();
    if a == 0 {
        return Err(anyhow::anyhow!("no symbols with funding"));
    }
    let n = min_n;
    let last = n - h;
    let folds = ic::equal_folds(n, 8);
    let weight = 1.0 / a as f64;

    // Per-symbol per-fold gate threshold.
    let mut thr: Vec<Vec<f64>> = vec![vec![f64::INFINITY; folds.len()]; a];
    for ai in 0..a {
        for (fi, &(lo, _)) in folds.iter().enumerate() {
            if lo < 5_000 {
                continue;
            }
            let mut tabs: Vec<f64> =
                (0..lo).filter(|&i| fzs[ai][i].is_finite()).map(|i| fzs[ai][i].abs()).collect();
            if tabs.len() < 100 {
                continue;
            }
            tabs.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
            thr[ai][fi] = quantile(&tabs, q);
        }
    }

    // Window list + fold + entry year.
    let mut windows: Vec<usize> = Vec::new();
    let mut win_fold: Vec<usize> = Vec::new();
    let mut win_year: Vec<i32> = Vec::new();
    for (fi, &(lo, hi)) in folds.iter().enumerate() {
        if lo < 5_000 {
            continue;
        }
        let thi = hi.min(last);
        let mut i = lo;
        while i < thi {
            windows.push(i);
            win_fold.push(fi);
            win_year.push(
                DateTime::<Utc>::from_timestamp_millis(times[i]).map(|d| d.year()).unwrap_or(0),
            );
            i += h;
        }
    }
    let win_per_year = minutes_per_year / (h as f64 * bar_min);
    let years_total = windows.len() as f64 / win_per_year;
    let year_cols = [2022, 2023, 2024, 2025, 2026];

    println!(
        "=== fade-funding TREND-FILTER sweep [{}] top50 gate, hold={} ===",
        names.join("+"),
        fmt_hold(h as f64 * bar_min)
    );
    println!("  rule: skip the fade if trailing-W return moved >thresh AGAINST the intended position");
    println!("  (none = the unfiltered baseline that lost -29% in 2025)");
    print!("  {:>10}", "filter");
    for y in year_cols {
        print!(" {y:>7}");
    }
    println!(" | {:>7} {:>6} {:>6} {:>6}", "CAGR", "maxDD", "Shrp", "trades");

    let lookbacks: [(usize, &str); 2] = [(288, "1d"), (864, "3d")];
    let threshs: [(f64, &str); 4] = [(f64::INFINITY, "none"), (0.03, "3%"), (0.06, "6%"), (0.10, "10%")];
    for (w, wl) in lookbacks {
        for (th, tl) in threshs {
            let mut port: Vec<f64> = Vec::with_capacity(windows.len());
            let mut trades = 0usize;
            for (wi, &idx) in windows.iter().enumerate() {
                let fi = win_fold[wi];
                let mut r = 0.0;
                for ai in 0..a {
                    let t = thr[ai][fi];
                    if !t.is_finite() {
                        continue;
                    }
                    let z = fzs[ai][idx];
                    if !(z.is_finite() && z.abs() >= t && z != 0.0) {
                        continue;
                    }
                    let (c0, c1) = (closes[ai][idx], closes[ai][idx + h]);
                    if !(c0 > 0.0 && c1 > 0.0) {
                        continue;
                    }
                    let dir = -z.signum();
                    // Trend filter: skip if recent price moved strongly against `dir`.
                    if th.is_finite() && idx >= w {
                        let trail = closes[ai][idx] / closes[ai][idx - w] - 1.0;
                        if trail * dir < -th {
                            continue;
                        }
                    }
                    r += weight * (dir * (c1 / c0 - 1.0) - taker_rt);
                    trades += 1;
                }
                port.push(r);
            }
            // Per-year compounding + full-period stats.
            let mut yr_comp: std::collections::HashMap<i32, f64> = std::collections::HashMap::new();
            let mut eq = 1.0_f64;
            let mut peak = 1.0_f64;
            let mut max_dd = 0.0_f64;
            for (wi, &x) in port.iter().enumerate() {
                *yr_comp.entry(win_year[wi]).or_insert(1.0) *= 1.0 + x;
                eq *= 1.0 + x;
                peak = peak.max(eq);
                if peak > 0.0 {
                    max_dd = max_dd.max((peak - eq) / peak);
                }
            }
            let cagr = if years_total > 0.0 && eq > 0.0 { eq.powf(1.0 / years_total) - 1.0 } else { 0.0 };
            let sd = stdev(&port);
            let sharpe = if sd > 0.0 { (mean(&port) / sd) * win_per_year.sqrt() } else { 0.0 };
            print!("  {:>10}", format!("{wl}/{tl}"));
            for y in year_cols {
                let r = yr_comp.get(&y).map(|c| c - 1.0).unwrap_or(0.0);
                print!(" {:>+6.0}%", 100.0 * r);
            }
            println!(
                " | {:>+6.0}% {:>5.0}% {:>6.2} {:>6}",
                100.0 * cagr,
                100.0 * max_dd,
                sharpe,
                trades
            );
        }
    }
    println!(
        "  read: a good filter lifts 2025 toward >=0 while keeping 2022/2026 strong and CAGR/Sharpe up.\n        \
         If every filter that fixes 2025 also guts 2022/2026, funding alone can't separate the regimes\n        \
         → that's the signal to add the OI/liquidation data axis."
    );
    Ok(())
}

/// Funding-persistence filter sweep. Same deployable config (top50 gate, fixed
/// hold, equal-weight book), but skip the fade when CUMULATIVE funding over a
/// trailing window has been strongly in the crowded direction (sustained
/// crowding = structural trend, the 2025 failure mode) vs a fresh transient spike
/// (tends to revert = good fade). Sweeps cumulative-window × skip-percentile and
/// reports per-year, to see if it rescues 2025 without killing 2022/2026.
fn run_fpersist(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::data_sources::binance_funding::{load_funding_csv, FundingPoint};
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let taker_rt = 0.0010;
    let h = overrides
        .horizon
        .unwrap_or((1440.0 / bar_min).round() as usize)
        .max(1);
    let q = 0.50;

    // Load close + timestamps + raw funding points (we re-align per cum window).
    let mut names = Vec::new();
    let mut closes: Vec<Vec<f64>> = Vec::new();
    let mut points_v: Vec<Vec<FundingPoint>> = Vec::new();
    let mut times_v: Vec<Vec<i64>> = Vec::new();
    let mut min_n = usize::MAX;
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > h + 5_000 => k,
            _ => continue,
        };
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let tms: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let pts = match load_funding_csv(&config.data_dir, &config.symbol) {
            Ok(p) if !p.is_empty() => p,
            _ => match fetch_funding_blocking(&config.symbol) {
                Ok(p) if !p.is_empty() => p,
                _ => continue,
            },
        };
        min_n = min_n.min(close.len());
        names.push(config.symbol.clone());
        closes.push(close);
        times_v.push(tms);
        points_v.push(pts);
    }
    let a = names.len();
    if a == 0 {
        return Err(anyhow::anyhow!("no symbols with funding"));
    }
    let n = min_n;
    let last = n - h;
    let folds = ic::equal_folds(n, 8);
    let weight = 1.0 / a as f64;

    // Windows + fold + entry year.
    let mut windows: Vec<usize> = Vec::new();
    let mut win_fold: Vec<usize> = Vec::new();
    let mut win_year: Vec<i32> = Vec::new();
    for (fi, &(lo, hi)) in folds.iter().enumerate() {
        if lo < 5_000 {
            continue;
        }
        let thi = hi.min(last);
        let mut i = lo;
        while i < thi {
            windows.push(i);
            win_fold.push(fi);
            win_year.push(DateTime::<Utc>::from_timestamp_millis(times_v[0][i]).map(|d| d.year()).unwrap_or(0));
            i += h;
        }
    }
    let win_per_year = minutes_per_year / (h as f64 * bar_min);
    let years_total = windows.len() as f64 / win_per_year;
    let year_cols = [2022, 2023, 2024, 2025, 2026];

    // funding_z (z_window=30) — identical across cum windows; align once per symbol.
    let mut fz_all: Vec<Vec<f64>> = Vec::new();
    for ai in 0..a {
        fz_all.push(ic::align_funding(&times_v[ai], &points_v[ai], 30, 8).zscore);
    }
    // Gate thresholds (on |fz|) per symbol per fold.
    let mut gate: Vec<Vec<f64>> = vec![vec![f64::INFINITY; folds.len()]; a];
    for ai in 0..a {
        for (fi, &(lo, _)) in folds.iter().enumerate() {
            if lo < 5_000 {
                continue;
            }
            let mut t: Vec<f64> = (0..lo).filter(|&i| fz_all[ai][i].is_finite()).map(|i| fz_all[ai][i].abs()).collect();
            if t.len() < 100 {
                continue;
            }
            t.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
            gate[ai][fi] = quantile(&t, q);
        }
    }

    println!(
        "=== fade-funding PERSISTENCE filter sweep [{}] top50 gate, hold={} ===",
        names.join("+"),
        fmt_hold(h as f64 * bar_min)
    );
    println!("  rule: skip the fade if trailing-cumulative funding (over cumW) is in the crowded");
    println!("  direction beyond the train Pth percentile (sustained crowding = trend). none = baseline.");
    print!("  {:>10}", "cumW/skip");
    for y in year_cols {
        print!(" {y:>7}");
    }
    println!(" | {:>7} {:>6} {:>6} {:>7}", "CAGR", "maxDD", "Shrp", "trades");

    let cum_windows: [(usize, &str); 2] = [(21, "7d"), (42, "14d")];
    let skips: [(f64, &str); 4] = [(f64::NAN, "none"), (0.50, "p50"), (0.75, "p75"), (0.90, "p90")];
    for (cw, cwl) in cum_windows {
        // Cumulative funding per symbol for this window.
        let mut cum_all: Vec<Vec<f64>> = Vec::new();
        for ai in 0..a {
            cum_all.push(ic::align_funding(&times_v[ai], &points_v[ai], 30, cw).cumulative);
        }
        for (p, plabel) in skips {
            let filter_on = p.is_finite();
            // Baseline (no filter) is identical across cum windows — print it once.
            if !filter_on && cwl != "7d" {
                continue;
            }
            // Per-symbol per-fold persistence threshold = Pth percentile of train |cum|.
            let mut pthr: Vec<Vec<f64>> = vec![vec![f64::INFINITY; folds.len()]; a];
            if filter_on {
                for ai in 0..a {
                    for (fi, &(lo, _)) in folds.iter().enumerate() {
                        if lo < 5_000 {
                            continue;
                        }
                        let mut t: Vec<f64> = (0..lo).filter(|&i| cum_all[ai][i].is_finite()).map(|i| cum_all[ai][i].abs()).collect();
                        if t.len() < 100 {
                            continue;
                        }
                        t.sort_by(|x, y| x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal));
                        pthr[ai][fi] = quantile(&t, p);
                    }
                }
            }
            let mut port: Vec<f64> = Vec::with_capacity(windows.len());
            let mut trades = 0usize;
            for (wi, &idx) in windows.iter().enumerate() {
                let fi = win_fold[wi];
                let mut r = 0.0;
                for ai in 0..a {
                    let g = gate[ai][fi];
                    if !g.is_finite() {
                        continue;
                    }
                    let z = fz_all[ai][idx];
                    if !(z.is_finite() && z.abs() >= g && z != 0.0) {
                        continue;
                    }
                    // Persistence filter: cumulative funding in the crowded direction.
                    if filter_on {
                        let cum = cum_all[ai][idx];
                        // crowded side = sign(fz); aligned cumulative = cum*sign(fz).
                        if cum.is_finite() && cum * z.signum() >= pthr[ai][fi] {
                            continue; // sustained crowding → skip the fade
                        }
                    }
                    let (c0, c1) = (closes[ai][idx], closes[ai][idx + h]);
                    if !(c0 > 0.0 && c1 > 0.0) {
                        continue;
                    }
                    let dir = -z.signum();
                    r += weight * (dir * (c1 / c0 - 1.0) - taker_rt);
                    trades += 1;
                }
                port.push(r);
            }
            let mut yr: std::collections::HashMap<i32, f64> = std::collections::HashMap::new();
            let mut eq = 1.0_f64;
            let mut peak = 1.0_f64;
            let mut max_dd = 0.0_f64;
            for (wi, &x) in port.iter().enumerate() {
                *yr.entry(win_year[wi]).or_insert(1.0) *= 1.0 + x;
                eq *= 1.0 + x;
                peak = peak.max(eq);
                if peak > 0.0 {
                    max_dd = max_dd.max((peak - eq) / peak);
                }
            }
            let cagr = if years_total > 0.0 && eq > 0.0 { eq.powf(1.0 / years_total) - 1.0 } else { 0.0 };
            let sd = stdev(&port);
            let sharpe = if sd > 0.0 { (mean(&port) / sd) * win_per_year.sqrt() } else { 0.0 };
            print!("  {:>10}", format!("{cwl}/{plabel}"));
            for y in year_cols {
                print!(" {:>+6.0}%", 100.0 * (yr.get(&y).map(|c| c - 1.0).unwrap_or(0.0)));
            }
            println!(" | {:>+6.0}% {:>5.0}% {:>6.2} {:>7}", 100.0 * cagr, 100.0 * max_dd, sharpe, trades);
        }
    }
    println!(
        "  read: success = 2025 lifts toward >=0 while 2022/2026 stay strong and Sharpe/CAGR hold.\n        \
         If no setting separates them, sustained-funding can't distinguish the regimes either → OI is\n        \
         genuinely required (and unobtainable free), so funding-fade ships as a liquidation-regime bet."
    );
    Ok(())
}

/// Cross-sectional market-NEUTRAL funding book. Each rebalance, rank the
/// universe by funding_z, go long the most-underfunded fraction and short the
/// most-overfunded fraction, dollar-balanced. The point is near-zero market beta
/// — an absolute-return product not measured against buy&hold. Reports per-year
/// returns, full-period CAGR/DD/Sharpe, and beta+correlation to BTC (the
/// neutrality proof). All coins aligned to a common timestamp grid; coins missing
/// data at a given time simply don't participate in that rebalance's ranking.
fn run_xfund(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::data_sources::binance_funding::{load_funding_csv, FundingPoint};
    use epochalquant::research::ic;
    use rust_decimal::prelude::ToPrimitive;

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let taker_rt = 0.0010; // round-trip on $1 fully-turned-over gross notional / rebalance
    let h = overrides
        .horizon
        .unwrap_or((1440.0 / bar_min).round() as usize)
        .max(1);

    // Load each symbol's candles (time->close) + funding points.
    struct Raw {
        name: String,
        times: Vec<i64>,
        close: Vec<f64>,
        points: Vec<FundingPoint>,
    }
    let mut raws: Vec<Raw> = Vec::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > h + 5_000 => k,
            _ => continue,
        };
        let points = match load_funding_csv(&config.data_dir, &config.symbol) {
            Ok(p) if !p.is_empty() => p,
            _ => continue,
        };
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        raws.push(Raw { name: config.symbol.clone(), times, close, points });
    }
    if raws.len() < 6 {
        return Err(anyhow::anyhow!("need >=6 coins with funding for a cross-section ({})", raws.len()));
    }

    // Reference grid = the longest-history symbol (BTC in practice).
    let grid_owner = (0..raws.len()).max_by_key(|&i| raws[i].times.len()).unwrap();
    let grid: Vec<i64> = raws[grid_owner].times.clone();
    let n = grid.len();

    // Align every coin's close + funding_z to the grid.
    let mut names: Vec<String> = Vec::new();
    let mut closes: Vec<Vec<f64>> = Vec::new();
    let mut fzs: Vec<Vec<f64>> = Vec::new();
    let mut btc_idx: Option<usize> = None;
    for r in &raws {
        let mut map: std::collections::HashMap<i64, f64> = std::collections::HashMap::with_capacity(r.times.len());
        for (t, c) in r.times.iter().zip(r.close.iter()) {
            map.insert(*t, *c);
        }
        let close_aligned: Vec<f64> = grid.iter().map(|t| map.get(t).copied().unwrap_or(f64::NAN)).collect();
        let fz_aligned = ic::align_funding(&grid, &r.points, 30, 8).zscore;
        if r.name == "BTCUSDT" {
            btc_idx = Some(names.len());
        }
        names.push(r.name.clone());
        closes.push(close_aligned);
        fzs.push(fz_aligned);
    }
    let market = btc_idx.unwrap_or(0); // BTC return as the "market" for beta
    let a = names.len();

    let win_per_year = minutes_per_year / (h as f64 * bar_min);
    let year_cols = [2022, 2023, 2024, 2025, 2026];

    println!(
        "=== CROSS-SECTIONAL market-neutral funding [{} coins] hold={} ===",
        a,
        fmt_hold(h as f64 * bar_min)
    );
    println!("  each rebalance: long lowest-funding_z frac, short highest, dollar-balanced; net {}bps/rebalance turnover",
        (taker_rt * 10000.0) as i64);
    println!("  beta/corr are vs BTC — near-zero = genuinely market-neutral (the selling point)");
    print!("  {:>9}", "leg_frac");
    for y in year_cols {
        print!(" {y:>7}");
    }
    println!(" | {:>7} {:>6} {:>6} {:>7} {:>6} {:>7}", "CAGR", "maxDD", "Shrp", "beta", "corr", "rebals");

    for frac in [0.5_f64, 0.33, 0.2] {
        let mut port: Vec<f64> = Vec::new();
        let mut mret: Vec<f64> = Vec::new(); // market (BTC) return per rebalance, for beta
        let mut yrs: Vec<i32> = Vec::new();
        let mut i = 5_000usize; // warmup for funding_z
        while i + h < n {
            // Cross-section: coins with finite fz + valid entry/exit price.
            let mut row: Vec<(f64, f64)> = Vec::new(); // (fz, fwd_ret)
            for ai in 0..a {
                let z = fzs[ai][i];
                let (c0, c1) = (closes[ai][i], closes[ai][i + h]);
                if z.is_finite() && c0.is_finite() && c1.is_finite() && c0 > 0.0 && c1 > 0.0 {
                    row.push((z, c1 / c0 - 1.0));
                }
            }
            if row.len() >= 6 {
                row.sort_by(|x, y| x.0.partial_cmp(&y.0).unwrap_or(std::cmp::Ordering::Equal));
                let k = ((row.len() as f64 * frac).floor() as usize).max(1);
                // Long lowest funding_z (crowded short → fade long); short highest.
                let long_ret: f64 = row[..k].iter().map(|p| p.1).sum::<f64>() / k as f64;
                let short_ret: f64 = row[row.len() - k..].iter().map(|p| p.1).sum::<f64>() / k as f64;
                let gross = 0.5 * (long_ret - short_ret);
                port.push(gross - taker_rt);
                // Market return over the same window.
                let (m0, m1) = (closes[market][i], closes[market][i + h]);
                mret.push(if m0 > 0.0 && m1.is_finite() { m1 / m0 - 1.0 } else { 0.0 });
                yrs.push(DateTime::<Utc>::from_timestamp_millis(grid[i]).map(|d| d.year()).unwrap_or(0));
            }
            i += h;
        }
        if port.len() < 30 {
            println!("  {:>9}   (too few rebalances)", format!("{:.0}%", frac * 100.0));
            continue;
        }
        // Per-year, full stats.
        let mut yr: std::collections::HashMap<i32, f64> = std::collections::HashMap::new();
        let mut eq = 1.0_f64;
        let mut peak = 1.0_f64;
        let mut max_dd = 0.0_f64;
        for (w, &x) in port.iter().enumerate() {
            *yr.entry(yrs[w]).or_insert(1.0) *= 1.0 + x;
            eq *= 1.0 + x;
            peak = peak.max(eq);
            if peak > 0.0 {
                max_dd = max_dd.max((peak - eq) / peak);
            }
        }
        let years_total = port.len() as f64 / win_per_year;
        let cagr = if years_total > 0.0 && eq > 0.0 { eq.powf(1.0 / years_total) - 1.0 } else { 0.0 };
        let sd = stdev(&port);
        let sharpe = if sd > 0.0 { (mean(&port) / sd) * win_per_year.sqrt() } else { 0.0 };
        // Beta = cov(port, market)/var(market); corr = pearson.
        let mp = mean(&port);
        let mm = mean(&mret);
        let mut cov = 0.0;
        let mut varm = 0.0;
        for w in 0..port.len() {
            cov += (port[w] - mp) * (mret[w] - mm);
            varm += (mret[w] - mm) * (mret[w] - mm);
        }
        let beta = if varm > 0.0 { cov / varm } else { 0.0 };
        let corr = ic::pearson(&port, &mret);
        print!("  {:>9}", format!("{:.0}%", frac * 100.0));
        for y in year_cols {
            print!(" {:>+6.0}%", 100.0 * (yr.get(&y).map(|c| c - 1.0).unwrap_or(0.0)));
        }
        println!(
            " | {:>+6.0}% {:>5.0}% {:>6.2} {:>+7.2} {:>+6.2} {:>7}",
            100.0 * cagr,
            100.0 * max_dd,
            sharpe,
            beta,
            corr,
            port.len()
        );
    }
    println!(
        "  read: the win condition here is NOT high CAGR — it's a positive Sharpe with beta≈0 and\n        \
         corr≈0 to BTC. That's an uncorrelated absolute-return sleeve: the thing you can actually\n        \
         'sell' to someone who already holds crypto, because it isn't competing with buy&hold."
    );
    Ok(())
}

/// Cross-sectional momentum ranker. Instead of "will BTC go up?" (the direction
/// question we keep failing to predict), this asks the easier cross-sectional
/// question "which coin outperforms the others?". Every `h` bars it ranks the
/// universe by trailing momentum and forms long-short / long-only books.
///
/// REFINED per the "position sizing > signal" lesson — the first run's signal
/// was real but the raw book had a 58–86% drawdown, so three risk refinements
/// (all causal, no fitting) turn it from "interesting" toward "runnable":
///
///   1. **Skip-recent (12-1) momentum** — rank on returns over the formation
///      window but *excluding the most recent `h` bars*, so short-term mean
///      reversion doesn't contaminate the medium-term momentum signal.
///   2. **Inverse-vol (risk-parity) leg weighting** — within each leg, weight a
///      coin by 1/σ instead of equally, so one manic alt can't dominate the book
///      and manufacture the drawdown.
///   3. **Portfolio vol-target overlay** — scale the whole book each rebalance to
///      a constant target annualised vol using only *past* realised vol, capped
///      at a max leverage. This is the direct drawdown fix (de-risks into
///      turbulence, the standard volatility-clustering edge ChatGPT pointed at).
///
/// The headline is still the **rolling walk-forward** (does the long-only book
/// beat equal-weight hold in a MAJORITY of folds), and the long-short block now
/// reports raw vs vol-targeted side by side so the overlay's effect is visible.
fn run_xmom(configs: &[HistoricalRunnerConfig], overrides: &Overrides) -> Result<()> {
    use epochalquant::research::ic;
    use epochalquant::trading::vol_targeting;
    use rust_decimal::prelude::ToPrimitive;

    let bar_min = infer_bar_minutes(&configs[0].timeframe);
    let minutes_per_year = 365.0 * 24.0 * 60.0;
    let bpy = vol_targeting::bars_per_year(&configs[0].timeframe);
    let taker_rt = 0.0010; // round-trip taker on a fully turned-over book per rebalance
    // Hold/rebalance period: default one week. Formation window: 4× the hold
    // (≈4 weeks). Gap: skip the most recent `h` bars (12-1 style). Vol window
    // for per-coin and portfolio sizing: the formation length.
    let h = overrides
        .horizon
        .unwrap_or((7.0 * 1440.0 / bar_min).round() as usize)
        .max(1);
    let form = 4 * h;
    let gap = h;
    let vol_lb = form;
    let warmup = form + gap;
    let min_coins = 6usize;
    // Portfolio vol-target overlay parameters.
    let target_vol = 0.15; // 15% annualised — a calm, holdable risk level
    let max_lev = 2.0; // never synthetically lever the book past 2×
    let vt_window = 12usize; // trailing rebalances used to estimate book vol (~3mo weekly)

    // Load each coin's close series (no funding needed for price momentum).
    struct Raw {
        name: String,
        times: Vec<i64>,
        close: Vec<f64>,
    }
    let mut raws: Vec<Raw> = Vec::new();
    for config in configs {
        let klines = match load_klines_from_runner_config(config) {
            Ok(k) if k.len() > warmup + h + 2_000 => k,
            _ => continue,
        };
        let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
        let close: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        raws.push(Raw { name: config.symbol.clone(), times, close });
    }
    if raws.len() < min_coins {
        return Err(anyhow::anyhow!(
            "need >={min_coins} coins with history for a cross-section ({})",
            raws.len()
        ));
    }

    // Reference grid = longest-history coin (BTC in practice). Coins that don't
    // exist yet at a given timestamp align to NaN and are skipped per-rebalance,
    // so a coin listing mid-sample simply joins the cross-section when its data
    // begins — no look-ahead, but note this is NOT survivorship-bias-free (we
    // only have coins that exist today).
    let grid_owner = (0..raws.len()).max_by_key(|&i| raws[i].times.len()).unwrap();
    let grid: Vec<i64> = raws[grid_owner].times.clone();
    let n = grid.len();

    let mut names: Vec<String> = Vec::new();
    let mut closes: Vec<Vec<f64>> = Vec::new();
    let mut btc_idx: Option<usize> = None;
    for r in &raws {
        let mut map: std::collections::HashMap<i64, f64> =
            std::collections::HashMap::with_capacity(r.times.len());
        for (t, c) in r.times.iter().zip(r.close.iter()) {
            map.insert(*t, *c);
        }
        let aligned: Vec<f64> = grid.iter().map(|t| map.get(t).copied().unwrap_or(f64::NAN)).collect();
        if r.name == "BTCUSDT" {
            btc_idx = Some(names.len());
        }
        names.push(r.name.clone());
        closes.push(aligned);
    }
    let market = btc_idx.unwrap_or(0);
    let a = names.len();
    let win_per_year = minutes_per_year / (h as f64 * bar_min);

    // One pass over rebalances. For each rebalance we store the cross-section as
    // momentum-ordered (low→high) entries carrying both the forward return and an
    // inverse-vol weight, plus the equal-weight basket return, the market (BTC)
    // return, and the calendar year. All books derive from this.
    struct Entry {
        fwd: f64,     // realized forward return over the hold
        inv_vol: f64, // 1/σ risk-parity weight (1.0 if vol undefined)
    }
    struct Reb {
        by_mom: Vec<Entry>, // ascending by skip-recent momentum
        ew: f64,
        market: f64,
    }
    let mut rebs: Vec<Reb> = Vec::new();
    let mut i = warmup.max(1);
    while i + h < n {
        // (momentum, forward_return, inv_vol) per eligible coin.
        let mut row: Vec<(f64, Entry)> = Vec::new();
        for ai in 0..a {
            // Skip-recent momentum: formation window [i-gap-form, i-gap].
            let c_form = closes[ai][i - gap - form];
            let c_gap = closes[ai][i - gap];
            let (c0, c1) = (closes[ai][i], closes[ai][i + h]);
            if c_form.is_finite() && c_gap.is_finite() && c0.is_finite() && c1.is_finite()
                && c_form > 0.0 && c_gap > 0.0 && c0 > 0.0
            {
                let mom = c_gap / c_form - 1.0;
                let fwd = c1 / c0 - 1.0;
                // Per-coin trailing vol over the last `vol_lb` bars ending now.
                let inv_vol = vol_targeting::realized_annualized_vol(&closes[ai][i + 1 - vol_lb..=i], bpy)
                    .filter(|v| *v > 0.0)
                    .map(|v| 1.0 / v)
                    .unwrap_or(1.0);
                row.push((mom, Entry { fwd, inv_vol }));
            }
        }
        if row.len() >= min_coins {
            row.sort_by(|x, y| x.0.partial_cmp(&y.0).unwrap_or(std::cmp::Ordering::Equal));
            let ew = row.iter().map(|p| p.1.fwd).sum::<f64>() / row.len() as f64;
            let (m0, m1) = (closes[market][i], closes[market][i + h]);
            let mkt = if m0 > 0.0 && m1.is_finite() { m1 / m0 - 1.0 } else { ew };
            rebs.push(Reb {
                by_mom: row.into_iter().map(|p| p.1).collect(),
                ew,
                market: mkt,
            });
        }
        i += h;
    }
    if rebs.len() < 30 {
        return Err(anyhow::anyhow!("too few rebalances ({})", rebs.len()));
    }

    // Inverse-vol (risk-parity) weighted mean forward return over a leg of
    // momentum-ordered entries; falls back to equal weight if no vol is defined.
    let leg = |entries: &[Entry]| -> f64 {
        let wsum: f64 = entries.iter().map(|e| e.inv_vol).sum();
        if wsum > 0.0 {
            entries.iter().map(|e| e.inv_vol * e.fwd).sum::<f64>() / wsum
        } else {
            entries.iter().map(|e| e.fwd).sum::<f64>() / entries.len().max(1) as f64
        }
    };

    // Full-period (CAGR, Sharpe, maxDD) for a per-rebalance return series.
    let stats = |series: &[f64]| -> (f64, f64, f64) {
        let mut eq = 1.0_f64;
        let mut peak = 1.0_f64;
        let mut max_dd = 0.0_f64;
        for &x in series {
            eq *= 1.0 + x;
            peak = peak.max(eq);
            if peak > 0.0 {
                max_dd = max_dd.max((peak - eq) / peak);
            }
        }
        let years = series.len() as f64 / win_per_year;
        let cagr = if years > 0.0 && eq > 0.0 { eq.powf(1.0 / years) - 1.0 } else { 0.0 };
        let sd = stdev(series);
        let sharpe = if sd > 0.0 { (mean(series) / sd) * win_per_year.sqrt() } else { 0.0 };
        (cagr, sharpe, max_dd)
    };
    // Annualized return + Sharpe for one walk-forward fold (a slice of rebalances).
    let fold_perf = |series: &[f64]| -> (f64, f64) {
        if series.is_empty() {
            return (0.0, 0.0);
        }
        let eq = series.iter().fold(1.0_f64, |acc, &x| acc * (1.0 + x));
        let years = series.len() as f64 / win_per_year;
        let ann = if years > 0.0 && eq > 0.0 { eq.powf(1.0 / years) - 1.0 } else { -1.0 };
        let sd = stdev(series);
        let sharpe = if sd > 0.0 { (mean(series) / sd) * win_per_year.sqrt() } else { 0.0 };
        (ann, sharpe)
    };
    // Causal portfolio vol-target overlay: scale each period's return by
    // target_per_period / trailing_realised, using ONLY past returns, capped at
    // max_lev (and at 1.0 during warmup). Constant-risk targeting.
    let target_per = target_vol / win_per_year.sqrt();
    let vol_target = |raw: &[f64]| -> Vec<f64> {
        let mut out = vec![0.0_f64; raw.len()];
        for t in 0..raw.len() {
            let scale = if t >= vt_window {
                let sd = stdev(&raw[t - vt_window..t]);
                if sd > 0.0 { (target_per / sd).min(max_lev) } else { 1.0 }
            } else {
                1.0
            };
            out[t] = scale * raw[t];
        }
        out
    };

    let bench: Vec<f64> = rebs.iter().map(|r| r.ew).collect();
    let market_series: Vec<f64> = rebs.iter().map(|r| r.market).collect();
    let (b_cagr, b_sharpe, b_dd) = stats(&bench);
    let n_folds = 6usize;
    let fold_w = rebs.len() / n_folds;

    println!(
        "=== CROSS-SECTIONAL MOMENTUM [{a} coins] hold={}, formation={}, skip-recent={} ===",
        fmt_hold(h as f64 * bar_min),
        fmt_hold(form as f64 * bar_min),
        fmt_hold(gap as f64 * bar_min)
    );
    println!(
        "  {} rebalances; risk-parity (1/σ) leg weighting; long WINNERS / short losers",
        rebs.len()
    );
    println!(
        "  BENCHMARK equal-weight weekly-rebalanced basket (the honest buy&hold): \
         CAGR {:+.0}%  Sharpe {:.2}  maxDD {:.0}%",
        100.0 * b_cagr,
        b_sharpe,
        100.0 * b_dd
    );
    let (m_cagr, m_sharpe, m_dd) = stats(&market_series);
    println!(
        "  reference BTC-only buy&hold: CAGR {:+.0}%  Sharpe {:.2}  maxDD {:.0}%\n",
        100.0 * m_cagr,
        m_sharpe,
        100.0 * m_dd
    );

    // ---- WHERE IS THE EDGE? skip-recent decomposition --------------------
    // Isolate the skip effect from the weighting change: equal-weight 10% legs,
    // varying only how many of the most-recent bars the ranking excludes. If the
    // Sharpe is strong at skip=0 and decays to ~0 by skip=h, the "momentum" is
    // really SHORT-TERM CONTINUATION (last period's move continuing) — the
    // fragile, fee-sensitive kind — not robust medium-term momentum.
    let ls_series_eq = |skip: usize, frac: f64| -> Vec<f64> {
        let mut out = Vec::new();
        let mut i = (form + skip).max(1);
        while i + h < n {
            let mut row: Vec<(f64, f64)> = Vec::new();
            for ai in 0..a {
                let c_form = closes[ai][i - skip - form];
                let c_gap = closes[ai][i - skip];
                let (c0, c1) = (closes[ai][i], closes[ai][i + h]);
                if c_form.is_finite() && c_gap.is_finite() && c0.is_finite() && c1.is_finite()
                    && c_form > 0.0 && c_gap > 0.0 && c0 > 0.0
                {
                    row.push((c_gap / c_form - 1.0, c1 / c0 - 1.0));
                }
            }
            if row.len() >= min_coins {
                row.sort_by(|x, y| x.0.partial_cmp(&y.0).unwrap_or(std::cmp::Ordering::Equal));
                let k = ((row.len() as f64 * frac).floor() as usize).max(1);
                let len = row.len();
                let top = row[len - k..].iter().map(|p| p.1).sum::<f64>() / k as f64;
                let bot = row[..k].iter().map(|p| p.1).sum::<f64>() / k as f64;
                out.push(0.5 * (top - bot) - taker_rt);
            }
            i += h;
        }
        out
    };
    println!("  WHERE IS THE EDGE? equal-weight 10% long-short by skip-recent gap:");
    for skip in [0usize, h, 2 * h, 3 * h] {
        let s = ls_series_eq(skip, 0.1);
        let (c, sh, d) = stats(&s);
        let label = if skip == 0 { "0 (incl. recent)".to_string() } else { fmt_hold(skip as f64 * bar_min) };
        println!(
            "    skip={:>16}: CAGR {:>+5.0}%  Sharpe {:>+5.2}  maxDD {:>3.0}%  ({} rebs)",
            label,
            100.0 * c,
            sh,
            100.0 * d,
            s.len()
        );
    }
    println!();

    // ---- Long-only top-fraction vs equal-weight hold, with rolling WF ----
    println!("  LONG-ONLY top fraction (competes with buy&hold) — net {}bps/rebalance turnover:", (taker_rt * 10000.0) as i64);
    println!(
        "  {:>8} {:>8} {:>7} {:>6} | {:>10} {:>10} | {:>10}",
        "leg_frac", "CAGR", "Sharpe", "maxDD", "WF ret>hold", "WF Shrp>hold", "vs hold"
    );
    for frac in [0.1_f64, 0.2, 0.33] {
        let lo: Vec<f64> = rebs
            .iter()
            .map(|r| {
                let k = ((r.by_mom.len() as f64 * frac).floor() as usize).max(1);
                leg(&r.by_mom[r.by_mom.len() - k..]) - taker_rt
            })
            .collect();
        let (cagr, sharpe, dd) = stats(&lo);
        // Rolling walk-forward: per-fold, does long-only beat equal-weight hold?
        let (mut ret_wins, mut shrp_wins) = (0usize, 0usize);
        for f in 0..n_folds {
            let lo_hi = if f + 1 == n_folds { rebs.len() } else { (f + 1) * fold_w };
            let (s, e) = (f * fold_w, lo_hi);
            let (lo_ret, lo_sh) = fold_perf(&lo[s..e]);
            let (bh_ret, bh_sh) = fold_perf(&bench[s..e]);
            if lo_ret > bh_ret {
                ret_wins += 1;
            }
            if lo_sh > bh_sh {
                shrp_wins += 1;
            }
        }
        let verdict = if ret_wins > n_folds / 2 && cagr > b_cagr {
            "beats hold"
        } else if sharpe > b_sharpe {
            "better risk-adj only"
        } else {
            "no edge vs hold"
        };
        println!(
            "  {:>8} {:>+7.0}% {:>7.2} {:>5.0}% | {:>7}/{} {:>8}/{} | {}",
            format!("{:.0}%", frac * 100.0),
            100.0 * cagr,
            sharpe,
            100.0 * dd,
            ret_wins,
            n_folds,
            shrp_wins,
            n_folds,
            verdict
        );
    }

    // ---- Market-neutral long-short: RAW vs VOL-TARGETED side by side ----
    println!(
        "\n  MARKET-NEUTRAL long-short (winners − losers, 1/σ-weighted) — RAW vs vol-target {:.0}% (cap {:.0}×):",
        target_vol * 100.0,
        max_lev
    );
    println!(
        "  {:>8} | {:>7} {:>7} {:>6} | {:>7} {:>7} {:>6} | {:>6} {:>6}",
        "leg_frac", "rawCAGR", "rawShrp", "rawDD", "vtCAGR", "vtShrp", "vtDD", "beta", "corr"
    );
    for frac in [0.1_f64, 0.2, 0.33] {
        let ls: Vec<f64> = rebs
            .iter()
            .map(|r| {
                let len = r.by_mom.len();
                let k = ((len as f64 * frac).floor() as usize).max(1);
                let top = leg(&r.by_mom[len - k..]);
                let bot = leg(&r.by_mom[..k]);
                0.5 * (top - bot) - taker_rt
            })
            .collect();
        let (cagr, sharpe, dd) = stats(&ls);
        let vt = vol_target(&ls);
        let (vc, vs, vd) = stats(&vt);
        let beta = {
            let (mp, mm) = (mean(&ls), mean(&market_series));
            let mut cov = 0.0;
            let mut varm = 0.0;
            for w in 0..ls.len() {
                cov += (ls[w] - mp) * (market_series[w] - mm);
                varm += (market_series[w] - mm) * (market_series[w] - mm);
            }
            if varm > 0.0 { cov / varm } else { 0.0 }
        };
        let corr = ic::pearson(&ls, &market_series);
        println!(
            "  {:>8} | {:>+6.0}% {:>7.2} {:>5.0}% | {:>+6.0}% {:>7.2} {:>5.0}% | {:>+6.2} {:>+6.2}",
            format!("{:.0}%", frac * 100.0),
            100.0 * cagr,
            sharpe,
            100.0 * dd,
            100.0 * vc,
            vs,
            100.0 * vd,
            beta,
            corr
        );
    }
    println!(
        "\n  read: START with the 'WHERE IS THE EDGE?' block — it's the honest diagnostic.\n        \
         If the long-short Sharpe is only positive at skip=0 and goes negative once you skip the\n        \
         most recent period, the 'momentum' is really 1-WEEK SHORT-TERM CONTINUATION: the most\n        \
         fragile, fee-sensitive, fastest-arbitraged signal class — and worth little if its Sharpe\n        \
         merely matches BTC buy&hold. Robust momentum would survive the skip; this universe's does\n        \
         not. The vol-target columns still validate the OVERLAY as a drawdown tool (vtDD < rawDD),\n        \
         which is reusable on any signal. Bottom line: no robust cross-sectional momentum edge here;\n        \
         the only positive cell is short-term continuation that doesn't beat hold risk-adjusted."
    );
    Ok(())
}

/// Cash-and-carry funding harvest: long spot / short perp, delta-neutral, to
/// collect the funding the longs pay. Because the position is price-neutral, the
/// per-settlement return ≈ the funding rate received (the short-perp leg), so we
/// estimate it straight from funding history. Reports, per symbol and pooled, the
/// annualized gross yield, Sharpe, max drawdown (from negative-funding stretches),
/// % of settlements where you PAID, and per-year — plus a net figure after a
/// modest operational drag. IMPORTANT: this is GROSS of basis risk — it assumes
/// the spot/perp legs track perfectly; real carry takes transient mark-to-market
/// hits when the basis blows out during liquidation cascades.
fn run_carry(configs: &[HistoricalRunnerConfig], _overrides: &Overrides) -> Result<()> {
    use chrono::{DateTime, Datelike, Utc};
    use epochalquant::data_sources::binance_funding::load_funding_csv;

    // 8h funding → 3 settlements/day. Annualization + a modest operational drag
    // (periodic hedge rebalancing / rolls); carry is hold-not-trade so this is small.
    let settlements_per_year = 3.0 * 365.0;
    let op_drag_annual = 0.03; // ~3%/yr assumed for rolls/rebalancing/slippage

    // Load each symbol's funding settlements.
    let mut series: Vec<(String, Vec<(i64, f64)>)> = Vec::new();
    for config in configs {
        match load_funding_csv(&config.data_dir, &config.symbol) {
            Ok(p) if p.len() >= 100 => {
                let v: Vec<(i64, f64)> = p.iter().map(|x| (x.time_ms, x.rate)).collect();
                series.push((config.symbol.clone(), v));
            }
            _ => {}
        }
    }
    if series.is_empty() {
        return Err(anyhow::anyhow!("no symbols with funding history"));
    }

    let year_of = |ms: i64| -> i32 {
        DateTime::<Utc>::from_timestamp_millis(ms).map(|d| d.year()).unwrap_or(0)
    };
    // Stats over a per-settlement return stream (return == funding collected).
    let stats = |rets: &[f64]| -> (f64, f64, f64, f64) {
        // (ann_yield, sharpe, max_dd, pct_negative)
        if rets.is_empty() {
            return (0.0, 0.0, 0.0, 0.0);
        }
        let m = mean(rets);
        let sd = stdev(rets);
        let ann = m * settlements_per_year;
        let sharpe = if sd > 0.0 { (m / sd) * settlements_per_year.sqrt() } else { 0.0 };
        let mut eq = 1.0_f64;
        let mut peak = 1.0_f64;
        let mut dd = 0.0_f64;
        for &r in rets {
            eq *= 1.0 + r;
            peak = peak.max(eq);
            if peak > 0.0 {
                dd = dd.max((peak - eq) / peak);
            }
        }
        let neg = rets.iter().filter(|x| **x < 0.0).count() as f64 / rets.len() as f64;
        (ann, sharpe, dd, neg)
    };

    println!("=== CASH-AND-CARRY funding harvest (long spot / short perp, delta-neutral) ===");
    println!("  per-settlement return = funding collected by the short-perp leg; GROSS of basis risk");
    println!("  net_yield = gross annualized − ~{:.0}% operational drag (rolls/rebalancing)", op_drag_annual * 100.0);
    println!(
        "  {:<9} {:>9} {:>8} {:>7} {:>7} {:>6}  per-year gross yield",
        "symbol", "grossYld", "netYld", "Sharpe", "maxDD", "%paid"
    );

    // Per-symbol + accumulate a pooled (equal-weight by timestamp) stream.
    let mut pooled: std::collections::HashMap<i64, (f64, u32)> = std::collections::HashMap::new();
    let mut rows: Vec<(String, f64, f64, f64, f64, Vec<(i32, f64)>)> = Vec::new();
    for (name, v) in &series {
        let rets: Vec<f64> = v.iter().map(|(_, r)| *r).collect();
        let (ann, sharpe, dd, neg) = stats(&rets);
        // Per-year gross yield (mean rate in year × settlements/year).
        let mut by_year: std::collections::BTreeMap<i32, (f64, u32)> = std::collections::BTreeMap::new();
        for (t, r) in v {
            let e = by_year.entry(year_of(*t)).or_insert((0.0, 0));
            e.0 += r;
            e.1 += 1;
            let pe = pooled.entry(*t).or_insert((0.0, 0));
            pe.0 += r;
            pe.1 += 1;
        }
        let yr_yields: Vec<(i32, f64)> = by_year
            .iter()
            .map(|(y, (s, c))| (*y, if *c > 0 { s / *c as f64 * settlements_per_year } else { 0.0 }))
            .collect();
        rows.push((name.clone(), ann, sharpe, dd, neg, yr_yields));
    }
    rows.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    for (name, ann, sharpe, dd, neg, yr) in &rows {
        let years_str: String = yr
            .iter()
            .map(|(y, v)| format!("{y}:{:+.0}%", 100.0 * v))
            .collect::<Vec<_>>()
            .join(" ");
        println!(
            "  {name:<9} {:>+8.1}% {:>+7.1}% {:>7.2} {:>6.1}% {:>5.0}%  {years_str}",
            100.0 * ann,
            100.0 * (ann - op_drag_annual),
            sharpe,
            100.0 * dd,
            100.0 * neg,
        );
    }

    // Pooled equal-weight portfolio: average funding across symbols available at
    // each settlement, in chronological order.
    let mut times: Vec<i64> = pooled.keys().copied().collect();
    times.sort();
    let pooled_rets: Vec<f64> = times.iter().map(|t| { let (s, c) = pooled[t]; s / c as f64 }).collect();
    let (pann, psharpe, pdd, pneg) = stats(&pooled_rets);
    let mut pby: std::collections::BTreeMap<i32, (f64, u32)> = std::collections::BTreeMap::new();
    for t in &times {
        let (s, c) = pooled[t];
        let e = pby.entry(year_of(*t)).or_insert((0.0, 0));
        e.0 += s / c as f64;
        e.1 += 1;
    }
    let pstr: String = pby
        .iter()
        .map(|(y, (s, c))| format!("{y}:{:+.0}%", 100.0 * if *c > 0 { s / *c as f64 * settlements_per_year } else { 0.0 }))
        .collect::<Vec<_>>()
        .join(" ");
    println!("  {:-<9}", "");
    println!(
        "  {:<9} {:>+8.1}% {:>+7.1}% {:>7.2} {:>6.1}% {:>5.0}%  {pstr}",
        "POOLED",
        100.0 * pann,
        100.0 * (pann - op_drag_annual),
        psharpe,
        100.0 * pdd,
        100.0 * pneg,
    );
    println!(
        "  read: this is a prediction-free, delta-neutral YIELD — judge it on net yield & Sharpe,\n        \
         not vs buy&hold. Negative per-year rows = bear-market funding (you PAY); that's the real risk,\n        \
         alongside basis blowouts during cascades which this funding-only model does NOT capture."
    );
    Ok(())
}

/// Approximate minutes per bar for a timeframe string (for horizon math).
fn infer_bar_minutes(timeframe: &str) -> f64 {
    match timeframe {
        "1m" => 1.0,
        "3m" => 3.0,
        "5m" => 5.0,
        "15m" => 15.0,
        "30m" => 30.0,
        "1h" => 60.0,
        "2h" => 120.0,
        "4h" => 240.0,
        "1d" => 1440.0,
        _ => 5.0,
    }
}

/// Pretty-print a holding period given in minutes as "12h" / "4d".
fn fmt_hold(minutes: f64) -> String {
    if minutes >= 1440.0 {
        format!("{}d", (minutes / 1440.0).round() as i64)
    } else {
        format!("{}h", (minutes / 60.0).round() as i64)
    }
}

/// Linear-interpolated quantile of an ascending-sorted slice. `q` in [0,1].
fn quantile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if q <= 0.0 {
        return sorted[0];
    }
    if q >= 1.0 {
        return sorted[sorted.len() - 1];
    }
    let pos = q * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    let frac = pos - lo as f64;
    sorted[lo] * (1.0 - frac) + sorted[hi] * frac
}

/// Ridge regression with an (unpenalized) intercept, solved via the normal
/// equations on the standardized design. `lambda` penalizes the slope terms.
/// Returns `[intercept, b_0, b_1, ...]`. Small feature counts only.
fn ridge_fit(x: &[Vec<f64>], y: &[f64], lambda: f64) -> Vec<f64> {
    let n = x.len();
    let p = if n > 0 { x[0].len() } else { 0 };
    let dim = p + 1; // + intercept
    // Augmented design with a leading 1 column for the intercept.
    let mut ata = vec![vec![0.0_f64; dim]; dim];
    let mut aty = vec![0.0_f64; dim];
    for i in 0..n {
        let mut row = Vec::with_capacity(dim);
        row.push(1.0);
        row.extend_from_slice(&x[i]);
        for a in 0..dim {
            for b in 0..dim {
                ata[a][b] += row[a] * row[b];
            }
            aty[a] += row[a] * y[i];
        }
    }
    // Ridge: add lambda to the diagonal of the slope terms (not the intercept).
    for d in 1..dim {
        ata[d][d] += lambda;
    }
    solve_linear_system(ata, aty)
}

/// Dot of `[intercept, slopes...]` with `[1, features...]`.
fn predict_linear(beta: &[f64], features: &[f64]) -> f64 {
    let mut acc = beta[0];
    for (b, f) in beta[1..].iter().zip(features.iter()) {
        acc += b * f;
    }
    acc
}

/// Gaussian elimination with partial pivoting for a small dense system `a x = b`.
/// Returns the zero vector if the system is singular.
fn solve_linear_system(mut a: Vec<Vec<f64>>, mut b: Vec<f64>) -> Vec<f64> {
    let n = b.len();
    for col in 0..n {
        // Partial pivot.
        let mut piv = col;
        for r in (col + 1)..n {
            if a[r][col].abs() > a[piv][col].abs() {
                piv = r;
            }
        }
        if a[piv][col].abs() < 1e-12 {
            return vec![0.0; n];
        }
        a.swap(col, piv);
        b.swap(col, piv);
        let d = a[col][col];
        for r in (col + 1)..n {
            let f = a[r][col] / d;
            for c in col..n {
                a[r][c] -= f * a[col][c];
            }
            b[r] -= f * b[col];
        }
    }
    let mut x = vec![0.0; n];
    for i in (0..n).rev() {
        let mut s = b[i];
        for c in (i + 1)..n {
            s -= a[i][c] * x[c];
        }
        x[i] = s / a[i][i];
    }
    x
}

/// Verdict for one feature's cross-fold IC. Thresholds are deliberately strict —
/// crypto forward-return ICs are tiny, so a *stable* |IC|≈0.03 with a t-stat
/// past 2 is already a strong candidate, and most rows should read "noise".
/// Non-stationary level features are never promoted to STABLE — their IC is a
/// drift artifact regardless of how stable it looks.
fn ic_verdict(name: &str, s: &epochalquant::research::ic::IcSummary) -> &'static str {
    let a = s.mean_ic.abs();
    let strong = a >= 0.03 && s.sign_stability >= 0.75 && s.t_stat.abs() >= 2.0;
    if is_level_feature(name) {
        return if strong { "level? (likely trend artifact)" } else { "level? (noise)" };
    }
    if strong {
        "<-- STABLE SIGNAL"
    } else if a >= 0.02 && s.sign_stability >= 0.625 {
        "<-- weak/marginal"
    } else {
        "noise"
    }
}

/// Verdict for one feature under the permutation test. The p-value is the gate:
/// it answers "could noise that preserves this market's autocorrelation have
/// produced an IC this big?". We still require the IC to be *stable* across
/// folds (a low p on a sign-flipping feature is a fluke of one regime), and we
/// never promote a non-stationary level feature — clearing the floor on a trend
/// drift is exactly the artifact the IC screen already warns about.
fn perm_verdict(
    name: &str,
    s: &epochalquant::research::ic::IcSummary,
    p: &epochalquant::research::ic::PermIc,
) -> &'static str {
    let significant = p.p_value < 0.05;
    let stable = s.sign_stability >= 0.625;
    if is_level_feature(name) {
        return if significant { "level? (trend artifact, not edge)" } else { "level? (noise)" };
    }
    if significant && stable && p.p_value < 0.01 {
        "<-- SURVIVES (p<0.01, stable)"
    } else if significant && stable {
        "<-- survives floor (p<0.05)"
    } else if significant {
        "significant but UNSTABLE (regime fluke)"
    } else {
        "noise (indistinguishable from null)"
    }
}

/// Fetch the most recent ~1000 funding settlements for `symbol` on a throwaway
/// tokio runtime (the harness is otherwise synchronous). Best-effort: callers
/// treat any error as "no funding data".
fn fetch_funding_blocking(
    symbol: &str,
) -> Result<Vec<epochalquant::data_sources::binance_funding::FundingPoint>> {
    use epochalquant::data_sources::binance_funding::fetch_funding_history;
    let rt = tokio::runtime::Runtime::new().context("building tokio runtime for funding fetch")?;
    rt.block_on(async { fetch_funding_history(symbol, 1000).await })
}

/// Coefficient of determination of predictions vs actuals (test-set mean
/// baseline). 1.0 = perfect, 0 = no better than predicting the mean, <0 = worse.
fn r2(pred: &[f64], actual: &[f64]) -> f64 {
    let n = pred.len().min(actual.len());
    if n < 2 {
        return 0.0;
    }
    let mean_a = actual[..n].iter().sum::<f64>() / n as f64;
    let mut ss_res = 0.0;
    let mut ss_tot = 0.0;
    for i in 0..n {
        ss_res += (actual[i] - pred[i]) * (actual[i] - pred[i]);
        ss_tot += (actual[i] - mean_a) * (actual[i] - mean_a);
    }
    if ss_tot <= 0.0 {
        return 0.0;
    }
    1.0 - ss_res / ss_tot
}

struct SizingMetrics {
    ann_ret: f64,
    ann_vol: f64,
    sharpe: f64,
    max_dd: f64,
    realized_vol: f64,
}

fn sizing_metrics(r: &[f64], bars_per_year: f64) -> SizingMetrics {
    let m = mean(r);
    let sd = stdev(r);
    let ann_ret = m * bars_per_year;
    let ann_vol = sd * bars_per_year.sqrt();
    let sharpe = if ann_vol > 0.0 { ann_ret / ann_vol } else { 0.0 };
    // Equity curve & max drawdown (compounded).
    let mut eq = 1.0_f64;
    let mut peak = 1.0_f64;
    let mut max_dd = 0.0_f64;
    for &x in r {
        eq *= 1.0 + x;
        peak = peak.max(eq);
        if peak > 0.0 {
            max_dd = max_dd.max((peak - eq) / peak);
        }
    }
    SizingMetrics { ann_ret, ann_vol, sharpe, max_dd, realized_vol: sd }
}

fn print_sizing(label: &str, m: &SizingMetrics) {
    println!(
        "  {:<20} {:>9.1} {:>8.1} {:>8.2} {:>7.1} {:>10.5}",
        label,
        m.ann_ret * 100.0,
        m.ann_vol * 100.0,
        m.sharpe,
        m.max_dd * 100.0,
        m.realized_vol,
    );
}

/// RMS of the next `w` per-bar returns after index `i` (forward realized vol).
fn fwd_rms(ret: &[f64], i: usize, w: usize) -> f64 {
    let end = (i + w).min(ret.len().saturating_sub(1));
    let mut s = 0.0;
    let mut c = 0;
    let mut j = i + 1;
    while j <= end {
        s += ret[j] * ret[j];
        c += 1;
        j += 1;
    }
    if c == 0 { 0.0 } else { (s / c as f64).sqrt() }
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.iter().sum::<f64>() / v.len() as f64
}

fn stdev(v: &[f64]) -> f64 {
    let n = v.len();
    if n < 2 {
        return 0.0;
    }
    let m = mean(v);
    (v.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / (n as f64 - 1.0)).sqrt()
}

fn infer_bars_per_year(timeframe: &str) -> f64 {
    match timeframe {
        "1m" => 365.0 * 24.0 * 60.0,
        "5m" => 365.0 * 24.0 * 12.0,
        "15m" => 365.0 * 24.0 * 4.0,
        "1h" => 365.0 * 24.0,
        "4h" => 365.0 * 6.0,
        "1d" => 365.0,
        _ => 365.0 * 24.0 * 12.0,
    }
}

/// Top-`k` features by absolute Pearson correlation with the target, formatted
/// "name=r".
fn pearson_top(features: &[Vec<f64>], labels: &[f64], keys: &[String], k: usize) -> String {
    let ncols = keys.len();
    let mut scored: Vec<(String, f64)> = (0..ncols)
        .map(|j| {
            let col: Vec<f64> = features.iter().map(|row| row[j]).collect();
            (keys[j].clone(), pearson(&col, labels))
        })
        .collect();
    scored.sort_by(|a, b| {
        b.1.abs()
            .partial_cmp(&a.1.abs())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    scored
        .iter()
        .take(k)
        .map(|(name, r)| format!("{name}={r:+.3}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// R² of the best single-feature ordinary-least-squares fit = max Pearson r².
fn best_single_feature_r2(features: &[Vec<f64>], labels: &[f64]) -> f64 {
    let ncols = features.first().map(|r| r.len()).unwrap_or(0);
    (0..ncols)
        .map(|j| {
            let col: Vec<f64> = features.iter().map(|row| row[j]).collect();
            let r = pearson(&col, labels);
            r * r
        })
        .fold(0.0_f64, f64::max)
}

fn pearson(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len().min(y.len());
    if n < 2 {
        return 0.0;
    }
    let nf = n as f64;
    let mx = x[..n].iter().sum::<f64>() / nf;
    let my = y[..n].iter().sum::<f64>() / nf;
    let mut cov = 0.0;
    let mut vx = 0.0;
    let mut vy = 0.0;
    for i in 0..n {
        let dx = x[i] - mx;
        let dy = y[i] - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    if vx <= 0.0 || vy <= 0.0 {
        return 0.0;
    }
    cov / (vx.sqrt() * vy.sqrt())
}

fn evaluate_symbol(
    config: &HistoricalRunnerConfig,
    train_frac: f64,
    overrides: &Overrides,
) -> Result<(MlBacktestReport, f64)> {
    use rust_decimal::prelude::FromPrimitive;
    use rust_decimal::Decimal;

    let bot = build_trading_bot(config)?;
    let klines = load_klines_from_runner_config(config)?;
    let costs = resolve_costs_from_config(config);

    let mut indicator_cfg = bot
        .indicator_config
        .clone()
        .context("bot has no indicator_config")?;

    // The shipped config sets ml_weight=0, which zeroes any ML contribution at
    // the scoring step regardless of the prediction. Let the caller raise it so
    // the model can actually move trades.
    if let Some(w) = overrides.ml_weight {
        indicator_cfg.ml_weight = Decimal::from_f64(w).unwrap_or(indicator_cfg.ml_weight);
    }

    // Start from whatever the config carried, then force ML on with diagnostics
    // so the train-time R²/accuracy and feature importances get computed.
    let mut ml_config: MlConfig = indicator_cfg.ml_config.clone().unwrap_or_default();
    ml_config.enabled = true;
    if ml_config.walk_forward_folds.is_none() {
        ml_config.walk_forward_folds = Some(4);
    }
    if ml_config.feature_importance.is_none() {
        ml_config.feature_importance = Some(true);
    }
    if let Some(t) = overrides.threshold {
        ml_config.prediction_threshold = Decimal::from_f64(t);
    }
    if let Some(h) = overrides.horizon {
        ml_config.horizon = Some(h);
    }
    if let Some(e) = overrides.epochs {
        ml_config.epochs = Some(e);
    }
    // Keep the indicator_cfg copy and the ml_config copy consistent so the
    // backtest's embedded ml_config matches what we trained with.
    indicator_cfg.ml_config = Some(ml_config.clone());

    let report = train_and_backtest_ml_for_bot(
        &bot,
        &indicator_cfg,
        &ml_config,
        &klines,
        INITIAL_BALANCE,
        costs,
        BacktestRules::default(),
        train_frac,
    )?;

    let buy_hold_pct = buy_and_hold_return_pct(&klines, train_frac);
    Ok((report, buy_hold_pct))
}

/// Buy-and-hold over the same test slice the report scored. Mirrors the
/// split/clamp logic inside `train_and_backtest_ml_for_bot` so the reference is
/// apples-to-apples.
fn buy_and_hold_return_pct(klines: &[epochalquant::brokers::traits::Kline], train_frac: f64) -> f64 {
    let frac = train_frac.clamp(0.3, 0.9);
    let split = ((klines.len() as f64) * frac).round() as usize;
    let split = split.clamp(50, klines.len().saturating_sub(20));
    let test = &klines[split..];
    if test.len() < 2 {
        return 0.0;
    }
    let first = test.first().map(|k| k.close).unwrap_or_default();
    let last = test.last().map(|k| k.close).unwrap_or_default();
    use rust_decimal::prelude::ToPrimitive;
    let first = first.to_f64().unwrap_or(0.0);
    let last = last.to_f64().unwrap_or(0.0);
    if first <= 0.0 {
        return 0.0;
    }
    (last / first - 1.0) * 100.0
}

fn print_report(report: &MlBacktestReport, buy_hold_pct: f64) {
    println!("=== {} {} ===", report.symbol, report.timeframe);
    println!(
        "  data: {} train candles ({} samples), {} test candles | model: {}",
        report.train_candles, report.train_samples, report.test_candles, report.model_kind
    );

    if let Some(m) = &report.train_metrics {
        println!("  train diagnostics (held-out validation during fit):");
        println!(
            "    val R²={:.4}  directional_acc={:.1}%  val_MAE={:.5}  train_loss={:.6}  val_loss={:.6}  epochs={}",
            m.val_r2,
            m.val_directional_accuracy * 100.0,
            m.val_mae,
            m.final_train_loss,
            m.final_val_loss,
            m.epochs_run,
        );
        if !m.walk_forward_folds.is_empty() {
            let accs: Vec<String> = m
                .walk_forward_folds
                .iter()
                .map(|f| format!("{:.0}%", f.val_directional_accuracy * 100.0))
                .collect();
            println!(
                "    walk-forward folds ({}): directional_acc per fold = [{}]",
                m.walk_forward_folds.len(),
                accs.join(", ")
            );
        }
        // A quick read on whether the model learned anything generalizable.
        let verdict = if m.val_r2 > 0.0 && m.val_directional_accuracy > 0.52 {
            "learned signal (R²>0 AND >52% directional)"
        } else if m.val_directional_accuracy > 0.52 {
            "weak edge (directional>52% but R²<=0)"
        } else {
            "no generalizable edge (≈ coin flip / worse than mean)"
        };
        println!("    -> {verdict}");
    } else {
        println!("  train diagnostics: (none reported)");
    }

    if let Some(importance) = &report.feature_importance {
        let mut ranked = importance.clone();
        ranked.sort_by(|a, b| b.importance.partial_cmp(&a.importance).unwrap_or(std::cmp::Ordering::Equal));
        let top: Vec<String> = ranked
            .iter()
            .take(5)
            .map(|f| format!("{}={:.4}", f.feature, f.importance))
            .collect();
        println!("  top features: {}", top.join(", "));
    }

    println!("  backtest on held-out test slice:");
    print_backtest_line("baseline (no ML)", &report.baseline);
    print_backtest_line("ML-enabled     ", &report.ml_enabled);
    println!("    buy & hold      : return={buy_hold_pct:+.2}%");
    println!(
        "    ML uplift vs baseline: {:+.2} pts | ML vs buy&hold: {:+.2} pts\n",
        report.uplift_return_pct,
        report.ml_enabled.return_pct - buy_hold_pct,
    );
}

fn print_backtest_line(label: &str, r: &epochalquant::research::BacktestReport) {
    let sharpe = r
        .sharpe_ratio
        .map(|s| format!("{s:.2}"))
        .unwrap_or_else(|| "n/a".to_string());
    println!(
        "    {label}: return={:+.2}%  trades={}  win={:.0}%  maxDD={:.1}%  sharpe={sharpe}  final=${:.0}",
        r.return_pct,
        r.total_trades,
        r.win_rate * 100.0,
        r.max_drawdown * 100.0,
        r.final_balance,
    );
}

fn print_summary(summary: &[(String, f64, f64, f64)]) {
    if summary.is_empty() {
        return;
    }
    println!("================ SUMMARY (held-out test return %) ================");
    println!(
        "{:<10} {:>12} {:>12} {:>12} {:>14}",
        "symbol", "baseline", "ml", "buy&hold", "ml-uplift"
    );
    let mut ml_wins = 0;
    let mut uplift_sum = 0.0;
    for (sym, base, ml, bh) in summary {
        let uplift = ml - base;
        if uplift > 0.0 {
            ml_wins += 1;
        }
        uplift_sum += uplift;
        println!("{sym:<10} {base:>11.2}% {ml:>11.2}% {bh:>11.2}% {uplift:>+13.2}");
    }
    println!("-----------------------------------------------------------------");
    println!(
        "ML beat baseline on {}/{} symbols | mean uplift {:+.2} pts",
        ml_wins,
        summary.len(),
        uplift_sum / summary.len() as f64,
    );
}
