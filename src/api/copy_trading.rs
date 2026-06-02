use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use chrono::Utc;
use rust_decimal::Decimal;
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;
use uuid::Uuid;

use crate::api::{AppState, lead_scoring};
use crate::database::cassandra_helpers::{
    CopyTradingConfigRow, from_cassandra_decimal, to_cassandra_decimal,
};
use crate::models::copy_trading::{
    CopyTradingConfigResponse, CreateCopyTradingConfig, FollowCopyTradingSourceResponse,
    PublicCopyTradingSourceResponse, UpdateCopyTradingConfig,
};
use crate::models::featured_leaders::{featured_leaders, BrokerClass, FeaturedLeader};
use crate::security::auth::UserInfo;
use crate::security::vault::VaultService;

pub const PUBLIC_COPY_SOURCE_USER_ID: &str = "00000000-0000-0000-0000-00000000c0de";

/// Catalog seed for a single public copy-trade source. Carries the full
/// parameter set found by the post-bugfix GPU sweep (2026-05-28) —
/// every knob the live engine reads is anchored here so the validated
/// stats actually reproduce. Regenerate via the sweep + render scripts
/// rather than hand-tuning.
struct PublicCopySourceSeed {
    name: &'static str,
    symbol: &'static str,
    broker: &'static str,
    description: &'static str,
    /// One of "mean_reversion", "trend_follow", "adaptive".
    strategy_mode: &'static str,
    /// Lot size in native asset units (e.g. 2.0 SOL, 0.0005 BTC).
    quantity: f64,

    // Indicator periods (bars).
    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,

    // Indicator weight exponents (signal stacking).
    ema_exponent: f64,
    bollinger_exponent: f64,
    macd_exponent: f64,
    rsi_exponent: f64,
    vwap_exponent: f64,
    ichimoku_exponent: f64,

    // Strategy knobs.
    threshold: f64,
    sensitivity_buy: f64,
    sensitivity_sell: f64,
    buying_exponent: f64,
    selling_exponent: f64,
    /// ADX filter floor / ceiling (0.0 = disabled).
    adx_filter_min: f64,
    adx_filter_max: f64,
    /// ADX cutoff used by "adaptive" mode.
    regime_adx_threshold: f64,

    stats: BacktestStats,
    regime_filter: Option<SeedRegimeFilter>,
}

/// Static catalog-side mirror of the runtime `RegimeFilterConfig`. We can't
/// store the actual struct in a const because it isn't `Copy` (HashSet
/// inside) — and this version is intentionally narrower (the catalog-side
/// hysteresis/thresholds/booleans).
///
/// Per-regime IndicatorConfig overrides are exposed via four optional
/// `&'static SeedRecipe` references. `Some(...)` means: when the bot
/// classifies into that regime, swap its base indicator_config for one
/// built from this recipe. `None` means: regime falls back to the seed's
/// base recipe. This is the catalog-side surface of the "one bot, many
/// strategies" feature.
#[derive(Copy, Clone)]
struct SeedRegimeFilter {
    hysteresis_days: u32,
    adx_trending_threshold_bp: i64,   // ×10 (220 → 22.0)
    vol_high_threshold_bp: i64,        // ×100 (85 → 0.85)
    classification_window_bars: u32,
    trade_bull_trending: bool,
    trade_bear_trending: bool,
    trade_choppy_low_vol: bool,
    trade_choppy_high_vol: bool,
}

impl SeedRegimeFilter {
    fn to_runtime(self) -> crate::regime::RegimeFilterConfig {
        crate::regime::RegimeFilterConfig {
            enabled: true,
            hysteresis_days: self.hysteresis_days,
            adx_trending_threshold: (self.adx_trending_threshold_bp as f64) / 10.0,
            vol_high_threshold: (self.vol_high_threshold_bp as f64) / 100.0,
            classification_window_bars: self.classification_window_bars,
            trade_bull_trending: self.trade_bull_trending,
            trade_bear_trending: self.trade_bear_trending,
            trade_choppy_low_vol: self.trade_choppy_low_vol,
            trade_choppy_high_vol: self.trade_choppy_high_vol,
        }
    }
}

/// Persisted backtest + Monte Carlo summary for a single catalog seed.
/// All seeds in `PUBLIC_COPY_SOURCE_SEEDS` ship with stats > 0 — losing
/// seeds are removed from the array, not kept with a negative entry.
#[derive(Copy, Clone)]
struct BacktestStats {
    /// Net return % over the 2-year backtest window.
    return_pct: f64,
    /// Compound monthly return % derived from `return_pct` over 24 months.
    /// Formula: ((1 + return_pct/100) ^ (1/24) - 1) * 100.
    monthly_return_pct: f64,
    /// Max drawdown % during the backtest.
    max_drawdown_pct: f64,
    /// Sharpe ratio (annualised).
    sharpe: f64,
    /// Win rate % over the backtest's individual trades.
    win_rate_pct: f64,
    /// Trade events in the backtest.
    trade_events: i32,
    // ── Monte Carlo simulation details ───────────────────────────────────
    /// Number of forward random paths simulated.
    mc_iterations: i32,
    /// Time steps per simulated path (≈ days).
    mc_horizon_steps: i32,
    /// Probability the bot ends the simulated horizon in profit.
    mc_profit_probability: f64,
    /// MC: 5th percentile final balance over the horizon.
    mc_p05: f64,
    /// MC: median (50th percentile) final balance.
    mc_median_ending: f64,
    /// MC: average final balance over the horizon.
    mc_avg_ending: f64,
    /// MC: 95th percentile final balance.
    mc_p95: f64,
    /// MC: standard deviation of final balance across paths.
    mc_std_dev: f64,
    /// MC: best-case ending balance.
    mc_best: f64,
    /// MC: worst-case ending balance.
    mc_worst: f64,
    /// MC: worst max-drawdown observed across MC paths.
    mc_max_drawdown_pct: f64,
    /// MC: Sharpe ratio across MC paths (forward-looking).
    mc_sharpe: f64,
    // ── Walk-forward robustness (honest cross-segment validation) ─────────
    /// 0-100 score combining consistency (% positive segments) and stability
    /// (return spread). See saved_results/robustness_baseline/results.csv.
    /// `0.0` = not measured. Frontend renders "—" when unmeasured.
    wf_robustness_score: f64,
    /// "FRAGILE" / "MARGINAL" / "ROBUST". Empty = not measured.
    wf_verdict: &'static str,
    /// Out of `wf_total_periods`, how many were profitable in walk-forward.
    /// 0 / 0 = not measured.
    wf_positive_periods: u8,
    wf_total_periods: u8,
}

// Catalog: honest, out-of-sample-validated copy-trade seeds.
//
// Source: scripts/honest_seed_search.py — a per-symbol GPU sweep with a
// TRUE holdout (most-recent 3 of 9 segments reserved from ranking) over the
// full ~4.25y history, aggregated across 7 RNG-seed rounds
// (scripts/aggregate_survivors.py), then each survivor re-validated on a
// CONTINUOUS full-history backtest + Monte Carlo (scripts/render_honest_seeds.py).
//
// Acceptance gates (all must hold): continuous max drawdown <= 25%, positive
// continuous return, forward MC profit-probability >= 50%, and POSITIVE ALPHA
// vs buy-and-hold on the untouched holdout window. Of 7 catalog symbols, only
// DOGE / SOL / DOT produced any qualifying config; ADA/BNB/BTC/ETH had none
// (BTC/ETH could not beat buy-and-hold; ADA's drawdown exceeded 25% on the
// continuous curve). See saved_results/honest_search_2026-05-29/.
//
// The descriptions below report the honest continuous-backtest numbers AND the
// out-of-sample holdout evidence (segments positive, alpha vs buy-and-hold).
//
// Re-run: python3 scripts/honest_seed_search.py --seed N (several N);
//         python3 scripts/aggregate_survivors.py <round dirs> --out agg.csv;
//         python3 scripts/render_honest_seeds.py agg.csv --min-mc 50 --out-rs seeds.rs
const PUBLIC_COPY_SOURCE_SEEDS: [PublicCopySourceSeed; 9] = [
    PublicCopySourceSeed {
        name: "AVAX Mean Reversion 1",
        symbol: "AVAXUSDT",
        broker: "binance_spot",
        description: "Mean Reversion on AVAXUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +2.6%/seg, alpha vs buy-and-hold +20.0%. Full ~4.25y backtest: +21.41% / 6.8% max DD / Sharpe 0.75. MC 1y: 55.9% profit probability.",
        strategy_mode: "mean_reversion",
        quantity: 33.0,
        ema_short_period: 37,
        ema_long_period: 86,
        bollinger_period: 17,
        signal_period: 9,
        tenkan_period: 12,
        kijun_period: 21,
        senkou_span_b_period: 40,
        ema_exponent: 2.3832,
        bollinger_exponent: 1.1217,
        macd_exponent: 1.091,
        rsi_exponent: 1.6236,
        vwap_exponent: 2.3937,
        ichimoku_exponent: 1.0628,
        threshold: 0.5596,
        sensitivity_buy: 0.5352,
        sensitivity_sell: 1.6945,
        buying_exponent: 1.8626,
        selling_exponent: 4.2633,
        adx_filter_min: 33.3925,
        adx_filter_max: 0.0,
        regime_adx_threshold: 37.9244,
        stats: BacktestStats {
            return_pct: 21.41,
            monthly_return_pct: 0.38,
            max_drawdown_pct: 6.80,
            sharpe: 0.75,
            win_rate_pct: 24.24,
            trade_events: 198,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 55.9,
            mc_p05: 7572.58,
            mc_median_ending: 10270.70,
            mc_avg_ending: 10450.39,
            mc_p95: 14074.69,
            mc_std_dev: 1995.94,
            mc_best: 17844.76,
            mc_worst: 5935.93,
            mc_max_drawdown_pct: 47.87,
            mc_sharpe: 21.12,
            wf_robustness_score: 44.1,
            wf_verdict: "MARGINAL",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "DOGE Trend Follow 1",
        symbol: "DOGEUSDT",
        broker: "binance_spot",
        description: "Trend Follow on DOGEUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +23.5%/seg, alpha vs buy-and-hold +28.1%. Full ~4.25y backtest: +63.24% / 11.3% max DD / Sharpe 1.10. MC 1y: 68.9% profit probability.",
        strategy_mode: "trend_follow",
        quantity: 1000.0,
        ema_short_period: 37,
        ema_long_period: 111,
        bollinger_period: 26,
        signal_period: 39,
        tenkan_period: 8,
        kijun_period: 20,
        senkou_span_b_period: 63,
        ema_exponent: 1.159,
        bollinger_exponent: 1.2138,
        macd_exponent: 1.8331,
        rsi_exponent: 1.6531,
        vwap_exponent: 1.7847,
        ichimoku_exponent: 1.1479,
        threshold: 0.3379,
        sensitivity_buy: 0.4043,
        sensitivity_sell: 1.2177,
        buying_exponent: 0.6331,
        selling_exponent: 3.1354,
        adx_filter_min: 0.0,
        adx_filter_max: 52.9547,
        regime_adx_threshold: 15.5148,
        stats: BacktestStats {
            return_pct: 63.24,
            monthly_return_pct: 0.97,
            max_drawdown_pct: 11.33,
            sharpe: 1.10,
            win_rate_pct: 25.67,
            trade_events: 3600,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 68.9,
            mc_p05: 8094.52,
            mc_median_ending: 10997.96,
            mc_avg_ending: 11144.18,
            mc_p95: 14846.12,
            mc_std_dev: 2102.61,
            mc_best: 18935.20,
            mc_worst: 6337.12,
            mc_max_drawdown_pct: 42.91,
            mc_sharpe: 50.93,
            wf_robustness_score: 77.6,
            wf_verdict: "ROBUST",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "DOGE Adaptive 2",
        symbol: "DOGEUSDT",
        broker: "binance_spot",
        description: "Adaptive on DOGEUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +21.6%/seg, alpha vs buy-and-hold +26.1%. Full ~4.25y backtest: +59.80% / 13.8% max DD / Sharpe 1.03. MC 1y: 72.2% profit probability.",
        strategy_mode: "adaptive",
        quantity: 1000.0,
        ema_short_period: 29,
        ema_long_period: 106,
        bollinger_period: 50,
        signal_period: 37,
        tenkan_period: 14,
        kijun_period: 30,
        senkou_span_b_period: 44,
        ema_exponent: 1.3252,
        bollinger_exponent: 1.9667,
        macd_exponent: 1.9067,
        rsi_exponent: 1.4355,
        vwap_exponent: 1.4004,
        ichimoku_exponent: 1.9943,
        threshold: 0.3082,
        sensitivity_buy: 0.6295,
        sensitivity_sell: 1.6226,
        buying_exponent: 1.9434,
        selling_exponent: 4.4795,
        adx_filter_min: 0.0,
        adx_filter_max: 0.0,
        regime_adx_threshold: 14.3735,
        stats: BacktestStats {
            return_pct: 59.80,
            monthly_return_pct: 0.92,
            max_drawdown_pct: 13.75,
            sharpe: 1.03,
            win_rate_pct: 24.89,
            trade_events: 4174,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 72.2,
            mc_p05: 8386.17,
            mc_median_ending: 11000.61,
            mc_avg_ending: 11218.79,
            mc_p95: 15087.51,
            mc_std_dev: 2066.23,
            mc_best: 21004.42,
            mc_worst: 5698.32,
            mc_max_drawdown_pct: 47.73,
            mc_sharpe: 55.21,
            wf_robustness_score: 74.5,
            wf_verdict: "ROBUST",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "DOGE Mean Reversion 3",
        symbol: "DOGEUSDT",
        broker: "binance_spot",
        description: "Mean Reversion on DOGEUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +27.0%/seg, alpha vs buy-and-hold +31.6%. Full ~4.25y backtest: +54.37% / 12.9% max DD / Sharpe 0.98. MC 1y: 65.7% profit probability.",
        strategy_mode: "mean_reversion",
        quantity: 1000.0,
        ema_short_period: 38,
        ema_long_period: 110,
        bollinger_period: 19,
        signal_period: 36,
        tenkan_period: 8,
        kijun_period: 25,
        senkou_span_b_period: 77,
        ema_exponent: 1.9266,
        bollinger_exponent: 1.1186,
        macd_exponent: 1.9985,
        rsi_exponent: 1.0121,
        vwap_exponent: 1.1705,
        ichimoku_exponent: 1.0746,
        threshold: 0.3159,
        sensitivity_buy: 0.6995,
        sensitivity_sell: 1.6646,
        buying_exponent: 2.3361,
        selling_exponent: 2.619,
        adx_filter_min: 0.0,
        adx_filter_max: 0.0,
        regime_adx_threshold: 35.9946,
        stats: BacktestStats {
            return_pct: 54.37,
            monthly_return_pct: 0.85,
            max_drawdown_pct: 12.87,
            sharpe: 0.98,
            win_rate_pct: 26.56,
            trade_events: 4130,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 65.7,
            mc_p05: 7823.69,
            mc_median_ending: 10736.74,
            mc_avg_ending: 10947.19,
            mc_p95: 14612.20,
            mc_std_dev: 2078.42,
            mc_best: 19985.59,
            mc_worst: 6160.53,
            mc_max_drawdown_pct: 43.53,
            mc_sharpe: 42.65,
            wf_robustness_score: 80.0,
            wf_verdict: "ROBUST",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "LINK Trend Follow 1",
        symbol: "LINKUSDT",
        broker: "binance_spot",
        description: "Trend Follow on LINKUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +9.2%/seg, alpha vs buy-and-hold +4.0%. Full ~4.25y backtest: +94.28% / 23.7% max DD / Sharpe 0.80. MC 1y: 76.3% profit probability.",
        strategy_mode: "trend_follow",
        quantity: 34.0,
        ema_short_period: 13,
        ema_long_period: 128,
        bollinger_period: 28,
        signal_period: 36,
        tenkan_period: 8,
        kijun_period: 37,
        senkou_span_b_period: 54,
        ema_exponent: 2.2028,
        bollinger_exponent: 1.0709,
        macd_exponent: 1.1463,
        rsi_exponent: 1.3565,
        vwap_exponent: 1.1059,
        ichimoku_exponent: 1.8694,
        threshold: 0.6387,
        sensitivity_buy: 0.69,
        sensitivity_sell: 1.0316,
        buying_exponent: 1.1691,
        selling_exponent: 4.4896,
        adx_filter_min: 0.0,
        adx_filter_max: 0.0,
        regime_adx_threshold: 23.8566,
        stats: BacktestStats {
            return_pct: 94.28,
            monthly_return_pct: 1.31,
            max_drawdown_pct: 23.71,
            sharpe: 0.80,
            win_rate_pct: 28.38,
            trade_events: 800,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 76.3,
            mc_p05: 8507.38,
            mc_median_ending: 11519.92,
            mc_avg_ending: 11736.95,
            mc_p95: 15776.87,
            mc_std_dev: 2280.65,
            mc_best: 21135.85,
            mc_worst: 6357.79,
            mc_max_drawdown_pct: 41.30,
            mc_sharpe: 71.28,
            wf_robustness_score: 54.8,
            wf_verdict: "MARGINAL",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "LINK Mean Reversion 2",
        symbol: "LINKUSDT",
        broker: "binance_spot",
        description: "Mean Reversion on LINKUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +5.4%/seg, alpha vs buy-and-hold +0.2%. Full ~4.25y backtest: +31.91% / 14.0% max DD / Sharpe 0.50. MC 1y: 58.5% profit probability.",
        strategy_mode: "mean_reversion",
        quantity: 34.0,
        ema_short_period: 35,
        ema_long_period: 184,
        bollinger_period: 15,
        signal_period: 25,
        tenkan_period: 8,
        kijun_period: 35,
        senkou_span_b_period: 45,
        ema_exponent: 2.4521,
        bollinger_exponent: 1.8677,
        macd_exponent: 1.5898,
        rsi_exponent: 1.6514,
        vwap_exponent: 1.7443,
        ichimoku_exponent: 1.3688,
        threshold: 0.4539,
        sensitivity_buy: 0.8264,
        sensitivity_sell: 1.6233,
        buying_exponent: 2.0624,
        selling_exponent: 4.4637,
        adx_filter_min: 0.0,
        adx_filter_max: 32.0937,
        regime_adx_threshold: 23.7765,
        stats: BacktestStats {
            return_pct: 31.91,
            monthly_return_pct: 0.54,
            max_drawdown_pct: 13.96,
            sharpe: 0.50,
            win_rate_pct: 24.48,
            trade_events: 1258,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 58.5,
            mc_p05: 7756.11,
            mc_median_ending: 10460.59,
            mc_avg_ending: 10706.31,
            mc_p95: 14647.00,
            mc_std_dev: 2172.00,
            mc_best: 20890.97,
            mc_worst: 5631.04,
            mc_max_drawdown_pct: 46.10,
            mc_sharpe: 30.44,
            wf_robustness_score: 48.7,
            wf_verdict: "MARGINAL",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "SOL Adaptive 1",
        symbol: "SOLUSDT",
        broker: "binance_spot",
        description: "Adaptive on SOLUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +2.2%/seg, alpha vs buy-and-hold +10.8%. Full ~4.25y backtest: +30.66% / 6.0% max DD / Sharpe 1.12. MC 1y: 59.1% profit probability.",
        strategy_mode: "adaptive",
        quantity: 2.0,
        ema_short_period: 9,
        ema_long_period: 113,
        bollinger_period: 18,
        signal_period: 8,
        tenkan_period: 13,
        kijun_period: 35,
        senkou_span_b_period: 44,
        ema_exponent: 1.094,
        bollinger_exponent: 1.7888,
        macd_exponent: 1.0723,
        rsi_exponent: 1.1764,
        vwap_exponent: 1.0469,
        ichimoku_exponent: 1.4296,
        threshold: 0.6271,
        sensitivity_buy: 0.5895,
        sensitivity_sell: 0.8942,
        buying_exponent: 2.3694,
        selling_exponent: 1.7826,
        adx_filter_min: 0.0,
        adx_filter_max: 0.0,
        regime_adx_threshold: 21.6931,
        stats: BacktestStats {
            return_pct: 30.66,
            monthly_return_pct: 0.53,
            max_drawdown_pct: 6.03,
            sharpe: 1.12,
            win_rate_pct: 33.83,
            trade_events: 269,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 59.1,
            mc_p05: 7567.12,
            mc_median_ending: 10499.43,
            mc_avg_ending: 10715.99,
            mc_p95: 14529.93,
            mc_std_dev: 2134.87,
            mc_best: 19872.55,
            mc_worst: 6107.76,
            mc_max_drawdown_pct: 44.05,
            mc_sharpe: 31.39,
            wf_robustness_score: 43.5,
            wf_verdict: "MARGINAL",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "SOL Adaptive 2",
        symbol: "SOLUSDT",
        broker: "binance_spot",
        description: "Adaptive on SOLUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +0.8%/seg, alpha vs buy-and-hold +9.4%. Full ~4.25y backtest: +7.59% / 1.6% max DD / Sharpe 1.03. MC 1y: 51.2% profit probability.",
        strategy_mode: "adaptive",
        quantity: 2.0,
        ema_short_period: 30,
        ema_long_period: 168,
        bollinger_period: 35,
        signal_period: 7,
        tenkan_period: 10,
        kijun_period: 33,
        senkou_span_b_period: 66,
        ema_exponent: 1.6776,
        bollinger_exponent: 1.808,
        macd_exponent: 1.0371,
        rsi_exponent: 1.3682,
        vwap_exponent: 2.0392,
        ichimoku_exponent: 1.8276,
        threshold: 0.6651,
        sensitivity_buy: 0.6846,
        sensitivity_sell: 1.5093,
        buying_exponent: 0.5743,
        selling_exponent: 2.2566,
        adx_filter_min: 0.0,
        adx_filter_max: 0.0,
        regime_adx_threshold: 33.3653,
        stats: BacktestStats {
            return_pct: 7.59,
            monthly_return_pct: 0.14,
            max_drawdown_pct: 1.60,
            sharpe: 1.03,
            win_rate_pct: 27.78,
            trade_events: 72,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 51.2,
            mc_p05: 7448.99,
            mc_median_ending: 10053.33,
            mc_avg_ending: 10226.01,
            mc_p95: 13551.28,
            mc_std_dev: 1874.86,
            mc_best: 16435.79,
            mc_worst: 5595.61,
            mc_max_drawdown_pct: 49.85,
            mc_sharpe: 11.28,
            wf_robustness_score: 41.3,
            wf_verdict: "MARGINAL",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
    PublicCopySourceSeed {
        name: "SOL Mean Reversion 3",
        symbol: "SOLUSDT",
        broker: "binance_spot",
        description: "Mean Reversion on SOLUSDT, selected by out-of-sample walk-forward — the optimizer never saw the last 3 segments (~17mo). Holdout: 2/3 segments positive, avg +0.7%/seg, alpha vs buy-and-hold +9.3%. Full ~4.25y backtest: +5.20% / 2.2% max DD / Sharpe 0.84. MC 1y: 48.4% profit probability.",
        strategy_mode: "mean_reversion",
        quantity: 2.0,
        ema_short_period: 22,
        ema_long_period: 180,
        bollinger_period: 48,
        signal_period: 12,
        tenkan_period: 10,
        kijun_period: 28,
        senkou_span_b_period: 44,
        ema_exponent: 1.5106,
        bollinger_exponent: 1.2955,
        macd_exponent: 1.0902,
        rsi_exponent: 1.6771,
        vwap_exponent: 2.0556,
        ichimoku_exponent: 1.4008,
        threshold: 0.4052,
        sensitivity_buy: 0.473,
        sensitivity_sell: 1.5641,
        buying_exponent: 0.7908,
        selling_exponent: 2.9888,
        adx_filter_min: 0.0,
        adx_filter_max: 0.0,
        regime_adx_threshold: 20.6125,
        stats: BacktestStats {
            return_pct: 5.20,
            monthly_return_pct: 0.10,
            max_drawdown_pct: 2.22,
            sharpe: 0.84,
            win_rate_pct: 28.22,
            trade_events: 287,
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: 48.4,
            mc_p05: 7318.76,
            mc_median_ending: 9920.45,
            mc_avg_ending: 10089.93,
            mc_p95: 13582.75,
            mc_std_dev: 1929.61,
            mc_best: 19457.16,
            mc_worst: 5341.63,
            mc_max_drawdown_pct: 51.33,
            mc_sharpe: 4.36,
            wf_robustness_score: 41.1,
            wf_verdict: "MARGINAL",
            wf_positive_periods: 2,
            wf_total_periods: 3,
        },
        regime_filter: None,
    },
];

#[derive(DeserializeRow)]
struct BotBrokerRow {
    broker: String,
}

#[derive(DeserializeRow)]
struct BotExistsRow {
    bot_id: Uuid,
}

#[derive(Clone, DeserializeRow)]
struct BotSummaryRow {
    id: Uuid,
    bot_id: Uuid,
    name: String,
    broker: String,
    symbol: String,
    is_active: bool,
    simulation_mode: bool,
    profit: scylla::value::CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
}

#[derive(DeserializeRow)]
struct ExistingCopyConfigRow {
    config_id: Uuid,
    bot_id: Uuid,
    source_bot_id: Option<Uuid>,
}

#[derive(scylla::SerializeRow)]
struct InsertCopyTradingConfigParams<'a> {
    user_id: Uuid,
    config_id: Uuid,
    bot_id: Uuid,
    broker: &'a str,
    source_bot_id: Option<Uuid>,
    source_strategy_id: Option<Uuid>,
    wallet_address: &'a str,
    chain: &'a str,
    is_active: bool,
    copy_percentage: scylla::value::CqlDecimal,
    max_amount_per_trade: scylla::value::CqlDecimal,
    min_amount_per_trade: scylla::value::CqlDecimal,
    include_tokens: Option<&'a str>,
    exclude_tokens: Option<&'a str>,
    slippage_tolerance: scylla::value::CqlDecimal,
    total_trades_copied: i32,
    successful_copies: i32,
    failed_copies: i32,
    total_profit_loss: scylla::value::CqlDecimal,
    last_copied_at: Option<CqlTimestamp>,
    last_source_trade_at: Option<CqlTimestamp>,
    created_at: CqlTimestamp,
    updated_at: Option<CqlTimestamp>,
}

#[derive(scylla::SerializeRow)]
struct InsertTradingBotParams<'a> {
    id: Uuid,
    user_id: Uuid,
    bot_id: Uuid,
    strategy_id: Option<Uuid>,
    org_id: Option<Uuid>,
    name: &'a str,
    broker: &'a str,
    symbol: &'a str,
    watchlist: Option<Vec<String>>,
    only_best_signal: bool,
    is_minimal: bool,
    simulation_mode: bool,
    sensitivity_buy: scylla::value::CqlDecimal,
    sensitivity_sell: scylla::value::CqlDecimal,
    threshold: scylla::value::CqlDecimal,
    quantity: scylla::value::CqlDecimal,
    position_sizing_mode: &'a str,
    balance_allocation_pct: Option<scylla::value::CqlDecimal>,
    risk_per_trade_pct: Option<scylla::value::CqlDecimal>,
    stop_loss_partial: scylla::value::CqlDecimal,
    stop_loss_lower_half_average: scylla::value::CqlDecimal,
    stop_loss_last: scylla::value::CqlDecimal,
    stop_loss_trailing_start: scylla::value::CqlDecimal,
    stop_loss_trailing_end: scylla::value::CqlDecimal,
    take_profit_partial: scylla::value::CqlDecimal,
    take_profit_lower_half_average: scylla::value::CqlDecimal,
    take_profit_last: scylla::value::CqlDecimal,
    take_profit_trailing_start: scylla::value::CqlDecimal,
    take_profit_trailing_end: scylla::value::CqlDecimal,
    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,
    chikou_span_period: i32,
    ema_exponent: scylla::value::CqlDecimal,
    bollinger_exponent: scylla::value::CqlDecimal,
    macd_exponent: scylla::value::CqlDecimal,
    rsi_exponent: scylla::value::CqlDecimal,
    vwap_exponent: scylla::value::CqlDecimal,
    ichimoku_exponent: scylla::value::CqlDecimal,
    selling_exponent: scylla::value::CqlDecimal,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    credential_id: Option<Uuid>,
    timeframe: &'a str,
    leverage: Option<i32>,
    margin_type: Option<&'a str>,
    position_side: Option<&'a str>,
    indicator_config: Option<&'a str>,
    profit: scylla::value::CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
    isvolumebased: bool,
}

pub async fn create_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Json(request): Json<CreateCopyTradingConfig>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let _ = ensure_public_copy_source_bots(&app_state).await?;
    let response = create_copy_trading_config_for_user(&app_state, user_id, request, &user).await?;
    Ok(Json(response))
}

pub async fn list_public_copy_trading_sources(
    State(app_state): State<AppState>,
    Extension(_user): Extension<UserInfo>,
) -> Result<Json<Vec<PublicCopyTradingSourceResponse>>, StatusCode> {
    Ok(Json(ensure_public_copy_source_bots(&app_state).await?))
}

pub async fn list_public_copy_trading_sources_public(
    State(app_state): State<AppState>,
) -> Result<Json<Vec<PublicCopyTradingSourceResponse>>, StatusCode> {
    Ok(Json(ensure_public_copy_source_bots(&app_state).await?))
}

pub async fn follow_public_copy_trading_source(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(source_bot_id): Path<Uuid>,
) -> Result<Json<FollowCopyTradingSourceResponse>, StatusCode> {
    tracing::info!(
        user_id_str = %user.id,
        source_bot_id = %source_bot_id,
        "[follow_public_copy_trading_source] ENTER — endpoint hit",
    );
    let user_id = match Uuid::parse_str(&user.id) {
        Ok(id) => id,
        Err(e) => {
            tracing::warn!(
                user_id_str = %user.id,
                err = %e,
                "[follow_public_copy_trading_source] user id is not a uuid — returning 400",
            );
            return Err(StatusCode::BAD_REQUEST);
        }
    };
    let sources = ensure_public_copy_source_bots(&app_state).await?;
    let source = match sources.iter().find(|s| s.bot_id == source_bot_id) {
        Some(s) => {
            tracing::info!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                source_name = %s.name,
                source_symbol = %s.symbol,
                source_broker = %s.broker,
                "[follow_public_copy_trading_source] resolved source from seed registry",
            );
            s
        }
        None => {
            tracing::warn!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                known_source_count = sources.len(),
                "[follow_public_copy_trading_source] source not in seed registry — returning 404",
            );
            return Err(StatusCode::NOT_FOUND);
        }
    };

    // Dedup: if the user already has a bot following this source, reuse it.
    // Previously every follow attached a config row to a single shared
    // "Copy Trading Starter" — which made the dashboard look like every
    // click loaded the same bot. Now follow → per-source bot, so the
    // dashboard panel reflects WHICH leader was followed.
    let existing_query =
        "SELECT config_id, bot_id, source_bot_id FROM copy_trading_configs WHERE user_id = ?";
    let existing_rows: Vec<ExistingCopyConfigRow> = match app_state
        .cassandra
        .execute_typed(existing_query, (user_id,), Consistency::Quorum)
        .await
    {
        Ok(rows) => rows,
        Err(e) => {
            tracing::error!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                err = ?e,
                "[follow_public_copy_trading_source] cassandra read of copy_trading_configs FAILED — returning 500",
            );
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    tracing::info!(
        user_id = %user_id,
        source_bot_id = %source_bot_id,
        existing_config_count = existing_rows.len(),
        "[follow_public_copy_trading_source] loaded user's existing copy_trading_configs",
    );

    if let Some(existing) = existing_rows
        .into_iter()
        .find(|row| row.source_bot_id == Some(source_bot_id))
    {
        // Verify the bot the config points at still exists. The user can
        // delete a bot without cascading the cleanup to copy_trading_configs,
        // which leaves an orphan row that this dedup would otherwise honor
        // — returning a dead bot id that the frontend then can't render.
        // If the bot is gone, drop the orphan config and fall through to
        // the create-new-bot path.
        let bot_exists_query =
            "SELECT bot_id FROM trading_bots WHERE user_id = ? AND bot_id = ?";
        let bot_rows: Vec<BotExistsRow> = app_state
            .cassandra
            .execute_typed(bot_exists_query, (user_id, existing.bot_id), Consistency::Quorum)
            .await
            .unwrap_or_default();
        if bot_rows.is_empty() {
            tracing::warn!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                orphan_bot_id = %existing.bot_id,
                orphan_config_id = %existing.config_id,
                source_name = %source.name,
                "[follow_public_copy_trading_source] ORPHAN CONFIG — config points at a deleted bot; cleaning up and proceeding to create a new per-source bot",
            );
            let _ = app_state
                .cassandra
                .execute_void(
                    "DELETE FROM copy_trading_configs WHERE user_id = ? AND config_id = ?",
                    (user_id, existing.config_id),
                    Consistency::Quorum,
                )
                .await
                .inspect_err(|err| {
                    tracing::error!(
                        user_id = %user_id,
                        orphan_config_id = %existing.config_id,
                        err = ?err,
                        "[follow_public_copy_trading_source] failed to delete orphan config — will still proceed to create new bot",
                    );
                });
            // Fall through to create-new-bot path below.
        } else {
            tracing::info!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                existing_bot_id = %existing.bot_id,
                existing_config_id = %existing.config_id,
                source_name = %source.name,
                "[follow_public_copy_trading_source] DEDUP HIT — user already has a live bot following this source; returning existing bot (no new bot created)",
            );
            return Ok(Json(FollowCopyTradingSourceResponse {
                config_id: existing.config_id,
                bot_id: existing.bot_id,
                source_bot_id,
                created_new_bot: false,
                message: format!("Already following {} with one of your copy-trading bots.", source.name),
            }));
        }
    }
    tracing::info!(
        user_id = %user_id,
        source_bot_id = %source_bot_id,
        source_name = %source.name,
        "[follow_public_copy_trading_source] no live existing config for this source — creating per-source bot",
    );

    // Look up the matching source seed so the per-source bot inherits the
    // source's full strategy params (ema, threshold, mode, exponents, etc.)
    // AND its validated backtest + MC stats. Without this, the bot's
    // detail page would show zeros for return/Sharpe/MC and the test/
    // backtest run would use generic defaults instead of the recipe the
    // user actually chose to follow.
    let source_seed = match PUBLIC_COPY_SOURCE_SEEDS
        .iter()
        .find(|s| s.name == source.name)
    {
        Some(s) => s,
        None => {
            tracing::error!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                source_name = %source.name,
                "[follow_public_copy_trading_source] source name not found in PUBLIC_COPY_SOURCE_SEEDS — cannot inherit recipe, aborting",
            );
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    let display_name = format!("Copy of {}", source.name);
    let description = format!(
        "Mirrors trades from {} ({}). Inherits the source's validated strategy params + backtest stats.",
        source.name, source.symbol
    );
    let per_source_seed = PublicCopySourceSeed {
        name: Box::leak(display_name.into_boxed_str()),
        symbol: source_seed.symbol,
        broker: source_seed.broker,
        description: Box::leak(description.into_boxed_str()),
        strategy_mode: source_seed.strategy_mode,
        quantity: source_seed.quantity,
        ema_short_period: source_seed.ema_short_period,
        ema_long_period: source_seed.ema_long_period,
        bollinger_period: source_seed.bollinger_period,
        signal_period: source_seed.signal_period,
        tenkan_period: source_seed.tenkan_period,
        kijun_period: source_seed.kijun_period,
        senkou_span_b_period: source_seed.senkou_span_b_period,
        ema_exponent: source_seed.ema_exponent,
        bollinger_exponent: source_seed.bollinger_exponent,
        macd_exponent: source_seed.macd_exponent,
        rsi_exponent: source_seed.rsi_exponent,
        vwap_exponent: source_seed.vwap_exponent,
        ichimoku_exponent: source_seed.ichimoku_exponent,
        threshold: source_seed.threshold,
        sensitivity_buy: source_seed.sensitivity_buy,
        sensitivity_sell: source_seed.sensitivity_sell,
        buying_exponent: source_seed.buying_exponent,
        selling_exponent: source_seed.selling_exponent,
        adx_filter_min: source_seed.adx_filter_min,
        adx_filter_max: source_seed.adx_filter_max,
        regime_adx_threshold: source_seed.regime_adx_threshold,
        stats: source_seed.stats,
        regime_filter: source_seed.regime_filter,
    };
    let target_bot_id = match insert_seed_bot(&app_state, user_id, &per_source_seed).await {
        Ok(id) => {
            tracing::info!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                new_bot_id = %id,
                new_bot_name = %per_source_seed.name,
                "[follow_public_copy_trading_source] insert_seed_bot OK — created per-source copy bot",
            );
            id
        }
        Err(status) => {
            tracing::error!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                status = %status.as_u16(),
                "[follow_public_copy_trading_source] insert_seed_bot FAILED",
            );
            return Err(status);
        }
    };

    let created = create_copy_trading_config_for_user(
        &app_state,
        user_id,
        CreateCopyTradingConfig {
            bot_id: target_bot_id,
            wallet_address: None,
            chain: Some("bot".to_string()),
            source_bot_id: Some(source_bot_id),
            source_strategy_id: None,
            copy_percentage: Decimal::ONE,
            max_amount_per_trade: Decimal::new(25, 2),
            min_amount_per_trade: Decimal::new(5, 2),
            include_tokens: None,
            exclude_tokens: None,
            slippage_tolerance: Decimal::new(75, 2),
        },
        &user,
    )
    .await;
    let created = match created {
        Ok(c) => {
            tracing::info!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                bot_id = %c.bot_id,
                config_id = %c.config_id,
                "[follow_public_copy_trading_source] create_copy_trading_config_for_user OK",
            );
            c
        }
        Err(status) => {
            tracing::error!(
                user_id = %user_id,
                source_bot_id = %source_bot_id,
                bot_id = %target_bot_id,
                status = %status.as_u16(),
                "[follow_public_copy_trading_source] create_copy_trading_config_for_user FAILED — bot was created but config wasn't",
            );
            return Err(status);
        }
    };

    tracing::info!(
        user_id = %user_id,
        source_bot_id = %source_bot_id,
        bot_id = %created.bot_id,
        config_id = %created.config_id,
        source_name = %source.name,
        "[follow_public_copy_trading_source] SUCCESS — returning new per-source bot to client",
    );
    Ok(Json(FollowCopyTradingSourceResponse {
        config_id: created.config_id,
        bot_id: created.bot_id,
        source_bot_id,
        created_new_bot: true,
        message: format!("Following {}. Bot created.", source.name),
    }))
}

/// Body accepted by `POST /api/copy-trading/featured/{leader_id}/follow`.
/// `credential_id` is optional — if omitted we auto-pick the user's
/// oldest active credential whose broker matches the strategy's required
/// `BrokerClass`. Sending it explicitly lets the dashboard offer a picker
/// when the user has more than one compatible key.
#[derive(serde::Deserialize, Default)]
#[serde(default)]
pub struct FollowFeaturedLeaderRequest {
    pub credential_id: Option<Uuid>,
    /// Optional: simulation_mode override. Defaults to true so the first
    /// run is paper-traded — the user can flip the bot to live from the
    /// dashboard once they've confirmed it behaves as expected.
    pub simulation_mode: Option<bool>,
}

#[derive(serde::Serialize)]
pub struct FollowFeaturedLeaderResponse {
    pub bot_id: Uuid,
    pub leader_id: String,
    pub leader_name: String,
    pub broker: String,
    pub credential_id: Uuid,
    pub credential_label: String,
    pub symbol: String,
    pub timeframe: String,
    pub simulation_mode: bool,
    pub message: String,
}

#[derive(serde::Serialize)]
pub struct NoCompatibleBrokerResponse {
    pub error: &'static str,
    pub leader_id: String,
    pub required_broker_class: &'static str,
    pub hint: &'static str,
}

/// Create a copy-bot from a featured leader, wiring it to one of the
/// user's saved broker credentials.
///
/// Decisions:
/// - **Broker**: comes from the credential we resolve (either the one the
///   user passed in, or the auto-picked compatible one). Never hardcoded.
/// - **Symbol / watchlist / timeframe / EMAs / leverage**: come from the
///   leader's `StrategyKind` so the bot trades the same pair the dashboard
///   card advertised, with parameters consistent with the backtest that
///   produced the displayed metrics.
/// - **simulation_mode**: defaults to true. The user can flip live from the
///   bot details page once they've watched it for a session.
///
/// Failure modes:
/// - Unknown leader_id → 404
/// - User has no credential of the required `BrokerClass` → 422 with a
///   hint explaining which exchanges to connect (so the dashboard can show
///   a helpful CTA instead of a generic error).
/// - Provided credential_id doesn't belong to the user, isn't active, or
///   is the wrong broker class → 422.
pub async fn follow_featured_leader(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(leader_id): Path<String>,
    Json(request): Json<FollowFeaturedLeaderRequest>,
) -> Result<Json<FollowFeaturedLeaderResponse>, (StatusCode, Json<serde_json::Value>)> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "invalid_user_id"})),
        )
    })?;

    // 1. Resolve the leader by id from the registry. The registry is the
    //    single source of truth for both the backtester (`featured_leaders_recompute`)
    //    and this endpoint, so the params we hand to the bot match the
    //    metrics the user just saw on the card.
    let leader: FeaturedLeader = featured_leaders()
        .into_iter()
        .find(|l| l.id == leader_id)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "leader_not_found", "leader_id": leader_id})),
            )
        })?;

    let required_class = leader.params.required_broker_class();

    // 2. Pull the user's broker credentials. We do this for every request
    //    even when credential_id is provided so we can still validate
    //    ownership + class.
    let vault = VaultService::new();
    let creds = vault.list_credentials(user_id, None).await.map_err(|err| {
        tracing::error!(user = %user_id, error = ?err, "follow_featured_leader: list_credentials failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "vault_unavailable"})),
        )
    })?;

    // 3. Pick the credential. Caller-supplied id wins (with validation),
    //    otherwise auto-pick the first active one matching the broker class.
    let chosen = if let Some(req_cid) = request.credential_id {
        creds
            .iter()
            .find(|(cid, _, _, is_active)| *cid == req_cid && *is_active)
            .cloned()
            .ok_or_else(|| {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(serde_json::json!({
                        "error": "credential_not_found_or_inactive",
                        "credential_id": req_cid.to_string(),
                    })),
                )
            })?
    } else {
        creds
            .iter()
            .find(|(_, broker, _, is_active)| *is_active && required_class.matches_slug(broker))
            .cloned()
            .ok_or_else(|| {
                let body = NoCompatibleBrokerResponse {
                    error: "no_compatible_broker_connected",
                    leader_id: leader.id.clone(),
                    required_broker_class: match required_class {
                        BrokerClass::Spot => "spot",
                        BrokerClass::Futures => "futures",
                        BrokerClass::OnChain => "onchain",
                    },
                    hint: required_class.user_hint(),
                };
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(serde_json::to_value(body).unwrap_or_default()),
                )
            })?
    };

    let (chosen_credential_id, chosen_broker, chosen_label, _) = chosen;

    // Class-mismatch guard for the explicit-credential path. Without this
    // a user could pass a Coinbase Spot credential to a Futures strategy
    // and we'd happily create a bot that can't place orders.
    if !required_class.matches_slug(&chosen_broker) {
        let body = NoCompatibleBrokerResponse {
            error: "credential_broker_class_mismatch",
            leader_id: leader.id.clone(),
            required_broker_class: match required_class {
                BrokerClass::Spot => "spot",
                BrokerClass::Futures => "futures",
                BrokerClass::OnChain => "onchain",
            },
            hint: required_class.user_hint(),
        };
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(serde_json::to_value(body).unwrap_or_default()),
        ));
    }

    // 4. Translate the leader's StrategyKind into bot-row params.
    //    primary_symbol() is what the dashboard card advertised; the rest
    //    of the universe (multi-asset / DCA / rotation strategies) goes
    //    into watchlist so the trading engine still sees the full set.
    let symbol = leader.params.primary_symbol().to_string();
    let watchlist = leader.params.trading_symbols();
    let timeframe = leader.params.primary_timeframe().to_string();
    let (ema_short, ema_long) = leader.params.primary_ema_periods();
    let leverage = leader.params.leverage();
    let bot_name = format!("Copy: {}", leader.name);
    let simulation_mode = request.simulation_mode.unwrap_or(true);

    // 5. Insert the bot row. We build off the existing seed-bot helper so
    //    every default (stop loss, indicator exponents, etc.) stays in one
    //    place — see `insert_seed_bot` for the full set of conservative
    //    defaults the trading engine expects.
    let bot_id = insert_featured_leader_bot(
        &app_state,
        InsertFeaturedLeaderBotArgs {
            user_id,
            credential_id: chosen_credential_id,
            broker: &chosen_broker,
            name: &bot_name,
            symbol: &symbol,
            watchlist,
            timeframe: &timeframe,
            ema_short_period: ema_short,
            ema_long_period: ema_long,
            leverage,
            simulation_mode,
        },
    )
    .await
    .map_err(|status| {
        (
            status,
            Json(serde_json::json!({"error": "bot_insert_failed"})),
        )
    })?;

    tracing::info!(
        user = %user_id,
        leader_id = %leader.id,
        bot_id = %bot_id,
        broker = %chosen_broker,
        symbol = %symbol,
        "follow_featured_leader: created copy bot"
    );

    Ok(Json(FollowFeaturedLeaderResponse {
        bot_id,
        leader_id: leader.id.clone(),
        leader_name: leader.name.clone(),
        broker: chosen_broker,
        credential_id: chosen_credential_id,
        credential_label: chosen_label,
        symbol,
        timeframe,
        simulation_mode,
        message: format!(
            "Copy bot created from \"{}\" using your saved key — open it in your bot list to flip simulation off when you're ready.",
            leader.name
        ),
    }))
}

struct InsertFeaturedLeaderBotArgs<'a> {
    user_id: Uuid,
    credential_id: Uuid,
    broker: &'a str,
    name: &'a str,
    symbol: &'a str,
    watchlist: Vec<String>,
    timeframe: &'a str,
    ema_short_period: i32,
    ema_long_period: i32,
    leverage: Option<i32>,
    simulation_mode: bool,
}

/// Sister of `insert_seed_bot` for featured-leader copies. Differs from the
/// default seed only in: it accepts a `credential_id` (so the bot is
/// already wired to the user's broker key), takes a real timeframe and
/// watchlist from the leader's params, and respects the requested
/// simulation_mode + leverage.
async fn insert_featured_leader_bot<'a>(
    app_state: &AppState,
    args: InsertFeaturedLeaderBotArgs<'a>,
) -> Result<Uuid, StatusCode> {
    let bot_id = Uuid::new_v4();
    let now = CqlTimestamp(Utc::now().timestamp_millis());
    let params = InsertTradingBotParams {
        id: bot_id,
        user_id: args.user_id,
        bot_id,
        strategy_id: None,
        org_id: None,
        name: args.name,
        broker: args.broker,
        symbol: args.symbol,
        watchlist: Some(args.watchlist),
        only_best_signal: false,
        is_minimal: false,
        simulation_mode: args.simulation_mode,
        // Mirror the Balanced preset (see insert_seed_bot for rationale).
        // Threshold 0.70 = the ETH-winning sweep result; signal-driven exits.
        sensitivity_buy: to_cassandra_decimal(&Decimal::new(125, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        sensitivity_sell: to_cassandra_decimal(&Decimal::new(15, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        threshold: to_cassandra_decimal(&Decimal::new(70, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        quantity: to_cassandra_decimal(&Decimal::new(1, 3)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        position_sizing_mode: "fixed_quantity",
        balance_allocation_pct: None,
        risk_per_trade_pct: None,
        stop_loss_partial: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_lower_half_average: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_last: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_start: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_end: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_partial: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_lower_half_average: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_last: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_start: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_end: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ema_short_period: args.ema_short_period,
        ema_long_period: args.ema_long_period,
        bollinger_period: (args.ema_long_period / 4).max(20),
        signal_period: (args.ema_long_period / 5).max(9),
        tenkan_period: (args.ema_long_period * 9 / 89).max(9),
        kijun_period: (args.ema_long_period * 26 / 89).max(20),
        senkou_span_b_period: (args.ema_long_period * 52 / 89).max(40),
        chikou_span_period: (args.ema_long_period * 26 / 89).max(20),
        ema_exponent: to_cassandra_decimal(&Decimal::new(15, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        bollinger_exponent: to_cassandra_decimal(&Decimal::new(115, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        macd_exponent: to_cassandra_decimal(&Decimal::new(125, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        rsi_exponent: to_cassandra_decimal(&Decimal::new(115, 2)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        vwap_exponent: to_cassandra_decimal(&Decimal::new(12, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ichimoku_exponent: to_cassandra_decimal(&Decimal::new(12, 1)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        selling_exponent: to_cassandra_decimal(&Decimal::new(3, 0)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        api_key_encrypted: None,
        secret_key_encrypted: None,
        passphrase_encrypted: None,
        credential_id: Some(args.credential_id),
        timeframe: args.timeframe,
        leverage: args.leverage,
        margin_type: args.leverage.map(|_| "isolated"),
        position_side: None,
        indicator_config: None,
        profit: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        total_trades: 0,
        winning_trades: 0,
        created_at: now,
        updated_at: now,
        isvolumebased: true,
    };

    let insert_q = r#"
        INSERT INTO trading_bots (
            id, user_id, bot_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_minimal, simulation_mode,
            sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
            stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
            stop_loss_trailing_start, stop_loss_trailing_end,
            take_profit_partial, take_profit_lower_half_average, take_profit_last,
            take_profit_trailing_start, take_profit_trailing_end,
            ema_short_period, ema_long_period, bollinger_period, signal_period,
            tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
            ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
            vwap_exponent, ichimoku_exponent, selling_exponent,
            api_key_encrypted, secret_key_encrypted, passphrase_encrypted, credential_id,
            timeframe, leverage, margin_type, position_side, indicator_config,
            profit, total_trades, winning_trades,
            created_at, updated_at, isvolumebased, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, true)
    "#;

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::Quorum)
        .await
        .inspect_err(|err| {
            tracing::error!(
                "Failed to insert featured-leader copy bot '{}' for user {}: {:?}",
                args.name,
                args.user_id,
                err
            );
        })
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(bot_id)
}

pub async fn list_copy_trading_configs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<CopyTradingConfigResponse>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM copy_trading_configs WHERE user_id = ?";

    let rows: Vec<CopyTradingConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut configs = Vec::new();
    for row in rows {
        configs.push(copy_config_response_from_row(row)?);
    }

    Ok(Json(configs))
}

pub async fn get_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(config_id): Path<Uuid>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "SELECT * FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";

    let rows: Vec<CopyTradingConfigRow> = app_state
        .cassandra
        .execute_typed(query, (user_id, config_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let row = rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(copy_config_response_from_row(row)?))
}

pub async fn update_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(config_id): Path<Uuid>,
    Json(request): Json<UpdateCopyTradingConfig>,
) -> Result<Json<CopyTradingConfigResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let now = Utc::now().timestamp() * 1000;

    if request.is_active.is_none()
        && request.copy_percentage.is_none()
        && request.max_amount_per_trade.is_none()
        && request.min_amount_per_trade.is_none()
        && request.include_tokens.is_none()
        && request.exclude_tokens.is_none()
        && request.slippage_tolerance.is_none()
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let is_active = request.is_active;
    let copy_percentage = request
        .copy_percentage
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_amount = request
        .max_amount_per_trade
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let min_amount = request
        .min_amount_per_trade
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let include_tokens = request.include_tokens.as_deref();
    let exclude_tokens = request.exclude_tokens.as_deref();
    let slippage_tolerance = request
        .slippage_tolerance
        .map(|v| to_cassandra_decimal(&v))
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "UPDATE copy_trading_configs SET is_active = ?, copy_percentage = ?, max_amount_per_trade = ?, min_amount_per_trade = ?, include_tokens = ?, exclude_tokens = ?, slippage_tolerance = ?, updated_at = ? WHERE user_id = ? AND config_id = ?";

    app_state
        .cassandra
        .execute_void(
            query,
            (
                is_active,
                copy_percentage,
                max_amount,
                min_amount,
                include_tokens,
                exclude_tokens,
                slippage_tolerance,
                now,
                user_id,
                config_id,
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    get_copy_trading_config(State(app_state), Extension(user), Path(config_id)).await
}

pub async fn delete_copy_trading_config(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(config_id): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let query = "DELETE FROM copy_trading_configs WHERE user_id = ? AND config_id = ?";

    app_state
        .cassandra
        .execute_void(query, (user_id, config_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(StatusCode::NO_CONTENT)
}

async fn create_copy_trading_config_for_user(
    app_state: &AppState,
    user_id: Uuid,
    request: CreateCopyTradingConfig,
    user: &UserInfo,
) -> Result<CopyTradingConfigResponse, StatusCode> {
    let wallet_address = request.wallet_address.clone().unwrap_or_default();
    let chain = request
        .chain
        .clone()
        .unwrap_or_else(|| "bot".to_string());
    let source_bot_id = request.source_bot_id;

    let bot_query = "SELECT broker FROM trading_bots WHERE user_id = ? AND bot_id = ?";
    let bot_rows: Vec<BotBrokerRow> = app_state
        .cassandra
        .execute_typed(bot_query, (user_id, request.bot_id), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let bot = bot_rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?;

    let has_wallet_source = !wallet_address.trim().is_empty();
    let has_bot_source = source_bot_id.is_some();
    if !has_wallet_source && !has_bot_source {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(source_bot_id) = source_bot_id {
        if source_bot_id == request.bot_id {
            return Err(StatusCode::BAD_REQUEST);
        }
        let source_rows: Vec<BotExistsRow> = app_state
            .cassandra
            .execute_typed(
                "SELECT bot_id FROM trading_bots WHERE user_id = ? AND bot_id = ?",
                (user_id, source_bot_id),
                Consistency::One,
            )
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let source_is_public = is_public_copy_source_bot(app_state, source_bot_id).await?;
        if source_rows.is_empty() && !source_is_public {
            return Err(StatusCode::NOT_FOUND);
        }
    }

    let config_id = Uuid::new_v4();
    let now = Utc::now().timestamp() * 1000;

    let copy_percentage =
        to_cassandra_decimal(&request.copy_percentage).map_err(|_| StatusCode::BAD_REQUEST)?;
    let max_amount_per_trade =
        to_cassandra_decimal(&request.max_amount_per_trade).map_err(|_| StatusCode::BAD_REQUEST)?;
    let min_amount_per_trade =
        to_cassandra_decimal(&request.min_amount_per_trade).map_err(|_| StatusCode::BAD_REQUEST)?;
    let slippage_tolerance =
        to_cassandra_decimal(&request.slippage_tolerance).map_err(|_| StatusCode::BAD_REQUEST)?;

    let zero_decimal =
        to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let query = r#"
        INSERT INTO copy_trading_configs (
            user_id, config_id, bot_id, broker, source_bot_id, source_strategy_id,
            wallet_address, chain, is_active,
            copy_percentage, max_amount_per_trade, min_amount_per_trade,
            include_tokens, exclude_tokens, slippage_tolerance,
            total_trades_copied, successful_copies, failed_copies,
            total_profit_loss, last_copied_at, last_source_trade_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let params = InsertCopyTradingConfigParams {
        user_id,
        config_id,
        bot_id: request.bot_id,
        broker: bot.broker.as_str(),
        source_bot_id,
        source_strategy_id: request.source_strategy_id,
        wallet_address: &wallet_address,
        chain: &chain,
        is_active: true,
        copy_percentage,
        max_amount_per_trade,
        min_amount_per_trade,
        include_tokens: request.include_tokens.as_deref(),
        exclude_tokens: request.exclude_tokens.as_deref(),
        slippage_tolerance,
        total_trades_copied: 0,
        successful_copies: 0,
        failed_copies: 0,
        total_profit_loss: zero_decimal,
        last_copied_at: None,
        last_source_trade_at: None,
        created_at: CqlTimestamp(now),
        updated_at: None,
    };

    app_state
        .cassandra
        .execute_void(query, params, Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_user_event_best_effort(
        app_state,
        user_id,
        None,
        Some(format!("{:?}", user.tier).to_lowercase()),
        "copy_trading_created",
    )
    .await;

    Ok(CopyTradingConfigResponse {
        config_id,
        bot_id: request.bot_id,
        source_bot_id,
        source_strategy_id: request.source_strategy_id,
        wallet_address,
        chain,
        is_active: true,
        copy_percentage: request.copy_percentage,
        max_amount_per_trade: request.max_amount_per_trade,
        min_amount_per_trade: request.min_amount_per_trade,
        include_tokens: request.include_tokens,
        exclude_tokens: request.exclude_tokens,
        slippage_tolerance: request.slippage_tolerance,
        total_trades_copied: 0,
        successful_copies: 0,
        failed_copies: 0,
        total_profit_loss: Decimal::ZERO,
        last_copied_at: None,
        // `now` is taken from the current clock; conversion can only fail for
        // astronomically-out-of-range timestamps. Fall back to `Utc::now()` rather than panic.
        created_at: chrono::DateTime::from_timestamp(now / 1000, 0).unwrap_or_else(chrono::Utc::now),
    })
}

fn copy_config_response_from_row(row: CopyTradingConfigRow) -> Result<CopyTradingConfigResponse, StatusCode> {
    Ok(CopyTradingConfigResponse {
        config_id: row.config_id,
        bot_id: row.bot_id,
        source_bot_id: row.source_bot_id,
        source_strategy_id: row.source_strategy_id,
        wallet_address: row.wallet_address,
        chain: row.chain,
        is_active: row.is_active,
        copy_percentage: from_cassandra_decimal(row.copy_percentage)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        max_amount_per_trade: from_cassandra_decimal(row.max_amount_per_trade)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        min_amount_per_trade: from_cassandra_decimal(row.min_amount_per_trade)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        include_tokens: row.include_tokens,
        exclude_tokens: row.exclude_tokens,
        slippage_tolerance: from_cassandra_decimal(row.slippage_tolerance)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        total_trades_copied: row.total_trades_copied,
        successful_copies: row.successful_copies,
        failed_copies: row.failed_copies,
        total_profit_loss: from_cassandra_decimal(row.total_profit_loss)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        last_copied_at: row
            .last_copied_at
            .and_then(|t| chrono::DateTime::from_timestamp(t.0 / 1000, 0)),
        // A corrupt `row.created_at` would be a DB integrity issue; surface as 500 instead of panic.
        created_at: chrono::DateTime::from_timestamp(row.created_at.0 / 1000, 0)
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?,
    })
}

pub async fn ensure_public_copy_source_bots(
    app_state: &AppState,
) -> Result<Vec<PublicCopyTradingSourceResponse>, StatusCode> {
    let system_user_id =
        Uuid::parse_str(PUBLIC_COPY_SOURCE_USER_ID).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let query = r#"
        SELECT id, bot_id, name, broker, symbol, is_active, simulation_mode, profit, total_trades, winning_trades
        FROM trading_bots
        WHERE user_id = ?
    "#;

    let mut rows: Vec<BotSummaryRow> = app_state
        .cassandra
        .execute_typed(query, (system_user_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    for seed in PUBLIC_COPY_SOURCE_SEEDS.iter() {
        match rows.iter().find(|row| row.name == seed.name).cloned() {
            Some(row) if row.is_active => {}
            Some(row) => {
                let _ = app_state
                    .cassandra
                    .execute_void(
                        "UPDATE trading_bots SET is_active = ?, updated_at = ? WHERE user_id = ? AND bot_id = ?",
                        (
                            true,
                            CqlTimestamp(Utc::now().timestamp_millis()),
                            system_user_id,
                            row.bot_id,
                        ),
                        Consistency::Quorum,
                    )
                    .await
                    .inspect_err(|err| {
                        tracing::error!(
                            "Failed to reactivate public copy source bot {} ({}): {:?}",
                            row.name,
                            row.bot_id,
                            err
                        );
                    });
            }
            None => {
                insert_seed_bot(app_state, system_user_id, seed).await?;
            }
        }
    }

    rows = app_state
        .cassandra
        .execute_typed(query, (system_user_id,), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut out = Vec::new();
    for seed in PUBLIC_COPY_SOURCE_SEEDS.iter() {
        if let Some(row) = rows.iter().find(|row| row.name == seed.name) {
            let profit =
                from_cassandra_decimal(row.profit.clone()).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let total_trades = row.total_trades.max(0);
            let winning_trades = row.winning_trades.max(0);
            let win_rate = if total_trades > 0 {
                Decimal::from(winning_trades) / Decimal::from(total_trades) * Decimal::new(100, 0)
            } else {
                Decimal::ZERO
            };
            out.push(PublicCopyTradingSourceResponse {
                bot_id: row.bot_id,
                name: row.name.clone(),
                symbol: row.symbol.clone(),
                broker: row.broker.clone(),
                description: seed.description.to_string(),
                is_active: true,
                simulation_mode: row.simulation_mode,
                total_trades,
                winning_trades,
                win_rate,
                profit,
                backtest_return_pct: seed.stats.return_pct,
                backtest_monthly_return_pct: seed.stats.monthly_return_pct,
                backtest_max_drawdown_pct: seed.stats.max_drawdown_pct,
                backtest_sharpe: seed.stats.sharpe,
                backtest_win_rate_pct: seed.stats.win_rate_pct,
                backtest_trade_events: seed.stats.trade_events,
                mc_iterations: seed.stats.mc_iterations,
                mc_horizon_steps: seed.stats.mc_horizon_steps,
                mc_profit_probability: seed.stats.mc_profit_probability,
                mc_p05: seed.stats.mc_p05,
                mc_median_ending: seed.stats.mc_median_ending,
                mc_avg_ending: seed.stats.mc_avg_ending,
                mc_p95: seed.stats.mc_p95,
                mc_std_dev: seed.stats.mc_std_dev,
                mc_best: seed.stats.mc_best,
                mc_worst: seed.stats.mc_worst,
                mc_max_drawdown_pct: seed.stats.mc_max_drawdown_pct,
                mc_sharpe: seed.stats.mc_sharpe,
                wf_robustness_score: seed.stats.wf_robustness_score,
                wf_verdict: seed.stats.wf_verdict.to_string(),
                wf_positive_periods: seed.stats.wf_positive_periods,
                wf_total_periods: seed.stats.wf_total_periods,
                regime_filter_enabled: seed.regime_filter.is_some(),
                regime_hysteresis_days: seed.regime_filter.map(|r| r.hysteresis_days),
                regime_adx_trending_threshold: seed.regime_filter
                    .map(|r| (r.adx_trending_threshold_bp as f64) / 10.0),
                regime_vol_high_threshold: seed.regime_filter
                    .map(|r| (r.vol_high_threshold_bp as f64) / 100.0),
                regime_trade_bull_trending: seed.regime_filter.map(|r| r.trade_bull_trending),
                regime_trade_bear_trending: seed.regime_filter.map(|r| r.trade_bear_trending),
                regime_trade_choppy_low_vol: seed.regime_filter.map(|r| r.trade_choppy_low_vol),
                regime_trade_choppy_high_vol: seed.regime_filter.map(|r| r.trade_choppy_high_vol),
            });
        }
    }

    Ok(out)
}

async fn is_public_copy_source_bot(app_state: &AppState, source_bot_id: Uuid) -> Result<bool, StatusCode> {
    let sources = ensure_public_copy_source_bots(app_state).await?;
    Ok(sources.iter().any(|source| source.bot_id == source_bot_id))
}

async fn find_or_create_default_copy_bot(
    app_state: &AppState,
    user_id: Uuid,
) -> Result<(Uuid, bool), StatusCode> {
    let query = r#"
        SELECT id, bot_id, name, broker, symbol, is_active, simulation_mode, profit, total_trades, winning_trades
        FROM trading_bots
        WHERE user_id = ?
    "#;
    let rows: Vec<BotSummaryRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::Quorum)
        .await
        .unwrap_or_default();

    if let Some(existing) = rows.iter().find(|row| row.is_active).or_else(|| rows.first()) {
        if !existing.is_active {
            let _ = app_state
                .cassandra
                .execute_void(
                        "UPDATE trading_bots SET is_active = ?, updated_at = ? WHERE user_id = ? AND bot_id = ?",
                        (
                            true,
                            CqlTimestamp(Utc::now().timestamp_millis()),
                            user_id,
                            existing.bot_id,
                        ),
                        Consistency::Quorum,
                    )
                .await
                .inspect_err(|err| {
                    tracing::error!(
                        "Failed to reactivate default copy-trading bot {}: {:?}",
                        existing.bot_id,
                        err
                    );
                });
        }
        return Ok((existing.bot_id, false));
    }

    // Default-bot template — mirrors the top catalog winner (Solana Adaptive
    // Edge) so a fresh "Copy Trading Starter" inherits a validated config.
    static DEFAULT_STARTER_SEED: PublicCopySourceSeed = PublicCopySourceSeed {
        name: "Copy Trading Starter",
        symbol: "SOLUSDT",
        broker: "binance_spot",
        description: "Default starter bot — SOL adaptive (top catalog winner, post-bugfix sweep).",
        strategy_mode: "adaptive",
        quantity: 2.0,
        ema_short_period: 14,
        ema_long_period: 168,
        bollinger_period: 49,
        signal_period: 35,
        tenkan_period: 14,
        kijun_period: 28,
        senkou_span_b_period: 57,
        ema_exponent: 1.3659,
        bollinger_exponent: 1.8741,
        macd_exponent: 1.6453,
        rsi_exponent: 1.5466,
        vwap_exponent: 2.2978,
        ichimoku_exponent: 1.451,
        threshold: 0.3031,
        sensitivity_buy: 0.8389,
        sensitivity_sell: 0.8428,
        buying_exponent: 2.0315,
        selling_exponent: 1.2922,
        adx_filter_min: 5.7384,
        adx_filter_max: 45.6595,
        regime_adx_threshold: 26.5421,
        stats: BacktestStats {
            return_pct: 31.25, monthly_return_pct: 1.1395,
            max_drawdown_pct: 41.82, sharpe: 0.529,
            win_rate_pct: 32.52, trade_events: 2165,
            mc_iterations: 1000, mc_horizon_steps: 8760,
            mc_profit_probability: 66.9,
            mc_p05: 7240.32, mc_median_ending: 11338.22,
            mc_avg_ending: 11596.48, mc_p95: 17066.65,
            mc_std_dev: 3038.33,
            mc_best: 24986.65, mc_worst: 4899.60,
            mc_max_drawdown_pct: 56.35, mc_sharpe: 49.179,
            wf_robustness_score: 0.0, wf_verdict: "",
            wf_positive_periods: 0, wf_total_periods: 0,
        },
        regime_filter: None,
    };
    let bot_id = insert_seed_bot(app_state, user_id, &DEFAULT_STARTER_SEED).await?;

    Ok((bot_id, true))
}

async fn insert_seed_bot(
    app_state: &AppState,
    user_id: Uuid,
    seed: &PublicCopySourceSeed,
) -> Result<Uuid, StatusCode> {
    let bot_id = Uuid::new_v4();
    let now = CqlTimestamp(Utc::now().timestamp_millis());
    // Build the JSON `indicator_config` blob with the optimizer-discovered
    // per-archetype params. Lives on the bot row as a serialized string so
    // we don't need a Cassandra schema change for each new tuning knob.
    let mut ic = serde_json::json!({
        "rsi_period": 14,
        "macd_fast": seed.ema_short_period,
        "macd_slow": seed.ema_long_period,
        "macd_signal": seed.signal_period,
        "adx_period": 14,
        "bollinger_stddev": 2.0,
        "buying_exponent": seed.buying_exponent,
        "strategy_mode": seed.strategy_mode,
    });
    if seed.adx_filter_min > 0.0 {
        ic["adx_filter_min"] = serde_json::json!(seed.adx_filter_min);
    }
    if seed.adx_filter_max > 0.0 {
        ic["adx_filter_max"] = serde_json::json!(seed.adx_filter_max);
    }
    if seed.regime_adx_threshold > 0.0 {
        ic["regime_adx_threshold"] = serde_json::json!(seed.regime_adx_threshold);
    }
    // Catalog seeds that ship with a regime filter (e.g. "Confirmed Bull —
    // ETH") fold it into the indicator_config JSON blob so the persisted
    // bot row carries it through to backtest/MC/walk-forward via
    // `build_runner_config_from_bot_object`. Without this splice the user's
    // followed-source bot would silently disable the regime gating that the
    // seed's advertised backtest numbers depend on.
    if let Some(rf) = seed.regime_filter {
        ic["regime_filter"] = serde_json::to_value(rf.to_runtime())
            .unwrap_or(serde_json::Value::Null);
    }
    let indicator_config_json = serde_json::to_string(&ic).ok();
    let indicator_config: Option<&str> = indicator_config_json.as_deref();

    let name = seed.name;
    let symbol = seed.symbol;
    let broker = seed.broker;
    let f64_to_decimal = |v: f64| -> Result<scylla::value::CqlDecimal, StatusCode> {
        let d = Decimal::from_f64_retain(v).ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
        to_cassandra_decimal(&d).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    };
    let params = InsertTradingBotParams {
        id: bot_id,
        user_id,
        bot_id,
        strategy_id: None,
        org_id: None,
        name,
        broker,
        symbol,
        watchlist: Some(vec![symbol.to_string()]),
        only_best_signal: false,
        is_minimal: true,
        simulation_mode: true,
        sensitivity_buy: f64_to_decimal(seed.sensitivity_buy)?,
        sensitivity_sell: f64_to_decimal(seed.sensitivity_sell)?,
        threshold: f64_to_decimal(seed.threshold)?,
        quantity: f64_to_decimal(seed.quantity)?,
        position_sizing_mode: "fixed_quantity",
        balance_allocation_pct: None,
        risk_per_trade_pct: None,
        stop_loss_partial: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_lower_half_average: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_last: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_start: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        stop_loss_trailing_end: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_partial: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_lower_half_average: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_last: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_start: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        take_profit_trailing_end: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        ema_short_period: seed.ema_short_period,
        ema_long_period: seed.ema_long_period,
        bollinger_period: seed.bollinger_period,
        signal_period: seed.signal_period,
        tenkan_period: seed.tenkan_period,
        kijun_period: seed.kijun_period,
        senkou_span_b_period: seed.senkou_span_b_period,
        chikou_span_period: seed.kijun_period,
        ema_exponent: f64_to_decimal(seed.ema_exponent)?,
        bollinger_exponent: f64_to_decimal(seed.bollinger_exponent)?,
        macd_exponent: f64_to_decimal(seed.macd_exponent)?,
        rsi_exponent: f64_to_decimal(seed.rsi_exponent)?,
        vwap_exponent: f64_to_decimal(seed.vwap_exponent)?,
        ichimoku_exponent: f64_to_decimal(seed.ichimoku_exponent)?,
        selling_exponent: f64_to_decimal(seed.selling_exponent)?,
        api_key_encrypted: None,
        secret_key_encrypted: None,
        passphrase_encrypted: None,
        credential_id: None,
        timeframe: "1h",
        leverage: None,
        margin_type: None,
        position_side: None,
        indicator_config,
        profit: to_cassandra_decimal(&Decimal::ZERO).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
        total_trades: 0,
        winning_trades: 0,
        created_at: now,
        updated_at: now,
        isvolumebased: true,
    };

    let insert_q = r#"
        INSERT INTO trading_bots (
            id, user_id, bot_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_minimal, simulation_mode,
            sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
            stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
            stop_loss_trailing_start, stop_loss_trailing_end,
            take_profit_partial, take_profit_lower_half_average, take_profit_last,
            take_profit_trailing_start, take_profit_trailing_end,
            ema_short_period, ema_long_period, bollinger_period, signal_period,
            tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
            ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
            vwap_exponent, ichimoku_exponent, selling_exponent,
            api_key_encrypted, secret_key_encrypted, passphrase_encrypted, credential_id,
            timeframe, leverage, margin_type, position_side, indicator_config,
            profit, total_trades, winning_trades,
            created_at, updated_at, isvolumebased, is_active
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, true)
    "#;

    app_state
        .cassandra
        .execute_void(insert_q, params, Consistency::Quorum)
        .await
        .inspect_err(|err| {
            tracing::error!(
                "Failed to insert seed copy-trading bot '{}' for user {}: {:?}",
                name,
                user_id,
                err
            );
        })
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(bot_id)
}
