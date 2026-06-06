//! Shared sampler + config-builder for walk-forward parameter search binaries.
//!
//! Used by both `param_search` (per-symbol) and `param_search_joint`
//! (cross-symbol). Pulled out of the per-symbol binary so the joint binary
//! can re-use the same 22-dim sampling distribution without duplicating
//! the definitions.

use rand::{Rng, RngExt};

use crate::research::{
    BacktestRunSettings, HistoricalBotConfig, HistoricalCsvConfig, HistoricalIndicatorConfig,
    HistoricalRunnerConfig, MonteCarloRunSettings,
};

/// 22-dim random-search candidate: indicator periods, per-indicator
/// exponents, signal aggregation knobs, and strategy mode.
#[derive(Clone, Debug)]
pub struct SampledParams {
    // Strategy / signal aggregation
    pub strategy_mode: &'static str,
    pub threshold: f64,
    pub buying_exponent: f64,
    pub selling_exponent: f64,
    pub sensitivity_buy: f64,
    pub sensitivity_sell: f64,
    pub adx_filter_min: Option<f64>,
    pub adx_filter_max: Option<f64>,
    pub regime_adx_threshold: f64,
    // Per-indicator weight exponents
    pub ema_exponent: f64,
    pub bollinger_exponent: f64,
    pub macd_exponent: f64,
    pub rsi_exponent: f64,
    pub vwap_exponent: f64,
    pub ichimoku_exponent: f64,
    // Indicator periods
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub bollinger_period: i32,
    pub macd_fast: usize,
    pub macd_slow: usize,
    pub macd_signal: usize,
    pub rsi_period: usize,
    pub bollinger_stddev: f64,
    /// "legacy" (full-buffer RSI, effectively dead) or "wilder" (Wilder RSI of
    /// length rsi_period). A/B'd by the search.
    pub rsi_mode: String,
}

pub fn sample<R: Rng + ?Sized>(rng: &mut R) -> SampledParams {
    let modes = ["mean_reversion", "trend_follow", "adaptive"];
    let mode = modes[rng.random_range(0..modes.len())];
    let adx_kind = rng.random_range(0..4u32);
    let (adx_min, adx_max) = match adx_kind {
        0 => (None, None),
        1 => (Some(rng.random_range(5.0..35.0)), None),
        2 => (None, Some(rng.random_range(20.0..60.0))),
        _ => {
            let lo = rng.random_range(5.0..25.0);
            let hi = lo + rng.random_range(6.0..40.0);
            (Some(lo), Some(hi))
        }
    };
    let macd_slow: usize = rng.random_range(80..280);
    let macd_fast: usize = rng.random_range(6..(macd_slow.saturating_sub(8)).min(60));
    let ema_long: i32 = rng.random_range(80..280);
    let ema_short: i32 = rng.random_range(6..(ema_long - 8).min(60));
    SampledParams {
        strategy_mode: mode,
        threshold: rng.random_range(0.20..0.85),
        buying_exponent: rng.random_range(0.30..5.0),
        selling_exponent: rng.random_range(0.30..5.5),
        sensitivity_buy: rng.random_range(0.60..1.9),
        sensitivity_sell: rng.random_range(0.10..1.1),
        adx_filter_min: adx_min,
        adx_filter_max: adx_max,
        regime_adx_threshold: rng.random_range(12.0..40.0),
        ema_exponent: rng.random_range(0.4..3.0),
        bollinger_exponent: rng.random_range(0.4..3.0),
        macd_exponent: rng.random_range(0.4..3.0),
        rsi_exponent: rng.random_range(0.4..3.0),
        vwap_exponent: rng.random_range(0.4..3.5),
        ichimoku_exponent: rng.random_range(0.4..3.0),
        ema_short_period: ema_short,
        ema_long_period: ema_long,
        bollinger_period: rng.random_range(16..80),
        macd_fast,
        macd_slow,
        macd_signal: rng.random_range(8..50),
        rsi_period: rng.random_range(7..28),
        bollinger_stddev: rng.random_range(1.5..3.0),
        rsi_mode: if rng.random_range(0..2) == 0 { "legacy" } else { "wilder" }.to_string(),
    }
}

pub fn perturb<R: Rng + ?Sized>(seed: &SampledParams, rng: &mut R) -> SampledParams {
    let jitter_factor: f64 = rng.random_range(0.85..1.15);
    let jitter_factor_loose: f64 = rng.random_range(0.75..1.25);
    let clamp = |v: f64, lo: f64, hi: f64| v.max(lo).min(hi);

    let strategy_mode = if rng.random_range(0..10u32) == 0 {
        let modes = ["mean_reversion", "trend_follow", "adaptive"];
        modes[rng.random_range(0..modes.len())]
    } else {
        seed.strategy_mode
    };

    let mut adx_min = seed.adx_filter_min;
    let mut adx_max = seed.adx_filter_max;
    if let Some(v) = adx_min.as_mut() {
        *v = clamp(*v + rng.random_range(-4.0..4.0), 3.0, 45.0);
    }
    if let Some(v) = adx_max.as_mut() {
        *v = clamp(*v + rng.random_range(-5.0..5.0), 15.0, 65.0);
    }
    if rng.random_range(0..20u32) == 0 {
        adx_min = if adx_min.is_some() { None } else { Some(rng.random_range(8.0..25.0)) };
    }
    if rng.random_range(0..20u32) == 0 {
        adx_max = if adx_max.is_some() { None } else { Some(rng.random_range(25.0..50.0)) };
    }

    let jit_period = |v: i32, lo: i32, hi: i32, r: &mut R| -> i32 {
        let f: f64 = r.random_range(0.80..1.20);
        ((v as f64) * f).round().clamp(lo as f64, hi as f64) as i32
    };
    let jit_uperiod = |v: usize, lo: usize, hi: usize, r: &mut R| -> usize {
        let f: f64 = r.random_range(0.80..1.20);
        ((v as f64) * f).round().clamp(lo as f64, hi as f64) as usize
    };
    let mut ema_long = jit_period(seed.ema_long_period, 80, 280, rng);
    let mut ema_short = jit_period(seed.ema_short_period, 6, 60, rng);
    if ema_short >= ema_long {
        ema_short = ema_long - 8;
    }
    let mut macd_slow = jit_uperiod(seed.macd_slow, 80, 280, rng);
    let mut macd_fast = jit_uperiod(seed.macd_fast, 6, 60, rng);
    if macd_fast >= macd_slow {
        macd_fast = macd_slow.saturating_sub(8);
    }

    SampledParams {
        strategy_mode,
        threshold: clamp(seed.threshold * jitter_factor, 0.15, 0.90),
        buying_exponent: clamp(seed.buying_exponent * jitter_factor_loose, 0.20, 5.5),
        selling_exponent: clamp(seed.selling_exponent * jitter_factor_loose, 0.20, 6.0),
        sensitivity_buy: clamp(seed.sensitivity_buy * jitter_factor, 0.40, 2.0),
        sensitivity_sell: clamp(seed.sensitivity_sell * jitter_factor, 0.05, 1.2),
        adx_filter_min: adx_min,
        adx_filter_max: adx_max,
        regime_adx_threshold: clamp(seed.regime_adx_threshold + rng.random_range(-3.0..3.0), 10.0, 42.0),
        ema_exponent: clamp(seed.ema_exponent * jitter_factor, 0.3, 3.5),
        bollinger_exponent: clamp(seed.bollinger_exponent * jitter_factor, 0.3, 3.5),
        macd_exponent: clamp(seed.macd_exponent * jitter_factor, 0.3, 3.5),
        rsi_exponent: clamp(seed.rsi_exponent * jitter_factor, 0.3, 3.5),
        vwap_exponent: clamp(seed.vwap_exponent * jitter_factor, 0.3, 4.0),
        ichimoku_exponent: clamp(seed.ichimoku_exponent * jitter_factor, 0.3, 3.5),
        ema_short_period: ema_short,
        ema_long_period: ema_long,
        bollinger_period: jit_period(seed.bollinger_period, 16, 80, rng),
        macd_fast,
        macd_slow,
        macd_signal: jit_uperiod(seed.macd_signal, 8, 50, rng),
        rsi_period: jit_uperiod(seed.rsi_period, 7, 28, rng),
        bollinger_stddev: clamp(seed.bollinger_stddev * jitter_factor, 1.2, 3.2),
        // Occasionally flip RSI mode while refining; mostly keep the seed's.
        rsi_mode: if rng.random_range(0..5) == 0 {
            if seed.rsi_mode == "wilder" { "legacy" } else { "wilder" }.to_string()
        } else {
            seed.rsi_mode.clone()
        },
    }
}

pub fn build_base_config(symbol: &str, quantity: f64, data_dir: &str) -> HistoricalRunnerConfig {
    HistoricalRunnerConfig {
        data_dir: data_dir.to_string(),
        data_path: None,
        data_timeframe: Some("5m".to_string()),
        symbol: symbol.to_string(),
        timeframe: "1h".to_string(),
        max_candles: Some(17520),
        csv: HistoricalCsvConfig::default(),
        bot: HistoricalBotConfig {
            name: format!("param_search_{}", symbol),
            broker: "binance_spot".to_string(),
            watchlist: vec![symbol.to_string()],
            only_best_signal: false,
            is_minimal: false,
            simulation_mode: true,
            sensitivity_buy: 1.20,
            sensitivity_sell: 0.40,
            threshold: 0.50,
            quantity,
            position_sizing_mode: "fixed_quantity".to_string(),
            balance_allocation_pct: None,
            risk_per_trade_pct: None,
            stop_loss_partial: 0.0,
            stop_loss_lower_half_average: 0.0,
            stop_loss_last: 0.0,
            stop_loss_trailing_start: 0.0,
            stop_loss_trailing_end: 0.0,
            take_profit_partial: 0.0,
            take_profit_lower_half_average: 0.0,
            take_profit_last: 0.0,
            take_profit_trailing_start: 0.0,
            take_profit_trailing_end: 0.0,
            ema_short_period: 24,
            ema_long_period: 168,
            bollinger_period: 48,
            signal_period: 30,
            tenkan_period: 24,
            kijun_period: 60,
            senkou_span_b_period: 120,
            chikou_span_period: 60,
            ema_exponent: 1.5,
            bollinger_exponent: 1.15,
            macd_exponent: 1.25,
            rsi_exponent: 1.15,
            vwap_exponent: 1.2,
            ichimoku_exponent: 1.2,
            selling_exponent: 1.96,
            leverage: None,
            margin_type: None,
            position_side: None,
            indicator_config: HistoricalIndicatorConfig {
                rsi_period: Some(14),
                macd_fast: Some(24),
                macd_slow: Some(168),
                macd_signal: Some(30),
                adx_period: Some(14),
                bollinger_stddev: Some(2.0),
                strategy_mode: Some("adaptive".to_string()),
                buying_exponent: 0.88,
                regime_adx_threshold: Some(23.0),
                adx_filter_min: Some(10.0),
                adx_filter_max: Some(30.0),
                ..Default::default()
            },
            regime_filter: Default::default(),
        },
        backtest: BacktestRunSettings {
            initial_balance: 10_000.0,
            broker_fee_bps: Some(6.0),
            slippage_bps: Some(10.0),
            ..Default::default()
        },
        monte_carlo: MonteCarloRunSettings::default(),
    }
}

pub fn apply_sampled(base: &HistoricalRunnerConfig, p: &SampledParams) -> HistoricalRunnerConfig {
    let mut cfg = base.clone();
    cfg.bot.threshold = p.threshold;
    cfg.bot.sensitivity_buy = p.sensitivity_buy;
    cfg.bot.sensitivity_sell = p.sensitivity_sell;
    cfg.bot.selling_exponent = p.selling_exponent;
    cfg.bot.ema_exponent = p.ema_exponent;
    cfg.bot.bollinger_exponent = p.bollinger_exponent;
    cfg.bot.macd_exponent = p.macd_exponent;
    cfg.bot.rsi_exponent = p.rsi_exponent;
    cfg.bot.vwap_exponent = p.vwap_exponent;
    cfg.bot.ichimoku_exponent = p.ichimoku_exponent;
    cfg.bot.ema_short_period = p.ema_short_period;
    cfg.bot.ema_long_period = p.ema_long_period;
    cfg.bot.bollinger_period = p.bollinger_period;
    cfg.bot.signal_period = p.macd_signal as i32;
    cfg.bot.indicator_config.strategy_mode = Some(p.strategy_mode.to_string());
    cfg.bot.indicator_config.buying_exponent = p.buying_exponent;
    cfg.bot.indicator_config.regime_adx_threshold = Some(p.regime_adx_threshold);
    cfg.bot.indicator_config.adx_filter_min = p.adx_filter_min;
    cfg.bot.indicator_config.adx_filter_max = p.adx_filter_max;
    cfg.bot.indicator_config.macd_fast = Some(p.macd_fast);
    cfg.bot.indicator_config.macd_slow = Some(p.macd_slow);
    cfg.bot.indicator_config.macd_signal = Some(p.macd_signal);
    cfg.bot.indicator_config.rsi_period = Some(p.rsi_period);
    cfg.bot.indicator_config.bollinger_stddev = Some(p.bollinger_stddev);
    cfg.bot.indicator_config.rsi_mode = Some(p.rsi_mode.clone());
    cfg
}
