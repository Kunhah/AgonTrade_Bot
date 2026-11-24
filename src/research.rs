use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Result, anyhow};
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use rand::{Rng, RngExt};
use rayon::prelude::*;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::brokers::Kline;
use crate::brokers::fee_schedules::{ExecutionCosts, FeeSchedule, baseline_schedule};
use crate::brokers::traits::{BrokerType, ContractType};
use crate::models::{IndicatorConfig, MlConfig, PositionSizingMode, TradingBot};
use crate::trading::strategies::{EnhancedTradingStrategy, IndicatorParams};

pub mod gbrt;
pub mod ic;
pub mod l2_store;

#[derive(Debug, Clone)]
pub struct HistoricalDataConfig<'a> {
    pub data_dir: &'a str,
    pub timeframe: &'a str,
    pub symbol: &'a str,
    pub data_timeframe: Option<&'a str>,
    pub csv: Option<&'a HistoricalCsvConfig>,
}

#[derive(Debug, Clone, Copy)]
pub struct BacktestConfig {
    pub initial_balance: f64,
    pub short_window: usize,
    pub long_window: usize,
    pub broker_fee_bps: f64,
    pub slippage_bps: f64,
    /// Flat per-trade gas cost in quote asset. 0 for CEX brokers.
    pub gas_cost_quote: f64,
    /// Funding rate bps applied per day a perp position is open. 0 for spot.
    pub funding_bps_per_day: f64,
}

/// Buy-and-hold return % over a candle range: enter at the first valid close,
/// exit at the last. The honest baseline every active strategy is measured
/// against. Returns 0.0 for empty / degenerate input. Used by the backtest,
/// walk-forward and Monte-Carlo reports so the comparison formula is identical
/// everywhere.
pub fn buy_hold_return_pct_for_klines(klines: &[Kline]) -> f64 {
    let first = klines
        .iter()
        .find_map(|k| k.close.to_f64())
        .filter(|v| *v > 0.0);
    let last = klines
        .iter()
        .rev()
        .find_map(|k| k.close.to_f64())
        .filter(|v| *v > 0.0);
    match (first, last) {
        (Some(f), Some(l)) if f > 0.0 => (l / f - 1.0) * 100.0,
        _ => 0.0,
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct BacktestReport {
    pub symbol: String,
    pub timeframe: String,
    pub candles: usize,
    pub initial_balance: f64,
    pub final_balance: f64,
    pub return_pct: f64,
    pub total_trades: u32,
    pub round_trips: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub win_rate: f64,
    pub profit_loss: f64,
    pub max_drawdown: f64,
    pub sharpe_ratio: Option<f64>,
    /// Buy-and-hold return % over the exact same candle range (first→last close).
    /// The honest baseline every active strategy must clear to justify trading.
    pub buy_hold_return_pct: f64,
    /// What `initial_balance` would have become under buy-and-hold (no fees).
    pub buy_hold_final_balance: f64,
    /// Strategy return − buy-and-hold return, in percentage points. Positive =
    /// the strategy beat simply holding over this window.
    pub alpha_vs_hold_pct: f64,
    /// Sum of all spread + slippage deductions (entry + exit, all trades), in quote.
    pub slippage_paid: f64,
    /// Sum of all funding deductions paid while holding positions, in quote.
    pub funding_paid: f64,
    /// Number of times the stop-loss was triggered intra-bar (using bar low).
    pub stop_loss_hits: u32,
    /// Number of times the take-profit was triggered intra-bar (using bar high).
    pub take_profit_hits: u32,
    /// Number of leverage liquidations during the run.
    pub liquidations: u32,
    /// Effective bars-per-year used for Sharpe annualization (informational).
    pub bars_per_year: f64,
    // ── Derived risk/quality metrics (institutional report set). All are
    // Option so an engine path that cannot compute one honestly reports
    // `null` instead of a fabricated number. ──
    /// Compound annual growth rate implied by this window. `None` when the
    /// window is shorter than ~1 month — annualizing a days-long result is an
    /// extrapolation, not a measurement.
    pub cagr_pct: Option<f64>,
    /// CAGR ÷ max drawdown (both as fractions): return earned per unit of
    /// worst-case pain. `None` when CAGR is unavailable or the run never drew
    /// down (ratio undefined).
    pub calmar_ratio: Option<f64>,
    /// Annualized Sortino ratio (mean bar return / downside deviation).
    /// `None` when no equity curve is available or no bar ever lost money.
    pub sortino_ratio: Option<f64>,
    /// Gross profit ÷ gross loss across closed trades. `None` when the engine
    /// path doesn't track per-trade realized P&L or there were no losers.
    pub profit_factor: Option<f64>,
    /// Mean net realized P&L per CLOSED trade (quote currency). Buys are not
    /// closures, so the denominator is winning + losing trades, not
    /// total_trades. `None` when no trade was closed.
    pub expectancy: Option<f64>,
    /// Per-bar portfolio value (cash + mark-to-market of open lots). Same
    /// length as the input klines. Used by portfolio_backtest to combine
    /// multiple bots into a single equity curve.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub equity_curve: Vec<f64>,
}

#[derive(Debug, Clone, Copy)]
pub struct MonteCarloConfig {
    pub initial_balance: f64,
    pub iterations: usize,
    pub horizon_steps: usize,
    pub broker_fee_bps: f64,
    pub slippage_bps: f64,
    pub trades_per_step: f64,
    pub mu: Option<f64>,
    pub sigma: Option<f64>,
    /// Flat per-trade gas cost in quote asset. 0 for CEX brokers.
    pub gas_cost_quote: f64,
    /// Funding bps applied to balance per day held in a perp. 0 for spot.
    pub funding_bps_per_day: f64,
    /// How many days each step represents (used to convert funding bps/day
    /// into a per-step decay). e.g. 1h candles → ~0.0417, 1d candles → 1.0.
    pub days_per_step: f64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct MonteCarloReport {
    pub symbol: String,
    pub timeframe: String,
    pub candles: usize,
    pub calibrated_mu: f64,
    pub calibrated_sigma: f64,
    pub iterations: usize,
    pub horizon_steps: usize,
    pub initial_balance: f64,
    pub final_balance_avg: f64,
    pub final_balance_std: f64,
    pub final_balance_min: f64,
    pub final_balance_p05: f64,
    pub final_balance_p25: f64,
    pub final_balance_p50: f64,
    pub final_balance_p75: f64,
    pub final_balance_p95: f64,
    pub final_balance_max: f64,
    pub max_drawdown: f64,
    pub win_rate: f64,
    pub loss_rate: f64,
    pub sharpe_ratio: Option<f64>,
    pub outcome_histogram: Vec<(f64, f64, usize)>,
    /// Historical buy-and-hold return % over the calibration window — the hold
    /// reference for this projection.
    pub buy_hold_return_pct: f64,
    // ── Tail risk across simulated paths (positive loss fractions of the
    // initial balance; 0.20 = a 20% loss). `None` when not computable. ──
    pub var_95: Option<f64>,
    pub var_99: Option<f64>,
    pub cvar_95: Option<f64>,
    pub cvar_99: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoricalRunnerConfig {
    pub data_dir: String,
    pub data_path: Option<String>,
    pub data_timeframe: Option<String>,
    pub symbol: String,
    pub timeframe: String,
    pub max_candles: Option<usize>,
    pub csv: HistoricalCsvConfig,
    pub bot: HistoricalBotConfig,
    pub backtest: BacktestRunSettings,
    pub monte_carlo: MonteCarloRunSettings,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoricalCsvConfig {
    pub path: Option<String>,
    pub provider: String,
    pub has_headers: Option<bool>,
    pub delimiter: Option<String>,
    pub open_time_column: Option<String>,
    pub open_column: Option<String>,
    pub high_column: Option<String>,
    pub low_column: Option<String>,
    pub close_column: Option<String>,
    pub volume_column: Option<String>,
    pub close_time_column: Option<String>,
    pub timestamp_format: Option<String>,
}

#[derive(Debug, Clone)]
struct ResolvedCsvConfig {
    has_headers: bool,
    delimiter: u8,
    open_time_column: ColumnSelector,
    open_column: ColumnSelector,
    high_column: ColumnSelector,
    low_column: ColumnSelector,
    close_column: ColumnSelector,
    volume_column: ColumnSelector,
    close_time_column: Option<ColumnSelector>,
    timestamp_format: String,
}

#[derive(Debug, Clone)]
enum ColumnSelector {
    Index(usize),
    Header(String),
}

#[derive(Debug, Clone, Copy)]
pub struct HistoricalEventProfile {
    pub config_load_ms: u128,
    pub csv_load_ms: u128,
    pub backtest_ms: u128,
    pub monte_carlo_ms: u128,
    pub candles_loaded: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoricalBotConfig {
    pub name: String,
    pub broker: String,
    pub watchlist: Vec<String>,
    pub only_best_signal: bool,
    pub is_minimal: bool,
    pub simulation_mode: bool,
    pub sensitivity_buy: f64,
    pub sensitivity_sell: f64,
    pub threshold: f64,
    pub quantity: f64,
    pub position_sizing_mode: String,
    pub balance_allocation_pct: Option<f64>,
    pub risk_per_trade_pct: Option<f64>,
    pub stop_loss_partial: f64,
    pub stop_loss_lower_half_average: f64,
    pub stop_loss_last: f64,
    pub stop_loss_trailing_start: f64,
    pub stop_loss_trailing_end: f64,
    pub take_profit_partial: f64,
    pub take_profit_lower_half_average: f64,
    pub take_profit_last: f64,
    pub take_profit_trailing_start: f64,
    pub take_profit_trailing_end: f64,
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub bollinger_period: i32,
    pub signal_period: i32,
    pub tenkan_period: i32,
    pub kijun_period: i32,
    pub senkou_span_b_period: i32,
    pub chikou_span_period: i32,
    pub ema_exponent: f64,
    pub bollinger_exponent: f64,
    pub macd_exponent: f64,
    pub rsi_exponent: f64,
    pub vwap_exponent: f64,
    pub ichimoku_exponent: f64,
    pub selling_exponent: f64,
    pub leverage: Option<i32>,
    pub margin_type: Option<String>,
    pub position_side: Option<String>,
    pub indicator_config: HistoricalIndicatorConfig,
    /// Adaptive regime-switching config. Off by default (empty struct →
    /// `enabled: false` → legacy single-config behavior).
    #[serde(default)]
    pub regime_filter: crate::regime::RegimeFilterConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoricalIndicatorConfig {
    pub sma_weight: f64,
    pub ema_weight: f64,
    pub wma_weight: f64,
    pub hma_weight: f64,
    pub vwma_weight: f64,
    pub macd_weight: f64,
    pub adx_weight: f64,
    pub parabolic_sar_weight: f64,
    pub ichimoku_weight: f64,
    pub supertrend_weight: f64,
    pub rsi_weight: f64,
    pub stoch_rsi_weight: f64,
    pub mfi_weight: f64,
    pub cci_weight: f64,
    pub momentum_weight: f64,
    pub roc_weight: f64,
    pub bollinger_weight: f64,
    pub atr_weight: f64,
    pub keltner_weight: f64,
    pub donchian_weight: f64,
    pub obv_weight: f64,
    pub vwap_weight: f64,
    pub volume_osc_weight: f64,
    pub cmf_weight: f64,
    pub support_resistance_weight: f64,
    pub pivot_points_weight: f64,
    pub fibonacci_weight: f64,
    pub candles_weight: f64,
    pub ml_weight: f64,
    #[serde(default)]
    pub mean_reversion_weight: f64,
    /// Mirror of `selling_exponent`: position-aware buy-pressure exponent.
    /// Always applied (defaults to 1.0). Set to 0 to disable. Higher values
    /// average down more aggressively when underwater.
    #[serde(default = "default_buying_exponent")]
    pub buying_exponent: f64,
    /// ADX trend filter: when set, mean-reversion signals are suppressed
    /// on bars where ADX exceeds this value. None = no filter.
    #[serde(default)]
    pub adx_filter_max: Option<f64>,
    /// Inverted ADX filter: when set, signals are suppressed on bars where
    /// ADX is below this value. Pairs with `adx_filter_max` to define an
    /// ADX window.
    #[serde(default)]
    pub adx_filter_min: Option<f64>,
    /// Strategy mode: "mean_reversion" (default), "trend_follow", "adaptive".
    /// See `IndicatorConfig::strategy_mode` for semantics.
    #[serde(default)]
    pub strategy_mode: Option<String>,
    /// ADX cutoff used by adaptive mode; defaults to 25.
    #[serde(default)]
    pub regime_adx_threshold: Option<f64>,
    pub bollinger_stddev: Option<f64>,
    pub macd_fast: Option<usize>,
    pub macd_slow: Option<usize>,
    pub macd_signal: Option<usize>,
    pub rsi_period: Option<usize>,
    /// Core RSI mode: "wilder" → Wilder RSI of length rsi_period; else legacy
    /// full-buffer RSI. Default None = legacy.
    pub rsi_mode: Option<String>,
    pub rsi_overbought: Option<f64>,
    pub rsi_oversold: Option<f64>,
    pub stoch_rsi_period: Option<usize>,
    pub stoch_overbought: Option<f64>,
    pub stoch_oversold: Option<f64>,
    pub mfi_period: Option<usize>,
    pub mfi_overbought: Option<f64>,
    pub mfi_oversold: Option<f64>,
    pub cci_period: Option<usize>,
    pub cci_overbought: Option<f64>,
    pub cci_oversold: Option<f64>,
    pub momentum_period: Option<usize>,
    pub roc_period: Option<usize>,
    pub adx_period: Option<usize>,
    pub adx_trend_threshold: Option<f64>,
    pub supertrend_period: Option<usize>,
    pub supertrend_multiplier: Option<f64>,
    pub atr_period: Option<usize>,
    pub keltner_multiplier: Option<f64>,
    pub donchian_period: Option<usize>,
    pub volume_osc_short: Option<usize>,
    pub volume_osc_long: Option<usize>,
    pub cmf_period: Option<usize>,
    pub support_resistance_lookback: Option<usize>,
    /// Slow-trend drawdown gate, in bars of the bot's SIGNAL timeframe (the same
    /// unit as the live `IndicatorConfig::trend_filter_ma_bars`). When set, the
    /// backtest goes to cash while close < SMA(close, n) so the user-facing
    /// backtest reproduces a Drawdown-Shield bot's live behavior instead of
    /// silently ignoring the gate. None = gate off (default).
    #[serde(default)]
    pub trend_filter_ma_bars: Option<usize>,
    /// Volatility / volume trading filter, carried through so a backtest of a
    /// filtered bot reproduces its live gating instead of silently running the
    /// filter OFF (which would show trades the live bot would never take).
    /// `None`/`enabled:false` = no gating (default).
    #[serde(default)]
    pub market_filter: Option<crate::trading::market_filter::MarketFilterConfig>,
    pub ml_config: HistoricalMlConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoricalMlConfig {
    pub enabled: bool,
    pub feature_keys: Vec<String>,
    pub data_timeframe: Option<String>,
    pub data_dir: Option<String>,
    pub horizon: Option<usize>,
    pub min_samples: Option<usize>,
    pub epochs: Option<usize>,
    pub learning_rate: Option<f64>,
    pub batch_size: Option<usize>,
    pub l2_regularization: Option<f64>,
    pub validation_split: Option<f64>,
    pub early_stop_patience: Option<usize>,
    pub label_clip: Option<f64>,
    pub prediction_threshold: Option<f64>,
    pub signal_weight: Option<f64>,
    pub model_type: Option<String>,
    pub hidden_layers: Option<Vec<usize>>,
    pub activation: Option<String>,
    pub walk_forward_folds: Option<usize>,
    pub feature_importance: Option<bool>,
    /// Unified-data-layer specs backing `ext:<column>` feature keys. Must
    /// mirror `models::MlConfig.feature_specs` — a saved ext-ML bot's config
    /// round-trips through this struct on the backtest path, and dropping
    /// the specs here would fail ext validation downstream.
    pub feature_specs: Option<Vec<crate::data::FeatureSpec>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BacktestRunSettings {
    pub initial_balance: f64,
    /// Override the broker schedule taker fee. None → use the bot's broker.
    pub broker_fee_bps: Option<f64>,
    /// Override the broker schedule slippage. None → use the bot's broker.
    pub slippage_bps: Option<f64>,
    /// Override the per-trade on-chain gas cost in quote asset. Ignored on
    /// CEX. None → use the bot's broker schedule (0 for CEX).
    pub gas_cost_quote: Option<f64>,
    /// Override the perp funding rate (bps/day) applied while in position.
    /// None → use the bot's broker schedule (0 for spot venues).
    pub funding_bps_per_day: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MonteCarloRunSettings {
    pub initial_balance: f64,
    pub iterations: usize,
    pub horizon_steps: usize,
    pub broker_fee_bps: Option<f64>,
    pub slippage_bps: Option<f64>,
    pub trades_per_step: f64,
    pub mu: Option<f64>,
    pub sigma: Option<f64>,
    pub gas_cost_quote: Option<f64>,
    pub funding_bps_per_day: Option<f64>,
    /// Trading days each step represents. Used to scale daily funding into a
    /// per-step decay. Defaults assume daily candles.
    pub days_per_step: Option<f64>,
}

impl Default for HistoricalRunnerConfig {
    fn default() -> Self {
        Self {
            data_dir: format!("{}/past_data", env!("CARGO_MANIFEST_DIR")),
            data_path: None,
            data_timeframe: None,
            symbol: "BTCUSDT".to_string(),
            timeframe: "5m".to_string(),
            max_candles: Some(1_500),
            csv: HistoricalCsvConfig::default(),
            bot: HistoricalBotConfig::default(),
            backtest: BacktestRunSettings::default(),
            monte_carlo: MonteCarloRunSettings::default(),
        }
    }
}

impl Default for HistoricalCsvConfig {
    fn default() -> Self {
        Self {
            path: None,
            provider: "agontrade".to_string(),
            has_headers: None,
            delimiter: None,
            open_time_column: None,
            open_column: None,
            high_column: None,
            low_column: None,
            close_column: None,
            volume_column: None,
            close_time_column: None,
            timestamp_format: None,
        }
    }
}

impl Default for HistoricalBotConfig {
    fn default() -> Self {
        Self {
            name: "Historical Test Bot".to_string(),
            broker: "binance_spot".to_string(),
            watchlist: Vec::new(),
            only_best_signal: false,
            is_minimal: false,
            simulation_mode: true,
            sensitivity_buy: 1.0,
            sensitivity_sell: 1.0,
            threshold: 0.95,
            quantity: 100.0,
            position_sizing_mode: "fixed_quantity".to_string(),
            balance_allocation_pct: Some(0.10),
            risk_per_trade_pct: Some(0.02),
            stop_loss_partial: 0.05,
            stop_loss_lower_half_average: 0.05,
            stop_loss_last: 0.05,
            stop_loss_trailing_start: 0.02,
            stop_loss_trailing_end: 0.01,
            take_profit_partial: 0.10,
            take_profit_lower_half_average: 0.15,
            take_profit_last: 0.20,
            take_profit_trailing_start: 0.05,
            take_profit_trailing_end: 0.03,
            ema_short_period: 200,
            ema_long_period: 1000,
            bollinger_period: 250,
            signal_period: 9,
            tenkan_period: 9,
            kijun_period: 26,
            senkou_span_b_period: 52,
            chikou_span_period: 26,
            ema_exponent: 1.0,
            bollinger_exponent: 1.15,
            macd_exponent: 1.25,
            rsi_exponent: 1.15,
            vwap_exponent: 3.0,
            ichimoku_exponent: 1.5,
            selling_exponent: 2.5,
            leverage: None,
            margin_type: None,
            position_side: None,
            indicator_config: HistoricalIndicatorConfig::default(),
            regime_filter: crate::regime::RegimeFilterConfig::default(),
        }
    }
}

fn default_buying_exponent() -> f64 {
    1.0
}

impl Default for HistoricalIndicatorConfig {
    fn default() -> Self {
        Self {
            sma_weight: 0.5,
            ema_weight: 1.0,
            wma_weight: 0.0,
            hma_weight: 0.0,
            vwma_weight: 0.0,
            macd_weight: 1.0,
            adx_weight: 0.7,
            parabolic_sar_weight: 0.0,
            ichimoku_weight: 1.0,
            supertrend_weight: 0.6,
            rsi_weight: 1.0,
            stoch_rsi_weight: 0.5,
            mfi_weight: 0.4,
            cci_weight: 0.4,
            momentum_weight: 0.5,
            roc_weight: 0.5,
            bollinger_weight: 1.0,
            atr_weight: 0.0,
            keltner_weight: 0.4,
            donchian_weight: 0.4,
            obv_weight: 0.3,
            vwap_weight: 1.0,
            volume_osc_weight: 0.4,
            cmf_weight: 0.4,
            support_resistance_weight: 0.5,
            pivot_points_weight: 0.3,
            fibonacci_weight: 0.0,
            candles_weight: 0.3,
            ml_weight: 0.0,
            mean_reversion_weight: 0.0,
            buying_exponent: default_buying_exponent(),
            adx_filter_max: None,
            adx_filter_min: None,
            strategy_mode: None,
            regime_adx_threshold: None,
            bollinger_stddev: Some(2.0),
            macd_fast: Some(12),
            macd_slow: Some(26),
            macd_signal: Some(9),
            rsi_period: Some(14),
            rsi_mode: None,
            rsi_overbought: Some(70.0),
            rsi_oversold: Some(30.0),
            stoch_rsi_period: Some(14),
            stoch_overbought: Some(80.0),
            stoch_oversold: Some(20.0),
            mfi_period: Some(14),
            mfi_overbought: Some(80.0),
            mfi_oversold: Some(20.0),
            cci_period: Some(20),
            cci_overbought: Some(100.0),
            cci_oversold: Some(-100.0),
            momentum_period: Some(10),
            roc_period: Some(10),
            adx_period: Some(14),
            adx_trend_threshold: Some(20.0),
            supertrend_period: Some(10),
            supertrend_multiplier: Some(2.0),
            atr_period: Some(14),
            keltner_multiplier: Some(1.5),
            donchian_period: Some(20),
            volume_osc_short: Some(5),
            volume_osc_long: Some(14),
            cmf_period: Some(20),
            support_resistance_lookback: Some(50),
            trend_filter_ma_bars: None,
            market_filter: None,
            ml_config: HistoricalMlConfig::default(),
        }
    }
}

impl Default for HistoricalMlConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            feature_keys: vec![
                "ema_short".to_string(),
                "ema_long".to_string(),
                "rsi".to_string(),
                "macd_hist".to_string(),
                "bollinger_pct".to_string(),
                "vwap".to_string(),
            ],
            data_timeframe: Some("5m".to_string()),
            data_dir: Some(format!("{}/past_data", env!("CARGO_MANIFEST_DIR"))),
            horizon: Some(1),
            min_samples: Some(200),
            epochs: Some(200),
            learning_rate: Some(0.01),
            batch_size: Some(64),
            l2_regularization: Some(0.0001),
            validation_split: Some(0.2),
            early_stop_patience: Some(12),
            label_clip: Some(0.2),
            prediction_threshold: Some(0.002),
            signal_weight: Some(1.0),
            model_type: Some("mlp".to_string()),
            hidden_layers: Some(vec![16, 8]),
            activation: Some("relu".to_string()),
            walk_forward_folds: Some(4),
            feature_importance: Some(true),
            feature_specs: None,
        }
    }
}

impl Default for BacktestRunSettings {
    fn default() -> Self {
        Self {
            initial_balance: 10_000.0,
            broker_fee_bps: None,
            slippage_bps: None,
            gas_cost_quote: None,
            funding_bps_per_day: None,
        }
    }
}

impl Default for MonteCarloRunSettings {
    fn default() -> Self {
        Self {
            initial_balance: 10_000.0,
            iterations: 100,
            horizon_steps: 288,
            broker_fee_bps: None,
            slippage_bps: None,
            trades_per_step: 0.15,
            mu: None,
            sigma: None,
            gas_cost_quote: None,
            funding_bps_per_day: None,
            days_per_step: None,
        }
    }
}

impl HistoricalRunnerConfig {
    pub fn from_path(path: &str) -> Result<Self> {
        let contents = fs::read_to_string(path)?;
        Ok(serde_json::from_str(&contents)?)
    }

    pub fn write_example(path: &str) -> Result<()> {
        let template = serde_json::to_string_pretty(&Self::default())?;
        fs::write(path, template)?;
        Ok(())
    }
}

impl HistoricalCsvConfig {
    fn resolved(&self) -> Result<ResolvedCsvConfig> {
        let provider = self.provider.trim().to_ascii_lowercase();
        let preset = match provider.as_str() {
            "agontrade" | "custom" => ResolvedCsvConfig {
                has_headers: false,
                delimiter: b',',
                open_time_column: ColumnSelector::Index(0),
                open_column: ColumnSelector::Index(1),
                high_column: ColumnSelector::Index(2),
                low_column: ColumnSelector::Index(3),
                close_column: ColumnSelector::Index(4),
                volume_column: ColumnSelector::Index(5),
                close_time_column: Some(ColumnSelector::Index(6)),
                timestamp_format: "unix_ms".to_string(),
            },
            "yahoo" | "google" | "quandl" => ResolvedCsvConfig {
                has_headers: true,
                delimiter: b',',
                open_time_column: ColumnSelector::Header("Date".to_string()),
                open_column: ColumnSelector::Header("Open".to_string()),
                high_column: ColumnSelector::Header("High".to_string()),
                low_column: ColumnSelector::Header("Low".to_string()),
                close_column: ColumnSelector::Header("Close".to_string()),
                volume_column: ColumnSelector::Header("Volume".to_string()),
                close_time_column: None,
                timestamp_format: "%Y-%m-%d".to_string(),
            },
            "ninjatrader" => ResolvedCsvConfig {
                has_headers: true,
                delimiter: b',',
                open_time_column: ColumnSelector::Header("Time".to_string()),
                open_column: ColumnSelector::Header("Open".to_string()),
                high_column: ColumnSelector::Header("High".to_string()),
                low_column: ColumnSelector::Header("Low".to_string()),
                close_column: ColumnSelector::Header("Close".to_string()),
                volume_column: ColumnSelector::Header("Volume".to_string()),
                close_time_column: None,
                timestamp_format: "%Y-%m-%d %H:%M:%S".to_string(),
            },
            other => {
                return Err(anyhow!(
                    "Unsupported csv provider '{}'. Use agontrade, yahoo, google, quandl, ninjatrader, or custom.",
                    other
                ));
            }
        };

        Ok(ResolvedCsvConfig {
            has_headers: self.has_headers.unwrap_or(preset.has_headers),
            delimiter: self
                .delimiter
                .as_deref()
                .and_then(|value| value.as_bytes().first().copied())
                .unwrap_or(preset.delimiter),
            open_time_column: self
                .open_time_column
                .as_deref()
                .map(parse_column_selector)
                .transpose()?
                .unwrap_or(preset.open_time_column),
            open_column: self
                .open_column
                .as_deref()
                .map(parse_column_selector)
                .transpose()?
                .unwrap_or(preset.open_column),
            high_column: self
                .high_column
                .as_deref()
                .map(parse_column_selector)
                .transpose()?
                .unwrap_or(preset.high_column),
            low_column: self
                .low_column
                .as_deref()
                .map(parse_column_selector)
                .transpose()?
                .unwrap_or(preset.low_column),
            close_column: self
                .close_column
                .as_deref()
                .map(parse_column_selector)
                .transpose()?
                .unwrap_or(preset.close_column),
            volume_column: self
                .volume_column
                .as_deref()
                .map(parse_column_selector)
                .transpose()?
                .unwrap_or(preset.volume_column),
            close_time_column: match self.close_time_column.as_deref() {
                Some(value) => Some(parse_column_selector(value)?),
                None => preset.close_time_column,
            },
            timestamp_format: self
                .timestamp_format
                .clone()
                .unwrap_or(preset.timestamp_format),
        })
    }
}

pub fn load_klines_from_runner_config(config: &HistoricalRunnerConfig) -> Result<Vec<Kline>> {
    let csv = HistoricalCsvConfig {
        path: config.data_path.clone().or_else(|| config.csv.path.clone()),
        ..config.csv.clone()
    };
    let data_timeframe = config
        .data_timeframe
        .as_deref()
        .unwrap_or(&config.timeframe);
    let mut klines = load_klines_from_csv(HistoricalDataConfig {
        data_dir: &config.data_dir,
        timeframe: data_timeframe,
        symbol: &config.symbol,
        data_timeframe: Some(data_timeframe),
        csv: Some(&csv),
    })?;

    if data_timeframe != config.timeframe {
        klines = resample_klines(&klines, data_timeframe, &config.timeframe)?;
    }

    Ok(klines)
}

pub fn load_klines_from_csv(config: HistoricalDataConfig<'_>) -> Result<Vec<Kline>> {
    let base_timeframe = config
        .data_timeframe
        .unwrap_or(config.timeframe);
    let schema = config
        .csv
        .cloned()
        .unwrap_or_default()
        .resolved()?;
    let files = resolve_csv_files(&config)?;
    let mut candles = Vec::new();

    for file in files {
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(schema.has_headers)
            .delimiter(schema.delimiter)
            .from_path(&file)?;
        let header_map = if schema.has_headers {
            Some(build_header_index(reader.headers()?))
        } else {
            None
        };

        for record in reader.records() {
            let record = record?;
            if let Some(candle) = parse_kline_record(&record, header_map.as_ref(), &schema, base_timeframe) {
                candles.push(candle);
            }
        }
    }

    if candles.is_empty() {
        Err(anyhow!(
            "Past data was empty for {} {}",
            config.symbol,
            config.timeframe
        ))
    } else {
        candles.sort_by_key(|candle| candle.open_time);
        let candles = if base_timeframe != config.timeframe {
            resample_klines(&candles, base_timeframe, config.timeframe)?
        } else {
            candles
        };
        Ok(candles)
    }
}

fn resample_klines(
    klines: &[Kline],
    base_timeframe: &str,
    target_timeframe: &str,
) -> Result<Vec<Kline>> {
    let base_ms = timeframe_to_millis(base_timeframe);
    let target_ms = timeframe_to_millis(target_timeframe);

    if base_ms == 0 || target_ms == 0 {
        return Err(anyhow!(
            "Invalid timeframe(s): base={} target={}",
            base_timeframe,
            target_timeframe
        ));
    }
    if target_ms < base_ms {
        return Err(anyhow!(
            "Target timeframe {} must be greater than or equal to base timeframe {}",
            target_timeframe,
            base_timeframe
        ));
    }
    if target_ms % base_ms != 0 {
        return Err(anyhow!(
            "Target timeframe {} must be a multiple of base timeframe {}",
            target_timeframe,
            base_timeframe
        ));
    }
    if target_ms == base_ms {
        return Ok(klines.to_vec());
    }

    let expected_count = (target_ms / base_ms) as usize;
    let mut aggregated = Vec::new();
    let mut current_group: Vec<Kline> = Vec::new();
    let mut current_group_start: Option<i64> = None;

    for candle in klines.iter() {
        let group_start = candle.open_time - (candle.open_time % target_ms);
        if current_group_start != Some(group_start) {
            if let Some(start) = current_group_start {
                if current_group.len() == expected_count
                    && current_group[0].open_time == start
                    && current_group
                        .iter()
                        .enumerate()
                        .all(|(idx, candle)| {
                            candle.open_time == start + (idx as i64) * base_ms
                        })
                {
                    aggregated.push(aggregate_klines_group(start, target_ms, &current_group));
                }
            }
            current_group.clear();
            current_group_start = Some(group_start);
        }
        current_group.push(candle.clone());
    }

    if let Some(start) = current_group_start {
        if current_group.len() == expected_count
            && current_group[0].open_time == start
            && current_group
                .iter()
                .enumerate()
                .all(|(idx, candle)| candle.open_time == start + (idx as i64) * base_ms)
        {
            aggregated.push(aggregate_klines_group(start, target_ms, &current_group));
        }
    }

    if aggregated.is_empty() {
        return Err(anyhow!(
            "No candles could be aggregated from {} into {}",
            base_timeframe,
            target_timeframe
        ));
    }

    Ok(aggregated)
}

fn aggregate_klines_group(start: i64, target_ms: i64, group: &[Kline]) -> Kline {
    let open = group.first().unwrap().open;
    let high = group
        .iter()
        .map(|c| c.high)
        .max()
        .unwrap_or(open);
    let low = group
        .iter()
        .map(|c| c.low)
        .min()
        .unwrap_or(open);
    let close = group.last().unwrap().close;
    let volume = group
        .iter()
        .map(|c| c.volume)
        .fold(Decimal::ZERO, |sum, value| sum + value);

    Kline {
        open_time: start,
        open,
        high,
        low,
        close,
        volume,
        close_time: start + target_ms,
    }
}

fn resolve_csv_files(config: &HistoricalDataConfig<'_>) -> Result<Vec<PathBuf>> {
    if let Some(csv) = config.csv.and_then(|csv| csv.path.as_deref()) {
        let path = PathBuf::from(csv);
        if !path.exists() {
            return Err(anyhow!("CSV path does not exist: {}", path.display()));
        }
        return Ok(vec![path]);
    }

    let base_timeframe = config
        .data_timeframe
        .unwrap_or(config.timeframe);
    let symbol_dir = Path::new(config.data_dir)
        .join(config.symbol)
        .join(base_timeframe);
    if !symbol_dir.exists() {
        return Err(anyhow!("No past data found at {}", symbol_dir.display()));
    }

    let mut files: Vec<PathBuf> = fs::read_dir(&symbol_dir)?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("csv"))
        .collect();
    files.sort();
    Ok(files)
}

fn build_header_index(headers: &csv::StringRecord) -> HashMap<String, usize> {
    headers
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.trim().to_ascii_lowercase(), idx))
        .collect()
}

fn parse_column_selector(value: &str) -> Result<ColumnSelector> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("CSV column selector cannot be empty"));
    }
    if let Ok(index) = trimmed.parse::<usize>() {
        Ok(ColumnSelector::Index(index))
    } else {
        Ok(ColumnSelector::Header(trimmed.to_string()))
    }
}

fn get_record_value<'a>(
    record: &'a csv::StringRecord,
    headers: Option<&HashMap<String, usize>>,
    selector: &ColumnSelector,
) -> Option<&'a str> {
    match selector {
        ColumnSelector::Index(index) => record.get(*index),
        ColumnSelector::Header(name) => headers
            .and_then(|map| map.get(&name.to_ascii_lowercase()).copied())
            .and_then(|index| record.get(index)),
    }
}

fn parse_kline_record(
    record: &csv::StringRecord,
    headers: Option<&HashMap<String, usize>>,
    schema: &ResolvedCsvConfig,
    timeframe: &str,
) -> Option<Kline> {
    let open_time_raw = get_record_value(record, headers, &schema.open_time_column)?;
    let open_time = parse_timestamp_value(open_time_raw, &schema.timestamp_format)?;
    let open = get_record_value(record, headers, &schema.open_column).and_then(parse_decimal)?;
    let high = get_record_value(record, headers, &schema.high_column).and_then(parse_decimal)?;
    let low = get_record_value(record, headers, &schema.low_column).and_then(parse_decimal)?;
    let close = get_record_value(record, headers, &schema.close_column).and_then(parse_decimal)?;
    let volume = get_record_value(record, headers, &schema.volume_column).and_then(parse_decimal)?;
    let close_time = schema
        .close_time_column
        .as_ref()
        .and_then(|selector| get_record_value(record, headers, selector))
        .and_then(|value| parse_timestamp_value(value, &schema.timestamp_format))
        .unwrap_or_else(|| open_time.saturating_add(timeframe_to_millis(timeframe)));

    Some(Kline {
        open_time,
        open,
        high,
        low,
        close,
        volume,
        close_time,
    })
}

pub fn run_backtest_on_klines(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    config: BacktestConfig,
) -> Result<BacktestReport> {
    let costs = ExecutionCosts {
        rate: per_trade_execution_cost_rate(config.broker_fee_bps, config.slippage_bps),
        gas_cost_quote: config.gas_cost_quote.max(0.0),
        funding_bps_per_day: config.funding_bps_per_day.max(0.0),
    };
    let (final_balance, total_trades, winning_trades, losing_trades, max_drawdown, sharpe_ratio) =
        run_ma_crossover_backtest(
            klines,
            config.initial_balance,
            config.short_window,
            config.long_window,
            costs,
        )
        .ok_or_else(|| anyhow!("Backtest failed due to invalid inputs or insufficient data"))?;

    let profit_loss = final_balance - config.initial_balance;
    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64
    } else {
        0.0
    };
    let return_pct = ((final_balance / config.initial_balance) - 1.0) * 100.0;
    let buy_hold_return_pct = buy_hold_return_pct_for_klines(klines);
    let buy_hold_final_balance = config.initial_balance * (1.0 + buy_hold_return_pct / 100.0);
    let alpha_vs_hold_pct = return_pct - buy_hold_return_pct;
    let bars_per_year = bars_per_year_for_timeframe(timeframe);
    let cagr_pct =
        cagr_pct_for_window(config.initial_balance, final_balance, klines.len(), bars_per_year);

    Ok(BacktestReport {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        candles: klines.len(),
        initial_balance: config.initial_balance,
        final_balance,
        return_pct,
        total_trades,
        round_trips: total_trades / 2,
        winning_trades,
        losing_trades,
        win_rate,
        profit_loss,
        max_drawdown,
        sharpe_ratio,
        buy_hold_return_pct,
        buy_hold_final_balance,
        alpha_vs_hold_pct,
        slippage_paid: 0.0,
        funding_paid: 0.0,
        stop_loss_hits: 0,
        take_profit_hits: 0,
        liquidations: 0,
        bars_per_year,
        // The MA-crossover engine returns aggregates only — no equity curve or
        // per-trade P&L — so Sortino / profit factor / expectancy would be
        // guesses. CAGR/Calmar only need balances + window length.
        cagr_pct,
        calmar_ratio: calmar_ratio_from(cagr_pct, max_drawdown),
        sortino_ratio: None,
        profit_factor: None,
        expectancy: None,
        equity_curve: Vec::new(),
    })
}

pub fn run_backtest_from_csv(
    data: HistoricalDataConfig<'_>,
    config: BacktestConfig,
) -> Result<BacktestReport> {
    let klines = load_klines_from_csv(data.clone())?;
    run_backtest_on_klines(data.symbol, data.timeframe, &klines, config)
}

pub fn run_strategy_backtest_from_config(config: &HistoricalRunnerConfig) -> Result<BacktestReport> {
    let klines = limit_klines(load_klines_from_runner_config(config)?, config.max_candles);
    // Route through the regime filter so every code path that calls this
    // (backtest API, MC calibration, validate_seeds, etc.) honors the
    // user's regime toggles. When `regime_filter.enabled == false` this
    // is a no-op — same code as before.
    crate::regime::run_regime_filtered_backtest_from_config(config, &klines)
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct WalkForwardSegmentResult {
    pub segment_index: u32,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    /// Human-readable `YYYY-MM-DD` window bounds derived from the segment's
    /// first/last candle, so the UI can label each segment without re-deriving
    /// dates from raw millis.
    pub start_date: String,
    pub end_date: String,
    pub candles: u32,
    pub initial_balance: f64,
    pub final_balance: f64,
    pub return_pct: f64,
    /// Buy-and-hold return % over this segment's candle range — the baseline
    /// this segment's strategy result is compared against.
    pub buy_hold_return_pct: f64,
    /// Segment strategy return − segment buy-and-hold return (percentage points).
    pub alpha_vs_hold_pct: f64,
    pub max_drawdown: f64,
    pub sharpe_ratio: Option<f64>,
    pub total_trades: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub win_rate: f64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct WalkForwardReport {
    pub symbol: String,
    pub timeframe: String,
    pub n_segments: u32,
    pub segments: Vec<WalkForwardSegmentResult>,
    pub positive_periods: u32,
    pub total_periods: u32,
    pub positive_pct: f64,
    pub mean_return_pct: f64,
    pub std_return_pct: f64,
    pub worst_return_pct: f64,
    pub best_return_pct: f64,
    pub mean_sharpe: f64,
    pub worst_drawdown_pct: f64,
    /// Mean buy-and-hold return % across all segments — the average baseline.
    pub mean_buy_hold_return_pct: f64,
    /// Mean (strategy − buy-and-hold) across segments. Positive = the strategy
    /// added value over holding, averaged across the walk-forward windows.
    pub mean_alpha_pct: f64,
    /// How many segments the strategy beat buy-and-hold in (out of total).
    pub segments_beating_hold: u32,
    /// 0–100. Combines consistency (% positive segments) with stability
    /// (inverse return coefficient-of-variation). High score ≈ edge persists
    /// across different time slices of the same history.
    pub robustness_score: f64,
}

/// Aggregate metrics for an arbitrary subset of segments — used by callers
/// who need in-sample / out-of-sample scores from a single walk-forward
/// run. Same robustness formula as the full report (0.6 × consistency +
/// 0.4 × stability).
#[derive(Debug, Clone, Copy)]
pub struct WalkForwardSubsetMetrics {
    pub n: u32,
    pub positive: u32,
    pub positive_pct: f64,
    pub mean_return_pct: f64,
    pub std_return_pct: f64,
    pub worst_return_pct: f64,
    pub best_return_pct: f64,
    pub worst_drawdown_pct: f64,
    pub mean_sharpe: f64,
    /// Mean buy-and-hold return % across the subset's segments.
    pub mean_buy_hold_return_pct: f64,
    /// Mean (strategy − buy-and-hold) across the subset's segments.
    pub mean_alpha_pct: f64,
    /// Segments in the subset where the strategy beat buy-and-hold.
    pub segments_beating_hold: u32,
    pub robustness_score: f64,
}

pub fn compute_subset_metrics(segments: &[WalkForwardSegmentResult]) -> WalkForwardSubsetMetrics {
    let n = segments.len() as u32;
    if n == 0 {
        return WalkForwardSubsetMetrics {
            n: 0, positive: 0, positive_pct: 0.0,
            mean_return_pct: 0.0, std_return_pct: 0.0,
            worst_return_pct: 0.0, best_return_pct: 0.0,
            worst_drawdown_pct: 0.0, mean_sharpe: 0.0,
            mean_buy_hold_return_pct: 0.0, mean_alpha_pct: 0.0, segments_beating_hold: 0,
            robustness_score: 0.0,
        };
    }
    let positive = segments.iter().filter(|s| s.return_pct > 0.0).count() as u32;
    let positive_pct = (positive as f64 / n as f64) * 100.0;
    let returns: Vec<f64> = segments.iter().map(|s| s.return_pct).collect();
    let mean_return_pct = returns.iter().sum::<f64>() / returns.len() as f64;
    let var = returns.iter().map(|r| (r - mean_return_pct).powi(2)).sum::<f64>() / returns.len() as f64;
    let std_return_pct = var.sqrt();
    let worst_return_pct = returns.iter().cloned().fold(f64::INFINITY, f64::min);
    let best_return_pct = returns.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let sharpes: Vec<f64> = segments.iter().filter_map(|s| s.sharpe_ratio).collect();
    let mean_sharpe = if sharpes.is_empty() { 0.0 } else { sharpes.iter().sum::<f64>() / sharpes.len() as f64 };
    let worst_drawdown_pct = segments.iter().map(|s| s.max_drawdown).fold(0.0_f64, f64::max);

    let mean_buy_hold_return_pct =
        segments.iter().map(|s| s.buy_hold_return_pct).sum::<f64>() / n as f64;
    let mean_alpha_pct = segments.iter().map(|s| s.alpha_vs_hold_pct).sum::<f64>() / n as f64;
    let segments_beating_hold =
        segments.iter().filter(|s| s.return_pct > s.buy_hold_return_pct).count() as u32;

    let consistency = positive_pct / 100.0;
    let denom = mean_return_pct.abs().max(5.0);
    let cv = (std_return_pct / denom).clamp(0.0, 1.0);
    let stability = 1.0 - cv;
    let robustness_score = ((0.6 * consistency + 0.4 * stability) * 100.0).clamp(0.0, 100.0);

    WalkForwardSubsetMetrics {
        n, positive, positive_pct,
        mean_return_pct, std_return_pct,
        worst_return_pct, best_return_pct,
        worst_drawdown_pct, mean_sharpe,
        mean_buy_hold_return_pct, mean_alpha_pct, segments_beating_hold,
        robustness_score,
    }
}

pub fn run_walk_forward_from_config(
    config: &HistoricalRunnerConfig,
    n_segments: usize,
) -> Result<WalkForwardReport> {
    let klines = limit_klines(load_klines_from_runner_config(config)?, config.max_candles);
    let bot = build_trading_bot(config)?;
    let costs = resolve_costs_from_config(config);
    run_walk_forward_on_klines(
        &config.symbol,
        &config.timeframe,
        &klines,
        &bot,
        config.backtest.initial_balance,
        costs,
        n_segments,
    )
}

/// Pre-loaded-klines entry point. Lets a parameter search load history once
/// and re-run walk-forward across many candidate bot configs without
/// re-parsing the CSV each trial.
pub fn run_walk_forward_on_klines(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    bot: &TradingBot,
    initial_balance: f64,
    costs: ExecutionCosts,
    n_segments: usize,
) -> Result<WalkForwardReport> {
    let n_segments = n_segments.clamp(3, 12);
    let min_total = (n_segments * 200).max(600);
    if klines.len() < min_total {
        return Err(anyhow!(
            "Not enough candles for walk-forward: {} (need ≥ {} for {} segments)",
            klines.len(), min_total, n_segments
        ));
    }

    let seg_size = klines.len() / n_segments;
    let mut segments: Vec<WalkForwardSegmentResult> = Vec::with_capacity(n_segments);

    for i in 0..n_segments {
        let start = i * seg_size;
        let end = if i + 1 == n_segments { klines.len() } else { (i + 1) * seg_size };
        let slice = &klines[start..end];
        let report = run_strategy_backtest_on_klines(
            symbol,
            timeframe,
            slice,
            bot,
            initial_balance,
            costs.clone(),
        )?;
        let start_time_ms = slice.first().map(|k| k.open_time).unwrap_or(0);
        let end_time_ms = slice.last().map(|k| k.close_time).unwrap_or(0);
        segments.push(WalkForwardSegmentResult {
            segment_index: i as u32,
            start_time_ms,
            end_time_ms,
            start_date: fmt_ms_date(start_time_ms),
            end_date: fmt_ms_date(end_time_ms),
            candles: slice.len() as u32,
            initial_balance,
            final_balance: report.final_balance,
            return_pct: report.return_pct,
            // run_strategy_backtest_on_klines already computed B&H over this
            // exact slice, so reuse it rather than recomputing.
            buy_hold_return_pct: report.buy_hold_return_pct,
            alpha_vs_hold_pct: report.alpha_vs_hold_pct,
            max_drawdown: report.max_drawdown,
            sharpe_ratio: report.sharpe_ratio,
            total_trades: report.total_trades,
            winning_trades: report.winning_trades,
            losing_trades: report.losing_trades,
            win_rate: report.win_rate,
        });
    }

    let total_periods = segments.len() as u32;
    let positive_periods = segments.iter().filter(|s| s.return_pct > 0.0).count() as u32;
    let positive_pct = (positive_periods as f64 / total_periods as f64) * 100.0;

    let returns: Vec<f64> = segments.iter().map(|s| s.return_pct).collect();
    let mean_return_pct = returns.iter().sum::<f64>() / returns.len() as f64;
    let var = returns.iter().map(|r| (r - mean_return_pct).powi(2)).sum::<f64>() / returns.len() as f64;
    let std_return_pct = var.sqrt();
    let worst_return_pct = returns.iter().cloned().fold(f64::INFINITY, f64::min);
    let best_return_pct = returns.iter().cloned().fold(f64::NEG_INFINITY, f64::max);

    let sharpes: Vec<f64> = segments.iter().filter_map(|s| s.sharpe_ratio).collect();
    let mean_sharpe = if sharpes.is_empty() {
        0.0
    } else {
        sharpes.iter().sum::<f64>() / sharpes.len() as f64
    };

    let worst_drawdown_pct = segments
        .iter()
        .map(|s| s.max_drawdown)
        .fold(0.0_f64, f64::max);

    let mean_buy_hold_return_pct =
        segments.iter().map(|s| s.buy_hold_return_pct).sum::<f64>() / total_periods as f64;
    let mean_alpha_pct =
        segments.iter().map(|s| s.alpha_vs_hold_pct).sum::<f64>() / total_periods as f64;
    let segments_beating_hold = segments
        .iter()
        .filter(|s| s.return_pct > s.buy_hold_return_pct)
        .count() as u32;

    // Consistency: fraction of segments that were profitable.
    // Stability: how tight the spread of returns is, normalized against
    // either the mean return or a 5pp floor (so a strategy with mean ≈ 0
    // doesn't get a free pass via a tiny denominator).
    let consistency = positive_pct / 100.0;
    let denom = mean_return_pct.abs().max(5.0);
    let cv = (std_return_pct / denom).clamp(0.0, 1.0);
    let stability = 1.0 - cv;
    let robustness_score = ((0.6 * consistency + 0.4 * stability) * 100.0).clamp(0.0, 100.0);

    Ok(WalkForwardReport {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        n_segments: total_periods,
        // Note for callers: aggregate fields below are computed over ALL
        // segments. For IS/OOS train/test split scoring, use the
        // [`compute_subset_metrics`] helper on a slice of `segments`.
        segments,
        positive_periods,
        total_periods,
        positive_pct,
        mean_return_pct,
        std_return_pct,
        worst_return_pct,
        best_return_pct,
        mean_sharpe,
        worst_drawdown_pct,
        mean_buy_hold_return_pct,
        mean_alpha_pct,
        segments_beating_hold,
        robustness_score,
    })
}

/// Format a millisecond UTC timestamp as `YYYY-MM-DD` for segment labels.
/// Returns an empty string for a missing/zero timestamp.
fn fmt_ms_date(ms: i64) -> String {
    if ms <= 0 {
        return String::new();
    }
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

/// Result of an ML train/test backtest. Pairs a baseline run (test slice
/// without the model) with the same slice replayed with the model wired in,
/// so callers can quote the *uplift* the model provided rather than just an
/// absolute number whose sign mostly reflects the test period.
#[derive(Debug, Clone, serde::Serialize)]
pub struct MlBacktestReport {
    pub symbol: String,
    pub timeframe: String,
    pub train_candles: usize,
    pub test_candles: usize,
    pub train_samples: usize,
    pub baseline: BacktestReport,
    pub ml_enabled: BacktestReport,
    pub uplift_return_pct: f64,
    pub train_metrics: Option<crate::trading::ml::TrainMetrics>,
    pub feature_importance: Option<Vec<crate::trading::ml::FeatureImportance>>,
    pub model_kind: String,
}

/// Train an ML model on the *first* `train_fraction` of a kline series and
/// score the *remainder* both with and without the model. The train half is
/// the only data the model sees during fit; the test half is replayed as if
/// the bot had been live, so the comparison is honest.
///
/// `train_fraction` is clamped to `[0.3, 0.9]` — anything outside that range
/// either leaves no test data or trains on a tiny prefix that overfits to the
/// first regime in the file.
pub fn train_and_backtest_ml_for_bot(
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    ml_config: &MlConfig,
    klines: &[Kline],
    initial_balance: f64,
    costs: ExecutionCosts,
    rules: BacktestRules,
    train_fraction: f64,
) -> Result<MlBacktestReport> {
    use crate::trading::ml;

    if !ml_config.enabled {
        return Err(anyhow!("ML config is not enabled"));
    }
    let train_fraction = train_fraction.clamp(0.3, 0.9);
    if klines.len() < 100 {
        return Err(anyhow!(
            "Need at least 100 candles to split into train/test (got {})",
            klines.len()
        ));
    }

    let split = ((klines.len() as f64) * train_fraction).round() as usize;
    let split = split.clamp(50, klines.len().saturating_sub(20));
    let train_klines = &klines[..split];
    let test_klines = &klines[split..];

    // Convert train klines into the trainer's candle format and build the
    // dataset using the exact pipeline `train_model_for_bot` uses.
    let candles: Vec<ml::MlCandleInput> = train_klines
        .iter()
        .map(|k| ml::MlCandleInput::from_ohlcv(k.open, k.high, k.low, k.close, k.volume))
        .collect();

    let feature_keys = ml::resolve_feature_keys(ml_config)?;
    let horizon = ml_config.horizon.unwrap_or(1).max(1);
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    let (features, labels) = ml::build_dataset_from_candles(
        &candles,
        bot,
        indicator_cfg,
        &feature_keys,
        horizon,
        label_clip,
    );

    let min_samples = ml_config.min_samples.unwrap_or(200);
    if features.len() < min_samples {
        return Err(anyhow!(
            "Insufficient ML samples on train slice ({} < {}). Use a longer dataset \
             or lower min_samples.",
            features.len(),
            min_samples
        ));
    }
    let train_samples = features.len();
    let model = ml::train_model_from_dataset(features, labels, feature_keys, ml_config)?;
    let train_metrics = model.train_metrics().cloned();
    let feature_importance = model.feature_importance().map(|v| v.to_vec());
    let model_kind = model.model_kind().name().to_string();

    let baseline = run_strategy_backtest_on_klines_with_rules(
        &bot.symbol,
        &bot.timeframe,
        test_klines,
        bot,
        initial_balance,
        costs,
        rules,
    )?;
    let ml_enabled = run_strategy_backtest_on_klines_with_ml(
        &bot.symbol,
        &bot.timeframe,
        test_klines,
        bot,
        initial_balance,
        costs,
        rules,
        model,
    )?;

    Ok(MlBacktestReport {
        symbol: bot.symbol.clone(),
        timeframe: bot.timeframe.clone(),
        train_candles: train_klines.len(),
        test_candles: test_klines.len(),
        train_samples,
        uplift_return_pct: ml_enabled.return_pct - baseline.return_pct,
        baseline,
        ml_enabled,
        train_metrics,
        feature_importance,
        model_kind,
    })
}

pub fn run_monte_carlo_on_klines(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    config: MonteCarloConfig,
) -> Result<MonteCarloReport> {
    let closes: Vec<f64> = klines
        .iter()
        .map(|k| k.close.to_f64().unwrap_or(0.0))
        .filter(|v| *v > 0.0)
        .collect();
    let returns = compute_returns(&closes);
    if returns.len() < 10 {
        return Err(anyhow!("Not enough historical returns to calibrate Monte Carlo"));
    }

    let (hist_mu, hist_sigma) = mean_std(&returns);
    let mu = config.mu.unwrap_or(hist_mu);
    let sigma = config.sigma.unwrap_or(hist_sigma.abs());
    let buy_hold_return_pct = buy_hold_return_pct_for_klines(klines);

    let costs = ExecutionCosts {
        rate: per_trade_execution_cost_rate(config.broker_fee_bps, config.slippage_bps),
        gas_cost_quote: config.gas_cost_quote.max(0.0),
        funding_bps_per_day: config.funding_bps_per_day.max(0.0),
    };

    let (final_balance_avg, final_balance_std, max_drawdown, win_rate, sharpe_ratio, finals) =
        run_monte_carlo(
            config.initial_balance,
            config.iterations,
            config.horizon_steps,
            mu,
            sigma,
            costs,
            config.trades_per_step,
            config.days_per_step.max(0.0),
        )
        .ok_or_else(|| anyhow!("Monte Carlo simulation failed due to invalid inputs"))?;
    let sorted_finals = sorted_values(&finals);
    let histogram = histogram(&sorted_finals, 10);
    let (var_95, cvar_95) = var_cvar_on_finals(&finals, config.initial_balance, 0.95);
    let (var_99, cvar_99) = var_cvar_on_finals(&finals, config.initial_balance, 0.99);

    Ok(MonteCarloReport {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        candles: klines.len(),
        calibrated_mu: mu,
        calibrated_sigma: sigma,
        iterations: config.iterations,
        horizon_steps: config.horizon_steps,
        initial_balance: config.initial_balance,
        final_balance_avg,
        final_balance_std,
        final_balance_min: *sorted_finals.first().unwrap_or(&final_balance_avg),
        final_balance_p05: percentile_sorted(&sorted_finals, 0.05),
        final_balance_p25: percentile_sorted(&sorted_finals, 0.25),
        final_balance_p50: percentile_sorted(&sorted_finals, 0.50),
        final_balance_p75: percentile_sorted(&sorted_finals, 0.75),
        final_balance_p95: percentile_sorted(&sorted_finals, 0.95),
        final_balance_max: *sorted_finals.last().unwrap_or(&final_balance_avg),
        max_drawdown,
        win_rate,
        loss_rate: 1.0 - win_rate,
        sharpe_ratio,
        outcome_histogram: histogram,
        buy_hold_return_pct,
        var_95,
        var_99,
        cvar_95,
        cvar_99,
    })
}

pub fn run_monte_carlo_from_csv(
    data: HistoricalDataConfig<'_>,
    config: MonteCarloConfig,
) -> Result<MonteCarloReport> {
    let klines = load_klines_from_csv(data.clone())?;
    run_monte_carlo_on_klines(data.symbol, data.timeframe, &klines, config)
}

/// Derive Monte Carlo `(mu, sigma)` per-bar from a finished strategy
/// backtest. This is the strategy-aware calibration that drives the MC
/// in the directions the BACKTESTED strategy actually produced — not the
/// underlying asset's price returns (which would mostly be "buy & hold
/// minus fees", a strategy-agnostic projection that hides the bot's edge).
///
/// Returns `None` when the backtest isn't a usable basis (no growth,
/// degenerate Sharpe, etc.); callers should fall back to asset-price
/// calibration in that case.
pub fn strategy_mu_sigma_from_backtest(bt: &BacktestReport) -> Option<(f64, f64)> {
    if bt.initial_balance <= 0.0 || bt.final_balance <= 0.0 || bt.candles == 0 {
        return None;
    }
    let bars = bt.candles as f64;
    let mu_per_bar = (bt.final_balance / bt.initial_balance).ln() / bars;
    let bars_per_year = bt.bars_per_year.max(1.0);
    // Prefer the REALIZED per-bar volatility of the strategy's own equity
    // curve. A regime/vol-gated strategy that sits in cash much of the time has
    // a much lower equity-curve vol than the Sharpe-inversion below implies;
    // measuring it directly stops the MC's −σ²/2 drag from being overstated
    // (which used to make sound strategies look broken over long horizons).
    // Fall back to the Sharpe relation only when the curve is unavailable.
    let sigma_per_bar = equity_curve_sigma_per_bar(&bt.equity_curve).unwrap_or_else(|| {
        match bt.sharpe_ratio {
            Some(s) if s.abs() > 0.05 => {
                // Standard relation: Sharpe = (mu_per_year) / sigma_annual.
                // → sigma_annual = mu_per_year / sharpe
                // → sigma_per_bar = sigma_annual / sqrt(bars_per_year)
                //                 = mu_per_bar * sqrt(bars_per_year) / sharpe
                (mu_per_bar * bars_per_year.sqrt() / s).abs()
            }
            _ => {
                // Sharpe degenerate or missing — fall back to a crypto-typical
                // per-bar vol (~1% at 1h). Better than asset buy-and-hold.
                0.01
            }
        }
    });
    // Clamp sigma to a sensible range so MC bands stay interpretable.
    // Outside [0.002, 0.05] usually means a degenerate input and the
    // calibration shouldn't be trusted.
    Some((mu_per_bar, sigma_per_bar.clamp(0.002, 0.05)))
}

/// Realized per-bar volatility of a strategy's equity curve: the standard
/// deviation of bar-over-bar log returns of `cash + mark-to-market`. Returns
/// `None` when the curve is too short or degenerate (≤1 usable return, or a
/// std of zero — e.g. a bot that never traded). This is the honest σ for MC:
/// it reflects how much the *strategy's* P&L actually moved, not the asset's.
pub fn equity_curve_sigma_per_bar(equity_curve: &[f64]) -> Option<f64> {
    if equity_curve.len() < 3 {
        return None;
    }
    let mut log_returns = Vec::with_capacity(equity_curve.len() - 1);
    for w in equity_curve.windows(2) {
        if w[0] > 0.0 && w[1] > 0.0 {
            log_returns.push((w[1] / w[0]).ln());
        }
    }
    if log_returns.len() < 2 {
        return None;
    }
    let mean = log_returns.iter().sum::<f64>() / log_returns.len() as f64;
    let var = log_returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>()
        / (log_returns.len() as f64 - 1.0);
    let sigma = var.sqrt();
    if sigma.is_finite() && sigma > 0.0 {
        Some(sigma)
    } else {
        None
    }
}

pub fn run_monte_carlo_from_runner_config(
    config: &HistoricalRunnerConfig,
) -> Result<MonteCarloReport> {
    let klines = limit_klines(load_klines_from_runner_config(config)?, config.max_candles);
    let costs = resolve_mc_costs_from_config(config);
    let days_per_step = config
        .monte_carlo
        .days_per_step
        .unwrap_or_else(|| infer_days_per_step(&config.timeframe));

    // Strategy-aware Monte Carlo: by default we calibrate mu/sigma from
    // the STRATEGY's realized equity curve over the backtest, not from
    // the asset's price returns. Old behaviour (asset-price calibration)
    // produced wildly pessimistic MC bands because it was effectively
    // simulating "buy and hold + pay fees", which loses on most assets
    // and ignores the strategy's edge entirely. A user-supplied
    // `config.monte_carlo.mu/sigma` overrides this auto-calibration.
    if config.monte_carlo.mu.is_none() && config.monte_carlo.sigma.is_none() && klines.len() >= 50 {
        if let Ok(bt) = run_strategy_backtest_on_klines(
            &config.symbol,
            &config.timeframe,
            &klines,
            &build_trading_bot(config)?,
            config.backtest.initial_balance,
            resolve_costs_from_config(config),
        ) {
            if let Some((mu_strat, sigma_strat)) = strategy_mu_sigma_from_backtest(&bt) {
                // With strategy-derived returns, fees are already baked into
                // mu_strat (the backtest used `costs`). Setting
                // trades_per_step = 0 prevents MC from double-charging fees.
                return run_monte_carlo_on_klines(
                    &config.symbol,
                    &config.timeframe,
                    &klines,
                    MonteCarloConfig {
                        initial_balance: config.monte_carlo.initial_balance,
                        iterations: config.monte_carlo.iterations,
                        horizon_steps: config.monte_carlo.horizon_steps,
                        broker_fee_bps: 0.0,
                        slippage_bps: 0.0,
                        trades_per_step: 0.0,
                        mu: Some(mu_strat),
                        sigma: Some(sigma_strat),
                        gas_cost_quote: 0.0,
                        funding_bps_per_day: 0.0,
                        days_per_step,
                    },
                );
            }
        }
    }

    // Fall-through: user provided explicit mu/sigma, or backtest failed.
    // Use the legacy asset-price calibration with the requested costs.
    run_monte_carlo_on_klines(
        &config.symbol,
        &config.timeframe,
        &klines,
        MonteCarloConfig {
            initial_balance: config.monte_carlo.initial_balance,
            iterations: config.monte_carlo.iterations,
            horizon_steps: config.monte_carlo.horizon_steps,
            broker_fee_bps: bps_from_rate(costs.rate, 0.0),
            slippage_bps: 0.0,
            trades_per_step: config.monte_carlo.trades_per_step,
            mu: config.monte_carlo.mu,
            sigma: config.monte_carlo.sigma,
            gas_cost_quote: costs.gas_cost_quote,
            funding_bps_per_day: costs.funding_bps_per_day,
            days_per_step,
        },
    )
}

/// Convert a combined execution rate back to a single bps figure for the
/// downstream MC config (which still keeps fee + slippage as separate fields
/// for serialised output).
fn bps_from_rate(rate: f64, slippage_bps: f64) -> f64 {
    (rate.max(0.0) * 10_000.0 - slippage_bps.max(0.0)).max(0.0)
}

/// Infer trading days per candle from a timeframe string. Returns 1 day for
/// unrecognised timeframes — the conservative default that overestimates
/// funding cost rather than under.
pub fn infer_days_per_step(timeframe: &str) -> f64 {
    let t = timeframe.trim().to_ascii_lowercase();
    if t.is_empty() {
        return 1.0;
    }
    let (num_part, suffix) = t.split_at(t.len() - 1);
    let n = num_part.parse::<f64>().unwrap_or(1.0);
    let minutes_per_day = 1440.0;
    match suffix {
        "m" => n / minutes_per_day,
        "h" => n * 60.0 / minutes_per_day,
        "d" => n,
        "w" => n * 7.0,
        _ => 1.0,
    }
}

pub fn format_backtest_report(report: &BacktestReport) -> String {
    let outcome = if report.profit_loss >= 0.0 {
        "Strategy made money over this test window."
    } else {
        "Strategy lost money over this test window."
    };
    let hold_outcome = if report.alpha_vs_hold_pct >= 0.0 {
        "Strategy BEAT buy-and-hold over this window."
    } else {
        "Buy-and-hold would have beaten the strategy over this window."
    };
    format!(
        concat!(
            "Historical backtest\n",
            "symbol={} timeframe={} candles={}\n",
            "starting balance: ${:.2}\n",
            "ending balance:   ${:.2}\n",
            "net profit/loss:  ${:.2} ({:.2}%)\n",
            "buy & hold (same period): {:.2}% (${:.2})  |  alpha vs hold: {:+.2}%\n",
            "trade events: {} total, about {} completed trades\n",
            "win rate: {:.2}% (wins={} losses={})\n",
            "max drawdown: {:.2}%  |  sharpe ratio: {}\n",
            "meaning: {}\n",
            "vs hold: {}\n"
        ),
        report.symbol,
        report.timeframe,
        report.candles,
        report.initial_balance,
        report.final_balance,
        report.profit_loss,
        report.return_pct,
        report.buy_hold_return_pct,
        report.buy_hold_final_balance,
        report.alpha_vs_hold_pct,
        report.total_trades,
        report.round_trips,
        report.win_rate * 100.0,
        report.winning_trades,
        report.losing_trades,
        report.max_drawdown * 100.0,
        format_optional(report.sharpe_ratio),
        outcome,
        hold_outcome,
    )
}

pub fn format_monte_carlo_report(report: &MonteCarloReport) -> String {
    let histogram = format_histogram(&report.outcome_histogram);
    format!(
        concat!(
            "Monte Carlo simulation\n",
            "symbol={} timeframe={} candles={}\n",
            "iterations={} horizon_steps={} starting balance=${:.2}\n",
            "historical calibration: mu={:.8}, sigma={:.8}\n",
            "average ending balance: ${:.2}\n",
            "median ending balance:  ${:.2}\n",
            "standard deviation:     ${:.2}\n",
            "5th-95th percentile:    ${:.2} to ${:.2}\n",
            "best/worst simulation:  ${:.2} / ${:.2}\n",
            "profit probability: {:.2}%  |  loss probability: {:.2}%\n",
            "max drawdown seen: {:.2}%  |  sharpe ratio: {}\n",
            "buy & hold (same window): {:+.2}%\n",
            "meaning: This shows the spread of possible ending balances if future returns behave like the selected historical sample.\n",
            "\n",
            "Outcome distribution\n",
            "{}"
        ),
        report.symbol,
        report.timeframe,
        report.candles,
        report.iterations,
        report.horizon_steps,
        report.initial_balance,
        report.calibrated_mu,
        report.calibrated_sigma,
        report.final_balance_avg,
        report.final_balance_p50,
        report.final_balance_std,
        report.final_balance_p05,
        report.final_balance_p95,
        report.final_balance_max,
        report.final_balance_min,
        report.win_rate * 100.0,
        report.loss_rate * 100.0,
        report.max_drawdown * 100.0,
        format_optional(report.sharpe_ratio),
        report.buy_hold_return_pct,
        histogram,
    )
}

fn format_optional(value: Option<f64>) -> String {
    value
        .map(|v| format!("{v:.3}"))
        .unwrap_or_else(|| "n/a".to_string())
}

pub fn hurst_exponent_from_klines(klines: &[Kline], period: Option<usize>) -> Option<f64> {
    let closes: Vec<f64> = klines
        .iter()
        .map(|k| k.close.to_f64().unwrap_or(0.0))
        .filter(|value| *value > 0.0)
        .collect();
    hurst_exponent(&closes, period.unwrap_or(100))
}

pub fn format_event_profile(profile: &HistoricalEventProfile) -> String {
    let candles_per_sec = if profile.csv_load_ms > 0 {
        (profile.candles_loaded as f64 / profile.csv_load_ms as f64) * 1_000.0
    } else {
        profile.candles_loaded as f64
    };

    format!(
        concat!(
            "Event profiler\n",
            "config load: {} ms\n",
            "csv load:    {} ms ({} candles, {:.1} candles/sec)\n",
            "backtest:    {} ms\n",
            "monte carlo: {} ms\n"
        ),
        profile.config_load_ms,
        profile.csv_load_ms,
        profile.candles_loaded,
        candles_per_sec,
        profile.backtest_ms,
        profile.monte_carlo_ms,
    )
}

pub fn run_profiled_historical_suite(
    config: &HistoricalRunnerConfig,
) -> Result<(Vec<Kline>, BacktestReport, MonteCarloReport, HistoricalEventProfile)> {
    let config_load_ms = 0;

    let csv_started = std::time::Instant::now();
    let klines = limit_klines(load_klines_from_runner_config(config)?, config.max_candles);
    let csv_load_ms = csv_started.elapsed().as_millis();

    let bt_costs = resolve_costs_from_config(config);
    let backtest_started = std::time::Instant::now();
    // Route through the regime filter so historical_console / validate_seeds
    // honor the user's regime toggles AND per-regime IndicatorConfig
    // overrides. When `regime_filter.enabled == false` this is the legacy
    // single-config backtest (zero behavior change). Prior to 2026-05 this
    // path called run_strategy_backtest_on_klines directly, which silently
    // ignored the regime filter — making validate_seeds output indistinguishable
    // between regime-filtered and always-on seeds.
    let backtest = crate::regime::run_regime_filtered_backtest_from_config(config, &klines)?;
    let backtest_ms = backtest_started.elapsed().as_millis();

    let mc_costs = resolve_mc_costs_from_config(config);
    let days_per_step = config
        .monte_carlo
        .days_per_step
        .unwrap_or_else(|| infer_days_per_step(&config.timeframe));
    let monte_started = std::time::Instant::now();
    // Use the strategy-aware calibration when the user hasn't supplied
    // explicit mu/sigma. Falls back to asset-price calibration only if the
    // backtest didn't produce a usable basis.
    let mc_cfg = if config.monte_carlo.mu.is_none()
        && config.monte_carlo.sigma.is_none()
    {
        match strategy_mu_sigma_from_backtest(&backtest) {
            Some((mu_s, sigma_s)) => MonteCarloConfig {
                initial_balance: config.monte_carlo.initial_balance,
                iterations: config.monte_carlo.iterations,
                horizon_steps: config.monte_carlo.horizon_steps,
                broker_fee_bps: 0.0,
                slippage_bps: 0.0,
                trades_per_step: 0.0,
                mu: Some(mu_s),
                sigma: Some(sigma_s),
                gas_cost_quote: 0.0,
                funding_bps_per_day: 0.0,
                days_per_step,
            },
            None => MonteCarloConfig {
                initial_balance: config.monte_carlo.initial_balance,
                iterations: config.monte_carlo.iterations,
                horizon_steps: config.monte_carlo.horizon_steps,
                broker_fee_bps: mc_costs.rate * 10_000.0,
                slippage_bps: 0.0,
                trades_per_step: config.monte_carlo.trades_per_step,
                mu: config.monte_carlo.mu,
                sigma: config.monte_carlo.sigma,
                gas_cost_quote: mc_costs.gas_cost_quote,
                funding_bps_per_day: mc_costs.funding_bps_per_day,
                days_per_step,
            },
        }
    } else {
        MonteCarloConfig {
            initial_balance: config.monte_carlo.initial_balance,
            iterations: config.monte_carlo.iterations,
            horizon_steps: config.monte_carlo.horizon_steps,
            broker_fee_bps: mc_costs.rate * 10_000.0,
            slippage_bps: 0.0,
            trades_per_step: config.monte_carlo.trades_per_step,
            mu: config.monte_carlo.mu,
            sigma: config.monte_carlo.sigma,
            gas_cost_quote: mc_costs.gas_cost_quote,
            funding_bps_per_day: mc_costs.funding_bps_per_day,
            days_per_step,
        }
    };
    let monte_carlo = run_monte_carlo_on_klines(
        &config.symbol,
        &config.timeframe,
        &klines,
        mc_cfg,
    )?;
    let monte_carlo_ms = monte_started.elapsed().as_millis();

    Ok((
        klines.clone(),
        backtest,
        monte_carlo,
        HistoricalEventProfile {
            config_load_ms,
            csv_load_ms,
            backtest_ms,
            monte_carlo_ms,
            candles_loaded: klines.len(),
        },
    ))
}

fn format_histogram(buckets: &[(f64, f64, usize)]) -> String {
    if buckets.is_empty() {
        return "no histogram data".to_string();
    }
    let max_count = buckets.iter().map(|(_, _, count)| *count).max().unwrap_or(1);
    let mut lines = Vec::with_capacity(buckets.len());
    for (start, end, count) in buckets {
        let bar_len = if max_count == 0 {
            0
        } else {
            ((*count as f64 / max_count as f64) * 24.0).round() as usize
        };
        let bar = "#".repeat(bar_len.max(1));
        lines.push(format!("${start:>8.0} .. ${end:>8.0} | {:>3} {}", count, bar));
    }
    lines.join("\n")
}

fn parse_decimal(value: &str) -> Option<Decimal> {
    Decimal::from_str(value).ok()
}

fn parse_timestamp_value(value: &str, format: &str) -> Option<i64> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }

    match format {
        // Heuristic: csv data from some providers switched from ms (13 digits)
        // to microseconds (16 digits) mid-stream. A real ms timestamp won't
        // exceed ~1e15 until year ~33000, so anything past that threshold is
        // a microsecond value being mislabeled — divide by 1000 to recover ms.
        // Same logic catches nanoseconds (19 digits) → ms.
        "unix_ms" => trimmed.parse::<i64>().ok().map(|v| {
            if v.abs() >= 1_000_000_000_000_000 {        // ≥ 1e15 → microseconds
                v / 1_000
            } else if v.abs() >= 1_000_000_000_000_000_000 { // ≥ 1e18 → nanoseconds
                v / 1_000_000
            } else {
                v
            }
        }),
        "unix_s" => trimmed
            .parse::<i64>()
            .ok()
            .map(|value| value.saturating_mul(1_000)),
        "rfc3339" => DateTime::parse_from_rfc3339(trimmed)
            .ok()
            .map(|value| value.timestamp_millis()),
        custom => {
            if let Ok(datetime) = NaiveDateTime::parse_from_str(trimmed, custom) {
                return Some(Utc.from_utc_datetime(&datetime).timestamp_millis());
            }
            if let Ok(date) = NaiveDate::parse_from_str(trimmed, custom) {
                return date
                    .and_hms_opt(0, 0, 0)
                    .map(|value| Utc.from_utc_datetime(&value).timestamp_millis());
            }
            None
        }
    }
}

fn timeframe_to_millis(timeframe: &str) -> i64 {
    let trimmed = timeframe.trim();
    if trimmed.is_empty() {
        return 0;
    }

    let (count, unit) = trimmed.split_at(trimmed.len().saturating_sub(1));
    let multiplier = count.parse::<i64>().unwrap_or(1).max(1);
    let unit_millis = match unit {
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        "w" => 604_800_000,
        _ => 0,
    };

    multiplier.saturating_mul(unit_millis)
}

pub fn limit_klines(mut klines: Vec<Kline>, max_candles: Option<usize>) -> Vec<Kline> {
    if let Some(limit) = max_candles {
        if klines.len() > limit {
            let split_at = klines.len() - limit;
            klines = klines.split_off(split_at);
        }
    }
    klines
}

pub fn build_trading_bot(config: &HistoricalRunnerConfig) -> Result<TradingBot> {
    let bot = &config.bot;
    let now = Utc::now();

    Ok(TradingBot {
        id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
        org_id: None,
        strategy_id: None,
        name: bot.name.clone(),
        broker: bot.broker.clone(),
        symbol: config.symbol.clone(),
        watchlist: if bot.watchlist.is_empty() {
            None
        } else {
            Some(bot.watchlist.clone())
        },
        only_best_signal: bot.only_best_signal,
        is_active: true,
        is_minimal: bot.is_minimal,
        simulation_mode: bot.simulation_mode,
        sensitivity_buy: dec(bot.sensitivity_buy)?,
        sensitivity_sell: dec(bot.sensitivity_sell)?,
        threshold: dec(bot.threshold)?,
        quantity: dec(bot.quantity)?,
        position_sizing_mode: match bot.position_sizing_mode.as_str() {
            "percent_of_equity" => PositionSizingMode::PercentOfEquity,
            "risk_per_trade" => PositionSizingMode::RiskPerTrade,
            "vol_targeted" => PositionSizingMode::VolTargeted,
            "fixed_notional" => PositionSizingMode::FixedNotional,
            _ => PositionSizingMode::FixedQuantity,
        },
        balance_allocation_pct: bot.balance_allocation_pct.map(dec).transpose()?,
        risk_per_trade_pct: bot.risk_per_trade_pct.map(dec).transpose()?,
        stop_loss_partial: dec(bot.stop_loss_partial)?,
        stop_loss_lower_half_average: dec(bot.stop_loss_lower_half_average)?,
        stop_loss_last: dec(bot.stop_loss_last)?,
        stop_loss_trailing_start: dec(bot.stop_loss_trailing_start)?,
        stop_loss_trailing_end: dec(bot.stop_loss_trailing_end)?,
        take_profit_partial: dec(bot.take_profit_partial)?,
        take_profit_lower_half_average: dec(bot.take_profit_lower_half_average)?,
        take_profit_last: dec(bot.take_profit_last)?,
        take_profit_trailing_start: dec(bot.take_profit_trailing_start)?,
        take_profit_trailing_end: dec(bot.take_profit_trailing_end)?,
        ema_short_period: bot.ema_short_period,
        ema_long_period: bot.ema_long_period,
        bollinger_period: bot.bollinger_period,
        signal_period: bot.signal_period,
        tenkan_period: bot.tenkan_period,
        kijun_period: bot.kijun_period,
        senkou_span_b_period: bot.senkou_span_b_period,
        chikou_span_period: bot.chikou_span_period,
        ema_exponent: dec(bot.ema_exponent)?,
        bollinger_exponent: dec(bot.bollinger_exponent)?,
        macd_exponent: dec(bot.macd_exponent)?,
        rsi_exponent: dec(bot.rsi_exponent)?,
        vwap_exponent: dec(bot.vwap_exponent)?,
        ichimoku_exponent: dec(bot.ichimoku_exponent)?,
        selling_exponent: dec(bot.selling_exponent)?,
        api_key_encrypted: None,
        secret_key_encrypted: None,
        passphrase_encrypted: None,
        timeframe: config.timeframe.clone(),
        leverage: bot.leverage,
        margin_type: bot.margin_type.clone(),
        position_side: bot.position_side.clone(),
        profit: Decimal::ZERO,
        total_trades: 0,
        winning_trades: 0,
        instance_id: None,
        heartbeat_at: None,
        lease_expires_at: None,
        last_signal_at: None,
        created_at: now,
        updated_at: now,
        indicator_config: Some(bot.indicator_config.to_model()?),
    })
}

/// Equity of a leveraged isolated-margin position. Clamped at 0 (a position
/// that would go negative is liquidated, equity floored to 0).
fn leveraged_position_equity(
    entry_collateral: f64,
    leverage: f64,
    entry_price: f64,
    current_price: f64,
) -> f64 {
    if entry_price <= 0.0 || leverage <= 0.0 || entry_collateral <= 0.0 {
        return 0.0;
    }
    let pct = (current_price - entry_price) / entry_price;
    (entry_collateral * (1.0 + leverage * pct)).max(0.0)
}

/// True iff a leveraged position has been wiped out (1 + L × pct ≤ 0).
fn is_liquidated(leverage: f64, entry_price: f64, current_price: f64) -> bool {
    if leverage <= 1.0 || entry_price <= 0.0 {
        return false;
    }
    let pct = (current_price - entry_price) / entry_price;
    1.0 + leverage * pct <= 0.0
}

/// Optional backtest guardrails layered on top of the indicator-driven engine.
/// Defaults to no-op so existing callers behave exactly as before.
#[derive(Debug, Clone, Copy, Default)]
pub struct BacktestRules {
    /// Override `bot.leverage`. None → use bot.leverage (which itself defaults
    /// to 1×, i.e. spot/no-leverage).
    pub leverage_override: Option<i32>,
    /// Halt trading and liquidate any open position once equity has drawn
    /// down by this fraction from peak (e.g. 0.10 = 10%). None disables.
    pub circuit_breaker_drawdown_pct: Option<f64>,
    /// Slow-trend drawdown gate: the lookback (in BARS) of a simple moving
    /// average of close. While `close < SMA(bars)` the market is in a confirmed
    /// downtrend — we liquidate any long and suppress new buys (go to cash),
    /// re-entering only once price reclaims the average. This is REACTIVE risk
    /// management (not a direction forecast); validated to cut crypto max
    /// drawdown ~25-31 pts while improving Sharpe. None disables (default).
    /// For a 200-day filter on 5m bars use 200*288 = 57_600.
    pub trend_filter_ma_bars: Option<usize>,
}

pub fn run_strategy_backtest_on_klines(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    bot: &TradingBot,
    initial_balance: f64,
    costs: ExecutionCosts,
) -> Result<BacktestReport> {
    run_strategy_backtest_on_klines_with_rules(
        symbol,
        timeframe,
        klines,
        bot,
        initial_balance,
        costs,
        BacktestRules::default(),
    )
}

pub fn run_strategy_backtest_on_klines_with_rules(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    bot: &TradingBot,
    initial_balance: f64,
    costs: ExecutionCosts,
    rules: BacktestRules,
) -> Result<BacktestReport> {
    run_strategy_backtest_on_klines_inner(
        symbol,
        timeframe,
        klines,
        bot,
        initial_balance,
        costs,
        rules,
        None,
    )
}

/// Same as [`run_strategy_backtest_on_klines_with_rules`] but injects a
/// pre-trained ML model into the strategy so its predictions actually
/// influence buy/sell scoring. Use this for "what would my bot have done if it
/// had this model" backtests; pair with `train_and_backtest_ml_for_bot` to
/// also train the model on the train half before scoring the test half.
pub fn run_strategy_backtest_on_klines_with_ml(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    bot: &TradingBot,
    initial_balance: f64,
    costs: ExecutionCosts,
    rules: BacktestRules,
    ml_model: crate::trading::ml::MlModel,
) -> Result<BacktestReport> {
    run_strategy_backtest_on_klines_inner(
        symbol,
        timeframe,
        klines,
        bot,
        initial_balance,
        costs,
        rules,
        Some(ml_model),
    )
}

fn run_strategy_backtest_on_klines_inner(
    symbol: &str,
    timeframe: &str,
    klines: &[Kline],
    bot: &TradingBot,
    initial_balance: f64,
    costs: ExecutionCosts,
    rules: BacktestRules,
    ml_model: Option<crate::trading::ml::MlModel>,
) -> Result<BacktestReport> {
    if klines.len() < 3 {
        return Err(anyhow!("Not enough candles for strategy backtest"));
    }

    let mut strategy = EnhancedTradingStrategy::with_params(bot_indicator_params(bot));
    // ext:-keyed models replay against the same disk-resolved columns they
    // trained on, keyed by bar open_time. Built once here, applied per bar in
    // the loop below. Strict: a model that needs external data the run can't
    // resolve is an honest error, not a silently-degraded backtest.
    let mut ext_features: Option<crate::trading::ml::ExtFeatures> = None;
    if let Some(model) = ml_model {
        if model.has_ext_keys() {
            let ml_config = bot
                .indicator_config
                .as_ref()
                .and_then(|c| c.ml_config.clone())
                .ok_or_else(|| anyhow!("ext-keyed ML model without ml_config"))?;
            let times: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
            let closes: Vec<f64> = klines
                .iter()
                .map(|k| k.close.to_f64().unwrap_or(0.0))
                .collect();
            ext_features = Some(crate::trading::ml::build_ext_features_for_times(
                bot, &ml_config, &times, &closes,
            )?);
        }
        strategy.set_ml_model(model);
    }
    // Bound the strategy's price-history window to match the legacy CLI's
    // `pop_front` behavior in `bin/backtest.rs::push_price` — legacy keeps only
    // the most recent `ema_long_period` candles, which is what makes its
    // EMA/VWAP/RSI computations match the published indicator values for
    // bounded-window strategies. Without this cap the modern calculator
    // accumulates up to 2000 candles, producing differently-converged EMAs
    // that subtly invert the legacy signal direction on multi-month runs.
    let history_window = (bot.ema_long_period as usize).max(50);
    strategy.calculator.max_history = history_window;

    let leverage = rules
        .leverage_override
        .or(bot.leverage)
        .map(|l| l.max(1))
        .unwrap_or(1) as f64;
    let breaker_pct = rules.circuit_breaker_drawdown_pct;

    // Slow-trend drawdown gate: precompute SMA(close, bars) once. `trend_ma[i]`
    // is None during warm-up (before the window fills), which disables the gate
    // for those bars (we never have enough history to judge the trend yet).
    //
    // Honor the LIVE config's gate (`indicator_config.trend_filter_ma_bars`) when
    // the caller didn't set an explicit `rules.trend_filter_ma_bars`, so the
    // backtest reproduces what the live engine does for a Drawdown-Shield bot.
    // Both run on the bot's signal timeframe, so `bars` is the same unit (1:1).
    let effective_trend_ma_bars = rules
        .trend_filter_ma_bars
        .or_else(|| bot.indicator_config.as_ref().and_then(|c| c.trend_filter_ma_bars));
    let trend_ma: Option<Vec<Option<f64>>> = effective_trend_ma_bars.and_then(|n| {
        if n < 2 {
            return None;
        }
        let closes: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        Some(rolling_sma(&closes, n))
    });

    // Volatility / volume trading filter (`indicator_config.market_filter`).
    // Precompute the per-bar verdict from the SAME evaluator the live engine
    // uses, so a filtered backtest reproduces what the live bot will do rather
    // than flattering it. Each bar is judged on bars `[0..=i]` — the bar itself
    // has closed, nothing later is visible, so there's no look-ahead.
    //
    // Like live, the gate holds ENTRIES only (unless the user set `block_exits`)
    // and never suppresses the SL/TP/liquidation branches above — those are risk
    // management, and a filter that trapped a position would be worse than no
    // filter at all.
    let market_filter_cfg = bot
        .indicator_config
        .as_ref()
        .and_then(|c| c.market_filter.clone())
        .filter(|f| f.is_active());
    let market_filter_gate: Option<Vec<(bool, bool)>> = market_filter_cfg.as_ref().map(|cfg| {
        let closes: Vec<f64> = klines.iter().map(|k| k.close.to_f64().unwrap_or(0.0)).collect();
        let highs: Vec<f64> = klines.iter().map(|k| k.high.to_f64().unwrap_or(0.0)).collect();
        let lows: Vec<f64> = klines.iter().map(|k| k.low.to_f64().unwrap_or(0.0)).collect();
        let volumes: Vec<f64> = klines.iter().map(|k| k.volume.to_f64().unwrap_or(0.0)).collect();
        let bpy = crate::trading::vol_targeting::bars_per_year(timeframe);
        // Only the trailing `need` bars matter for any single verdict, so slice
        // a bounded window instead of re-scanning the whole series each bar.
        let need = cfg.required_bars().max(2);
        (0..klines.len())
            .map(|i| {
                let start = (i + 1).saturating_sub(need);
                let verdict = crate::trading::market_filter::check(
                    cfg,
                    &closes[start..=i],
                    &highs[start..=i],
                    &lows[start..=i],
                    &volumes[start..=i],
                    bpy,
                );
                (verdict.allows_entry(), verdict.allows_exit(cfg))
            })
            .collect()
    });

    // Realism additions:
    //   * half-spread = slippage portion of `costs.rate`. We split the rate
    //     into a slippage component (treated as half-spread on entry/exit
    //     fill price) and a fee component (still applied via apply_to_notional).
    //     Without the broker context here we treat the entire rate as combined
    //     fee+slippage and approximate the slippage half by quartering the
    //     rate (a conservative split that keeps total drag identical).
    //   * funding charged per real elapsed time, applied at 8-hour boundaries
    //     to mirror perp funding payment intervals.
    let half_spread = (costs.rate * 0.25).clamp(0.0, 0.10);
    let bars_ms = bar_duration_ms(timeframe);
    let funding_interval_ms: i64 = 8 * 3600 * 1000; // 8h, standard perp interval
    let bars_per_year = bars_per_year_for_timeframe(timeframe);

    // Port of the legacy-CLI position model: a FIFO queue of pyramid-built
    // lots, each one a fixed-size buy at the price the BUY signal fired.
    // Lots are kept sorted ascending by price (matching the legacy
    // `sort_amount_bought` behavior); SELL signals pop the front of the
    // queue (the cheapest-priced lot), capturing the largest realised P&L
    // per round-trip. SL/TP gates inspect both the cheapest lot
    // (`lots.front()`) and the most-recently-added lot (`last_lot`).
    #[derive(Debug, Clone, Copy)]
    struct Lot {
        price: f64,
        amount: f64,
    }
    fn insert_lot_sorted(lots: &mut VecDeque<Lot>, lot: Lot) {
        let pos = lots.partition_point(|l| l.price < lot.price);
        lots.insert(pos, lot);
    }
    // Avg of the lower-half-by-price lots (matches legacy
    // `get_upper_half_average`: `iter().take(len/2)` over an
    // ascending-sorted queue).
    fn upper_half_avg(lots: &VecDeque<Lot>) -> f64 {
        let half = lots.len() / 2;
        if half == 0 { return 0.0; }
        lots.iter().take(half).map(|l| l.price).sum::<f64>() / half as f64
    }
    // Avg of the upper-half-by-price lots (matches legacy
    // `get_lower_half_average`: `iter().rev().take(len/2)`).
    fn lower_half_avg(lots: &VecDeque<Lot>) -> f64 {
        let half = lots.len() / 2;
        if half == 0 { return 0.0; }
        lots.iter().rev().take(half).map(|l| l.price).sum::<f64>() / half as f64
    }
    // Sell `amount_to_sell` units FIFO from the front (cheapest lots first).
    // Returns (realized_pnl_gross, total_basis, total_proceeds).
    fn sell_lots_fifo(
        lots: &mut VecDeque<Lot>,
        mut amount_to_sell: f64,
        current_price: f64,
    ) -> (f64, f64, f64) {
        let mut realized = 0.0;
        let mut basis = 0.0;
        let mut proceeds = 0.0;
        while amount_to_sell > 0.0 && !lots.is_empty() {
            let take = {
                let front = lots.front().unwrap();
                front.amount.min(amount_to_sell)
            };
            let front_price = lots.front().unwrap().price;
            realized += (current_price - front_price) * take;
            basis += front_price * take;
            proceeds += current_price * take;
            amount_to_sell -= take;
            let drained = {
                let front = lots.front_mut().unwrap();
                front.amount -= take;
                front.amount <= 0.0
            };
            if drained {
                lots.pop_front();
            }
        }
        (realized, basis, proceeds)
    }

    // Lots are naturally capped by cash-affordability (`max_affordable` and
    // `cash > 0.0` below). The old 128-cap was a hard ceiling that silently
    // broke pyramid continuity at small initial balances — a strategy tuned
    // on $200k would slot-saturate at $10k before its averaging-down
    // term could realize gains. 4096 is large enough to never trigger in
    // practice while still bounding memory.
    const MAX_LOTS: usize = 4096;

    let to_f = |d: Decimal| d.to_f64().unwrap_or(0.0_f64);
    let user_lot_size = to_f(bot.quantity).max(0.0);
    // Honour the bot's `position_sizing_mode`. The legacy engine ignored the
    // mode and always traded `bot.quantity` units, which silently disables
    // every fixed-quantity bot whose units × price exceeds the initial
    // balance (e.g. quantity=100 on BTC at $60k with a $10k budget — never
    // trades). Now:
    //   * FixedQuantity → user's quantity, capped at what cash can buy.
    //   * PercentOfEquity → balance_allocation_pct × cash / price.
    //   * RiskPerTrade  → risk_per_trade_pct × cash / (price × stop_loss_partial).
    // The cap-at-affordable on FixedQuantity is the key UX fix: backtest
    // previews trade with whatever the user can spend instead of returning
    // "0 trades, 0 P&L" when their quantity field is too aggressive.
    let position_mode = bot.position_sizing_mode.clone();
    let alloc_pct = bot
        .balance_allocation_pct
        .map(to_f)
        .filter(|v| *v > 0.0)
        .unwrap_or(0.10);
    let risk_pct = bot
        .risk_per_trade_pct
        .map(to_f)
        .filter(|v| *v > 0.0)
        .unwrap_or(0.02);
    // Vol-target sizing inputs (from the JSON indicator_config blob, so no
    // Cassandra migration required). Defaults: target=20% ann vol, lookback=30
    // bars. The annualisation factor is the same one used by the regime engine
    // — derived from the bot's timeframe — so a vol-targeted size in the
    // backtest matches what the live runner would compute on the same bar.
    let vol_target = bot
        .indicator_config
        .as_ref()
        .and_then(|c| c.target_annualized_vol)
        .map(to_f)
        .filter(|v| *v > 0.0)
        .unwrap_or(0.20);
    let vol_lookback = bot
        .indicator_config
        .as_ref()
        .and_then(|c| c.vol_lookback_bars)
        .filter(|n| *n >= 3)
        .unwrap_or(crate::trading::vol_targeting::DEFAULT_LOOKBACK_BARS);
    let vol_bars_per_year = crate::trading::vol_targeting::bars_per_year(timeframe);
    // Fixed-notional sizing input (quote-currency amount per order), from the
    // same JSON blob. 0.0 (unset) → the FixedNotional arm falls back to the
    // 10%-of-cash default so the backtest still trades and shows signals.
    let notional_usd = bot
        .indicator_config
        .as_ref()
        .and_then(|c| c.order_notional_usd)
        .map(to_f)
        .filter(|v| *v > 0.0)
        .unwrap_or(0.0);
    // Asymmetric exponent caps. The position-aware add-on terms scale as
    // `(ratio)^exponent`, and at exponent ≥ 5 a 5% gap from basis already
    // produces a ~17000× signal multiplier — single bars dominate the
    // backtest and the strategy stops generalising.
    //
    //   * `buying_exponent`  capped at 2.5 — "average down GENTLY". Aggressive
    //     adds to losing positions are how blow-ups happen.
    //   * `selling_exponent` capped at 5.0 — "exit AGGRESSIVELY when above
    //     basis". Cut winners short less, run them. Profit-taking is safer
    //     than averaging-down, so the asymmetric cap reflects that risk.
    //
    // Negative exponents are unconditionally clamped to 0 (disables the term).
    const BUYING_EXP_CAP: f64 = 2.5;
    const SELLING_EXP_CAP: f64 = 5.0;
    let selling_exp = to_f(bot.selling_exponent).max(0.0).min(SELLING_EXP_CAP);
    // `buying_exponent` lives on the JSON indicator_config blob so we can ship
    // it without a Cassandra migration. Zero disables the buy-pressure term.
    let buying_exp = bot
        .indicator_config
        .as_ref()
        .map(|c| to_f(c.buying_exponent))
        .unwrap_or(default_buying_exponent())
        .max(0.0)
        .min(BUYING_EXP_CAP);
    let sl_partial = to_f(bot.stop_loss_partial);
    let sl_lower_half = to_f(bot.stop_loss_lower_half_average);
    let sl_last = to_f(bot.stop_loss_last);
    let tp_partial = to_f(bot.take_profit_partial);
    let tp_lower_half = to_f(bot.take_profit_lower_half_average);
    let tp_last = to_f(bot.take_profit_last);
    let bot_threshold = to_f(bot.threshold).max(0.0).min(0.999);

    let mut lots: VecDeque<Lot> = VecDeque::new();
    let mut last_lot: Option<Lot> = None;
    let mut cash = initial_balance;
    let mut realized_pnl = 0.0_f64;
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut losing_trades = 0_u32;
    // Per-trade realized P&L split into gross win/loss sums, feeding
    // profit_factor and expectancy. Leverage liquidations contribute the whole
    // lost cost basis to gross_loss (the position is wiped, cash never comes
    // back), so levered runs can't flatter their profit factor.
    let mut gross_profit = 0.0_f64;
    let mut gross_loss = 0.0_f64;
    let mut peak = initial_balance;
    let mut max_drawdown = 0.0_f64;
    let mut portfolio_values = Vec::with_capacity(klines.len());
    let mut halted = false;
    let mut slippage_paid = 0.0_f64;
    let mut funding_paid = 0.0_f64;
    let mut stop_loss_hits = 0_u32;
    let mut take_profit_hits = 0_u32;
    let mut liquidations = 0_u32;
    let mut last_funding_ts: Option<i64> = None;
    // Trailing window of recent closes used by VolTargeted sizing. Cap at
    // `vol_lookback + 1` so we always have exactly enough samples to compute
    // `vol_lookback` log returns without holding more history than needed.
    // Pushed at the END of each iteration, so when we hit the buy/sell branch
    // at bar N we still see returns over [N-W..N-1] — i.e. only past data,
    // no look-ahead.
    let mut recent_closes: VecDeque<f64> = VecDeque::with_capacity(vol_lookback + 1);

    // Per-trade trace for kernel-parity debugging. Gated behind EQ_TRADE_TRACE
    // so it's a no-op in normal runs. Prints one line per BUY/SELL:
    //   TRACE bar=<i> side=BUY|SELL price=<p> lots=<n> buy=<b> sell=<s>
    // Compare against the kernel's identical trace (set EQ_TRADE_TRACE=1 on both)
    // to find the first divergent trade. See src/bin/kernel_parity_check.rs.
    let trade_trace = std::env::var("EQ_TRADE_TRACE").is_ok();

    // Helper closure that liquidates the entire lot queue at `current_price`
    // and rolls realized P&L + cash forward, incrementing the appropriate
    // SL/TP counter. Used by the half-average exits + the circuit breaker.
    let mut liquidate_all = |lots: &mut VecDeque<Lot>,
                            last_lot: &mut Option<Lot>,
                            cash: &mut f64,
                            slippage_paid: &mut f64,
                            realized_pnl: &mut f64,
                            total_trades: &mut u32,
                            winning_trades: &mut u32,
                            losing_trades: &mut u32,
                            gross_profit: &mut f64,
                            gross_loss: &mut f64,
                            current_price: f64,
                            is_take_profit: bool|
     -> () {
        if lots.is_empty() {
            return;
        }
        let total_amount = lots.iter().map(|l| l.amount).sum::<f64>();
        let fill_price = current_price * (1.0 - half_spread);
        let (real, _basis, gross) = sell_lots_fifo(lots, total_amount, fill_price);
        let net = costs.apply_to_notional(gross);
        *slippage_paid += (gross - net).max(0.0);
        *cash += net;
        *realized_pnl += real;
        *last_lot = None;
        *total_trades = total_trades.saturating_add(1);
        if real > 0.0 {
            *winning_trades = winning_trades.saturating_add(1);
            *gross_profit += real;
        } else {
            *losing_trades = losing_trades.saturating_add(1);
            *gross_loss += -real;
        }
        let _ = is_take_profit;
    };

    for (trace_bar, candle) in klines.iter().enumerate() {
        let price = candle.close.to_f64().unwrap_or(0.0);
        let volume = candle.volume;
        let bar_low = candle.low.to_f64().unwrap_or(price);
        let high = candle.high;
        let low = candle.low;
        let current_price = candle.close;
        let bar_ts = candle.open_time;

        if price <= 0.0 {
            continue;
        }

        // Liquidation check (intrabar). With pyramid lots we approximate the
        // entry price as the volume-weighted basis of the open queue and use
        // bar low as the worst-case intra-bar price for longs.
        if !lots.is_empty() && leverage > 1.0 {
            let total_amt = lots.iter().map(|l| l.amount).sum::<f64>();
            let total_basis = lots.iter().map(|l| l.amount * l.price).sum::<f64>();
            let avg_entry = if total_amt > 0.0 { total_basis / total_amt } else { 0.0 };
            if avg_entry > 0.0 && is_liquidated(leverage, avg_entry, bar_low) {
                // The whole cost basis is lost — no cash returns from a
                // liquidation, so the realized loss is what was paid in.
                gross_loss += total_basis;
                lots.clear();
                last_lot = None;
                total_trades = total_trades.saturating_add(1);
                losing_trades = losing_trades.saturating_add(1);
                liquidations = liquidations.saturating_add(1);
            }
        }

        // Legacy-style SL/TP triggers, evaluated against the position queue
        // before the signal. Order matches the legacy `trade()` function:
        // stop_loss_last → stop_loss_partial → take_profit_last → take_profit_partial
        // → half-average drift checks. A trigger value of 0 disables that branch
        // (vs the legacy convention of 1.0 = "100% drop, never fires"; both work,
        // 0.0 is the cleaner signal-driven default).
        if !lots.is_empty() {
            let mut sl_last_hit = false;
            let mut sl_partial_hit = false;
            let mut tp_last_hit = false;
            let mut tp_partial_hit = false;

            if let Some(last) = last_lot {
                if sl_last > 0.0 && current_price.to_f64().unwrap_or(0.0)
                    < last.price * (1.0 - sl_last)
                {
                    sl_last_hit = true;
                }
                if !sl_last_hit && tp_last > 0.0 && current_price.to_f64().unwrap_or(0.0)
                    > last.price * (1.0 + tp_last)
                {
                    tp_last_hit = true;
                }
            }
            if !sl_last_hit && !tp_last_hit {
                let front = lots.front().copied();
                if let Some(front) = front {
                    if sl_partial > 0.0 && price < front.price * (1.0 - sl_partial) {
                        sl_partial_hit = true;
                    }
                    if !sl_partial_hit && tp_partial > 0.0
                        && price > front.price * (1.0 + tp_partial)
                    {
                        tp_partial_hit = true;
                    }
                }
            }

            if sl_last_hit || tp_last_hit {
                liquidate_all(
                    &mut lots,
                    &mut last_lot,
                    &mut cash,
                    &mut slippage_paid,
                    &mut realized_pnl,
                    &mut total_trades,
                    &mut winning_trades,
                    &mut losing_trades, &mut gross_profit, &mut gross_loss,
                    price,
                    tp_last_hit,
                );
                if sl_last_hit {
                    stop_loss_hits = stop_loss_hits.saturating_add(1);
                } else {
                    take_profit_hits = take_profit_hits.saturating_add(1);
                }
            } else if sl_partial_hit || tp_partial_hit {
                // Partial exit: pop just the cheapest lot (front).
                if let Some(front) = lots.front().copied() {
                    let fill_price = price * (1.0 - half_spread);
                    let (real, _basis, gross) =
                        sell_lots_fifo(&mut lots, front.amount, fill_price);
                    let net = costs.apply_to_notional(gross);
                    slippage_paid += (gross - net).max(0.0);
                    cash += net;
                    realized_pnl += real;
                    total_trades = total_trades.saturating_add(1);
                    if real > 0.0 {
                        winning_trades = winning_trades.saturating_add(1);
                        gross_profit += real;
                    } else {
                        losing_trades = losing_trades.saturating_add(1);
                        gross_loss += -real;
                    }
                    if sl_partial_hit {
                        stop_loss_hits = stop_loss_hits.saturating_add(1);
                    } else {
                        take_profit_hits = take_profit_hits.saturating_add(1);
                    }
                }
            }
        }

        // Half-average drift exits. Legacy CLI's branches:
        //   `lower_half_average < current * (1 - SL_lh)` → liquidate all
        //   `lower_half_average > current * (1 + TP_lh)` → liquidate all
        // (variable names are misleading in the legacy code; `lower_half_average`
        // actually holds the avg of the HIGHER half of buy prices via
        // rev.take. We preserve the same behavior here.)
        if !lots.is_empty() {
            let lha = lower_half_avg(&lots);
            if lha > 0.0 {
                if sl_lower_half > 0.0 && lha < price * (1.0 - sl_lower_half) {
                    liquidate_all(
                        &mut lots,
                        &mut last_lot,
                        &mut cash,
                        &mut slippage_paid,
                        &mut realized_pnl,
                        &mut total_trades,
                        &mut winning_trades,
                        &mut losing_trades, &mut gross_profit, &mut gross_loss,
                        price,
                        false,
                    );
                    stop_loss_hits = stop_loss_hits.saturating_add(1);
                } else if tp_lower_half > 0.0 && lha > price * (1.0 + tp_lower_half) {
                    liquidate_all(
                        &mut lots,
                        &mut last_lot,
                        &mut cash,
                        &mut slippage_paid,
                        &mut realized_pnl,
                        &mut total_trades,
                        &mut winning_trades,
                        &mut losing_trades, &mut gross_profit, &mut gross_loss,
                        price,
                        true,
                    );
                    take_profit_hits = take_profit_hits.saturating_add(1);
                }
            }
        }

        // Slow-trend drawdown gate: in a confirmed downtrend (close below the
        // slow MA) liquidate any long and don't open/add this bar — go to cash.
        // Re-enters automatically once price reclaims the average. Reactive risk
        // management, applied on top of the normal strategy signal.
        // Volatility / volume filter verdict for this bar. Absent filter → both
        // true (unchanged behaviour).
        let (filter_allows_entry, filter_allows_exit) = market_filter_gate
            .as_ref()
            .and_then(|v| v.get(trace_bar).copied())
            .unwrap_or((true, true));

        let trend_risk_off = trend_ma
            .as_ref()
            .and_then(|v| v.get(trace_bar).copied().flatten())
            .map_or(false, |ma| price < ma);
        if trend_risk_off && !lots.is_empty() {
            liquidate_all(
                &mut lots,
                &mut last_lot,
                &mut cash,
                &mut slippage_paid,
                &mut realized_pnl,
                &mut total_trades,
                &mut winning_trades,
                &mut losing_trades, &mut gross_profit, &mut gross_loss,
                price,
                false,
            );
        }

        let mut signal = if halted || trend_risk_off {
            None
        } else {
            // Phase 2: strategy.analyze now takes the calculator by ref.
            // For the backtest path, the strategy still owns its own
            // calculator (per-backtest, not shared), so we temporarily
            // take it out, pass to analyze, and put it back. Avoids
            // double-mutable-borrow on `strategy` while keeping
            // backward-compatible per-backtest indicator state.
            //
            // Backtest also needs to feed the calculator the new bar
            // because analyze() no longer calls add_price_data itself.
            let mut calc = std::mem::take(&mut strategy.calculator);
            calc.add_price_data(candle.open, current_price, volume, high, low);
            // Same-bar external columns for ext:-keyed ML models (None when
            // the bar has no defined ext values → ML term silent, fail-closed
            // — identical to how training dropped that row).
            if let Some(ext) = ext_features.as_ref() {
                strategy.set_ext_values(ext.values_at(candle.open_time));
            }
            let s = strategy.analyze(bot, &mut calc, candle.open, current_price, volume, high, low);
            strategy.calculator = calc;
            Some(s)
        };

        // Pure-hold override for trend-gated ("Drawdown Shield") bots: when
        // `trend_filter_ma_bars` is set the bot is driven ENTIRELY by the trend,
        // not the indicator strategy — exactly like the LIVE two-sided gate
        // (engine.rs `trend_gate_action`). Above the MA: hold a full (vol-target)
        // position, entering with one synthetic BUY when flat. Below the MA: stay
        // in cash (the liquidate above already flattened us). This makes a fund
        // manager's backtest match what the live bot will actually do.
        if effective_trend_ma_bars.is_some() {
            signal = if halted || trend_risk_off || !filter_allows_entry {
                None
            } else if lots.is_empty() {
                let mut s = crate::trading::strategies::TradingSignal::new();
                s.buy_strength = rust_decimal::Decimal::ONE;
                s.recommendation = "STRONG_BUY".to_string();
                s.confidence = rust_decimal::Decimal::ONE;
                Some(s)
            } else {
                None // holding above the trend → do nothing (ignore indicator signals)
            };
        }

        // Position-aware sell + buy pressure. Both terms need the lot queue,
        // so they live in the backtest loop rather than the pure strategy.
        //
        // * Legacy sell-pressure: `(price / upper_half_avg)^selling_exp` —
        //   sells harder once price runs above the avg of the LOWER-priced
        //   lots. (Legacy's `upper_half_average` returns lower-priced lots
        //   due to its misleading naming; we preserve that semantic.)
        // * Buy-pressure (new): `(lower_half_avg / price)^buying_exp` —
        //   buys harder once price falls below the avg of the HIGHER-priced
        //   lots. Mirror of selling_exp; user-requested addition that
        //   averages-down more aggressively when underwater.
        //
        // Skipped when there are fewer than 2 lots (the half-average is
        // undefined). Sensitivity is intentionally NOT applied to these
        // terms — they're position-management adjustments, not indicator
        // signals.
        if let Some(sig) = signal.as_mut() {
            if lots.len() >= 2 {
                if selling_exp > 0.0 {
                    let uha = upper_half_avg(&lots);
                    if uha > 0.0 {
                        let ratio = (price / uha).max(0.0);
                        let extra = ratio.powf(selling_exp);
                        if extra.is_finite() && extra > 0.0 {
                            let extra_dec = Decimal::from_f64(extra).unwrap_or(Decimal::ZERO);
                            sig.sell_strength += extra_dec;
                        }
                    }
                }
                if buying_exp > 0.0 {
                    let lha = lower_half_avg(&lots);
                    if lha > 0.0 && price > 0.0 {
                        let ratio = (lha / price).max(0.0);
                        let extra = ratio.powf(buying_exp);
                        if extra.is_finite() && extra > 0.0 {
                            let extra_dec = Decimal::from_f64(extra).unwrap_or(Decimal::ZERO);
                            sig.buy_strength += extra_dec;
                        }
                    }
                }
            }
        }

        if let Some(sig) = signal.as_ref() {
            // Legacy normalised threshold: `|buy − sell| > total × threshold`,
            // where `total = buy_strength + sell_strength`. Both strengths
            // are already post-sensitivity (TradingSignal::finalize applies
            // it). Direction comes from the sign of the difference.
            let buy = sig.buy_strength.to_f64().unwrap_or(0.0);
            let sell = sig.sell_strength.to_f64().unwrap_or(0.0);
            let total = buy + sell;
            let diff = buy - sell;
            let triggered = total > 0.0 && diff.abs() > total * bot_threshold;
            // Volatility / volume gate. In this long-only lot engine a BUY
            // always opens/adds (an entry) and a SELL always closes (an exit),
            // so the split is exact — matching the live spot semantics.
            let triggered = triggered
                && if diff > 0.0 { filter_allows_entry } else { filter_allows_exit };
            if triggered {
                if diff > 0.0 && lots.len() < MAX_LOTS {
                    // BUY: pyramid one lot at the close, sized per the bot's
                    // position_sizing_mode and clamped to what cash affords.
                    // fee + slippage applied to the notional.
                    let fill_price = price * (1.0 + half_spread);
                    if fill_price > 0.0 && cash > 0.0 {
                        let max_affordable = (cash * 0.99) / fill_price;
                        let target = match position_mode {
                            PositionSizingMode::FixedQuantity => {
                                if user_lot_size > 0.0 {
                                    user_lot_size.min(max_affordable)
                                } else {
                                    // No quantity configured → fall back to
                                    // 10% of cash per lot so the strategy
                                    // still trades and the user can see
                                    // signals firing.
                                    (cash * 0.10) / fill_price
                                }
                            }
                            PositionSizingMode::PercentOfEquity => {
                                ((cash * alloc_pct) / fill_price).min(max_affordable)
                            }
                            PositionSizingMode::FixedNotional => {
                                if notional_usd > 0.0 {
                                    (notional_usd / fill_price).min(max_affordable)
                                } else {
                                    // No notional configured → same fallback as
                                    // an unconfigured FixedQuantity: 10% of cash
                                    // per lot so previews still trade.
                                    (cash * 0.10) / fill_price
                                }
                            }
                            PositionSizingMode::RiskPerTrade => {
                                let sl = sl_partial.max(0.005); // floor at 0.5% to avoid blow-up
                                ((cash * risk_pct) / (fill_price * sl)).min(max_affordable)
                            }
                            PositionSizingMode::VolTargeted => {
                                // Use the last `vol_lookback + 1` closes (excluding the
                                // current bar) to estimate realized vol. If we don't yet
                                // have enough history fall back to PercentOfEquity using
                                // `vol_target` as the proxy allocation — that keeps the
                                // first ~30 bars trading instead of going dark.
                                let closes: Vec<f64> = recent_closes.iter().copied().collect();
                                let realized = crate::trading::vol_targeting::realized_annualized_vol(
                                    &closes,
                                    vol_bars_per_year,
                                );
                                let equity = cash; // single-symbol backtest: cash == free equity
                                match realized {
                                    Some(rv) => crate::trading::vol_targeting::vol_targeted_quantity(
                                        equity,
                                        fill_price,
                                        vol_target,
                                        rv,
                                    )
                                    .unwrap_or(0.0)
                                    .min(max_affordable),
                                    None => ((cash * vol_target) / fill_price).min(max_affordable),
                                }
                            }
                        };
                        // Skip dust trades. Less than $1 notional isn't
                        // tradeable on any real venue and would skew stats.
                        let notional = target * fill_price;
                        if target > 0.0 && notional >= 1.0 {
                            let net_cash_in_position = costs.apply_to_notional(notional);
                            let fee_and_slip =
                                (notional - net_cash_in_position).max(0.0);
                            cash -= notional;
                            slippage_paid += fee_and_slip;
                            let new_lot = Lot { price: fill_price, amount: target };
                            last_lot = Some(new_lot);
                            insert_lot_sorted(&mut lots, new_lot);
                            total_trades = total_trades.saturating_add(1);
                            if trade_trace {
                                eprintln!("PTRACE bar={} side=BUY price={:.4} lots={} buy={:.6} sell={:.6}",
                                    trace_bar, price, lots.len(), buy, sell);
                            }
                        }
                    }
                } else if diff < 0.0 && !lots.is_empty() {
                    // SELL: pop one lot's worth from the front (cheapest first).
                    let fill_price = price * (1.0 - half_spread);
                    let amount = lots.front().map(|l| l.amount).unwrap_or(0.0);
                    if amount > 0.0 {
                        let (real, _basis, gross) =
                            sell_lots_fifo(&mut lots, amount, fill_price);
                        let net = costs.apply_to_notional(gross);
                        slippage_paid += (gross - net).max(0.0);
                        cash += net;
                        realized_pnl += real;
                        total_trades = total_trades.saturating_add(1);
                        if trade_trace {
                            eprintln!("PTRACE bar={} side=SELL price={:.4} lots={} buy={:.6} sell={:.6}",
                                trace_bar, price, lots.len(), buy, sell);
                        }
                        if real > 0.0 {
                            winning_trades = winning_trades.saturating_add(1);
                            gross_profit += real;
                        } else {
                            losing_trades = losing_trades.saturating_add(1);
                            gross_loss += -real;
                        }
                        if lots.is_empty() {
                            last_lot = None;
                        }
                    }
                }
            }
        }

        // Funding: paid at 8h boundaries on perps, applied to the marked-to-
        // market value of all open lots.
        if !lots.is_empty() && costs.funding_bps_per_day > 0.0 {
            let charge_now = match (bar_ts, last_funding_ts) {
                (ts, Some(last)) if ts - last >= funding_interval_ms => true,
                (ts, None) => {
                    last_funding_ts = Some(ts);
                    false
                }
                _ => false,
            };
            if charge_now {
                let intervals = ((bar_ts - last_funding_ts.unwrap_or(bar_ts)) as f64
                    / funding_interval_ms as f64)
                    .max(1.0)
                    .floor();
                let days = intervals * (funding_interval_ms as f64 / 86_400_000.0);
                let mult = costs.funding_decay(days);
                let pre_value: f64 = lots.iter().map(|l| l.amount * price).sum();
                for lot in lots.iter_mut() {
                    lot.amount *= mult;
                }
                let post_value: f64 = lots.iter().map(|l| l.amount * price).sum();
                funding_paid += (pre_value - post_value).max(0.0);
                last_funding_ts = Some(bar_ts);
            }
        } else if lots.is_empty() {
            last_funding_ts = None;
        }

        let lots_value: f64 = lots.iter().map(|l| l.amount * price).sum();
        let value = cash + lots_value;
        peak = peak.max(value);
        if peak > 0.0 {
            max_drawdown = max_drawdown.max((peak - value) / peak);
        }
        portfolio_values.push(value);

        if !halted {
            if let Some(threshold) = breaker_pct {
                if peak > 0.0 && (peak - value) / peak >= threshold {
                    if !lots.is_empty() {
                        liquidate_all(
                            &mut lots,
                            &mut last_lot,
                            &mut cash,
                            &mut slippage_paid,
                            &mut realized_pnl,
                            &mut total_trades,
                            &mut winning_trades,
                            &mut losing_trades, &mut gross_profit, &mut gross_loss,
                            price,
                            false,
                        );
                    }
                    halted = true;
                }
            }
        }

        // Update the rolling close-window AFTER all of this bar's signal
        // evaluation. This keeps VolTargeted sizing strictly causal: at bar N
        // the window contains closes from earlier bars only.
        if recent_closes.len() == vol_lookback + 1 {
            recent_closes.pop_front();
        }
        recent_closes.push_back(price);
    }
    // bars_ms reserved for future use (drift-based funding); silence lint.
    let _ = bars_ms;

    // Final balance = cash + mark-to-market of remaining lots at the last close,
    // with one final fee/slippage applied as if we liquidated everything.
    let final_balance = if !lots.is_empty() {
        let last_price = klines
            .last()
            .and_then(|k| k.close.to_f64())
            .ok_or_else(|| anyhow!("Missing last price"))?;
        let fill_price = last_price * (1.0 - half_spread);
        let raw_value: f64 = lots.iter().map(|l| l.amount * fill_price).sum();
        let net = costs.apply_to_notional(raw_value);
        slippage_paid += (raw_value - net).max(0.0);
        cash + net
    } else {
        cash
    };
    let _ = realized_pnl; // reported via final_balance + portfolio_values

    let profit_loss = final_balance - initial_balance;
    let win_rate = if total_trades > 0 {
        winning_trades as f64 / total_trades as f64
    } else {
        0.0
    };
    let sharpe_ratio = sharpe_from_portfolio_values(&portfolio_values, bars_per_year);

    let return_pct = ((final_balance / initial_balance) - 1.0) * 100.0;
    let buy_hold_return_pct = buy_hold_return_pct_for_klines(klines);
    let buy_hold_final_balance = initial_balance * (1.0 + buy_hold_return_pct / 100.0);
    let alpha_vs_hold_pct = return_pct - buy_hold_return_pct;

    let closed_trades = winning_trades.saturating_add(losing_trades);
    let profit_factor = if gross_loss > 0.0 {
        Some(gross_profit / gross_loss)
    } else {
        None
    };
    let expectancy = if closed_trades > 0 {
        Some((gross_profit - gross_loss) / closed_trades as f64)
    } else {
        None
    };
    let cagr_pct = cagr_pct_for_window(initial_balance, final_balance, klines.len(), bars_per_year);
    let calmar_ratio = calmar_ratio_from(cagr_pct, max_drawdown);
    let sortino_ratio = sortino_from_portfolio_values(&portfolio_values, bars_per_year);

    Ok(BacktestReport {
        symbol: symbol.to_string(),
        timeframe: timeframe.to_string(),
        candles: klines.len(),
        initial_balance,
        final_balance,
        return_pct,
        total_trades,
        round_trips: total_trades / 2,
        winning_trades,
        losing_trades,
        win_rate,
        profit_loss,
        max_drawdown,
        sharpe_ratio,
        buy_hold_return_pct,
        buy_hold_final_balance,
        alpha_vs_hold_pct,
        slippage_paid,
        funding_paid,
        stop_loss_hits,
        take_profit_hits,
        liquidations,
        bars_per_year,
        cagr_pct,
        calmar_ratio,
        sortino_ratio,
        profit_factor,
        expectancy,
        equity_curve: portfolio_values,
    })
}

fn bot_indicator_params(bot: &TradingBot) -> IndicatorParams {
    let cfg = bot.indicator_config.clone().unwrap_or_default();
    IndicatorParams {
        bollinger_stddev: cfg.bollinger_stddev.unwrap_or(2.0),
        macd_fast: cfg.macd_fast.unwrap_or(12),
        macd_slow: cfg.macd_slow.unwrap_or(26),
        macd_signal: cfg.macd_signal.unwrap_or(9),
        rsi_period: cfg.rsi_period.unwrap_or(14),
        rsi_use_wilder: cfg
            .rsi_mode
            .as_deref()
            .map(|m| m.eq_ignore_ascii_case("wilder"))
            .unwrap_or(false),
        rsi_overbought: cfg.rsi_overbought.unwrap_or(Decimal::from(70)),
        rsi_oversold: cfg.rsi_oversold.unwrap_or(Decimal::from(30)),
        stoch_rsi_period: cfg.stoch_rsi_period.unwrap_or(14),
        stoch_overbought: cfg.stoch_overbought.unwrap_or(Decimal::from(80)),
        stoch_oversold: cfg.stoch_oversold.unwrap_or(Decimal::from(20)),
        mfi_period: cfg.mfi_period.unwrap_or(14),
        mfi_overbought: cfg.mfi_overbought.unwrap_or(Decimal::from(80)),
        mfi_oversold: cfg.mfi_oversold.unwrap_or(Decimal::from(20)),
        cci_period: cfg.cci_period.unwrap_or(20),
        cci_overbought: cfg.cci_overbought.unwrap_or(Decimal::from(100)),
        cci_oversold: cfg.cci_oversold.unwrap_or(Decimal::from(-100)),
        momentum_period: cfg.momentum_period.unwrap_or(10),
        roc_period: cfg.roc_period.unwrap_or(10),
        adx_period: cfg.adx_period.unwrap_or(14),
        adx_trend_threshold: cfg.adx_trend_threshold.unwrap_or(Decimal::from(20)),
        supertrend_period: cfg.supertrend_period.unwrap_or(10),
        supertrend_multiplier: cfg
            .supertrend_multiplier
            .unwrap_or_else(|| Decimal::from_f64(2.0).unwrap_or(Decimal::from(2))),
        atr_period: cfg.atr_period.unwrap_or(14),
        keltner_multiplier: cfg
            .keltner_multiplier
            .unwrap_or_else(|| Decimal::from_f64(1.5).unwrap_or(Decimal::ONE)),
        donchian_period: cfg.donchian_period.unwrap_or(20),
        volume_osc_short: cfg.volume_osc_short.unwrap_or(5),
        volume_osc_long: cfg.volume_osc_long.unwrap_or(14),
        cmf_period: cfg.cmf_period.unwrap_or(20),
        support_resistance_lookback: cfg.support_resistance_lookback.unwrap_or(50),
    }
}

/// Annualized Sharpe from an equity curve. `bars_per_year` is derived from
/// the candle timeframe (e.g. ~8766 for 1h crypto bars, 365 for 1d, 525960
/// for 1m). Replaces the previous hardcoded √252 which was wrong for any
/// non-daily backtest.
fn sharpe_from_portfolio_values(values: &[f64], bars_per_year: f64) -> Option<f64> {
    if values.len() < 3 {
        return None;
    }
    let mut returns = Vec::new();
    for i in 1..values.len() {
        let prev = values[i - 1];
        let cur = values[i];
        if prev > 0.0 {
            returns.push((cur / prev) - 1.0);
        }
    }
    if returns.len() < 2 {
        return None;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let variance = returns
        .iter()
        .map(|r| {
            let d = r - mean;
            d * d
        })
        .sum::<f64>()
        / (returns.len() as f64 - 1.0);
    let std = variance.sqrt();
    if std > 0.0 {
        Some((mean / std) * bars_per_year.max(1.0).sqrt())
    } else {
        None
    }
}

/// Annualized Sortino from an equity curve: mean per-bar return over the
/// downside deviation (root-mean-square of negative returns, full-sample
/// denominator), scaled by √bars_per_year. `None` when the curve is too short
/// or no bar ever lost money (downside deviation of zero says "undefined",
/// not "infinitely good").
pub fn sortino_from_portfolio_values(values: &[f64], bars_per_year: f64) -> Option<f64> {
    if values.len() < 3 {
        return None;
    }
    let mut returns = Vec::with_capacity(values.len() - 1);
    for i in 1..values.len() {
        let prev = values[i - 1];
        if prev > 0.0 {
            returns.push(values[i] / prev - 1.0);
        }
    }
    if returns.len() < 2 {
        return None;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let downside_sq = returns
        .iter()
        .map(|r| r.min(0.0).powi(2))
        .sum::<f64>()
        / returns.len() as f64;
    let downside_dev = downside_sq.sqrt();
    if downside_dev > 0.0 {
        Some((mean / downside_dev) * bars_per_year.max(1.0).sqrt())
    } else {
        None
    }
}

/// CAGR (%) implied by initial→final balance over `candles` bars of the given
/// timeframe. `None` when the window is under ~1 month of data: annualizing a
/// days-long backtest multiplies noise into a headline number, so we decline
/// to report one rather than mislead.
pub fn cagr_pct_for_window(
    initial_balance: f64,
    final_balance: f64,
    candles: usize,
    bars_per_year: f64,
) -> Option<f64> {
    if initial_balance <= 0.0 || final_balance < 0.0 || bars_per_year <= 0.0 {
        return None;
    }
    let years = candles as f64 / bars_per_year;
    if years < 1.0 / 12.0 {
        return None;
    }
    Some(((final_balance / initial_balance).powf(1.0 / years) - 1.0) * 100.0)
}

/// Calmar ratio: CAGR over max drawdown, both as fractions. `None` when CAGR
/// is unavailable or the run never drew down.
pub fn calmar_ratio_from(cagr_pct: Option<f64>, max_drawdown: f64) -> Option<f64> {
    match cagr_pct {
        Some(c) if max_drawdown > 0.0 => Some((c / 100.0) / max_drawdown),
        _ => None,
    }
}

fn hurst_exponent(values: &[f64], period: usize) -> Option<f64> {
    if values.len() < period.max(20) {
        return None;
    }

    let window = &values[values.len() - period..];
    let mean = window.iter().sum::<f64>() / window.len() as f64;
    let mut cumulative = 0.0_f64;
    let mut min_cumulative = 0.0_f64;
    let mut max_cumulative = 0.0_f64;

    for value in window {
        cumulative += value - mean;
        min_cumulative = min_cumulative.min(cumulative);
        max_cumulative = max_cumulative.max(cumulative);
    }

    let range = max_cumulative - min_cumulative;
    let variance = window
        .iter()
        .map(|value| {
            let diff = value - mean;
            diff * diff
        })
        .sum::<f64>()
        / window.len() as f64;
    let std_dev = variance.sqrt();

    if range <= 0.0 || std_dev <= 0.0 {
        return None;
    }

    Some((range / std_dev).ln() / (window.len() as f64).ln())
}

fn dec(value: f64) -> Result<Decimal> {
    Decimal::from_f64(value).ok_or_else(|| anyhow!("Invalid decimal value: {}", value))
}

/// f64-from-Decimal converter for the inverse direction. Used when a
/// per-regime IndicatorConfig override (which the user authors in
/// Decimal-typed `IndicatorConfig`) needs to drive a backtest sub-config
/// (which is f64-typed `HistoricalIndicatorConfig`).
fn d_to_f64(value: Decimal) -> f64 {
    use rust_decimal::prelude::ToPrimitive;
    value.to_f64().unwrap_or(0.0)
}

impl HistoricalIndicatorConfig {
    /// Inverse of `to_model` — convert a Decimal-typed `IndicatorConfig`
    /// (the live / API representation) to a f64-typed
    /// `HistoricalIndicatorConfig` for the backtest path. Lossy on
    /// precision (Decimal → f64) but adequate for research. Drops the
    /// nested `regime_filter` — only the outer one drives regime sweeps.
    pub fn from_model(cfg: &IndicatorConfig) -> Self {
        Self {
            sma_weight: d_to_f64(cfg.sma_weight),
            ema_weight: d_to_f64(cfg.ema_weight),
            wma_weight: d_to_f64(cfg.wma_weight),
            hma_weight: d_to_f64(cfg.hma_weight),
            vwma_weight: d_to_f64(cfg.vwma_weight),
            macd_weight: d_to_f64(cfg.macd_weight),
            adx_weight: d_to_f64(cfg.adx_weight),
            parabolic_sar_weight: d_to_f64(cfg.parabolic_sar_weight),
            ichimoku_weight: d_to_f64(cfg.ichimoku_weight),
            supertrend_weight: d_to_f64(cfg.supertrend_weight),
            rsi_weight: d_to_f64(cfg.rsi_weight),
            stoch_rsi_weight: d_to_f64(cfg.stoch_rsi_weight),
            mfi_weight: d_to_f64(cfg.mfi_weight),
            cci_weight: d_to_f64(cfg.cci_weight),
            momentum_weight: d_to_f64(cfg.momentum_weight),
            roc_weight: d_to_f64(cfg.roc_weight),
            bollinger_weight: d_to_f64(cfg.bollinger_weight),
            atr_weight: d_to_f64(cfg.atr_weight),
            keltner_weight: d_to_f64(cfg.keltner_weight),
            donchian_weight: d_to_f64(cfg.donchian_weight),
            obv_weight: d_to_f64(cfg.obv_weight),
            vwap_weight: d_to_f64(cfg.vwap_weight),
            volume_osc_weight: d_to_f64(cfg.volume_osc_weight),
            cmf_weight: d_to_f64(cfg.cmf_weight),
            support_resistance_weight: d_to_f64(cfg.support_resistance_weight),
            pivot_points_weight: d_to_f64(cfg.pivot_points_weight),
            fibonacci_weight: d_to_f64(cfg.fibonacci_weight),
            candles_weight: d_to_f64(cfg.candles_weight),
            ml_weight: d_to_f64(cfg.ml_weight),
            mean_reversion_weight: d_to_f64(cfg.mean_reversion_weight),
            buying_exponent: d_to_f64(cfg.buying_exponent),
            adx_filter_max: cfg.adx_filter_max,
            adx_filter_min: cfg.adx_filter_min,
            strategy_mode: cfg.strategy_mode.clone(),
            regime_adx_threshold: cfg.regime_adx_threshold,
            bollinger_stddev: cfg.bollinger_stddev,
            macd_fast: cfg.macd_fast,
            macd_slow: cfg.macd_slow,
            macd_signal: cfg.macd_signal,
            rsi_period: cfg.rsi_period,
            rsi_mode: cfg.rsi_mode.clone(),
            rsi_overbought: cfg.rsi_overbought.map(d_to_f64),
            rsi_oversold: cfg.rsi_oversold.map(d_to_f64),
            stoch_rsi_period: cfg.stoch_rsi_period,
            stoch_overbought: cfg.stoch_overbought.map(d_to_f64),
            stoch_oversold: cfg.stoch_oversold.map(d_to_f64),
            mfi_period: cfg.mfi_period,
            mfi_overbought: cfg.mfi_overbought.map(d_to_f64),
            mfi_oversold: cfg.mfi_oversold.map(d_to_f64),
            cci_period: cfg.cci_period,
            cci_overbought: cfg.cci_overbought.map(d_to_f64),
            cci_oversold: cfg.cci_oversold.map(d_to_f64),
            momentum_period: cfg.momentum_period,
            roc_period: cfg.roc_period,
            adx_period: cfg.adx_period,
            adx_trend_threshold: cfg.adx_trend_threshold.map(d_to_f64),
            supertrend_period: cfg.supertrend_period,
            supertrend_multiplier: cfg.supertrend_multiplier.map(d_to_f64),
            atr_period: cfg.atr_period,
            keltner_multiplier: cfg.keltner_multiplier.map(d_to_f64),
            donchian_period: cfg.donchian_period,
            volume_osc_short: cfg.volume_osc_short,
            volume_osc_long: cfg.volume_osc_long,
            cmf_period: cfg.cmf_period,
            support_resistance_lookback: cfg.support_resistance_lookback,
            // ML override-via-regime is out of scope for V1 — drop. The
            // base config's ML setup carries through.
            ml_config: HistoricalMlConfig::default(),
            // Carry the slow-trend exit-to-cash gate so the backtest applies it
            // (live ↔ backtest parity for the Drawdown-Shield mechanism).
            trend_filter_ma_bars: cfg.trend_filter_ma_bars,
            // Carry the volatility / volume filter so a regime-override backtest
            // gates the same way the live bot does.
            market_filter: cfg.market_filter.clone(),
        }
    }

    pub(crate) fn to_model(&self) -> Result<IndicatorConfig> {
        Ok(IndicatorConfig {
            sma_weight: dec(self.sma_weight)?,
            ema_weight: dec(self.ema_weight)?,
            wma_weight: dec(self.wma_weight)?,
            hma_weight: dec(self.hma_weight)?,
            vwma_weight: dec(self.vwma_weight)?,
            macd_weight: dec(self.macd_weight)?,
            adx_weight: dec(self.adx_weight)?,
            parabolic_sar_weight: dec(self.parabolic_sar_weight)?,
            ichimoku_weight: dec(self.ichimoku_weight)?,
            supertrend_weight: dec(self.supertrend_weight)?,
            rsi_weight: dec(self.rsi_weight)?,
            stoch_rsi_weight: dec(self.stoch_rsi_weight)?,
            mfi_weight: dec(self.mfi_weight)?,
            cci_weight: dec(self.cci_weight)?,
            momentum_weight: dec(self.momentum_weight)?,
            roc_weight: dec(self.roc_weight)?,
            bollinger_weight: dec(self.bollinger_weight)?,
            atr_weight: dec(self.atr_weight)?,
            keltner_weight: dec(self.keltner_weight)?,
            donchian_weight: dec(self.donchian_weight)?,
            obv_weight: dec(self.obv_weight)?,
            vwap_weight: dec(self.vwap_weight)?,
            volume_osc_weight: dec(self.volume_osc_weight)?,
            cmf_weight: dec(self.cmf_weight)?,
            support_resistance_weight: dec(self.support_resistance_weight)?,
            pivot_points_weight: dec(self.pivot_points_weight)?,
            fibonacci_weight: dec(self.fibonacci_weight)?,
            candles_weight: dec(self.candles_weight)?,
            ml_weight: dec(self.ml_weight)?,
            mean_reversion_weight: dec(self.mean_reversion_weight)?,
            buying_exponent: dec(self.buying_exponent)?,
            adx_filter_max: self.adx_filter_max,
            adx_filter_min: self.adx_filter_min,
            strategy_mode: self.strategy_mode.clone(),
            regime_adx_threshold: self.regime_adx_threshold,
            bollinger_stddev: self.bollinger_stddev,
            macd_fast: self.macd_fast,
            macd_slow: self.macd_slow,
            macd_signal: self.macd_signal,
            rsi_period: self.rsi_period,
            rsi_mode: self.rsi_mode.clone(),
            rsi_overbought: self.rsi_overbought.map(dec).transpose()?,
            rsi_oversold: self.rsi_oversold.map(dec).transpose()?,
            stoch_rsi_period: self.stoch_rsi_period,
            stoch_overbought: self.stoch_overbought.map(dec).transpose()?,
            stoch_oversold: self.stoch_oversold.map(dec).transpose()?,
            mfi_period: self.mfi_period,
            mfi_overbought: self.mfi_overbought.map(dec).transpose()?,
            mfi_oversold: self.mfi_oversold.map(dec).transpose()?,
            cci_period: self.cci_period,
            cci_overbought: self.cci_overbought.map(dec).transpose()?,
            cci_oversold: self.cci_oversold.map(dec).transpose()?,
            momentum_period: self.momentum_period,
            roc_period: self.roc_period,
            adx_period: self.adx_period,
            adx_trend_threshold: self.adx_trend_threshold.map(dec).transpose()?,
            supertrend_period: self.supertrend_period,
            supertrend_multiplier: self.supertrend_multiplier.map(dec).transpose()?,
            atr_period: self.atr_period,
            keltner_multiplier: self.keltner_multiplier.map(dec).transpose()?,
            donchian_period: self.donchian_period,
            volume_osc_short: self.volume_osc_short,
            volume_osc_long: self.volume_osc_long,
            cmf_period: self.cmf_period,
            support_resistance_lookback: self.support_resistance_lookback,
            ml_config: Some(self.ml_config.to_model()?),
            bot_type: None,
            grid_config: None,
            cash_carry_config: None,
            // Regime filter lives on `HistoricalBotConfig`, not
            // `HistoricalIndicatorConfig`, so it isn't carried by this
            // research → persisted-model conversion.
            regime_filter: None,
            // Live-only protective exit; not part of backtest config.
            protective_exit: None,
            // Vol-target params live on the live bot's `IndicatorConfig`. The
            // historical/research config never exposes them, so we leave them
            // unset here — backtests run from `HistoricalIndicatorConfig` fall
            // back to the defaults baked into the sizing branch.
            target_annualized_vol: None,
            vol_lookback_bars: None,
            // AUM equity cap is a live Fund-tier deployment concern, not a
            // research/backtest one; backtests size against the simulated equity.
            sizing_equity_cap_usd: None,
            strategy_template_id: None,
            // Funding-fade strategy is a live-bot concern the research config
            // doesn't expose (same rationale as regime_filter).
            funding_fade_config: None,
            // Market-making is a live resting-order strategy the research
            // backtest doesn't model (same rationale as funding_fade_config).
            market_making_config: None,
            // Donchian breakout is a live bot_type; the research backtest builds
            // signal configs, not bot_type configs (same rationale as above).
            donchian_config: None,
            composite_config: None,
            // Carry the slow-trend drawdown gate through so a Drawdown-Shield
            // backtest actually honors it (the live engine + research.rs backtest
            // both read IndicatorConfig::trend_filter_ma_bars). Without this the
            // user-facing backtest silently ran the gate OFF.
            trend_filter_ma_bars: self.trend_filter_ma_bars,
            // Same rationale as trend_filter_ma_bars: the backtest reads the
            // filter off `IndicatorConfig::market_filter`, so it has to survive
            // the research -> persisted-model conversion.
            market_filter: self.market_filter.clone(),
            // The sentiment gate is live-only: breadth, positioning and news
            // have no stored history a backtest could replay. See
            // `crate::trading::sentiment_gate`.
            sentiment_filter: None,
            // The confluence overlay is live-only until the historical runner
            // gains the same target-exposure transition semantics.
            confluence_risk: None,
            // Balanced-Shield partial exposure is a live-only concern for now;
            // the backtest's pure-hold override is full/cash. Carry None until the
            // backtest learns fractional target weights.
            trend_below_exposure: None,
            // Fixed-notional sizing is a live-bot concern; the research config
            // doesn't expose it (the backtest reads it from the live bot's
            // IndicatorConfig blob directly — see `notional_usd` above).
            order_notional_usd: None,
            risk_distribution: None,
            // External data requirements are a live-bot declaration; research
            // runs resolve FeatureSpecs directly from the run parameters.
            data_requirements: None,
        })
    }
}

impl HistoricalMlConfig {
    pub(crate) fn to_model(&self) -> Result<MlConfig> {
        Ok(MlConfig {
            enabled: self.enabled,
            target: None,
            feature_keys: self.feature_keys.clone(),
            data_timeframe: self.data_timeframe.clone(),
            data_dir: self.data_dir.clone(),
            horizon: self.horizon,
            min_samples: self.min_samples,
            epochs: self.epochs,
            learning_rate: self.learning_rate,
            batch_size: self.batch_size,
            l2_regularization: self.l2_regularization,
            validation_split: self.validation_split,
            early_stop_patience: self.early_stop_patience,
            label_clip: self.label_clip,
            prediction_threshold: self.prediction_threshold.map(dec).transpose()?,
            signal_weight: self.signal_weight.map(dec).transpose()?,
            model_type: self.model_type.clone(),
            hidden_layers: self.hidden_layers.clone(),
            activation: self.activation.clone(),
            walk_forward_folds: self.walk_forward_folds,
            feature_importance: self.feature_importance,
            feature_specs: self.feature_specs.clone(),
        })
    }
}

/// Trailing simple moving average of `values` with window `period`. Entry `i`
/// is the mean of `values[i+1-period ..= i]`, or `None` until the window fills.
/// O(n) via a running sum.
fn rolling_sma(values: &[f64], period: usize) -> Vec<Option<f64>> {
    let mut out = vec![None; values.len()];
    if period == 0 {
        return out;
    }
    let mut sum = 0.0;
    for i in 0..values.len() {
        sum += values[i];
        if i >= period {
            sum -= values[i - period];
        }
        if i + 1 >= period {
            out[i] = Some(sum / period as f64);
        }
    }
    out
}

fn compute_returns(closes: &[f64]) -> Vec<f64> {
    let mut out = Vec::with_capacity(closes.len().saturating_sub(1));
    for i in 1..closes.len() {
        if closes[i - 1] > 0.0 {
            out.push((closes[i] / closes[i - 1]) - 1.0);
        }
    }
    out
}

fn mean_std(values: &[f64]) -> (f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0);
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    if values.len() < 2 {
        return (mean, 0.0);
    }
    let variance = values
        .iter()
        .map(|v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / (values.len() as f64 - 1.0);
    (mean, variance.sqrt())
}

fn standard_normal<R: Rng + ?Sized>(rng: &mut R) -> f64 {
    let u1 = rng.random::<f64>().clamp(1e-12_f64, 1.0_f64);
    let u2 = rng.random::<f64>();
    (-2.0_f64 * u1.ln()).sqrt() * (2.0_f64 * std::f64::consts::PI * u2).cos()
}

fn run_monte_carlo(
    initial_balance: f64,
    iterations: usize,
    steps: usize,
    mu: f64,
    sigma: f64,
    costs: ExecutionCosts,
    trades_per_step: f64,
    days_per_step: f64,
) -> Option<(f64, f64, f64, f64, Option<f64>, Vec<f64>)> {
    if iterations == 0 || steps < 2 || initial_balance <= 0.0 || sigma <= 0.0 {
        return None;
    }

    let trades_per_step = trades_per_step.max(0.0);
    let funding_per_step = funding_decay_per_step(costs.funding_bps_per_day, days_per_step);

    // Each iteration owns its trajectory and RNG; parallelize across cores.
    let (finals, max_drawdowns): (Vec<f64>, Vec<f64>) = (0..iterations)
        .into_par_iter()
        .map(|_| {
            let mut rng = rand::rng();
            let mut balance = initial_balance;
            let mut peak = initial_balance;
            let mut worst_dd = 0.0_f64;

            for _ in 0..steps {
                let z = standard_normal(&mut rng);
                let r = mu + sigma * z;
                balance *= (1.0 + r).max(0.000001);
                balance = apply_trade_cost(
                    balance,
                    costs.rate,
                    costs.gas_cost_quote,
                    trades_per_step,
                );
                if funding_per_step < 1.0 {
                    balance *= funding_per_step;
                }

                peak = peak.max(balance);
                if peak > 0.0 {
                    worst_dd = worst_dd.max((peak - balance) / peak);
                }
            }

            (balance, worst_dd)
        })
        .unzip();

    let final_avg = finals.iter().sum::<f64>() / finals.len() as f64;
    let final_std = if finals.len() > 1 {
        let var = finals
            .iter()
            .map(|v| {
                let d = v - final_avg;
                d * d
            })
            .sum::<f64>()
            / (finals.len() as f64 - 1.0);
        var.sqrt()
    } else {
        0.0
    };

    let max_drawdown = max_drawdowns.into_iter().fold(0.0_f64, f64::max);
    let win_count = finals.iter().filter(|v| **v > initial_balance).count();
    let win_rate = win_count as f64 / finals.len() as f64;

    let returns: Vec<f64> = finals.iter().map(|v| (v / initial_balance) - 1.0).collect();
    let (ret_mean, ret_std) = mean_std(&returns);
    let sharpe_ratio = if ret_std > 0.0 {
        Some((ret_mean / ret_std) * (steps as f64).sqrt())
    } else {
        None
    };

    Some((final_avg, final_std, max_drawdown, win_rate, sharpe_ratio, finals))
}

fn sorted_values(values: &[f64]) -> Vec<f64> {
    let mut out = values.to_vec();
    out.sort_by(|a, b| a.total_cmp(b));
    out
}

fn percentile_sorted(sorted: &[f64], percentile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let pct = percentile.clamp(0.0, 1.0);
    let idx = ((sorted.len() - 1) as f64 * pct).round() as usize;
    sorted[idx]
}

fn histogram(sorted: &[f64], bucket_count: usize) -> Vec<(f64, f64, usize)> {
    if sorted.is_empty() || bucket_count == 0 {
        return Vec::new();
    }
    let min = *sorted.first().unwrap_or(&0.0);
    let max = *sorted.last().unwrap_or(&0.0);
    if (max - min).abs() < f64::EPSILON {
        return vec![(min, max, sorted.len())];
    }
    let width = (max - min) / bucket_count as f64;
    let mut counts = vec![0usize; bucket_count];
    for value in sorted {
        let mut idx = ((value - min) / width).floor() as usize;
        if idx >= bucket_count {
            idx = bucket_count - 1;
        }
        counts[idx] += 1;
    }
    counts
        .into_iter()
        .enumerate()
        .map(|(idx, count)| {
            let start = min + idx as f64 * width;
            let end = if idx + 1 == bucket_count {
                max
            } else {
                start + width
            };
            (start, end, count)
        })
        .collect()
}

pub fn run_ma_crossover_backtest(
    klines: &[Kline],
    initial_balance: f64,
    short_window: usize,
    long_window: usize,
    costs: ExecutionCosts,
) -> Option<(f64, u32, u32, u32, f64, Option<f64>)> {
    if klines.len() < long_window + 2 || initial_balance <= 0.0 || short_window >= long_window {
        return None;
    }

    let closes: Vec<f64> = klines
        .iter()
        .map(|k| k.close.to_f64().unwrap_or(0.0))
        .collect();
    if closes.iter().any(|c| *c <= 0.0) {
        return None;
    }

    // Funding decay applied per candle while in position. Daily candles =>
    // assume one trading day per step; otherwise funding accrues per step
    // proportional to time, and a finer days_per_step would belong on MC.
    let funding_per_step = funding_decay_per_step(costs.funding_bps_per_day, 1.0);

    let mut cash = initial_balance;
    let mut units = 0.0_f64;
    let mut in_position = false;
    let mut total_trades = 0_u32;
    let mut winning_trades = 0_u32;
    let mut losing_trades = 0_u32;
    let mut entry_value = 0.0_f64;
    let mut portfolio_values = Vec::with_capacity(closes.len());
    let mut peak = initial_balance;
    let mut max_drawdown = 0.0_f64;

    for i in long_window..closes.len() {
        let price = closes[i];
        let short_avg = closes[i - short_window..i].iter().sum::<f64>() / short_window as f64;
        let long_avg = closes[i - long_window..i].iter().sum::<f64>() / long_window as f64;

        if short_avg > long_avg && !in_position {
            let net_cash = costs.apply_to_notional(cash);
            units = if price > 0.0 { net_cash / price } else { 0.0 };
            entry_value = cash;
            cash = 0.0;
            in_position = true;
            total_trades = total_trades.saturating_add(1);
        } else if short_avg < long_avg && in_position {
            let gross = units * price;
            cash = costs.apply_to_notional(gross);
            units = 0.0;
            in_position = false;
            total_trades = total_trades.saturating_add(1);

            if cash >= entry_value {
                winning_trades = winning_trades.saturating_add(1);
            } else {
                losing_trades = losing_trades.saturating_add(1);
            }
        }

        // Funding while perp position is open.
        if in_position && funding_per_step < 1.0 {
            units *= funding_per_step;
        }

        let value = if in_position { units * price } else { cash };
        peak = peak.max(value);
        let drawdown = if peak > 0.0 {
            (peak - value) / peak
        } else {
            0.0
        };
        max_drawdown = max_drawdown.max(drawdown);
        portfolio_values.push(value);
    }

    let final_balance = if in_position {
        let last_price = *closes.last()?;
        costs.apply_to_notional(units * last_price)
    } else {
        cash
    };

    let mut period_returns = Vec::new();
    for i in 1..portfolio_values.len() {
        let prev = portfolio_values[i - 1];
        let cur = portfolio_values[i];
        if prev > 0.0 {
            period_returns.push((cur / prev) - 1.0);
        }
    }

    let sharpe_ratio = if period_returns.len() >= 2 {
        let mean = period_returns.iter().sum::<f64>() / period_returns.len() as f64;
        let variance = period_returns
            .iter()
            .map(|r| {
                let d = r - mean;
                d * d
            })
            .sum::<f64>()
            / (period_returns.len() as f64 - 1.0);
        let std = variance.sqrt();
        if std > 0.0 {
            Some((mean / std) * (252.0_f64).sqrt())
        } else {
            None
        }
    } else {
        None
    };

    Some((
        final_balance,
        total_trades,
        winning_trades,
        losing_trades,
        max_drawdown,
        sharpe_ratio,
    ))
}

fn per_trade_execution_cost_rate(broker_fee_bps: f64, slippage_bps: f64) -> f64 {
    ((broker_fee_bps.max(0.0) + slippage_bps.max(0.0)) / 10_000.0).min(0.99)
}

fn apply_trade_cost(
    balance: f64,
    execution_cost_rate: f64,
    gas_cost_quote: f64,
    trades_per_step: f64,
) -> f64 {
    if trades_per_step <= 0.0 {
        return balance;
    }

    let mut out = balance;
    if execution_cost_rate > 0.0 {
        let retained_per_trade = (1.0 - execution_cost_rate).clamp(0.0, 1.0);
        out *= retained_per_trade.powf(trades_per_step);
    }
    if gas_cost_quote > 0.0 {
        out -= gas_cost_quote * trades_per_step;
    }
    out.max(0.0)
}

/// Per-step decay multiplier for funding fees on perp positions. A position
/// that is open all step pays `funding_bps_per_day * days_per_step` bps. We
/// apply it as a continuous geometric decay so it composes cleanly across
/// horizons.
fn funding_decay_per_step(funding_bps_per_day: f64, days_per_step: f64) -> f64 {
    if funding_bps_per_day <= 0.0 || days_per_step <= 0.0 {
        return 1.0;
    }
    let daily = (funding_bps_per_day / 10_000.0).clamp(0.0, 0.99);
    (1.0 - daily).powf(days_per_step)
}

/// Resolve broker + contract from a `HistoricalRunnerConfig` to an
/// `ExecutionCosts` ready for the backtest engines.
pub fn resolve_costs_from_config(config: &HistoricalRunnerConfig) -> ExecutionCosts {
    let broker = crate::brokers::fee_schedules::parse_broker_type(&config.bot.broker)
        .unwrap_or(BrokerType::BinanceSpot);
    let contract = match config.bot.position_side.as_deref() {
        Some(side) if !side.is_empty() => {
            crate::brokers::fee_schedules::parse_contract_type(Some(side))
        }
        _ => {
            if matches!(broker, BrokerType::BinanceFutures | BrokerType::KrakenFutures | BrokerType::GmxV2) {
                ContractType::LinearPerpetual
            } else {
                ContractType::Spot
            }
        }
    };
    let schedule = baseline_schedule(broker, contract);
    let gas_default = if matches!(
        broker,
        BrokerType::PancakeSwap
            | BrokerType::SushiSwap
            | BrokerType::OnChain
            | BrokerType::GmxV2
    ) {
        crate::brokers::fee_schedules::resolve_gas_cost_quote(broker, None)
    } else {
        0.0
    };
    ExecutionCosts::resolve(
        FeeSchedule {
            gas_cost_quote: gas_default,
            ..schedule
        },
        config.backtest.broker_fee_bps,
        config.backtest.slippage_bps,
        config.backtest.gas_cost_quote,
        config.backtest.funding_bps_per_day,
    )
}

pub fn resolve_mc_costs_from_config(config: &HistoricalRunnerConfig) -> ExecutionCosts {
    let broker = crate::brokers::fee_schedules::parse_broker_type(&config.bot.broker)
        .unwrap_or(BrokerType::BinanceSpot);
    let contract = match config.bot.position_side.as_deref() {
        Some(side) if !side.is_empty() => {
            crate::brokers::fee_schedules::parse_contract_type(Some(side))
        }
        _ => {
            if matches!(broker, BrokerType::BinanceFutures | BrokerType::KrakenFutures | BrokerType::GmxV2) {
                ContractType::LinearPerpetual
            } else {
                ContractType::Spot
            }
        }
    };
    let schedule = baseline_schedule(broker, contract);
    let gas_default = if matches!(
        broker,
        BrokerType::PancakeSwap
            | BrokerType::SushiSwap
            | BrokerType::OnChain
            | BrokerType::GmxV2
    ) {
        crate::brokers::fee_schedules::resolve_gas_cost_quote(broker, None)
    } else {
        0.0
    };
    ExecutionCosts::resolve(
        FeeSchedule {
            gas_cost_quote: gas_default,
            ..schedule
        },
        config.monte_carlo.broker_fee_bps,
        config.monte_carlo.slippage_bps,
        config.monte_carlo.gas_cost_quote,
        config.monte_carlo.funding_bps_per_day,
    )
}

// ── Realism helpers shared by backtest + monte carlo ────────────────────

/// Bars per year for a given timeframe string (e.g. "1m", "5m", "1h", "1d").
/// Crypto trades 24/7, so 365.25 × 24 hours = 8766 hours.
/// Used to annualize Sharpe correctly for whatever bar size you ran on
/// (fixes the long-standing "always √252" bug for sub-daily timeframes).
pub fn bars_per_year_for_timeframe(timeframe: &str) -> f64 {
    let lower = timeframe.trim().to_lowercase();
    let (digits, unit): (String, String) =
        lower.chars().partition(|c| c.is_ascii_digit() || *c == '.');
    let n: f64 = digits.parse::<f64>().unwrap_or(1.0_f64).max(1.0_f64);
    let seconds_per_bar = match unit.as_str() {
        "s" | "sec" | "secs" => n,
        "m" | "min" | "mins" => n * 60.0,
        "h" | "hr" | "hrs" => n * 3600.0,
        "d" | "day" | "days" => n * 86_400.0,
        "w" | "wk" | "wks" => n * 604_800.0,
        "mo" | "mon" => n * 2_628_000.0, // 30.4 days
        _ => 86_400.0,                    // unknown → assume daily
    };
    let seconds_per_year = 365.25 * 86_400.0;
    seconds_per_year / seconds_per_bar
}

/// Bar duration in milliseconds for funding-interval math.
pub fn bar_duration_ms(timeframe: &str) -> i64 {
    let lower = timeframe.trim().to_lowercase();
    let (digits, unit): (String, String) =
        lower.chars().partition(|c| c.is_ascii_digit() || *c == '.');
    let n: f64 = digits.parse::<f64>().unwrap_or(1.0_f64).max(1.0_f64);
    let ms_per_bar = match unit.as_str() {
        "s" | "sec" | "secs" => n * 1_000.0,
        "m" | "min" | "mins" => n * 60_000.0,
        "h" | "hr" | "hrs" => n * 3_600_000.0,
        "d" | "day" | "days" => n * 86_400_000.0,
        "w" | "wk" | "wks" => n * 604_800_000.0,
        _ => 86_400_000.0,
    };
    ms_per_bar as i64
}

/// Sample from a Student-t distribution with `df` degrees of freedom.
/// Used by Monte Carlo to produce fat-tailed returns that better match
/// real crypto markets (where 3-σ events happen far more than a normal
/// distribution would predict). df=4 is a common choice for daily crypto;
/// df→∞ recovers the normal distribution. We re-scale to unit variance
/// so callers can keep treating sigma as the std dev of the per-step return.
///
/// Construction: t = z / sqrt(v/df) where z ~ N(0,1) and v ~ χ²(df).
/// We approximate χ²(df) as a sum of round(df) squared standard normals.
/// For df > 2, the t distribution has variance df/(df-2); we divide by
/// sqrt(df/(df-2)) so the output has unit variance.
pub fn student_t_sample<R: Rng + ?Sized>(rng: &mut R, df: f64) -> f64 {
    let df = df.max(3.0);
    let z = standard_normal(rng);
    let n = df.round() as usize;
    let mut v = 0.0_f64;
    for _ in 0..n.max(1) {
        let zi = standard_normal(rng);
        v += zi * zi;
    }
    let raw = z / (v / df).sqrt().max(1e-9);
    let var_scale = (df / (df - 2.0)).sqrt();
    raw / var_scale
}

/// Compute log-returns `ln(close[i]/close[i-1])` from a close-price series.
/// Used for proper GBM calibration (vs. the simple-return approach which
/// arithmetically biases the Monte Carlo's expected balance upward).
pub fn compute_log_returns(closes: &[f64]) -> Vec<f64> {
    let mut out = Vec::with_capacity(closes.len().saturating_sub(1));
    for i in 1..closes.len() {
        if closes[i - 1] > 0.0 && closes[i] > 0.0 {
            out.push((closes[i] / closes[i - 1]).ln());
        }
    }
    out
}

/// Return the value at `percentile` (0.0..=1.0) from a *pre-sorted* slice
/// using linear interpolation. Wider-precision sibling of the existing
/// nearest-neighbor `percentile_sorted` further up in this file.
pub fn percentile_sorted_lerp(sorted: &[f64], percentile: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let p = percentile.clamp(0.0_f64, 1.0_f64);
    let n = sorted.len() as f64;
    let pos = p * (n - 1.0);
    let lo = pos.floor() as usize;
    let hi = (lo + 1).min(sorted.len() - 1);
    let frac = pos - lo as f64;
    Some(sorted[lo] * (1.0 - frac) + sorted[hi] * frac)
}

/// Generate one synthetic OHLC kline series of length `n` starting from
/// `start_price`, parameterised by `mu_log` and `sigma_log` (both per-bar).
/// Uses Student-t shocks for fat tails. Volume is set to a constant
/// `mean_volume` since the indicator engine treats volume as a strength signal.
///
/// Intra-bar high/low are synthesized by sampling additional half-normals so
/// the candles have realistic wicks — required for the intra-bar SL/TP
/// detection to actually fire during the strategy replay.
pub fn synthesize_ohlc_path<R: Rng + ?Sized>(
    rng: &mut R,
    n: usize,
    start_price: f64,
    mu_log: f64,
    sigma_log: f64,
    student_t_df: f64,
    mean_volume: Decimal,
    bar_ms: i64,
    start_ts: i64,
) -> Vec<Kline> {
    let mut out = Vec::with_capacity(n);
    let mut prev_close = start_price.max(1e-9);
    // Half-spread of the intra-bar wick relative to the per-bar log-vol.
    // Calibrated empirically: real crypto candles have a typical
    // (high-low)/close ≈ 1.5 × σ. We use 0.75σ for each side (high/low)
    // independently to keep the geometry sane.
    let wick_factor = 0.75_f64;
    for i in 0..n {
        let z = student_t_sample(rng, student_t_df);
        let ret = mu_log + sigma_log * z;
        let close = (prev_close * ret.exp()).max(1e-9);
        let open = prev_close;
        // Symmetric intra-bar wicks. Take absolute values of normals so wicks
        // always extend beyond max(open,close) / below min(open,close).
        let zh = standard_normal(rng).abs();
        let zl = standard_normal(rng).abs();
        let upper = (open.max(close)) * (wick_factor * sigma_log * zh).exp();
        let lower = (open.min(close)) * (-wick_factor * sigma_log * zl).exp();
        let high = upper.max(open).max(close).max(1e-9);
        let low = lower.min(open).min(close).max(1e-9);
        let ts = start_ts + (i as i64) * bar_ms;
        out.push(Kline {
            open_time: ts,
            open: Decimal::from_f64(open).unwrap_or_default(),
            high: Decimal::from_f64(high).unwrap_or_default(),
            low: Decimal::from_f64(low).unwrap_or_default(),
            close: Decimal::from_f64(close).unwrap_or_default(),
            volume: mean_volume,
            close_time: ts + bar_ms - 1,
        });
        prev_close = close;
    }
    out
}

/// Result of one strategy-replay path. Aggregated across iterations into a
/// distribution of strategy outcomes.
#[derive(Debug, Clone, Copy)]
pub struct StrategyReplayPath {
    pub final_balance: f64,
    pub max_drawdown: f64,
    pub winning_trades: u32,
    pub total_trades: u32,
    /// What `initial_balance` would have become by simply holding the asset
    /// over THIS synthetic path (first→last synthetic close). The like-for-like
    /// buy-and-hold baseline on the exact same price realization the strategy
    /// traded — lets the aggregate report show "strategy vs hold" per path.
    pub buy_hold_final_balance: f64,
}

/// Strategy-replay Monte Carlo. For each of `iterations` paths, generates a
/// synthetic OHLC series (length = `bars_per_path`), runs the user's actual
/// `EnhancedTradingStrategy` over it via [`run_strategy_backtest_on_klines`],
/// and collects the per-path P&L + drawdown + win counts.
///
/// Unlike the parametric `run_monte_carlo`, this exercises every bot field —
/// indicator weights, sensitivities, SL/TP, sizing mode — and is the right
/// answer to "would my strategy have been profitable?".
///
/// Performance: each iteration is a real backtest. Caller should cap
/// `iterations` per the user's tier (`max_strategy_iterations`).
#[allow(clippy::too_many_arguments)]
pub fn run_strategy_replay_mc(
    symbol: &str,
    timeframe: &str,
    bot: &TradingBot,
    initial_balance: f64,
    iterations: usize,
    bars_per_path: usize,
    start_price: f64,
    mu_log: f64,
    sigma_log: f64,
    student_t_df: f64,
    mean_volume: Decimal,
    costs: ExecutionCosts,
) -> Vec<StrategyReplayPath> {
    if iterations == 0 || bars_per_path < 30 || initial_balance <= 0.0 || sigma_log <= 0.0 {
        return Vec::new();
    }
    let bar_ms = bar_duration_ms(timeframe).max(60_000);
    let start_ts: i64 = chrono::Utc::now().timestamp_millis() - (bars_per_path as i64) * bar_ms;

    // Each iteration synthesises its own OHLC path and runs a full strategy
    // backtest on it. The work is embarrassingly parallel — paths share no
    // state and the strategy is rebuilt per call inside
    // run_strategy_backtest_on_klines_with_rules. We use a fresh per-thread
    // RNG per iteration so workers don't contend on a shared rng.
    //
    // Errored paths (e.g. <3 candles after a pathological synth) are silently
    // skipped via filter_map — the empirical distribution still converges
    // with the rest, matching the pre-rayon behavior.
    (0..iterations)
        .into_par_iter()
        .filter_map(|_| {
            let mut rng = rand::rng();
            let synth = synthesize_ohlc_path(
                &mut rng,
                bars_per_path,
                start_price,
                mu_log,
                sigma_log,
                student_t_df,
                mean_volume,
                bar_ms,
                start_ts,
            );
            // Buy-and-hold on this exact synthetic path: enter at the first
            // close, hold to the last. Same price realization the strategy saw.
            let bh_return = buy_hold_return_pct_for_klines(&synth) / 100.0;
            let buy_hold_final_balance = initial_balance * (1.0 + bh_return);
            run_strategy_backtest_on_klines(
                symbol,
                timeframe,
                &synth,
                bot,
                initial_balance,
                costs,
            )
            .ok()
            .map(|report| StrategyReplayPath {
                final_balance: report.final_balance,
                max_drawdown: report.max_drawdown,
                winning_trades: report.winning_trades,
                total_trades: report.total_trades,
                buy_hold_final_balance,
            })
        })
        .collect()
}

/// 95% / 99% Value-at-Risk and Conditional VaR (Expected Shortfall) on a slice
/// of *terminal* portfolio values relative to `initial`. Returned as positive
/// loss fractions (e.g. 0.20 = 20% expected loss in the tail).
///
/// VaR_p: the loss you would NOT exceed with probability p.
/// CVaR_p: the average loss in the worst (1-p) tail.
pub fn var_cvar_on_finals(
    finals: &[f64],
    initial: f64,
    p: f64,
) -> (Option<f64>, Option<f64>) {
    if finals.is_empty() || initial <= 0.0 {
        return (None, None);
    }
    let mut returns: Vec<f64> = finals.iter().map(|f| (f / initial) - 1.0).collect();
    returns.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    // Worst-tail: returns are sorted ascending, so the bottom (1-p) of them are
    // the losing tail. e.g. p=0.95 → bottom 5%.
    let tail_p: f64 = (1.0_f64 - p.clamp(0.0_f64, 1.0_f64)).max(0.0_f64);
    let var = percentile_sorted_lerp(&returns, tail_p).map(|r| (-r).max(0.0_f64));
    let cutoff = (returns.len() as f64 * tail_p).ceil() as usize;
    let cvar = if cutoff > 0 {
        let tail = &returns[..cutoff];
        let avg = tail.iter().sum::<f64>() / tail.len() as f64;
        Some((-avg).max(0.0_f64))
    } else {
        None
    };
    (var, cvar)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    /// Synthetic klines: a QUIET first half (tiny zig-zag) followed by a
    /// VOLATILE second half (large zig-zag), both drifting the same way, with
    /// volume proportional to the move. Lets a volatility/volume filter be
    /// asserted against a known "trade here, not there" split.
    fn quiet_then_volatile(quiet_bars: usize, loud_bars: usize) -> Vec<Kline> {
        let mut out = Vec::with_capacity(quiet_bars + loud_bars);
        let mut price = 100.0_f64;
        let mut t = 1_600_000_000_000_i64;
        for i in 0..(quiet_bars + loud_bars) {
            let amp = if i < quiet_bars { 0.0004 } else { 0.05 };
            let up = i % 2 == 0;
            let open = price;
            price *= if up { 1.0 + amp } else { 1.0 / (1.0 + amp) };
            let (high, low) = if up { (price, open) } else { (open, price) };
            let d = |v: f64| Decimal::from_f64(v).unwrap_or(Decimal::ZERO);
            out.push(Kline {
                open_time: t,
                open: d(open),
                high: d(high * 1.001),
                low: d(low * 0.999),
                close: d(price),
                // Volume tracks the regime so the volume leg is testable too.
                volume: d(if i < quiet_bars { 10.0 } else { 100.0 }),
                close_time: t + 3_600_000 - 1,
            });
            t += 3_600_000;
        }
        out
    }

    fn bot_with_market_filter(
        mf: Option<crate::trading::market_filter::MarketFilterConfig>,
    ) -> TradingBot {
        let mut cfg = HistoricalRunnerConfig::default();
        cfg.symbol = "BTCUSDT".to_string();
        cfg.timeframe = "1h".to_string();
        // Loose threshold + percent-of-equity sizing so the unfiltered run
        // actually produces trades to be filtered.
        cfg.bot.threshold = 0.0001;
        cfg.bot.position_sizing_mode = "percent_of_equity".to_string();
        cfg.bot.balance_allocation_pct = Some(0.10);
        let mut bot = build_trading_bot(&cfg).expect("build bot");
        let mut ic = bot.indicator_config.clone().unwrap_or_default();
        ic.market_filter = mf;
        bot.indicator_config = Some(ic);
        bot
    }

    fn backtest_trades(bot: &TradingBot, klines: &[Kline]) -> u32 {
        run_strategy_backtest_on_klines(
            "BTCUSDT",
            "1h",
            klines,
            bot,
            10_000.0,
            ExecutionCosts::from_bps(10.0, 0.0),
        )
        .expect("backtest")
        .total_trades
    }

    #[test]
    fn backtest_honors_the_market_filter_and_gates_quiet_bars() {
        use crate::trading::market_filter::MarketFilterConfig;
        let klines = quiet_then_volatile(300, 300);

        let unfiltered = backtest_trades(&bot_with_market_filter(None), &klines);
        assert!(unfiltered > 0, "control run must trade to be a valid baseline");

        // Require a high realized vol → only the loud half qualifies.
        let filtered = backtest_trades(
            &bot_with_market_filter(Some(MarketFilterConfig {
                enabled: true,
                volatility_lookback_bars: 20,
                min_volatility: Some(3.0), // 300% annualized: quiet half can't clear it
                ..Default::default()
            })),
            &klines,
        );
        assert!(
            filtered < unfiltered,
            "filter must reduce trading: filtered={filtered} unfiltered={unfiltered}"
        );
        assert!(filtered > 0, "the volatile half should still trade");
    }

    #[test]
    fn an_unreachable_market_filter_band_stops_the_backtest_trading() {
        use crate::trading::market_filter::MarketFilterConfig;
        let klines = quiet_then_volatile(200, 200);
        let filtered = backtest_trades(
            &bot_with_market_filter(Some(MarketFilterConfig {
                enabled: true,
                volatility_lookback_bars: 20,
                // A band no bar can satisfy → no entries at all. Exits are still
                // permitted, but nothing was ever opened, so trades == 0.
                min_volatility: Some(500.0),
                ..Default::default()
            })),
            &klines,
        );
        assert_eq!(filtered, 0);
    }

    #[test]
    fn a_disabled_market_filter_changes_nothing() {
        use crate::trading::market_filter::MarketFilterConfig;
        let klines = quiet_then_volatile(200, 200);
        let baseline = backtest_trades(&bot_with_market_filter(None), &klines);
        // `enabled: false` and "enabled with no bounds" must both be no-ops.
        let off = backtest_trades(
            &bot_with_market_filter(Some(MarketFilterConfig {
                min_volatility: Some(3.0),
                ..Default::default()
            })),
            &klines,
        );
        let unbounded = backtest_trades(
            &bot_with_market_filter(Some(MarketFilterConfig {
                enabled: true,
                ..Default::default()
            })),
            &klines,
        );
        assert_eq!(baseline, off);
        assert_eq!(baseline, unbounded);
    }

    #[test]
    fn volume_leg_of_the_market_filter_gates_the_backtest() {
        use crate::trading::market_filter::{MarketFilterConfig, VolumeMetric};
        let klines = quiet_then_volatile(300, 300);
        let baseline = backtest_trades(&bot_with_market_filter(None), &klines);
        // Quiet half trades 10 units/bar, loud half 100 — a 50-unit floor on
        // absolute base volume admits only the loud half.
        let filtered = backtest_trades(
            &bot_with_market_filter(Some(MarketFilterConfig {
                enabled: true,
                volume_metric: VolumeMetric::BaseVolume,
                volume_lookback_bars: 20,
                min_volume: Some(50.0),
                ..Default::default()
            })),
            &klines,
        );
        assert!(
            filtered < baseline,
            "volume filter must reduce trading: filtered={filtered} baseline={baseline}"
        );
    }

    #[test]
    fn cagr_doubles_in_one_year_of_daily_bars() {
        // 365 daily bars = exactly one year; 10k → 20k must be +100% CAGR.
        let cagr = cagr_pct_for_window(10_000.0, 20_000.0, 365, 365.0).unwrap();
        assert!((cagr - 100.0).abs() < 1e-9);
        // Two years of doubling compounds to ~41.42%/yr.
        let cagr2 = cagr_pct_for_window(10_000.0, 20_000.0, 730, 365.0).unwrap();
        assert!((cagr2 - (2f64.sqrt() - 1.0) * 100.0).abs() < 1e-6);
    }

    #[test]
    fn cagr_declines_to_annualize_windows_under_a_month() {
        // 10 daily bars (~1/36 of a year): annualizing would be extrapolation.
        assert!(cagr_pct_for_window(10_000.0, 11_000.0, 10, 365.0).is_none());
        // Degenerate inputs.
        assert!(cagr_pct_for_window(0.0, 11_000.0, 365, 365.0).is_none());
        assert!(cagr_pct_for_window(10_000.0, 11_000.0, 365, 0.0).is_none());
    }

    #[test]
    fn calmar_is_cagr_over_drawdown_and_undefined_without_drawdown() {
        // 20% CAGR with a 10% max drawdown → Calmar 2.0.
        let calmar = calmar_ratio_from(Some(20.0), 0.10).unwrap();
        assert!((calmar - 2.0).abs() < 1e-9);
        assert!(calmar_ratio_from(Some(20.0), 0.0).is_none());
        assert!(calmar_ratio_from(None, 0.10).is_none());
    }

    #[test]
    fn sortino_none_without_downside_positive_with_losses_and_gains() {
        // Strictly rising curve: no losing bar, denominator zero → None.
        let up: Vec<f64> = (0..50).map(|i| 10_000.0 + 100.0 * i as f64).collect();
        assert!(sortino_from_portfolio_values(&up, 365.0).is_none());
        // Net-positive but with losing bars: finite positive Sortino.
        let mut mixed = vec![10_000.0];
        for i in 1..200 {
            let last = *mixed.last().unwrap();
            // +1% two bars out of three, −0.5% the third.
            let step = if i % 3 == 0 { -0.005 } else { 0.01 };
            mixed.push(last * (1.0 + step));
        }
        let sortino = sortino_from_portfolio_values(&mixed, 365.0).unwrap();
        assert!(sortino > 0.0, "expected positive Sortino, got {sortino}");
        // And the mirror-image losing curve scores negative.
        let mut losing = vec![10_000.0];
        for i in 1..200 {
            let last = *losing.last().unwrap();
            let step = if i % 3 == 0 { 0.005 } else { -0.01 };
            losing.push(last * (1.0 + step));
        }
        let s_neg = sortino_from_portfolio_values(&losing, 365.0).unwrap();
        assert!(s_neg < 0.0, "expected negative Sortino, got {s_neg}");
    }

    #[test]
    fn unleveraged_position_equity_matches_units_times_price() {
        // L=1 case must reduce to current_collateral × (price/entry_price),
        // i.e. exactly what the legacy units × price branch produces.
        let collateral = 1000.0;
        let entry = 100.0;
        let current = 120.0;
        let eq = leveraged_position_equity(collateral, 1.0, entry, current);
        assert!((eq - 1200.0).abs() < 1e-9);
    }

    #[test]
    fn three_x_leverage_amplifies_pct_change() {
        // 10% asset move on 3x = 30% equity move.
        let eq = leveraged_position_equity(1000.0, 3.0, 100.0, 110.0);
        assert!((eq - 1300.0).abs() < 1e-9);
    }

    #[test]
    fn leveraged_equity_clamps_at_zero_on_blowup() {
        // 3x with -50% asset move would give 1 + 3 × -0.5 = -0.5 → clamped 0.
        let eq = leveraged_position_equity(1000.0, 3.0, 100.0, 50.0);
        assert_eq!(eq, 0.0);
    }

    #[test]
    fn invalid_inputs_return_zero_equity() {
        assert_eq!(leveraged_position_equity(1000.0, 3.0, 0.0, 100.0), 0.0);
        assert_eq!(leveraged_position_equity(1000.0, 0.0, 100.0, 100.0), 0.0);
        assert_eq!(leveraged_position_equity(0.0, 3.0, 100.0, 100.0), 0.0);
    }

    #[test]
    fn liquidation_threshold_is_one_minus_one_over_leverage() {
        // 3x liquidates at -33.3% — boundary is a tie, treated as liquidated.
        assert!(is_liquidated(3.0, 100.0, 66.6666666));
        // 3x at -30% is fine (1 + 3 × -0.30 = 0.10).
        assert!(!is_liquidated(3.0, 100.0, 70.0));
        // 5x liquidates at -20%.
        assert!(is_liquidated(5.0, 100.0, 80.0));
        assert!(!is_liquidated(5.0, 100.0, 81.0));
    }

    #[test]
    fn leverage_one_or_below_never_liquidates() {
        // Spot positions can never blow up regardless of price action.
        assert!(!is_liquidated(1.0, 100.0, 0.01));
        assert!(!is_liquidated(0.5, 100.0, 0.01));
    }

    fn data_dir() -> String {
        format!("{}/past_data", env!("CARGO_MANIFEST_DIR"))
    }

    fn unique_temp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}-{nanos}"))
    }

    #[test]
    fn historical_backtest_runs_from_local_csv_and_prints_report() {
        let report = run_backtest_from_csv(
            HistoricalDataConfig {
                data_dir: &data_dir(),
                timeframe: "5m",
                data_timeframe: None,
                symbol: "BTCUSDT",
                csv: None,
            },
            BacktestConfig {
                initial_balance: 10_000.0,
                short_window: 12,
                long_window: 48,
                broker_fee_bps: 6.0,
                slippage_bps: 10.0,
                gas_cost_quote: 0.0,
                funding_bps_per_day: 0.0,
            },
        )
        .expect("historical backtest should run");

        println!("{}", format_backtest_report(&report));

        assert!(report.candles > 1_000, "expected a real historical dataset");
        assert!(report.total_trades > 0, "expected at least one trade signal");
        assert!(report.final_balance.is_finite());
        assert!(report.max_drawdown >= 0.0);
    }

    #[test]
    fn monte_carlo_runs_from_local_csv_calibration_and_prints_report() {
        let report = run_monte_carlo_from_csv(
            HistoricalDataConfig {
                data_dir: &data_dir(),
                timeframe: "5m",
                data_timeframe: None,
                symbol: "BTCUSDT",
                csv: None,
            },
            MonteCarloConfig {
                initial_balance: 10_000.0,
                iterations: 500,
                horizon_steps: 288,
                broker_fee_bps: 6.0,
                slippage_bps: 10.0,
                trades_per_step: 0.15,
                mu: None,
                sigma: None,
                gas_cost_quote: 0.0,
                funding_bps_per_day: 0.0,
                days_per_step: 1.0 / 288.0,
            },
        )
        .expect("monte carlo should run");

        println!("{}", format_monte_carlo_report(&report));

        assert!(report.candles > 1_000, "expected a real historical dataset");
        assert!(report.calibrated_sigma > 0.0);
        assert!(report.final_balance_avg.is_finite());
        assert!(report.final_balance_std >= 0.0);
        assert!((0.0..=1.0).contains(&report.win_rate));
    }

    #[test]
    fn yahoo_style_csv_is_supported() {
        let temp_dir = unique_temp_dir("eq-yahoo");
        fs::create_dir_all(&temp_dir).expect("temp dir");
        let csv_path = temp_dir.join("btc.csv");
        fs::write(
            &csv_path,
            "Date,Open,High,Low,Close,Volume\n2024-01-01,100,110,95,108,1000\n2024-01-02,108,114,107,112,900\n",
        )
        .expect("csv write");

        let candles = load_klines_from_csv(HistoricalDataConfig {
            data_dir: temp_dir.to_str().expect("temp dir str"),
            timeframe: "1d",
            data_timeframe: None,
            symbol: "BTCUSD",
            csv: Some(&HistoricalCsvConfig {
                path: Some(csv_path.to_string_lossy().to_string()),
                provider: "yahoo".to_string(),
                ..HistoricalCsvConfig::default()
            }),
        })
        .expect("yahoo csv should parse");

        assert_eq!(candles.len(), 2);
        assert_eq!(candles[0].close, Decimal::from(108));
        assert!(candles[1].close_time > candles[1].open_time);
    }

    #[test]
    fn resamples_5m_past_data_into_15m_candles() {
        let candles = vec![
            Kline {
                open_time: 0,
                open: Decimal::from(1),
                high: Decimal::from(2),
                low: Decimal::from(1),
                close: Decimal::from(2),
                volume: Decimal::from(1),
                close_time: 300_000,
            },
            Kline {
                open_time: 300_000,
                open: Decimal::from(2),
                high: Decimal::from(3),
                low: Decimal::from(2),
                close: Decimal::from(3),
                volume: Decimal::from(2),
                close_time: 600_000,
            },
            Kline {
                open_time: 600_000,
                open: Decimal::from(3),
                high: Decimal::from(4),
                low: Decimal::from(3),
                close: Decimal::from(4),
                volume: Decimal::from(3),
                close_time: 900_000,
            },
            Kline {
                open_time: 900_000,
                open: Decimal::from(4),
                high: Decimal::from(5),
                low: Decimal::from(4),
                close: Decimal::from(5),
                volume: Decimal::from(4),
                close_time: 1_200_000,
            },
            Kline {
                open_time: 1_200_000,
                open: Decimal::from(5),
                high: Decimal::from(6),
                low: Decimal::from(5),
                close: Decimal::from(6),
                volume: Decimal::from(5),
                close_time: 1_500_000,
            },
            Kline {
                open_time: 1_500_000,
                open: Decimal::from(6),
                high: Decimal::from(7),
                low: Decimal::from(6),
                close: Decimal::from(7),
                volume: Decimal::from(6),
                close_time: 1_800_000,
            },
        ];

        let resampled = resample_klines(&candles, "5m", "15m").expect("resample 5m to 15m");
        assert_eq!(resampled.len(), 2);
        assert_eq!(resampled[0].open_time, 0);
        assert_eq!(resampled[0].open, Decimal::from(1));
        assert_eq!(resampled[0].high, Decimal::from(4));
        assert_eq!(resampled[0].low, Decimal::from(1));
        assert_eq!(resampled[0].close, Decimal::from(4));
        assert_eq!(resampled[0].volume, Decimal::from(6));
        assert_eq!(resampled[0].close_time, 900_000);

        assert_eq!(resampled[1].open_time, 900_000);
        assert_eq!(resampled[1].open, Decimal::from(4));
        assert_eq!(resampled[1].close, Decimal::from(7));
        assert_eq!(resampled[1].close_time, 1_800_000);
    }

    #[test]
    fn hurst_exponent_is_available_for_price_series() {
        let series: Vec<f64> = (1..=256).map(|value| value as f64).collect();
        let hurst = hurst_exponent(&series, 128).expect("hurst");
        assert!(hurst.is_finite());
    }
}
