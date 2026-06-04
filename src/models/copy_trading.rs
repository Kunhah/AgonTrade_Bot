use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};

#[derive(Debug, Deserialize)]
pub struct CreateCopyTradingConfig {
    pub bot_id: Uuid,
    pub wallet_address: Option<String>,
    pub chain: Option<String>,
    pub source_bot_id: Option<Uuid>,
    pub source_strategy_id: Option<Uuid>,
    
    pub copy_percentage: Decimal,
    pub max_amount_per_trade: Decimal,
    pub min_amount_per_trade: Decimal,
    
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct UpdateCopyTradingConfig {
    pub is_active: Option<bool>,
    pub copy_percentage: Option<Decimal>,
    pub max_amount_per_trade: Option<Decimal>,
    pub min_amount_per_trade: Option<Decimal>,
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CopyTradingConfigResponse {
    pub config_id: Uuid,
    pub bot_id: Uuid,
    pub source_bot_id: Option<Uuid>,
    pub source_strategy_id: Option<Uuid>,
    pub wallet_address: String,
    pub chain: String,
    pub is_active: bool,
    
    pub copy_percentage: Decimal,
    pub max_amount_per_trade: Decimal,
    pub min_amount_per_trade: Decimal,
    
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: Decimal,
    
    pub total_trades_copied: i32,
    pub successful_copies: i32,
    pub failed_copies: i32,
    pub total_profit_loss: Decimal,
    pub last_copied_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

fn default_tier() -> String {
    "standard".to_string()
}

#[derive(Debug, Clone, Serialize)]
pub struct PublicCopyTradingSourceResponse {
    pub bot_id: Uuid,
    pub name: String,
    pub symbol: String,
    pub broker: String,
    pub description: String,
    /// Product tier: "standard" (always-on directional) or "defensive"
    /// (regime-filtered, holds cash in non-bull regimes — capital-preservation).
    #[serde(default = "default_tier")]
    pub tier: String,
    pub is_active: bool,
    pub simulation_mode: bool,
    pub total_trades: i32,
    pub winning_trades: i32,
    pub win_rate: Decimal,
    pub profit: Decimal,
    // ── Validated backtest stats (2y · 1h, $10k initial, realistic fees) ──
    /// Net return % over the 2-year backtest window.
    pub backtest_return_pct: f64,
    /// Compound monthly return % (derived: (1+ret/100)^(1/24) - 1) * 100.
    pub backtest_monthly_return_pct: f64,
    /// Max drawdown % during the backtest.
    pub backtest_max_drawdown_pct: f64,
    /// Annualised Sharpe ratio.
    pub backtest_sharpe: f64,
    /// Win rate % over the backtest's individual trades.
    pub backtest_win_rate_pct: f64,
    /// Trade events in the backtest.
    pub backtest_trade_events: i32,
    // ── Monte Carlo forward-looking projection ─────────────────────────────
    pub mc_iterations: i32,
    pub mc_horizon_steps: i32,
    /// Probability the bot ends the simulated horizon in profit (0-100%).
    pub mc_profit_probability: f64,
    /// 5th percentile final balance.
    pub mc_p05: f64,
    /// Median (50th percentile) final balance.
    pub mc_median_ending: f64,
    /// Average final balance over the horizon.
    pub mc_avg_ending: f64,
    /// 95th percentile final balance.
    pub mc_p95: f64,
    /// Standard deviation of final balance across paths.
    pub mc_std_dev: f64,
    /// Best-case ending balance.
    pub mc_best: f64,
    /// Worst-case ending balance.
    pub mc_worst: f64,
    /// Worst max-drawdown observed across MC paths.
    pub mc_max_drawdown_pct: f64,
    /// MC Sharpe ratio across paths (forward-looking).
    pub mc_sharpe: f64,
    // ── Walk-forward robustness ─────────────────────────────────────────
    /// 0-100 score across 6 contiguous historical segments. 0.0 = not
    /// yet measured (frontend should render "—"). See
    /// saved_results/robustness_baseline/results.csv.
    #[serde(default)]
    pub wf_robustness_score: f64,
    /// "FRAGILE" / "MARGINAL" / "ROBUST". Empty when unmeasured.
    #[serde(default)]
    pub wf_verdict: String,
    /// `wf_positive_periods` of `wf_total_periods` segments were profitable
    /// in the walk-forward test. Both 0 = not measured.
    #[serde(default)]
    pub wf_positive_periods: u8,
    #[serde(default)]
    pub wf_total_periods: u8,

    // ── Adaptive regime filter (optional, off by default) ─────────────────
    /// When true, the bot only trades during the regimes flagged below.
    /// When false / absent, the bot trades on every bar (legacy behavior).
    #[serde(default)]
    pub regime_filter_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_hysteresis_days: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_adx_trending_threshold: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_vol_high_threshold: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_trade_bull_trending: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_trade_bear_trending: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_trade_choppy_low_vol: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regime_trade_choppy_high_vol: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FollowCopyTradingSourceResponse {
    pub config_id: Uuid,
    pub bot_id: Uuid,
    pub source_bot_id: Uuid,
    pub created_new_bot: bool,
    pub message: String,
}
