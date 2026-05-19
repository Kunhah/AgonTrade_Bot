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

#[derive(Debug, Clone, Serialize)]
pub struct PublicCopyTradingSourceResponse {
    pub bot_id: Uuid,
    pub name: String,
    pub symbol: String,
    pub broker: String,
    pub description: String,
    pub is_active: bool,
    pub simulation_mode: bool,
    pub total_trades: i32,
    pub winning_trades: i32,
    pub win_rate: Decimal,
    pub profit: Decimal,
    // ── Validated backtest stats (2y 1h, realistic fees) ──────────────────
    /// Net return % over the 2-year backtest window.
    pub backtest_return_pct: f64,
    /// Max drawdown % during the backtest.
    pub backtest_max_drawdown_pct: f64,
    /// Annualised Sharpe ratio.
    pub backtest_sharpe: f64,
    /// Win rate % over the backtest's individual trades.
    pub backtest_win_rate_pct: f64,
    /// Trade events in the backtest.
    pub backtest_trade_events: i32,
    // ── Monte Carlo forward-looking projection ─────────────────────────────
    /// Probability the bot ends the simulated horizon in profit (0-100%).
    pub mc_profit_probability: f64,
    /// 5th percentile final balance over the MC horizon.
    pub mc_p05: f64,
    /// Average final balance over the MC horizon.
    pub mc_avg_ending: f64,
    /// 95th percentile final balance.
    pub mc_p95: f64,
    /// Worst max-drawdown observed across MC paths.
    pub mc_max_drawdown_pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FollowCopyTradingSourceResponse {
    pub config_id: Uuid,
    pub bot_id: Uuid,
    pub source_bot_id: Uuid,
    pub created_new_bot: bool,
    pub message: String,
}
