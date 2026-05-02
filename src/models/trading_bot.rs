use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;
use rust_decimal::Decimal;

fn default_position_sizing_mode() -> PositionSizingMode {
    PositionSizingMode::FixedQuantity
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PositionSizingMode {
    #[default]
    FixedQuantity,
    PercentOfEquity,
    RiskPerTrade,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct IndicatorConfig {
    pub sma_weight: Decimal,
    pub ema_weight: Decimal,
    pub wma_weight: Decimal,
    pub hma_weight: Decimal,
    pub vwma_weight: Decimal,
    pub macd_weight: Decimal,
    pub adx_weight: Decimal,
    pub parabolic_sar_weight: Decimal,
    pub ichimoku_weight: Decimal,
    pub supertrend_weight: Decimal,
    pub rsi_weight: Decimal,
    pub stoch_rsi_weight: Decimal,
    pub mfi_weight: Decimal,
    pub cci_weight: Decimal,
    pub momentum_weight: Decimal,
    pub roc_weight: Decimal,
    pub bollinger_weight: Decimal,
    pub atr_weight: Decimal,
    pub keltner_weight: Decimal,
    pub donchian_weight: Decimal,
    pub obv_weight: Decimal,
    pub vwap_weight: Decimal,
    pub volume_osc_weight: Decimal,
    pub cmf_weight: Decimal,
    pub support_resistance_weight: Decimal,
    pub pivot_points_weight: Decimal,
    pub fibonacci_weight: Decimal,
    pub candles_weight: Decimal,
    pub ml_weight: Decimal,

    pub bollinger_stddev: Option<f64>,
    pub macd_fast: Option<usize>,
    pub macd_slow: Option<usize>,
    pub macd_signal: Option<usize>,
    pub rsi_period: Option<usize>,
    pub rsi_overbought: Option<Decimal>,
    pub rsi_oversold: Option<Decimal>,
    pub stoch_rsi_period: Option<usize>,
    pub stoch_overbought: Option<Decimal>,
    pub stoch_oversold: Option<Decimal>,
    pub mfi_period: Option<usize>,
    pub mfi_overbought: Option<Decimal>,
    pub mfi_oversold: Option<Decimal>,
    pub cci_period: Option<usize>,
    pub cci_overbought: Option<Decimal>,
    pub cci_oversold: Option<Decimal>,
    pub momentum_period: Option<usize>,
    pub roc_period: Option<usize>,
    pub adx_period: Option<usize>,
    pub adx_trend_threshold: Option<Decimal>,
    pub supertrend_period: Option<usize>,
    pub supertrend_multiplier: Option<Decimal>,
    pub atr_period: Option<usize>,
    pub keltner_multiplier: Option<Decimal>,
    pub donchian_period: Option<usize>,
    pub volume_osc_short: Option<usize>,
    pub volume_osc_long: Option<usize>,
    pub cmf_period: Option<usize>,
    pub support_resistance_lookback: Option<usize>,
    pub ml_config: Option<MlConfig>,

    /// Bot execution mode. `None` or `Some("signal")` (default) uses the indicator-driven
    /// strategy engine. `Some("grid")` switches the engine to grid-trading mode and
    /// requires `grid_config` to be set. Lives inside `IndicatorConfig` so it rides on the
    /// existing JSON column without a Cassandra schema change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bot_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid_config: Option<crate::trading::grid::GridConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MlConfig {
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
    pub prediction_threshold: Option<Decimal>,
    pub signal_weight: Option<Decimal>,
}

impl Default for MlConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            feature_keys: Vec::new(),
            data_timeframe: None,
            data_dir: None,
            horizon: None,
            min_samples: None,
            epochs: None,
            learning_rate: None,
            batch_size: None,
            l2_regularization: None,
            validation_split: None,
            early_stop_patience: None,
            label_clip: None,
            prediction_threshold: None,
            signal_weight: None,
        }
    }
}

#[derive(Debug, Clone, FromRow, Serialize, Deserialize)]
pub struct TradingBot {
    pub id: Uuid,
    pub user_id: Uuid,
    pub org_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub watchlist: Option<Vec<String>>,
    pub only_best_signal: bool,
    pub is_active: bool,
    pub is_minimal: bool,
    pub simulation_mode: bool,
    
    // Trading parameters
    pub sensitivity_buy: Decimal,
    pub sensitivity_sell: Decimal,
    pub threshold: Decimal,
    pub quantity: Decimal,
    #[serde(default = "default_position_sizing_mode")]
    pub position_sizing_mode: PositionSizingMode,
    pub balance_allocation_pct: Option<Decimal>,
    pub risk_per_trade_pct: Option<Decimal>,
    
    // Stop loss parameters
    pub stop_loss_partial: Decimal,
    pub stop_loss_lower_half_average: Decimal,
    pub stop_loss_last: Decimal,
    pub stop_loss_trailing_start: Decimal,
    pub stop_loss_trailing_end: Decimal,
    
    // Take profit parameters
    pub take_profit_partial: Decimal,
    pub take_profit_lower_half_average: Decimal,
    pub take_profit_last: Decimal,
    pub take_profit_trailing_start: Decimal,
    pub take_profit_trailing_end: Decimal,
    
    // Technical indicators periods
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub bollinger_period: i32,
    pub signal_period: i32,
    pub tenkan_period: i32,
    pub kijun_period: i32,
    pub senkou_span_b_period: i32,
    pub chikou_span_period: i32,
    
    // Strategy exponents
    pub ema_exponent: Decimal,
    pub bollinger_exponent: Decimal,
    pub macd_exponent: Decimal,
    pub rsi_exponent: Decimal,
    pub vwap_exponent: Decimal,
    pub ichimoku_exponent: Decimal,
    pub selling_exponent: Decimal,
    
    // API credentials (encrypted)
    pub api_key_encrypted: Option<String>,
    pub secret_key_encrypted: Option<String>,
    pub passphrase_encrypted: Option<String>, // For Coinbase
    
    // Timeframe for klines (1m, 5m, 15m, 1h, etc.)
    pub timeframe: String,
    
    // Futures trading parameters
    pub leverage: Option<i32>,
    pub margin_type: Option<String>, // ISOLATED or CROSSED
    pub position_side: Option<String>, // BOTH, LONG, SHORT
    
    // Performance metrics
    pub profit: Decimal,
    pub total_trades: i32,
    pub winning_trades: i32,
    
    // Instance management for horizontal scaling
    pub instance_id: Option<String>,
    pub heartbeat_at: Option<DateTime<Utc>>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_signal_at: Option<DateTime<Utc>>,
    
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub indicator_config: Option<IndicatorConfig>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTradingBot {
    // Admin-only override. Non-admin requests must not set this.
    pub target_user_id: Option<Uuid>,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub watchlist: Option<Vec<String>>,
    pub only_best_signal: Option<bool>,
    pub is_minimal: Option<bool>,
    pub simulation_mode: Option<bool>,
    
    // Trading parameters
    pub sensitivity_buy: Option<Decimal>,
    pub sensitivity_sell: Option<Decimal>,
    pub threshold: Option<Decimal>,
    pub quantity: Decimal,
    #[serde(default)]
    pub position_sizing_mode: Option<PositionSizingMode>,
    pub balance_allocation_pct: Option<Decimal>,
    pub risk_per_trade_pct: Option<Decimal>,
    
    // Stop loss parameters (complete set)
    pub stop_loss_partial: Option<Decimal>,
    pub stop_loss_lower_half_average: Option<Decimal>,
    pub stop_loss_last: Option<Decimal>,
    pub stop_loss_trailing_start: Option<Decimal>,
    pub stop_loss_trailing_end: Option<Decimal>,
    
    // Take profit parameters (complete set)
    pub take_profit_partial: Option<Decimal>,
    pub take_profit_lower_half_average: Option<Decimal>,
    pub take_profit_last: Option<Decimal>,
    pub take_profit_trailing_start: Option<Decimal>,
    pub take_profit_trailing_end: Option<Decimal>,
    
    // Technical indicators periods (complete set)
    pub ema_short_period: Option<i32>,
    pub ema_long_period: Option<i32>,
    pub bollinger_period: Option<i32>,
    pub signal_period: Option<i32>,
    pub tenkan_period: Option<i32>,
    pub kijun_period: Option<i32>,
    pub senkou_span_b_period: Option<i32>,
    pub chikou_span_period: Option<i32>,
    
    // Strategy exponents (complete set)
    pub ema_exponent: Option<Decimal>,
    pub bollinger_exponent: Option<Decimal>,
    pub macd_exponent: Option<Decimal>,
    pub rsi_exponent: Option<Decimal>,
    pub vwap_exponent: Option<Decimal>,
    pub ichimoku_exponent: Option<Decimal>,
    pub selling_exponent: Option<Decimal>,
    
    // API credentials
    pub api_key: Option<String>,
    pub secret_key: Option<String>,
    pub passphrase: Option<String>, // For Coinbase
    pub credential_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    
    // Futures trading parameters
    pub leverage: Option<i32>,
    pub margin_type: Option<String>,
    pub position_side: Option<String>, // BOTH, LONG, SHORT
    pub timeframe: Option<String>,
    pub indicator_config: Option<IndicatorConfig>,

    // EVM chain (e.g. "ethereum", "polygon", "bsc") - required for `broker == "onchain"`.
    pub chain: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateTradingBot {
    pub name: Option<String>,
    pub is_active: Option<bool>,
    pub sensitivity_buy: Option<Decimal>,
    pub sensitivity_sell: Option<Decimal>,
    pub threshold: Option<Decimal>,
    pub quantity: Option<Decimal>,
    pub position_sizing_mode: Option<PositionSizingMode>,
    pub balance_allocation_pct: Option<Decimal>,
    pub risk_per_trade_pct: Option<Decimal>,
    pub stop_loss_partial: Option<Decimal>,
    pub api_key: Option<String>,
    pub secret_key: Option<String>,
    pub passphrase: Option<String>,
    pub credential_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    pub leverage: Option<i32>,
    pub margin_type: Option<String>,
    pub indicator_config: Option<IndicatorConfig>,
    pub watchlist: Option<Vec<String>>,
    pub only_best_signal: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct TradingBotSummary {
    pub id: Uuid,
    pub user_id: Uuid,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub is_active: bool,
    pub simulation_mode: bool,
    pub profit: Decimal,
    pub total_trades: i32,
    pub winning_trades: i32,
    pub win_rate: f64,
    pub created_at: DateTime<Utc>,
}

impl From<TradingBot> for TradingBotSummary {
    fn from(bot: TradingBot) -> Self {
        let win_rate = if bot.total_trades > 0 {
            (bot.winning_trades as f64 / bot.total_trades as f64) * 100.0
        } else {
            0.0
        };
        
        Self {
            id: bot.id,
            user_id: bot.user_id,
            name: bot.name,
            broker: bot.broker,
            symbol: bot.symbol,
            is_active: bot.is_active,
            simulation_mode: bot.simulation_mode,
            profit: bot.profit,
            total_trades: bot.total_trades,
            winning_trades: bot.winning_trades,
            win_rate,
            created_at: bot.created_at,
        }
    }
}
