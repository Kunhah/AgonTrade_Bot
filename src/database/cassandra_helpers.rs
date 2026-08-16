use anyhow::{Context, Result};
use rust_decimal::Decimal;
use scylla::DeserializeRow;
use scylla::value::{CqlDecimal, CqlTimestamp};
use uuid::Uuid;

/// Convert rust_decimal::Decimal to Cassandra Decimal
pub fn to_cassandra_decimal(value: &Decimal) -> Result<CqlDecimal> {
    let scale = value.scale() as i32;
    let mantissa = value.mantissa();
    let bytes = mantissa.to_be_bytes().to_vec();
    Ok(CqlDecimal::from_signed_be_bytes_and_exponent(bytes, scale))
}

/// Convert Cassandra Decimal to rust_decimal::Decimal
pub fn from_cassandra_decimal(value: CqlDecimal) -> Result<Decimal> {
    let (bytes, scale) = value.as_signed_be_bytes_slice_and_exponent();
    if bytes.len() > 16 {
        return Err(anyhow::anyhow!("Decimal value too large for rust_decimal"));
    }
    let mut arr = [0u8; 16];
    let start = 16 - bytes.len();
    arr[start..].copy_from_slice(bytes);
    let mantissa = i128::from_be_bytes(arr);
    Decimal::try_from_i128_with_scale(mantissa, scale as u32)
        .context("Failed to convert Cassandra decimal to Decimal")
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct LimitOrderRow {
    pub user_id: Uuid,
    pub order_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
    pub order_type: String,
    pub is_active: bool,
    pub trigger_type: String,
    pub trigger_price: Option<CqlDecimal>,
    pub trigger_percentage: Option<CqlDecimal>,
    pub trigger_market_cap: Option<CqlDecimal>,
    pub side: String,
    pub quantity: CqlDecimal,
    pub max_slippage: CqlDecimal,
    pub status: String,
    pub executed_at: Option<CqlTimestamp>,
    pub execution_price: Option<CqlDecimal>,
    pub execution_quantity: Option<CqlDecimal>,
    pub error_message: Option<String>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
    pub expires_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct DCAStrategyRow {
    pub user_id: Uuid,
    pub strategy_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub symbol: String,
    pub is_active: bool,
    pub interval_type: String,
    pub interval_value: i32,
    pub next_execution_at: CqlTimestamp,
    pub amount_per_execution: CqlDecimal,
    pub total_budget: CqlDecimal,
    pub remaining_budget: CqlDecimal,
    pub total_executions: i32,
    pub successful_executions: i32,
    pub failed_executions: i32,
    pub total_invested: CqlDecimal,
    pub average_buy_price: CqlDecimal,
    pub last_execution_at: Option<CqlTimestamp>,
    pub last_error: Option<String>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
    pub expires_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct PortfolioHoldingRow {
    pub user_id: Uuid,
    pub holding_id: Uuid,
    pub source_type: String,
    pub source_id: String,
    pub chain: String,
    pub symbol: String,
    pub token_address: Option<String>,
    pub quantity: CqlDecimal,
    pub average_buy_price: CqlDecimal,
    pub current_price: CqlDecimal,
    pub total_value_usd: CqlDecimal,
    pub unrealized_pnl: CqlDecimal,
    pub unrealized_pnl_percentage: CqlDecimal,
    pub realized_pnl: CqlDecimal,
    pub wallet_address: Option<String>,
    pub exchange_name: Option<String>,
    pub protocol_name: Option<String>,
    pub last_synced_at: CqlTimestamp,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct PortfolioSourceRow {
    pub user_id: Uuid,
    pub source_id: String,
    pub source_type: String,
    pub chain: Option<String>,
    pub wallet_address: Option<String>,
    pub exchange_name: Option<String>,
    pub protocol_name: Option<String>,
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
    pub last_synced_at: Option<CqlTimestamp>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct PortfolioOnChainInvestmentRow {
    pub user_id: Uuid,
    pub investment_id: Uuid,
    pub chain: String,
    pub protocol_name: String,
    pub investment_type: String,
    pub protocol_position_id: Option<String>,
    pub asset_symbol: String,
    pub token_address: Option<String>,
    pub amount: CqlDecimal,
    pub amount_usd: CqlDecimal,
    pub current_value_usd: Option<CqlDecimal>,
    pub rewards_earned_usd: Option<CqlDecimal>,
    pub estimated_apy: Option<CqlDecimal>,
    pub collateral_usd: Option<CqlDecimal>,
    pub debt_usd: Option<CqlDecimal>,
    pub liquidation_threshold: Option<CqlDecimal>,
    pub liquidation_price_usd: Option<CqlDecimal>,
    pub health_factor: Option<CqlDecimal>,
    pub status: String,
    pub wallet_address: Option<String>,
    pub tx_hash: Option<String>,
    pub notes: Option<String>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct CopyTradingConfigRow {
    pub user_id: Uuid,
    pub config_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub source_bot_id: Option<Uuid>,
    pub source_strategy_id: Option<Uuid>,
    pub wallet_address: String,
    pub chain: String,
    pub is_active: bool,
    pub copy_percentage: CqlDecimal,
    pub max_amount_per_trade: CqlDecimal,
    pub min_amount_per_trade: CqlDecimal,
    pub include_tokens: Option<String>,
    pub exclude_tokens: Option<String>,
    pub slippage_tolerance: CqlDecimal,
    pub total_trades_copied: i32,
    pub successful_copies: i32,
    pub failed_copies: i32,
    pub total_profit_loss: CqlDecimal,
    pub last_copied_at: Option<CqlTimestamp>,
    pub last_source_trade_at: Option<CqlTimestamp>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct CopyTradeSignalRow {
    pub config_id: Uuid,
    pub signal_id: Uuid,
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub symbol: String,
    pub side: String,
    pub quantity: CqlDecimal,
    pub created_at: CqlTimestamp,
    pub processed: bool,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct SniperSignalRow {
    pub sniper_id: Uuid,
    pub signal_id: Uuid,
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub symbol: String,
    pub side: String,
    pub quantity: CqlDecimal,
    pub created_at: CqlTimestamp,
    pub processed: bool,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct TradeTaskRow {
    pub task_id: Uuid,
    pub user_id: Uuid,
    pub bot_id: Uuid,
    pub source_type: String,
    pub source_id: Uuid,
    pub symbol: String,
    pub side: String,
    pub quantity: CqlDecimal,
    pub status: String,
    pub error_message: Option<String>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct SniperConfigRow {
    pub user_id: Uuid,
    pub sniper_id: Uuid,
    pub bot_id: Uuid,
    pub broker: String,
    pub chain: String,
    pub dex: String,
    pub is_active: bool,
    pub buy_amount: CqlDecimal,
    pub max_buy_tax: CqlDecimal,
    pub max_sell_tax: CqlDecimal,
    pub min_liquidity: CqlDecimal,
    pub max_slippage: CqlDecimal,
    pub gas_limit: Option<i64>,
    pub gas_priority_fee: Option<CqlDecimal>,
    pub gas_max_fee: Option<CqlDecimal>,
    pub gas_price_multiplier: CqlDecimal,
    pub auto_sell: bool,
    pub take_profit_percentage: Option<CqlDecimal>,
    pub stop_loss_percentage: Option<CqlDecimal>,
    pub trailing_stop_percentage: Option<CqlDecimal>,
    pub max_retries: Option<i32>,
    pub retry_delay_ms: Option<i32>,
    pub snipe_delay_ms: Option<i32>,
    pub max_market_cap: Option<CqlDecimal>,
    pub total_snipes: i32,
    pub successful_snipes: i32,
    pub failed_snipes: i32,
    pub total_profit_loss: CqlDecimal,
    pub last_snipe_at: Option<CqlTimestamp>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct UserRow {
    pub id: Uuid,
    pub username: String,
    pub password_hash: String,
    pub email: Option<String>,
    pub tier: i32,
    pub max_active_bots: i32,
    pub max_active_bots_full: i32,
    pub amount_tradeable: CqlDecimal,
    pub amount_traded: CqlDecimal,
    pub max_online_backtests: i32,
    pub amount_online_backtests: i32,
    pub reset_timestamp: i64,
    pub created_at: CqlTimestamp,
    pub updated_at: CqlTimestamp,
    pub is_active: bool,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct BotRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub symbol: String,
    pub simulation_mode: bool,
    pub is_active: bool,
    pub broker: String,
    pub api_key_encrypted: Option<String>,
    pub secret_key_encrypted: Option<String>,
    pub passphrase_encrypted: Option<String>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct PortfolioHoldingOverrideRow {
    pub user_id: Uuid,
    pub holding_id: Uuid,
    pub notes: Option<String>,
    pub hidden: Option<bool>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, Clone, DeserializeRow)]
pub struct RebalancePlanRow {
    pub user_id: Uuid,
    pub plan_id: Uuid,
    pub bot_id: Uuid,
    pub name: String,
    pub quote_asset: String,
    /// JSON-encoded `Vec<RebalanceTarget>`. Held as text because Cassandra
    /// UDTs add migration overhead we don't need for one read site.
    pub targets: String,
    pub drift_threshold: CqlDecimal,
    pub min_trade_value: CqlDecimal,
    pub cooldown_seconds: i32,
    pub is_active: bool,
    pub last_rebalanced_at: Option<CqlTimestamp>,
    pub last_check_at: Option<CqlTimestamp>,
    pub last_error: Option<String>,
    pub created_at: CqlTimestamp,
    pub updated_at: Option<CqlTimestamp>,
}
