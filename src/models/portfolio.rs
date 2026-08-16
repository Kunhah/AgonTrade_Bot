use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioHolding {
    pub user_id: Uuid,
    pub source_type: String,
    pub source_id: String,
    pub token_symbol: String,
    pub chain: String,
    
    pub quantity: Decimal,
    pub average_buy_price: Decimal,
    pub current_price: Decimal,
    pub value_usd: Decimal,
    
    pub unrealized_pnl: Decimal,
    pub unrealized_pnl_percentage: Decimal,
    pub realized_pnl: Decimal,
    
    pub wallet_address: Option<String>,
    pub exchange_name: Option<String>,
    pub protocol_name: Option<String>,
    
    pub last_synced_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct AddPortfolioSource {
    pub source_type: String,
    pub source_id: String,
    pub chain: Option<String>,
    
    pub wallet_address: Option<String>,
    pub exchange_name: Option<String>,
    pub protocol_name: Option<String>,
    
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
}

/// A hypothetical, non-executing portfolio reallocation. Values are measured
/// against the latest synced holdings and are not price forecasts.
#[derive(Debug, Deserialize)]
pub struct SimulatePortfolioOpportunity {
    pub from_symbol: String,
    pub to_symbol: String,
    pub amount_usd: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct CreateOnChainInvestment {
    pub chain: String,
    pub protocol_name: String,
    pub investment_type: String,
    pub protocol_position_id: Option<String>,
    pub asset_symbol: String,
    pub token_address: Option<String>,
    pub amount: Decimal,
    pub amount_usd: Decimal,
    pub current_value_usd: Option<Decimal>,
    pub rewards_earned_usd: Option<Decimal>,
    pub estimated_apy: Option<Decimal>,
    pub collateral_usd: Option<Decimal>,
    pub debt_usd: Option<Decimal>,
    pub liquidation_threshold: Option<Decimal>,
    pub liquidation_price_usd: Option<Decimal>,
    pub health_factor: Option<Decimal>,
    pub status: Option<String>,
    pub wallet_address: Option<String>,
    pub tx_hash: Option<String>,
    pub notes: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentMetrics {
    pub net_value_usd: Decimal,
    pub yield_usd: Decimal,
    pub yield_percentage: Decimal,
    pub current_ltv_percentage: Option<Decimal>,
    pub liquidation_distance_percentage: Option<Decimal>,
    pub liquidation_proximity_percentage: Option<Decimal>,
    pub leverage_ratio: Option<Decimal>,
    pub risk_score: Decimal,
    pub risk_level: String,
    pub is_near_liquidation: bool,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestment {
    pub user_id: Uuid,
    pub investment_id: Uuid,
    pub chain: String,
    pub protocol_name: String,
    pub investment_type: String,
    pub protocol_position_id: Option<String>,
    pub asset_symbol: String,
    pub token_address: Option<String>,
    pub amount: Decimal,
    pub amount_usd: Decimal,
    pub current_value_usd: Decimal,
    pub rewards_earned_usd: Decimal,
    pub estimated_apy: Option<Decimal>,
    pub collateral_usd: Option<Decimal>,
    pub debt_usd: Option<Decimal>,
    pub liquidation_threshold: Option<Decimal>,
    pub liquidation_price_usd: Option<Decimal>,
    pub health_factor: Option<Decimal>,
    pub metrics: OnChainInvestmentMetrics,
    pub status: String,
    pub wallet_address: Option<String>,
    pub tx_hash: Option<String>,
    pub notes: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentsByChain {
    pub chain: String,
    pub total_invested_usd: Decimal,
    pub investments_count: i32,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentsByProtocol {
    pub protocol_name: String,
    pub total_invested_usd: Decimal,
    pub total_current_value_usd: Decimal,
    pub total_yield_usd: Decimal,
    pub average_risk_score: Decimal,
    pub near_liquidation_positions: i32,
    pub investments_count: i32,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentsByType {
    pub investment_type: String,
    pub total_invested_usd: Decimal,
    pub total_current_value_usd: Decimal,
    pub total_yield_usd: Decimal,
    pub investments_count: i32,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentRiskSummary {
    pub average_risk_score: Decimal,
    pub high_risk_positions: i32,
    pub near_liquidation_positions: i32,
    pub total_collateral_usd: Decimal,
    pub total_debt_usd: Decimal,
    pub weighted_average_apy: Decimal,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentSummary {
    pub total_invested_usd: Decimal,
    pub total_current_value_usd: Decimal,
    pub total_rewards_earned_usd: Decimal,
    pub total_yield_usd: Decimal,
    pub total_yield_percentage: Decimal,
    pub investments_count: i32,
    pub risk: OnChainInvestmentRiskSummary,
    pub by_chain: Vec<OnChainInvestmentsByChain>,
    pub by_protocol: Vec<OnChainInvestmentsByProtocol>,
    pub by_investment_type: Vec<OnChainInvestmentsByType>,
}

#[derive(Debug, Serialize)]
pub struct PortfolioSummary {
    pub user_id: Uuid,
    pub total_value_usd: Decimal,
    pub total_unrealized_pnl: Decimal,
    pub total_realized_pnl: Decimal,
    pub total_pnl_percentage: Decimal,
    /// CEX balance APIs do not provide cost basis or closed-trade history.
    /// `false` means the displayed P&L excludes that unknown CEX P&L.
    pub pnl_is_complete: bool,
    
    pub holdings_count: i32,
    pub sources_count: i32,
    
    pub by_source_type: Vec<PortfolioBySourceType>,
    pub top_holdings: Vec<PortfolioHolding>,
    pub on_chain_investments: OnChainInvestmentSummary,
    
    pub last_synced_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct PortfolioBySourceType {
    pub source_type: String,
    pub total_value_usd: Decimal,
    pub total_pnl: Decimal,
    pub holdings_count: i32,
}

#[derive(Debug, Serialize)]
pub struct PortfolioResponse {
    pub success: bool,
    pub message: String,
    pub portfolio: Option<PortfolioSummary>,
}

#[derive(Debug, Serialize)]
pub struct SyncResponse {
    pub success: bool,
    pub message: String,
    pub synced_sources: i32,
    pub synced_holdings: i32,
    pub errors: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdatePortfolioSource {
    pub chain: Option<String>,
    pub wallet_address: Option<String>,
    pub exchange_name: Option<String>,
    pub protocol_name: Option<String>,
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
}

/// Update payload for an on-chain investment.
///
/// Identity-ish fields (`chain`, `protocol_name`, `protocol_position_id`,
/// `asset_symbol`) are intentionally not editable — sync resolves duplicates
/// by `(chain, protocol, position_id, asset_symbol)` and editing those would
/// orphan the row on next sync.
#[derive(Debug, Deserialize)]
pub struct UpdateOnChainInvestment {
    pub investment_type: Option<String>,
    pub token_address: Option<String>,
    pub amount: Option<Decimal>,
    pub amount_usd: Option<Decimal>,
    pub current_value_usd: Option<Decimal>,
    pub rewards_earned_usd: Option<Decimal>,
    pub estimated_apy: Option<Decimal>,
    pub collateral_usd: Option<Decimal>,
    pub debt_usd: Option<Decimal>,
    pub liquidation_threshold: Option<Decimal>,
    pub liquidation_price_usd: Option<Decimal>,
    pub health_factor: Option<Decimal>,
    pub status: Option<String>,
    pub wallet_address: Option<String>,
    pub tx_hash: Option<String>,
    pub notes: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CloseOnChainInvestment {
    pub final_value_usd: Option<Decimal>,
    pub realized_pnl_usd: Option<Decimal>,
    pub notes: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateHoldingOverride {
    pub notes: Option<String>,
    pub hidden: Option<bool>,
}
