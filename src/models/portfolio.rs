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
    
    pub wallet_address: Option<String>,
    pub exchange_name: Option<String>,
    pub protocol_name: Option<String>,
    
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CreateOnChainInvestment {
    pub chain: String,
    pub protocol_name: String,
    pub investment_type: String,
    pub asset_symbol: String,
    pub token_address: Option<String>,
    pub amount: Decimal,
    pub amount_usd: Decimal,
    pub status: Option<String>,
    pub wallet_address: Option<String>,
    pub tx_hash: Option<String>,
    pub notes: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestment {
    pub user_id: Uuid,
    pub investment_id: Uuid,
    pub chain: String,
    pub protocol_name: String,
    pub investment_type: String,
    pub asset_symbol: String,
    pub token_address: Option<String>,
    pub amount: Decimal,
    pub amount_usd: Decimal,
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
    pub investments_count: i32,
}

#[derive(Debug, Serialize)]
pub struct OnChainInvestmentSummary {
    pub total_invested_usd: Decimal,
    pub investments_count: i32,
    pub by_chain: Vec<OnChainInvestmentsByChain>,
    pub by_protocol: Vec<OnChainInvestmentsByProtocol>,
}

#[derive(Debug, Serialize)]
pub struct PortfolioSummary {
    pub user_id: Uuid,
    pub total_value_usd: Decimal,
    pub total_unrealized_pnl: Decimal,
    pub total_realized_pnl: Decimal,
    pub total_pnl_percentage: Decimal,
    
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
