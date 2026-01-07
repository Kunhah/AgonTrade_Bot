use axum::{
    extract::State,
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use rust_decimal::Decimal;
use std::str::FromStr;

use super::AppState;

pub const PLATFORM_FEE_BPS: u16 = 97;

#[derive(Debug, Serialize)]
pub struct FeeInfo {
    pub fee_bps: u16,
    pub fee_percent: String,
    pub description: String,
    pub authenticated_users: String,
    pub unauthenticated_users: String,
}

#[derive(Debug, Deserialize)]
pub struct QuickSwapRequest {
    pub chain_type: String,
    pub chain: Option<String>,
    pub from_token: String,
    pub to_token: String,
    pub amount: String,
    pub wallet_address: String,
    pub slippage: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct QuickSwapQuote {
    pub chain_type: String,
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub estimated_out: String,
    pub fee_bps: u16,
    pub fee_amount: String,
    pub price_impact: f64,
    pub quote_id: String,
    pub expires_in_seconds: u64,
}

pub async fn get_fee_info() -> Json<FeeInfo> {
    Json(FeeInfo {
        fee_bps: PLATFORM_FEE_BPS,
        fee_percent: "0.97%".to_string(),
        description: "Volume-based fee collected on-chain via smart contract".to_string(),
        authenticated_users: "Free tier and above get reduced or zero fees based on tier".to_string(),
        unauthenticated_users: "0.97% of transaction value".to_string(),
    })
}

pub async fn get_quick_quote(
    Json(request): Json<QuickSwapRequest>,
) -> Result<Json<QuickSwapQuote>, StatusCode> {
    let amount: Decimal = Decimal::from_str(&request.amount).unwrap_or(Decimal::ZERO);
    let fee_amount = (amount * Decimal::from(PLATFORM_FEE_BPS)) / Decimal::from(10000);
    
    let quote_id = uuid::Uuid::new_v4().to_string();
    
    Ok(Json(QuickSwapQuote {
        chain_type: request.chain_type,
        from_token: request.from_token,
        to_token: request.to_token,
        amount_in: request.amount,
        estimated_out: "0".to_string(),
        fee_bps: PLATFORM_FEE_BPS,
        fee_amount: fee_amount.to_string(),
        price_impact: 0.0,
        quote_id,
        expires_in_seconds: 60,
    }))
}

pub async fn get_supported_tokens(
    State(state): State<AppState>,
) -> Json<Value> {
    Json(json!({
        "evm": {
            "ethereum": ["WETH", "USDC", "USDT", "DAI", "WBTC", "LINK", "UNI"],
            "bsc": ["WBNB", "BUSD", "USDT", "CAKE", "XVS"],
            "polygon": ["WMATIC", "USDC", "USDT", "WETH", "AAVE"],
            "arbitrum": ["WETH", "USDC", "ARB", "GMX", "MAGIC"],
            "base": ["WETH", "USDC", "cbETH"]
        },
        "solana": ["SOL", "USDC", "USDT", "RAY", "SRM", "BONK", "JTO", "JUP"]
    }))
}

pub async fn get_market_prices() -> Json<Value> {
    Json(json!({
        "prices": {
            "BTC": "43500.00",
            "ETH": "2250.00",
            "SOL": "98.50",
            "BNB": "315.00",
            "MATIC": "0.85"
        },
        "last_updated": chrono::Utc::now(),
        "source": "aggregated"
    }))
}

pub async fn get_gas_prices() -> Json<Value> {
    Json(json!({
        "ethereum": { "fast": "45", "standard": "35", "slow": "25", "unit": "gwei" },
        "bsc": { "fast": "5", "standard": "3", "slow": "3", "unit": "gwei" },
        "polygon": { "fast": "150", "standard": "100", "slow": "50", "unit": "gwei" },
        "arbitrum": { "fast": "0.5", "standard": "0.3", "slow": "0.1", "unit": "gwei" },
        "solana": { "priority_fee": "0.000005", "unit": "SOL" },
        "last_updated": chrono::Utc::now()
    }))
}

pub async fn estimate_transaction_cost(
    Json(request): Json<QuickSwapRequest>,
) -> Result<Json<Value>, StatusCode> {
    let amount: Decimal = Decimal::from_str(&request.amount).unwrap_or(Decimal::ZERO);
    let platform_fee = (amount * Decimal::from(PLATFORM_FEE_BPS)) / Decimal::from(10000);
    
    let gas_cost_usd = match request.chain_type.as_str() {
        "evm" => Decimal::from_str("5.00").unwrap(),
        "solana" => Decimal::from_str("0.01").unwrap(),
        _ => Decimal::ZERO,
    };
    
    let total_cost = platform_fee + gas_cost_usd;
    
    Ok(Json(json!({
        "platform_fee": platform_fee.to_string(),
        "platform_fee_bps": PLATFORM_FEE_BPS,
        "estimated_gas_usd": gas_cost_usd.to_string(),
        "total_estimated_cost_usd": total_cost.to_string(),
        "breakdown": {
            "platform_fee_description": "0.97% of transaction value",
            "gas_description": "Network gas fees (varies by congestion)"
        }
    })))
}
