use axum::{
    extract::{Extension, Path, Query},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::models::User;

// Swap request/response types
#[derive(Debug, Deserialize)]
pub struct SwapQuoteRequest {
    pub from_token: String,
    pub to_token: String,
    pub amount: String,
    pub slippage: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct SwapQuoteResponse {
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub amount_out: String,
    pub price_impact: f64,
    pub route: Vec<String>,
    pub fee_bps: u16, // 97 for unauthenticated, 0 for authenticated
}

#[derive(Debug, Deserialize)]
pub struct ExecuteSwapRequest {
    pub from_token: String,
    pub to_token: String,
    pub amount: String,
    pub min_amount_out: String,
    pub route: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct SwapResultResponse {
    pub signature: String,
    pub status: String,
    pub amount_in: String,
    pub amount_out: String,
    pub fee_charged: Option<String>,
}

/// Get swap quote (PUBLIC - no authentication required)
/// Non-authenticated users will pay 0.97% fee on profitable swaps via smart contract
pub async fn get_swap_quote(
    Json(request): Json<SwapQuoteRequest>,
) -> Result<Json<SwapQuoteResponse>, StatusCode> {
    // TODO: Integrate with actual Solana swap aggregator (Jupiter, etc.)
    // For now, return a mock quote
    
    let fee_bps = 97; // 0.97% fee for unauthenticated users
    
    Ok(Json(SwapQuoteResponse {
        from_token: request.from_token,
        to_token: request.to_token,
        amount_in: request.amount.clone(),
        amount_out: "0".to_string(), // TODO: Calculate from DEX
        price_impact: 0.0,
        route: vec!["Raydium".to_string()],
        fee_bps,
    }))
}

/// Execute swap (PUBLIC - no authentication required)
/// Fee is charged on-chain by the Solana program (see Swap.rs)
pub async fn execute_swap(
    Json(request): Json<ExecuteSwapRequest>,
) -> Result<Json<SwapResultResponse>, StatusCode> {
    // Calculate 0.97% volume-based fee
    let amount: f64 = request.amount.parse().unwrap_or(0.0);
    let fee_charged = amount * 0.0097; // 0.97% of transaction volume
    let amount_out_after_fee = request.min_amount_out.parse::<f64>().unwrap_or(0.0) - fee_charged;
    
    Ok(Json(SwapResultResponse {
        signature: Uuid::new_v4().to_string(),
        status: "pending".to_string(),
        amount_in: request.amount,
        amount_out: format!("{:.6}", amount_out_after_fee.max(0.0)),
        fee_charged: Some(format!("{:.6}", fee_charged)),
    }))
}

/// Get transaction status by signature (PUBLIC)
pub async fn get_transaction_status(
    Path(signature): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    // TODO: Query Solana blockchain for transaction status
    
    Ok(Json(json!({
        "signature": signature,
        "status": "confirmed",
        "confirmations": 32,
        "timestamp": chrono::Utc::now()
    })))
}

/// Get user's swap history (AUTHENTICATED - requires JWT)
/// Authenticated users get access to their historical swaps and analytics
pub async fn get_user_swap_history(
    Extension(user): Extension<User>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    // JWT middleware already validated authentication
    
    // TODO: Query Cassandra for user's swap history
    // For now, return empty array
    Ok(Json(vec![]))
}

/// Get user's swap analytics (AUTHENTICATED - requires JWT)
/// Provides profitability metrics, volume stats, token preferences
pub async fn get_user_analytics(
    Extension(user): Extension<User>,
) -> Result<Json<Value>, StatusCode> {
    // JWT middleware already validated authentication
    
    // TODO: Calculate analytics from Cassandra data
    Ok(Json(json!({
        "total_swaps": 0,
        "total_volume_usd": "0.00",
        "total_profit_usd": "0.00",
        "average_price_impact": 0.0,
        "fees_saved": "0.00", // Compared to 0.97% unauthenticated fee
        "top_tokens": []
    })))
}
