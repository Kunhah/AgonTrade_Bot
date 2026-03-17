use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::UserInfo;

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
    pub fee_bps: u16, // Starter-tier base performance fee in bps (11.9%)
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
/// Uses a performance-fee model settled on-chain.
pub async fn get_swap_quote(
    Json(request): Json<SwapQuoteRequest>,
) -> Result<Json<SwapQuoteResponse>, StatusCode> {
    // TODO: Integrate with actual Solana swap aggregator (Jupiter, etc.)
    // For now, return a mock quote

    let fee_bps = 1190; // 11.9% starter-tier base performance fee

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
/// Performance fee is settled on-chain by the Solana program (see Swap.rs)
pub async fn execute_swap(
    Json(request): Json<ExecuteSwapRequest>,
) -> Result<Json<SwapResultResponse>, StatusCode> {
    Ok(Json(SwapResultResponse {
        signature: Uuid::new_v4().to_string(),
        status: "pending".to_string(),
        amount_in: request.amount,
        amount_out: request.min_amount_out,
        fee_charged: None,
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
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Value>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows = sqlx::query_as::<_, (Uuid, String, String, i32, chrono::DateTime<chrono::Utc>)>(
        r#"
        SELECT usage_id, product_id, route, credits_spent, created_at
        FROM api_product_usage
        WHERE user_id = $1
          AND (route LIKE '/api/solana/%' OR route LIKE '/api/products/dex/solana/%')
        ORDER BY created_at DESC
        LIMIT 200
        "#,
    )
    .bind(user_id)
    .fetch_all(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let payload = rows
        .into_iter()
        .map(|(usage_id, product_id, route, credits_spent, created_at)| {
            json!({
                "usage_id": usage_id,
                "product_id": product_id,
                "route": route,
                "credits_spent": credits_spent,
                "timestamp": created_at,
            })
        })
        .collect();

    Ok(Json(payload))
}

/// Get user's swap analytics (AUTHENTICATED - requires JWT)
/// Provides profitability metrics, volume stats, token preferences
pub async fn get_user_analytics(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let row = sqlx::query_as::<_, (i64, i64)>(
        r#"
        SELECT COUNT(*)::BIGINT AS total_swaps, COALESCE(SUM(credits_spent), 0)::BIGINT AS total_credits
        FROM api_product_usage
        WHERE user_id = $1
          AND (route LIKE '/api/solana/%' OR route LIKE '/api/products/dex/solana/%')
        "#,
    )
    .bind(user_id)
    .fetch_one(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({
        "total_swaps": row.0,
        "total_product_credits_spent": row.1,
        "total_volume_usd": "0.00",
        "total_profit_usd": "0.00",
        "average_price_impact": 0.0,
        "fees_saved": "0.00",
        "top_tokens": []
    })))
}
