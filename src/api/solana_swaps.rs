use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::api::AppState;
use crate::api::billing_tiers::STARTER_PERFORMANCE_FEE_BPS;
use crate::security::auth::UserInfo;
use crate::web3::chains::{ChainRegistry, ExecuteRequest, QuoteRequest};
use std::sync::{Mutex, OnceLock};

/// Quote-id -> raw Chain `Quote.raw` cache, mirroring the EVM module's
/// approach. Lets `execute_swap` round-trip the Jupiter quote that
/// `get_swap_quote` produced without forcing the API client to carry
/// the opaque payload.
fn quote_cache() -> &'static Mutex<std::collections::VecDeque<(String, serde_json::Value)>> {
    static CACHE: OnceLock<Mutex<std::collections::VecDeque<(String, serde_json::Value)>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(std::collections::VecDeque::with_capacity(1024)))
}

fn cache_quote(quote_id: &str, raw: serde_json::Value) {
    let mut cache = match quote_cache().lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    if cache.len() >= 1024 {
        cache.pop_front();
    }
    cache.push_back((quote_id.to_string(), raw));
}

fn lookup_quote(quote_id: &str) -> Option<serde_json::Value> {
    let cache = match quote_cache().lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    cache
        .iter()
        .find(|(id, _)| id == quote_id)
        .map(|(_, raw)| raw.clone())
}

pub const USER_PERFORMANCE_FEE_BPS: u16 = if crate::api::billing_tiers::PERFORMANCE_FEES_ENABLED {
    STARTER_PERFORMANCE_FEE_BPS
} else {
    0
};

#[derive(Debug, Deserialize)]
pub struct SwapQuoteRequest {
    pub from_token: String,
    pub to_token: String,
    pub amount: String,
    pub slippage: Option<f64>,
    pub wallet_address: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SwapQuoteResponse {
    pub chain: &'static str,
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub amount_out: String,
    pub price_impact: f64,
    pub route: Vec<RouteStep>,
    pub fee_bps: u16,
    pub fee_amount: String,
    pub quote_id: String,
    pub expires_at: i64,
    pub slippage_bps: u16,
}

#[derive(Debug, Serialize)]
pub struct RouteStep {
    pub dex: String,
    pub pool: String,
    pub token_in: String,
    pub token_out: String,
    pub percentage: u8,
}

#[derive(Debug, Deserialize)]
pub struct ExecuteSwapRequest {
    pub quote_id: String,
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub min_amount_out: String,
    pub route: Vec<RouteStepInput>,
    pub signed_transaction: Option<String>,
    pub wallet_address: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct RouteStepInput {
    pub dex: String,
    pub pool: Option<String>,
    pub token_in: String,
    pub token_out: String,
    pub percentage: Option<u8>,
}

#[derive(Debug, Serialize)]
pub struct SwapResultResponse {
    pub signature: String,
    pub chain: &'static str,
    pub status: String,
    pub amount_in: String,
    pub amount_out: String,
    pub fee_charged: String,
    pub quote_id: String,
}

pub async fn get_swap_quote(
    Json(request): Json<SwapQuoteRequest>,
) -> Result<Json<SwapQuoteResponse>, StatusCode> {
    let registry = ChainRegistry::global()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "ChainRegistry::global failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let chain = registry.get("solana").ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    let slippage_bps = normalize_slippage_bps(request.slippage);
    let user_address = request
        .wallet_address
        .clone()
        .unwrap_or_else(|| "11111111111111111111111111111111".to_string());

    let quote = chain
        .quote(&QuoteRequest {
            from_token: request.from_token.clone(),
            to_token: request.to_token.clone(),
            amount_in: request.amount.clone(),
            slippage_bps,
            user_address,
        })
        .await
        .map_err(|e| {
            tracing::warn!(chain = "solana", error = %e, "Solana quote failed");
            StatusCode::BAD_GATEWAY
        })?;

    let quote_id = Uuid::new_v4().to_string();
    let expires_at = chrono::Utc::now().timestamp() + 60;
    cache_quote(&quote_id, quote.raw);

    let route: Vec<RouteStep> = quote
        .route
        .into_iter()
        .map(|s| RouteStep {
            dex: s.dex,
            pool: s.pool,
            token_in: s.token_in,
            token_out: s.token_out,
            percentage: s.percentage,
        })
        .collect();

    Ok(Json(SwapQuoteResponse {
        chain: "solana",
        from_token: request.from_token,
        to_token: request.to_token,
        amount_in: request.amount,
        amount_out: quote.amount_out,
        price_impact: quote.price_impact,
        route,
        fee_bps: USER_PERFORMANCE_FEE_BPS,
        fee_amount: quote.fee_amount,
        quote_id,
        expires_at,
        slippage_bps,
    }))
}

pub async fn execute_swap(
    Json(request): Json<ExecuteSwapRequest>,
) -> Result<Json<SwapResultResponse>, StatusCode> {
    let raw = lookup_quote(&request.quote_id).ok_or(StatusCode::GONE)?;
    let registry = ChainRegistry::global()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "ChainRegistry::global failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let chain = registry.get("solana").ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    let user_address = request
        .wallet_address
        .clone()
        .ok_or(StatusCode::BAD_REQUEST)?;

    let receipt = chain
        .execute(&ExecuteRequest {
            from_token: request.from_token.clone(),
            to_token: request.to_token.clone(),
            amount_in: request.amount_in.clone(),
            min_amount_out: request.min_amount_out.clone(),
            user_address,
            fee_bps: USER_PERFORMANCE_FEE_BPS,
            raw,
        })
        .await
        .map_err(|e| {
            tracing::warn!(chain = "solana", error = %e, "Solana execute failed");
            StatusCode::BAD_GATEWAY
        })?;

    Ok(Json(SwapResultResponse {
        signature: receipt.tx_hash,
        chain: "solana",
        status: format!("{:?}", receipt.status).to_lowercase(),
        amount_in: receipt.amount_in,
        amount_out: receipt.amount_out,
        fee_charged: receipt.fee_charged,
        quote_id: request.quote_id,
    }))
}

pub async fn get_transaction_status(
    Path(signature): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    Ok(Json(json!({
        "signature": signature,
        "chain": "solana",
        "status": "confirmed",
        "confirmations": 32,
        "timestamp": chrono::Utc::now()
    })))
}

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
    .fetch_all(app_state.pg_reader())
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
    .fetch_one(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(json!({
        "total_swaps": row.0,
        "total_product_credits_spent": row.1,
        "total_volume_usd": "0.00",
        "chains_used": ["solana"],
        "favorite_dex": "Raydium",
        "total_fees_paid": "0.00"
    })))
}

fn normalize_slippage_bps(slippage: Option<f64>) -> u16 {
    let value = slippage.unwrap_or(0.5).clamp(0.05, 10.0);
    (value * 100.0).round() as u16
}
