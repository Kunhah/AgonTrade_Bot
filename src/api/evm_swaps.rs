use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;
use rust_decimal::Decimal;

use crate::api::AppState;
use crate::security::auth::UserInfo;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum EvmChain {
    Ethereum,
    Bsc,
    Polygon,
    Arbitrum,
    Optimism,
    Base,
    Avalanche,
}

impl EvmChain {
    pub fn chain_id(&self) -> u64 {
        match self {
            EvmChain::Ethereum => 1,
            EvmChain::Bsc => 56,
            EvmChain::Polygon => 137,
            EvmChain::Arbitrum => 42161,
            EvmChain::Optimism => 10,
            EvmChain::Base => 8453,
            EvmChain::Avalanche => 43114,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct EvmSwapQuoteRequest {
    pub chain: EvmChain,
    pub from_token: String,
    pub to_token: String,
    pub amount: String,
    pub slippage: Option<f64>,
    pub wallet_address: String,
}

#[derive(Debug, Serialize)]
pub struct EvmSwapQuoteResponse {
    pub chain: EvmChain,
    pub chain_id: u64,
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub amount_out: String,
    pub price_impact: f64,
    pub route: Vec<RouteStep>,
    pub fee_bps: u16,
    pub fee_amount: String,
    pub gas_estimate: String,
    pub quote_id: String,
    pub expires_at: i64,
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
pub struct EvmExecuteSwapRequest {
    pub quote_id: String,
    pub chain: EvmChain,
    pub amount_in: String,
    pub signed_transaction: Option<String>,
    pub wallet_address: String,
}

#[derive(Debug, Serialize)]
pub struct EvmSwapResultResponse {
    pub tx_hash: String,
    pub chain: EvmChain,
    pub chain_id: u64,
    pub status: String,
    pub amount_in: String,
    pub amount_out: String,
    pub fee_charged: String,
    pub gas_used: String,
}

#[derive(Debug, Deserialize)]
pub struct BuildTxRequest {
    pub quote_id: String,
    pub chain: EvmChain,
    pub wallet_address: String,
    pub amount_in: String,
}

#[derive(Debug, Serialize)]
pub struct BuildTxResponse {
    pub to: String,
    pub data: String,
    pub value: String,
    pub gas_limit: String,
    pub chain_id: u64,
    pub fee_bps: u16,
    pub fee_amount: String,
}

pub const PLATFORM_FEE_BPS: u16 = 97;

pub async fn get_swap_quote(
    Json(request): Json<EvmSwapQuoteRequest>,
) -> Result<Json<EvmSwapQuoteResponse>, StatusCode> {
    let fee_bps = PLATFORM_FEE_BPS;
    let quote_id = Uuid::new_v4().to_string();
    let expires_at = chrono::Utc::now().timestamp() + 60;
    
    let amount_in: Decimal = request.amount.parse().unwrap_or(Decimal::ZERO);
    let fee_amount = (amount_in * Decimal::from(fee_bps)) / Decimal::from(10000);
    
    let route = vec![
        RouteStep {
            dex: "Uniswap V3".to_string(),
            pool: format!("{}-{}", request.from_token, request.to_token),
            token_in: request.from_token.clone(),
            token_out: request.to_token.clone(),
            percentage: 100,
        }
    ];
    
    Ok(Json(EvmSwapQuoteResponse {
        chain: request.chain,
        chain_id: request.chain.chain_id(),
        from_token: request.from_token,
        to_token: request.to_token,
        amount_in: request.amount,
        amount_out: "0".to_string(),
        price_impact: 0.0,
        route,
        fee_bps,
        fee_amount: fee_amount.to_string(),
        gas_estimate: "150000".to_string(),
        quote_id,
        expires_at,
    }))
}

pub async fn build_transaction(
    Json(request): Json<BuildTxRequest>,
) -> Result<Json<BuildTxResponse>, StatusCode> {
    let amount_in: Decimal = request.amount_in.parse().unwrap_or(Decimal::ZERO);
    let fee_amount = (amount_in * Decimal::from(PLATFORM_FEE_BPS)) / Decimal::from(10000);
    
    Ok(Json(BuildTxResponse {
        to: "0x...SwapLib".to_string(),
        data: "0x...".to_string(),
        value: request.amount_in,
        gas_limit: "200000".to_string(),
        chain_id: request.chain.chain_id(),
        fee_bps: PLATFORM_FEE_BPS,
        fee_amount: fee_amount.to_string(),
    }))
}

pub async fn execute_swap(
    Json(request): Json<EvmExecuteSwapRequest>,
) -> Result<Json<EvmSwapResultResponse>, StatusCode> {
    let amount_in: Decimal = request.amount_in.parse().unwrap_or(Decimal::ZERO);
    let fee_charged = (amount_in * Decimal::from(PLATFORM_FEE_BPS)) / Decimal::from(10000);
    let amount_out_before_fee = amount_in;
    let amount_out = amount_out_before_fee - fee_charged;
    
    Ok(Json(EvmSwapResultResponse {
        tx_hash: format!("0x{}", Uuid::new_v4().to_string().replace("-", "")),
        chain: request.chain,
        chain_id: request.chain.chain_id(),
        status: "pending".to_string(),
        amount_in: request.amount_in,
        amount_out: amount_out.to_string(),
        fee_charged: fee_charged.to_string(),
        gas_used: "0".to_string(),
    }))
}

pub async fn get_transaction_status(
    Path((chain, tx_hash)): Path<(String, String)>,
) -> Result<Json<Value>, StatusCode> {
    let chain_enum: EvmChain = match chain.to_lowercase().as_str() {
        "ethereum" | "eth" => EvmChain::Ethereum,
        "bsc" | "bnb" => EvmChain::Bsc,
        "polygon" | "matic" => EvmChain::Polygon,
        "arbitrum" | "arb" => EvmChain::Arbitrum,
        "optimism" | "op" => EvmChain::Optimism,
        "base" => EvmChain::Base,
        "avalanche" | "avax" => EvmChain::Avalanche,
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    
    Ok(Json(json!({
        "tx_hash": tx_hash,
        "chain": chain_enum,
        "chain_id": chain_enum.chain_id(),
        "status": "confirmed",
        "confirmations": 12,
        "timestamp": chrono::Utc::now()
    })))
}

pub async fn get_supported_chains() -> Json<Value> {
    Json(json!({
        "chains": [
            { "name": "Ethereum", "chain_id": 1, "symbol": "ETH" },
            { "name": "BSC", "chain_id": 56, "symbol": "BNB" },
            { "name": "Polygon", "chain_id": 137, "symbol": "MATIC" },
            { "name": "Arbitrum", "chain_id": 42161, "symbol": "ETH" },
            { "name": "Optimism", "chain_id": 10, "symbol": "ETH" },
            { "name": "Base", "chain_id": 8453, "symbol": "ETH" },
            { "name": "Avalanche", "chain_id": 43114, "symbol": "AVAX" }
        ],
        "fee_bps": PLATFORM_FEE_BPS,
        "fee_description": "0.97% of transaction value collected on-chain"
    }))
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
          AND (route LIKE '/api/evm/%' OR route LIKE '/api/products/dex/evm/%')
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
          AND (route LIKE '/api/evm/%' OR route LIKE '/api/products/dex/evm/%')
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
        "chains_used": [],
        "favorite_dex": null,
        "total_fees_paid": "0.00"
    })))
}
