use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::api::AppState;
use crate::api::billing_tiers::{
    STARTER_PERFORMANCE_FEE_BPS, effective_performance_fee_percent_for_tier,
    effective_tiered_performance_summary,
};
use crate::security::auth::UserInfo;
use crate::web3::chains::{ChainRegistry, ExecuteRequest, QuoteRequest};
use std::sync::{Mutex, OnceLock};

/// In-memory cache of `quote_id -> (chain, raw)` so `execute_swap` can
/// round-trip the original Chain `Quote.raw` without the API client having
/// to hold it. Quotes are bounded (60-second TTL is enforced by the
/// `expires_at` field clients see), so a small map is sufficient. Lifetime
/// management: oldest entries get pruned when we see > 1024 cached.
fn quote_cache() -> &'static Mutex<std::collections::VecDeque<(String, String, serde_json::Value)>> {
    static CACHE: OnceLock<Mutex<std::collections::VecDeque<(String, String, serde_json::Value)>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(std::collections::VecDeque::with_capacity(1024)))
}

fn cache_quote(quote_id: &str, chain: &str, raw: serde_json::Value) {
    let mut cache = match quote_cache().lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    if cache.len() >= 1024 {
        cache.pop_front();
    }
    cache.push_back((quote_id.to_string(), chain.to_string(), raw));
}

fn lookup_quote(quote_id: &str) -> Option<(String, serde_json::Value)> {
    let cache = match quote_cache().lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    cache
        .iter()
        .find(|(id, _, _)| id == quote_id)
        .map(|(_, chain, raw)| (chain.clone(), raw.clone()))
}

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
    /// Deprecated, kept for back-compat. Prefer `broadcast_tx_hash` when the
    /// user's wallet broadcasts the tx itself (the non-custodial path).
    pub signed_transaction: Option<String>,
    /// Tx hash returned by the user's browser wallet after it signed and
    /// broadcast via `eth_sendTransaction`. When present, the server skips
    /// its own signer and just polls/records the tx for billing.
    #[serde(default)]
    pub broadcast_tx_hash: Option<String>,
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

/// Default fee surfaced by unauthenticated quote endpoints. Authenticated
/// callers get the bps for their actual tier via `performance_fee_bps_for_tier`.
pub const USER_PERFORMANCE_FEE_BPS: u16 = if crate::api::billing_tiers::PERFORMANCE_FEES_ENABLED {
    STARTER_PERFORMANCE_FEE_BPS
} else {
    0
};

/// Map an `EvmChain` enum to the lowercase chain name `ChainRegistry` is
/// keyed by.
fn chain_to_registry_name(chain: &EvmChain) -> &'static str {
    match chain {
        EvmChain::Ethereum => "ethereum",
        EvmChain::Bsc => "bsc",
        EvmChain::Polygon => "polygon",
        EvmChain::Arbitrum => "arbitrum",
        EvmChain::Optimism => "optimism",
        EvmChain::Base => "base",
        EvmChain::Avalanche => "avalanche",
    }
}

pub async fn get_swap_quote(
    Json(request): Json<EvmSwapQuoteRequest>,
) -> Result<Json<EvmSwapQuoteResponse>, StatusCode> {
    let chain_name = chain_to_registry_name(&request.chain);
    let registry = ChainRegistry::global()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "ChainRegistry::global failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let chain = registry
        .get(chain_name)
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    let slippage_bps = request
        .slippage
        .map(|p| (p * 100.0).round().clamp(1.0, 9_999.0) as u16)
        .unwrap_or(50); // 0.5% default

    let chain_quote = chain
        .quote(&QuoteRequest {
            from_token: request.from_token.clone(),
            to_token: request.to_token.clone(),
            amount_in: request.amount.clone(),
            slippage_bps,
            user_address: request.wallet_address.clone(),
        })
        .await
        .map_err(|e| {
            tracing::warn!(chain = chain_name, error = %e, "EVM quote failed");
            StatusCode::BAD_GATEWAY
        })?;

    let quote_id = Uuid::new_v4().to_string();
    let expires_at = chrono::Utc::now().timestamp() + 60;
    cache_quote(&quote_id, chain_name, chain_quote.raw);

    let route: Vec<RouteStep> = chain_quote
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

    Ok(Json(EvmSwapQuoteResponse {
        chain: request.chain,
        chain_id: request.chain.chain_id(),
        from_token: request.from_token,
        to_token: request.to_token,
        amount_in: request.amount,
        amount_out: chain_quote.amount_out,
        price_impact: chain_quote.price_impact,
        route,
        fee_bps: USER_PERFORMANCE_FEE_BPS,
        fee_amount: chain_quote.fee_amount,
        gas_estimate: "200000".to_string(),
        quote_id,
        expires_at,
    }))
}

#[derive(Debug, Deserialize)]
pub struct BuildApproveTxRequest {
    pub chain: EvmChain,
    pub token: String,
    /// Decimal amount in base units, or "max" for `U256::MAX`. Defaults
    /// to "max" so the user only has to approve once per token.
    #[serde(default)]
    pub amount: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct UnsignedTxResponse {
    pub to: String,
    pub data: String,
    pub value: String,
    pub gas_limit: String,
    pub chain_id: u64,
}

pub async fn build_approve_transaction(
    Json(request): Json<BuildApproveTxRequest>,
) -> Result<Json<UnsignedTxResponse>, StatusCode> {
    let chain_name = chain_to_registry_name(&request.chain);
    let registry = ChainRegistry::global().await.map_err(|e| {
        tracing::error!(error = %e, "ChainRegistry::global failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let chain = registry.get(chain_name).ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    let amount = request.amount.unwrap_or_else(|| "max".to_string());
    let unsigned = chain.build_approve_tx(&request.token, &amount).await.map_err(|e| {
        tracing::warn!(chain = chain_name, error = %e, "build_approve_tx failed");
        StatusCode::BAD_REQUEST
    })?;

    Ok(Json(UnsignedTxResponse {
        to: unsigned.to,
        data: unsigned.data,
        value: unsigned.value,
        gas_limit: unsigned.gas_limit,
        chain_id: unsigned.chain_id,
    }))
}

pub async fn get_token_allowance(
    Path((chain, token, owner)): Path<(String, String, String)>,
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
    let chain_name = chain_to_registry_name(&chain_enum);
    let registry = ChainRegistry::global().await.map_err(|e| {
        tracing::error!(error = %e, "ChainRegistry::global failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let chain_ref = registry.get(chain_name).ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    let allowance = chain_ref.allowance(&token, &owner).await.map_err(|e| {
        tracing::warn!(chain = chain_name, error = %e, "allowance lookup failed");
        StatusCode::BAD_GATEWAY
    })?;

    Ok(Json(json!({
        "chain": chain_name,
        "chain_id": chain_enum.chain_id(),
        "token": token,
        "owner": owner,
        "allowance": allowance,
    })))
}

pub async fn build_transaction(
    Json(request): Json<BuildTxRequest>,
) -> Result<Json<BuildTxResponse>, StatusCode> {
    let chain_name = chain_to_registry_name(&request.chain);
    let (cached_chain, raw) = lookup_quote(&request.quote_id).ok_or(StatusCode::GONE)?;
    if cached_chain != chain_name {
        return Err(StatusCode::BAD_REQUEST);
    }

    let registry = ChainRegistry::global().await.map_err(|e| {
        tracing::error!(error = %e, "ChainRegistry::global failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let chain = registry.get(chain_name).ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    let unsigned = chain
        .build_unsigned_tx(&ExecuteRequest {
            from_token: String::new(),
            to_token: String::new(),
            amount_in: request.amount_in.clone(),
            min_amount_out: "0".to_string(),
            user_address: request.wallet_address.clone(),
            fee_bps: USER_PERFORMANCE_FEE_BPS,
            raw,
        })
        .await
        .map_err(|e| {
            tracing::warn!(chain = chain_name, error = %e, "EVM build_unsigned_tx failed");
            StatusCode::BAD_GATEWAY
        })?;

    Ok(Json(BuildTxResponse {
        to: unsigned.to,
        data: unsigned.data,
        value: unsigned.value,
        gas_limit: unsigned.gas_limit,
        chain_id: unsigned.chain_id,
        fee_bps: USER_PERFORMANCE_FEE_BPS,
        // The protocol fee is taken on-chain from post-swap output, so we
        // don't know the exact figure until the tx confirms. Surface 0
        // here and let the receipt path report the realised fee.
        fee_amount: "0".to_string(),
    }))
}

pub async fn execute_swap(
    Json(request): Json<EvmExecuteSwapRequest>,
) -> Result<Json<EvmSwapResultResponse>, StatusCode> {
    let chain_name = chain_to_registry_name(&request.chain);
    let (cached_chain, raw) =
        lookup_quote(&request.quote_id).ok_or(StatusCode::GONE)?; // 410 = quote expired/unknown
    if cached_chain != chain_name {
        return Err(StatusCode::BAD_REQUEST);
    }

    let registry = ChainRegistry::global()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "ChainRegistry::global failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let chain = registry
        .get(chain_name)
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    // Wallet-broadcast path: user signed and submitted in their own
    // browser wallet; we just poll for the receipt and record for
    // billing. No server-side signer involved.
    let receipt = if let Some(tx_hash) = request.broadcast_tx_hash.as_deref() {
        let _ = raw; // tracking doesn't need raw; only the hash
        chain
            .track_broadcast(tx_hash, &request.amount_in)
            .await
            .map_err(|e| {
                tracing::warn!(chain = chain_name, error = %e, "EVM track_broadcast failed");
                StatusCode::BAD_GATEWAY
            })?
    } else {
        chain
            .execute(&ExecuteRequest {
                from_token: String::new(),
                to_token: String::new(),
                amount_in: request.amount_in.clone(),
                min_amount_out: "0".to_string(),
                user_address: request.wallet_address.clone(),
                // Unauthenticated callers get the Starter rate as a default;
                // authenticated trade flows resolve the user's tier and call
                // ChainRegistry directly with the matched bps.
                fee_bps: USER_PERFORMANCE_FEE_BPS,
                raw,
            })
            .await
            .map_err(|e| {
                tracing::warn!(chain = chain_name, error = %e, "EVM execute failed");
                StatusCode::BAD_GATEWAY
            })?
    };

    Ok(Json(EvmSwapResultResponse {
        tx_hash: receipt.tx_hash,
        chain: request.chain,
        chain_id: request.chain.chain_id(),
        status: format!("{:?}", receipt.status).to_lowercase(),
        amount_in: receipt.amount_in,
        amount_out: receipt.amount_out,
        fee_charged: receipt.fee_charged,
        gas_used: receipt.gas_used,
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
    let chain_name = chain_to_registry_name(&chain_enum);

    let registry = ChainRegistry::global().await.map_err(|e| {
        tracing::error!(error = %e, "ChainRegistry::global failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let chain_ref = registry.get(chain_name).ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    // track_broadcast returns Pending until the tx is mined; this
    // route is safe to poll from a browser (no billing side effects,
    // no auth required). Errors looking up the receipt collapse to
    // "pending" rather than a 4xx because the most common cause is
    // "tx broadcast but not yet propagated to our RPC".
    let receipt = chain_ref.track_broadcast(&tx_hash, "0").await;
    let (status, gas_used) = match receipt {
        Ok(r) => (
            format!("{:?}", r.status).to_lowercase(),
            r.gas_used,
        ),
        Err(_) => ("pending".to_string(), "0".to_string()),
    };

    Ok(Json(json!({
        "tx_hash": tx_hash,
        "chain": chain_enum,
        "chain_id": chain_enum.chain_id(),
        "status": status,
        "gas_used": gas_used,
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
        "user_performance_fee_bps": USER_PERFORMANCE_FEE_BPS,
        "user_performance_fee_percent": effective_performance_fee_percent_for_tier(0),
        "fee_description": effective_tiered_performance_summary(),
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
          AND (route LIKE '/api/evm/%' OR route LIKE '/api/products/dex/evm/%')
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
        "chains_used": [],
        "favorite_dex": null,
        "total_fees_paid": "0.00"
    })))
}
