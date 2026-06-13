use axum::{extract::State, http::StatusCode, response::Json};
use once_cell::sync::Lazy;
use reqwest::Client;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::str::FromStr;

use super::AppState;
use super::billing_tiers::{
    STARTER_PERFORMANCE_FEE_BPS, effective_performance_fee_percent_for_tier,
    effective_tiered_performance_summary,
};

/// Default fee surfaced by unauthenticated quote endpoints. Authenticated
/// callers get the bps for their actual tier via `performance_fee_bps_for_tier`.
pub const USER_PERFORMANCE_FEE_BPS: u16 = if crate::api::billing_tiers::PERFORMANCE_FEES_ENABLED {
    STARTER_PERFORMANCE_FEE_BPS
} else {
    0
};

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

#[derive(Debug, Serialize, Clone)]
pub struct PublicMarketPrice {
    pub symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub price: f64,
    pub current_price: f64,
    pub change_24h_percent: f64,
    pub volume_24h: f64,
    pub quote_volume_24h: f64,
    pub source: String,
    pub last_updated: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Deserialize)]
struct BinanceTicker24h {
    symbol: String,
    #[serde(rename = "lastPrice")]
    last_price: String,
    #[serde(rename = "priceChangePercent")]
    price_change_percent: String,
    volume: String,
    #[serde(rename = "quoteVolume")]
    quote_volume: String,
}

const PUBLIC_MARKET_SYMBOLS: &[&str] = &[
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT",
    "ADAUSDT",
    "DOGEUSDT",
    "AVAXUSDT",
    "DOTUSDT",
    "MATICUSDT",
];

static PUBLIC_MARKET_SYMBOLS_JSON: Lazy<String> =
    Lazy::new(|| serde_json::to_string(PUBLIC_MARKET_SYMBOLS).expect("static symbol list serializes"));

pub async fn get_fee_info() -> Json<FeeInfo> {
    let starter_pct = effective_performance_fee_percent_for_tier(0);
    Json(FeeInfo {
        fee_bps: USER_PERFORMANCE_FEE_BPS,
        fee_percent: starter_pct.to_string(),
        description: effective_tiered_performance_summary().to_string(),
        authenticated_users: effective_tiered_performance_summary().to_string(),
        unauthenticated_users: format!("Public starter access uses {starter_pct} performance billing."),
    })
}

pub async fn get_quick_quote(
    Json(request): Json<QuickSwapRequest>,
) -> Result<Json<QuickSwapQuote>, StatusCode> {
    let prices = fetch_reference_prices().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    let from_symbol = normalize_token_symbol(&request.from_token);
    let to_symbol = normalize_token_symbol(&request.to_token);
    let from_price_usd = prices
        .get(&from_symbol)
        .copied()
        .ok_or(StatusCode::BAD_REQUEST)?;
    let to_price_usd = prices
        .get(&to_symbol)
        .copied()
        .ok_or(StatusCode::BAD_REQUEST)?;
    let amount_in = Decimal::from_str(&request.amount).map_err(|_| StatusCode::BAD_REQUEST)?;
    if amount_in <= Decimal::ZERO {
        return Err(StatusCode::BAD_REQUEST);
    }

    let from_price_dec = Decimal::from_f64_retain(from_price_usd).ok_or(StatusCode::BAD_GATEWAY)?;
    let to_price_dec = Decimal::from_f64_retain(to_price_usd).ok_or(StatusCode::BAD_GATEWAY)?;
    if to_price_dec <= Decimal::ZERO {
        return Err(StatusCode::BAD_GATEWAY);
    }

    let gross_out = (amount_in * from_price_dec) / to_price_dec;
    let fee_bps = USER_PERFORMANCE_FEE_BPS;
    let fee_amount = gross_out * Decimal::from(fee_bps) / Decimal::from(10_000u32);
    let estimated_out = gross_out - fee_amount;
    let trade_notional_usd = amount_in * from_price_dec;
    let price_impact = estimate_public_price_impact(trade_notional_usd);
    let quote_id = uuid::Uuid::new_v4().to_string();

    Ok(Json(QuickSwapQuote {
        chain_type: request.chain_type,
        from_token: request.from_token,
        to_token: request.to_token,
        amount_in: amount_in.normalize().to_string(),
        estimated_out: estimated_out.round_dp(8).normalize().to_string(),
        fee_bps,
        fee_amount: fee_amount.round_dp(8).normalize().to_string(),
        price_impact,
        quote_id,
        expires_in_seconds: 60,
    }))
}

pub async fn get_supported_tokens(State(state): State<AppState>) -> Json<Value> {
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

pub async fn get_market_prices() -> Result<Json<Value>, StatusCode> {
    let markets = fetch_public_market_snapshots()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    Ok(Json(json!(markets)))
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
    // Literals parse infallibly; fall back to ZERO on the impossible-path instead of unwrapping.
    let gas_cost_usd = match request.chain_type.as_str() {
        "evm" => Decimal::from_str("5.00").unwrap_or(Decimal::ZERO),
        "solana" => Decimal::from_str("0.01").unwrap_or(Decimal::ZERO),
        _ => Decimal::ZERO,
    };

    Ok(Json(json!({
        "performance_fee": "0",
        "performance_fee_bps": USER_PERFORMANCE_FEE_BPS,
        "performance_fee_percent": effective_performance_fee_percent_for_tier(0),
        "estimated_gas_usd": gas_cost_usd.to_string(),
        "total_estimated_cost_usd": gas_cost_usd.to_string(),
        "breakdown": {
            "performance_fee_description": effective_tiered_performance_summary(),
            "gas_description": "Network gas fees (varies by congestion)"
        }
    })))
}

async fn fetch_public_market_snapshots() -> Result<Vec<PublicMarketPrice>, reqwest::Error> {
    let client = Client::new();
    let url = "https://api.binance.com/api/v3/ticker/24hr";
    let tickers = client
        .get(url)
        .query(&[("symbols", PUBLIC_MARKET_SYMBOLS_JSON.as_str())])
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<BinanceTicker24h>>()
        .await?;

    let now = chrono::Utc::now();
    Ok(tickers
        .into_iter()
        .filter_map(|ticker| {
            let symbol = ticker.symbol;
            let (base_asset, quote_asset) =
                split_symbol(symbol.as_str()).map(|(base, quote)| (base.to_string(), quote.to_string()))?;
            Some(PublicMarketPrice {
                symbol,
                base_asset,
                quote_asset,
                price: parse_f64(&ticker.last_price)?,
                current_price: parse_f64(&ticker.last_price)?,
                change_24h_percent: parse_f64(&ticker.price_change_percent)?,
                volume_24h: parse_f64(&ticker.volume)?,
                quote_volume_24h: parse_f64(&ticker.quote_volume)?,
                source: "binance_24hr_ticker".to_string(),
                last_updated: now,
            })
        })
        .collect())
}

async fn fetch_reference_prices() -> Result<std::collections::HashMap<String, f64>, reqwest::Error> {
    let snapshots = fetch_public_market_snapshots().await?;
    let mut prices = std::collections::HashMap::new();
    for stable in ["USDT", "USDC", "BUSD", "DAI"] {
        prices.insert(stable.to_string(), 1.0);
    }
    for snapshot in snapshots {
        if snapshot.quote_asset == "USDT" || snapshot.quote_asset == "USDC" {
            prices.insert(snapshot.base_asset.clone(), snapshot.price);
            if snapshot.base_asset == "BTC" {
                prices.insert("WBTC".to_string(), snapshot.price);
            }
            if snapshot.base_asset == "ETH" {
                prices.insert("WETH".to_string(), snapshot.price);
            }
            if snapshot.base_asset == "BNB" {
                prices.insert("WBNB".to_string(), snapshot.price);
            }
        }
    }
    Ok(prices)
}

fn normalize_token_symbol(token: &str) -> String {
    token.trim().to_ascii_uppercase()
}

fn estimate_public_price_impact(notional_usd: Decimal) -> f64 {
    let amount = notional_usd.to_f64().unwrap_or(0.0).abs();
    (amount / 1_000_000.0).clamp(0.0005, 0.05)
}

fn parse_f64(value: &str) -> Option<f64> {
    value.parse::<f64>().ok()
}

fn split_symbol(symbol: &str) -> Option<(&str, &str)> {
    for quote in ["USDT", "USDC", "BUSD", "BTC", "ETH"] {
        if let Some(base) = symbol.strip_suffix(quote) {
            return Some((base, quote));
        }
    }
    None
}
