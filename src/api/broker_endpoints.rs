use crate::{
    brokers::{
        factory::{BrokerConfig, BrokerFactory},
        traits::BrokerType,
        traits::*,
    },
    security::auth::UserInfo,
    security::validation::validate_password,
};
use axum::{
    Extension,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::Json,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Serialize)]
pub struct SupportedBrokersResponse {
    pub brokers: Vec<BrokerInfo>,
}

#[derive(Debug, Serialize)]
pub struct BrokerInfo {
    pub slug: String,
    pub broker_type: BrokerType,
    pub name: String,
    pub supports_futures: bool,
    pub supports_leverage: bool,
    pub leverage_limits: Option<(u32, u32)>,
    pub required_fields: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct GetSymbolsQuery {
    pub broker_type: String,
    pub is_testnet: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct MarketDataQuery {
    pub broker_type: String,
    pub symbol: String,
    pub is_testnet: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct SetLeverageRequest {
    pub broker_type: String,
    pub symbol: String,
    pub leverage: u32,
    pub is_testnet: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct GetPositionsQuery {
    pub broker_type: String,
    pub is_testnet: Option<bool>,
}

/// Get list of supported brokers and their capabilities
pub async fn get_supported_brokers() -> Result<Json<SupportedBrokersResponse>, StatusCode> {
    let brokers = BrokerFactory::get_supported_brokers()
        .into_iter()
        .map(|broker_type| {
            let (name, slug, required_fields) = match &broker_type {
                BrokerType::BinanceSpot => (
                    "Binance Spot".to_string(),
                    "binance_spot".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::BinanceFutures => (
                    "Binance Futures".to_string(),
                    "binance_futures".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::Coinbase => (
                    "Coinbase Pro".to_string(),
                    "coinbase".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::Kraken => (
                    "Kraken".to_string(),
                    "kraken".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::KuCoin => (
                    "KuCoin".to_string(),
                    "kucoin".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::CoinEx => (
                    "CoinEx".to_string(),
                    "coinex".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::CoinW => (
                    "CoinW".to_string(),
                    "coinw".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::MEXC => (
                    "MEXC".to_string(),
                    "mexc".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::OKX => (
                    "OKX".to_string(),
                    "okx".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::PancakeSwap => {
                    ("PancakeSwap (legacy)".to_string(), "pancakeswap".to_string(), vec![])
                }
                BrokerType::SushiSwap => (
                    "SushiSwap (legacy)".to_string(),
                    "sushiswap".to_string(),
                    vec![],
                ),
                // The OnChain broker is the canonical user-funded path: users approve their tokens
                // to the chain's Swap.sol contract and the bot calls BatchSwap on their behalf.
                // Required field "chain" is enforced at bot creation (see trading_bots.rs / bot_form.rs).
                BrokerType::OnChain => (
                    "On-Chain (Polygon)".to_string(),
                    "onchain".to_string(),
                    vec!["chain".to_string()],
                ),
                BrokerType::Bybit => (
                    "Bybit".to_string(),
                    "bybit".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::Bitget => (
                    "Bitget (USDT-M perps)".to_string(),
                    "bitget".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::GmxV2 => (
                    "GMX V2 (on-chain perps)".to_string(),
                    "gmx_v2".to_string(),
                    vec!["wallet_address".to_string()],
                ),
                BrokerType::KrakenFutures => unreachable!("unsupported brokers must not be advertised"),
            };

            BrokerInfo {
                slug,
                broker_type: broker_type.clone(),
                name,
                supports_futures: BrokerFactory::supports_futures(&broker_type),
                supports_leverage: BrokerFactory::supports_leverage(&broker_type),
                leverage_limits: BrokerFactory::get_leverage_limits(&broker_type),
                required_fields,
            }
        })
        .collect();

    Ok(Json(SupportedBrokersResponse { brokers }))
}

#[derive(Debug, Deserialize)]
pub struct OnChainSymbolsQuery {
    pub chain: Option<String>,
}

/// Get available trading symbols for a broker
pub async fn get_broker_symbols(
    Query(query): Query<GetSymbolsQuery>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<String>>, StatusCode> {
    // Validate authentication

    // OnChain symbols are derived from the configured token registry for the requested chain.
    if query.broker_type.eq_ignore_ascii_case("onchain") {
        let chain = std::env::var("ONCHAIN_DEFAULT_CHAIN").unwrap_or_else(|_| "polygon".to_string());
        return list_onchain_symbols(&chain).map(Json);
    }

    // Parse broker type
    let broker_type: BrokerType = match query.broker_type.as_str() {
        "binance_spot" => BrokerType::BinanceSpot,
        "binance_futures" => BrokerType::BinanceFutures,
        "coinbase" => BrokerType::Coinbase,
        "kraken" => BrokerType::Kraken,
        "kucoin" => BrokerType::KuCoin,
        "coinex" => BrokerType::CoinEx,
        "coinw" => BrokerType::CoinW,
        "mexc" => BrokerType::MEXC,
        "okx" => BrokerType::OKX,
        "bybit" => BrokerType::Bybit,
        "pancakeswap" => BrokerType::PancakeSwap,
        "sushiswap" => BrokerType::SushiSwap,
        "gmx" | "gmx_v2" | "gmxv2" => BrokerType::GmxV2,
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    // Create broker config - for public data, we can use dummy credentials
    let config = BrokerConfig {
        broker_type,
        api_key: "dummy".to_string(),
        secret_key: "dummy".to_string(),
        passphrase: Some("dummy".to_string()),
        is_testnet: query.is_testnet.unwrap_or(false),
        onchain: None,
        gmx_chain_id: None,
    };

    let broker = match BrokerFactory::create_broker(config) {
        Ok(broker) => broker,
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    match broker.get_symbols().await {
        Ok(symbols) => Ok(Json(symbols)),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// Endpoint backing the bot-creation form's symbol picker for on-chain bots.
/// Returns every "BASE/QUOTE" combination derivable from the chain's configured token registry.
pub async fn get_onchain_symbols(
    Query(query): Query<OnChainSymbolsQuery>,
    Extension(_user): Extension<UserInfo>,
) -> Result<Json<Vec<String>>, StatusCode> {
    let chain = query
        .chain
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("polygon");
    list_onchain_symbols(chain).map(Json)
}

fn list_onchain_symbols(chain: &str) -> Result<Vec<String>, StatusCode> {
    let cfg = crate::web3::ChainOnChainConfig::load(chain).map_err(|err| {
        tracing::warn!("on-chain symbols unavailable for {chain}: {err}");
        StatusCode::SERVICE_UNAVAILABLE
    })?;
    let mut symbols = Vec::new();
    for base in &cfg.tokens {
        for quote in &cfg.tokens {
            if base.symbol.eq_ignore_ascii_case(&quote.symbol) {
                continue;
            }
            symbols.push(format!("{}/{}", base.symbol.to_uppercase(), quote.symbol.to_uppercase()));
        }
    }
    Ok(symbols)
}

/// Get current market data for a symbol
pub async fn get_market_data(
    Query(query): Query<MarketDataQuery>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<MarketData>, StatusCode> {
    let _ = user;

    let broker_type: BrokerType = match query.broker_type.as_str() {
        "binance_spot" => BrokerType::BinanceSpot,
        "binance_futures" => BrokerType::BinanceFutures,
        "coinbase" => BrokerType::Coinbase,
        "kraken" => BrokerType::Kraken,
        "kucoin" => BrokerType::KuCoin,
        "coinex" => BrokerType::CoinEx,
        "coinw" => BrokerType::CoinW,
        "mexc" => BrokerType::MEXC,
        "okx" => BrokerType::OKX,
        "bybit" => BrokerType::Bybit,
        "pancakeswap" => BrokerType::PancakeSwap,
        "sushiswap" => BrokerType::SushiSwap,
        "gmx" | "gmx_v2" | "gmxv2" => BrokerType::GmxV2,
        other => {
            tracing::warn!(broker_type = %other, "get_market_data: unsupported broker_type");
            return Err(StatusCode::BAD_REQUEST);
        }
    };

    // Create broker config - for public data, we can use dummy credentials
    let config = BrokerConfig {
        broker_type,
        api_key: "dummy".to_string(),
        secret_key: "dummy".to_string(),
        passphrase: Some("dummy".to_string()),
        is_testnet: query.is_testnet.unwrap_or(false),
        onchain: None,
        gmx_chain_id: None,
    };

    let broker = BrokerFactory::create_broker(config).map_err(|e| {
        tracing::error!(?broker_type, error = ?e, "get_market_data: BrokerFactory::create_broker failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let symbol = crate::brokers::canonical_broker_symbol(broker.get_type(), &query.symbol);
    broker.get_market_data(&symbol).await.map(Json).map_err(|e| {
        tracing::error!(?broker_type, %symbol, error = %e, "get_market_data: broker.get_market_data failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

/// Set leverage for a symbol (futures only)
pub async fn set_leverage(
    Extension(user): Extension<UserInfo>,
    Json(request): Json<SetLeverageRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    // Validate authentication

    // Parse broker type
    let broker_type: BrokerType = match request.broker_type.as_str() {
        "binance_futures" => BrokerType::BinanceFutures,
        "kraken_futures" => BrokerType::KrakenFutures,
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    // Check if broker supports leverage
    if !BrokerFactory::supports_leverage(&broker_type) {
        return Err(StatusCode::BAD_REQUEST);
    }

    // Validate leverage limits
    if let Some((min_leverage, max_leverage)) = BrokerFactory::get_leverage_limits(&broker_type) {
        if request.leverage < min_leverage || request.leverage > max_leverage {
            return Err(StatusCode::BAD_REQUEST);
        }
    }

    // TODO: Get actual credentials from user's bot configuration
    let config = BrokerConfig {
        broker_type,
        api_key: "user_api_key".to_string(), // Get from database
        secret_key: "user_secret_key".to_string(), // Get from database
        passphrase: None,
        is_testnet: request.is_testnet.unwrap_or(false),
        onchain: None,
        gmx_chain_id: None,
    };

    let broker = match BrokerFactory::create_broker(config) {
        Ok(broker) => broker,
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    match broker.set_leverage(&request.symbol, request.leverage).await {
        Ok(_) => Ok(Json(serde_json::json!({
            "success": true,
            "message": format!("Leverage set to {}x for {}", request.leverage, request.symbol)
        }))),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// Get current positions (futures only)
pub async fn get_positions(
    Query(query): Query<GetPositionsQuery>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<Position>>, StatusCode> {
    // Validate authentication

    // Parse broker type
    let broker_type: BrokerType = match query.broker_type.as_str() {
        "binance_futures" => BrokerType::BinanceFutures,
        "kraken_futures" => BrokerType::KrakenFutures,
        _ => return Err(StatusCode::BAD_REQUEST),
    };

    // TODO: Get actual credentials from user's bot configuration
    let config = BrokerConfig {
        broker_type,
        api_key: "user_api_key".to_string(), // Get from database
        secret_key: "user_secret_key".to_string(), // Get from database
        passphrase: None,
        is_testnet: query.is_testnet.unwrap_or(false),
        onchain: None,
        gmx_chain_id: None,
    };

    let broker = match BrokerFactory::create_broker(config) {
        Ok(broker) => broker,
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    match broker.get_positions().await {
        Ok(positions) => Ok(Json(positions)),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}
