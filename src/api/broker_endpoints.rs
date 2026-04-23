use crate::{
    brokers::{
        factory::{BrokerConfig, BrokerFactory},
        traits::BrokerType,
        traits::*,
    },
    models::user::User,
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
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::CoinEx => (
                    "CoinEx".to_string(),
                    "coinex".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::PancakeSwap => {
                    ("PancakeSwap".to_string(), "pancakeswap".to_string(), vec![])
                }
                BrokerType::SushiSwap => ("SushiSwap".to_string(), "sushiswap".to_string(), vec![]),
                BrokerType::KrakenFutures | BrokerType::OnChain => unreachable!("unsupported brokers must not be advertised"),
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

/// Get available trading symbols for a broker
pub async fn get_broker_symbols(
    Query(query): Query<GetSymbolsQuery>,
    Extension(user): Extension<User>,
) -> Result<Json<Vec<String>>, StatusCode> {
    // Validate authentication

    // Parse broker type
    let broker_type: BrokerType = match query.broker_type.as_str() {
        "binance_spot" => BrokerType::BinanceSpot,
        "binance_futures" => BrokerType::BinanceFutures,
        "coinbase" => BrokerType::Coinbase,
        "kraken" => BrokerType::Kraken,
        "kucoin" => BrokerType::KuCoin,
        "coinex" => BrokerType::CoinEx,
        "pancakeswap" => BrokerType::PancakeSwap,
        "sushiswap" => BrokerType::SushiSwap,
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

/// Get current market data for a symbol
pub async fn get_market_data(
    Query(query): Query<MarketDataQuery>,
    Extension(user): Extension<User>,
) -> Result<Json<MarketData>, StatusCode> {
    // Validate authentication

    // Parse broker type
    let broker_type: BrokerType = match query.broker_type.as_str() {
        "binance_spot" => BrokerType::BinanceSpot,
        "binance_futures" => BrokerType::BinanceFutures,
        "coinbase" => BrokerType::Coinbase,
        "kraken" => BrokerType::Kraken,
        "kucoin" => BrokerType::KuCoin,
        "coinex" => BrokerType::CoinEx,
        "pancakeswap" => BrokerType::PancakeSwap,
        "sushiswap" => BrokerType::SushiSwap,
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
    };

    let broker = match BrokerFactory::create_broker(config) {
        Ok(broker) => broker,
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    match broker.get_market_data(&query.symbol).await {
        Ok(data) => Ok(Json(data)),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// Set leverage for a symbol (futures only)
pub async fn set_leverage(
    Extension(user): Extension<User>,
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
    Extension(user): Extension<User>,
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
