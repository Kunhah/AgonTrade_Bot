use crate::{
    brokers::{
        factory::{BrokerConfig, BrokerFactory},
        traits::BrokerType,
        traits::*,
    },
    security::auth::UserInfo,
    security::validation::validate_password,
    security::vault::VaultService,
};
use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::Json,
    Extension,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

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
    /// Vault credential to authenticate the leverage change against. Optional:
    /// when omitted we resolve the caller's single active credential for the
    /// venue (ambiguous or missing -> error; never a dummy key).
    pub credential_id: Option<Uuid>,
    pub is_testnet: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct GetPositionsQuery {
    pub broker_type: String,
    /// Vault credential whose account positions to read. Optional: when omitted
    /// we resolve the caller's single active credential for the venue.
    pub credential_id: Option<Uuid>,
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
                BrokerType::PancakeSwap => (
                    "PancakeSwap (legacy)".to_string(),
                    "pancakeswap".to_string(),
                    vec![],
                ),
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
                BrokerType::BloFin => (
                    "BloFin (USDT-M perps)".to_string(),
                    "blofin".to_string(),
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
                // Wallet-native: the user signs one agent approval in their
                // wallet; there is no key to paste.
                BrokerType::Hyperliquid => (
                    "Hyperliquid (on-chain perps)".to_string(),
                    "hyperliquid".to_string(),
                    vec!["wallet_address".to_string()],
                ),
                BrokerType::Pacifica => (
                    "Solana Perps (on-chain perps)".to_string(),
                    "pacifica".to_string(),
                    vec!["wallet_address".to_string()],
                ),
                BrokerType::KrakenFutures => {
                    unreachable!("unsupported brokers must not be advertised")
                }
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
        let chain =
            std::env::var("ONCHAIN_DEFAULT_CHAIN").unwrap_or_else(|_| "polygon".to_string());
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
        "hyperliquid" => BrokerType::Hyperliquid,
        "pacifica" | "solana_perps" => BrokerType::Pacifica,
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
            symbols.push(format!(
                "{}/{}",
                base.symbol.to_uppercase(),
                quote.symbol.to_uppercase()
            ));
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
        "hyperliquid" => BrokerType::Hyperliquid,
        "pacifica" | "solana_perps" => BrokerType::Pacifica,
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

/// Load a user's stored vault credential and build an authenticated
/// `BrokerConfig` for `broker_type`. Fails closed: an unparseable user id, a
/// credential that isn't the caller's, or one filed under a different venue all
/// return an error rather than falling back to dummy keys.
async fn authenticated_broker_config(
    user: &UserInfo,
    broker_type: BrokerType,
    broker_slug: &str,
    credential_id: Option<Uuid>,
) -> Result<BrokerConfig, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let vault = VaultService::new();

    let credential_id = match credential_id {
        // Confirm an explicit credential belongs to this user and is filed under
        // the venue we're about to route to, before any secret is decrypted.
        Some(id) => {
            let filed_broker = vault
                .credential_broker(user_id, None, id)
                .await
                .map_err(|_| StatusCode::NOT_FOUND)?;
            if !filed_broker.eq_ignore_ascii_case(broker_slug) {
                tracing::warn!(
                    user = %user_id,
                    credential = %id,
                    filed = %filed_broker,
                    requested = %broker_slug,
                    "authenticated_broker_config: credential venue mismatch -> 400"
                );
                return Err(StatusCode::BAD_REQUEST);
            }
            id
        }
        // No credential specified: resolve the caller's single active credential
        // for this venue. Zero -> 404, more than one -> 400 (must disambiguate).
        None => {
            let mut matches = vault
                .list_credentials(user_id, None)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                .into_iter()
                .filter(|(_, broker, _, is_active)| {
                    *is_active && broker.eq_ignore_ascii_case(broker_slug)
                })
                .map(|(id, _, _, _)| id);
            let first = matches.next().ok_or(StatusCode::NOT_FOUND)?;
            if matches.next().is_some() {
                tracing::warn!(
                    user = %user_id,
                    venue = %broker_slug,
                    "authenticated_broker_config: multiple credentials for venue, credential_id required -> 400"
                );
                return Err(StatusCode::BAD_REQUEST);
            }
            first
        }
    };

    let creds = vault
        .load_credentials(user_id, None, credential_id, Some(user_id))
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, credential = %credential_id, error = %e, "authenticated_broker_config: load_credentials failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(BrokerConfig {
        broker_type,
        api_key: creds.api_key,
        secret_key: creds.secret_key,
        passphrase: creds.passphrase,
        is_testnet: creds.is_testnet,
        onchain: None,
        gmx_chain_id: None,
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

    let config = authenticated_broker_config(
        &user,
        broker_type,
        &request.broker_type,
        request.credential_id,
    )
    .await?;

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

    let config =
        authenticated_broker_config(&user, broker_type, &query.broker_type, query.credential_id)
            .await?;

    let broker = match BrokerFactory::create_broker(config) {
        Ok(broker) => broker,
        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    match broker.get_positions().await {
        Ok(positions) => Ok(Json(positions)),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}
