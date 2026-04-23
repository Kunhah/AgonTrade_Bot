use crate::brokers::{
    binance_futures::BinanceFuturesBroker, binance_spot::BinanceSpotBroker, bybit::BybitBroker,
    coinbase::CoinbaseBroker, coinex::CoinExBroker, coinw::CoinWBroker, kraken::KrakenBroker,
    kucoin::KuCoinBroker, mexc::MexcBroker, okx::OkxBroker, onchain::OnChainConfig,
    pancakeswap::PancakeSwapBroker, sushiswap::SushiSwapBroker, traits::*,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerConfig {
    pub broker_type: BrokerType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>, // For Coinbase
    pub is_testnet: bool,
    pub onchain: Option<OnChainConfig>,
}

pub struct BrokerFactory;

impl BrokerFactory {
    /// Create a new broker instance based on the configuration
    pub fn create_broker(
        config: BrokerConfig,
    ) -> Result<Arc<dyn Broker>, Box<dyn std::error::Error + Send + Sync>> {
        let broker: Arc<dyn Broker> = match config.broker_type {
            BrokerType::BinanceSpot => {
                if config.is_testnet {
                    Arc::new(BinanceSpotBroker::new_testnet(
                        config.api_key,
                        config.secret_key,
                    ))
                } else {
                    Arc::new(BinanceSpotBroker::new(config.api_key, config.secret_key))
                }
            }
            BrokerType::BinanceFutures => {
                if config.is_testnet {
                    Arc::new(BinanceFuturesBroker::new_testnet(
                        config.api_key,
                        config.secret_key,
                    ))
                } else {
                    Arc::new(BinanceFuturesBroker::new(config.api_key, config.secret_key))
                }
            }
            BrokerType::Bybit => Arc::new(BybitBroker::new(config.api_key, config.secret_key)),
            BrokerType::Coinbase => {
                let passphrase = config
                    .passphrase
                    .ok_or("Passphrase required for Coinbase")?;

                if config.is_testnet {
                    Arc::new(CoinbaseBroker::new_sandbox(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    ))
                } else {
                    Arc::new(CoinbaseBroker::new(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    ))
                }
            }
            BrokerType::MEXC => Arc::new(MexcBroker::new(config.api_key, config.secret_key)),
            BrokerType::OKX => {
                let passphrase = config.passphrase.ok_or("Passphrase required for OKX")?;
                Arc::new(OkxBroker::new(
                    config.api_key,
                    config.secret_key,
                    passphrase,
                ))
            }
            BrokerType::Kraken => Arc::new(KrakenBroker::new(config.api_key, config.secret_key)),
            BrokerType::KrakenFutures => {
                return Err("Kraken Futures not yet implemented".into());
            }
            BrokerType::KuCoin => {
                let passphrase = config.passphrase.ok_or("Passphrase required for KuCoin")?;
                Arc::new(KuCoinBroker::new(
                    config.api_key,
                    config.secret_key,
                    passphrase,
                ))
            }
            BrokerType::CoinEx => Arc::new(CoinExBroker::new(config.api_key, config.secret_key)),
            BrokerType::CoinW => Arc::new(CoinWBroker::new(config.api_key, config.secret_key)),
            BrokerType::PancakeSwap => Arc::new(PancakeSwapBroker::new(
                config
                    .onchain
                    .clone()
                    .ok_or("On-chain config required for PancakeSwap")?,
            )?),
            BrokerType::SushiSwap => Arc::new(SushiSwapBroker::new(
                config
                    .onchain
                    .clone()
                    .ok_or("On-chain config required for SushiSwap")?,
            )?),
            BrokerType::OnChain => {
                return Err("OnChain broker requires additional configuration".into());
            }
        };

        Ok(broker)
    }

    /// Get supported broker types
    pub fn get_supported_brokers() -> Vec<BrokerType> {
        vec![
            BrokerType::BinanceSpot,
            BrokerType::BinanceFutures,
            BrokerType::Bybit,
            BrokerType::Coinbase,
            BrokerType::MEXC,
            BrokerType::OKX,
            BrokerType::Kraken,
            BrokerType::KuCoin,
            BrokerType::CoinEx,
            BrokerType::CoinW,
            BrokerType::PancakeSwap,
            BrokerType::SushiSwap,
        ]
    }

    /// Check if a broker supports futures trading
    pub fn supports_futures(broker_type: &BrokerType) -> bool {
        matches!(
            broker_type,
            BrokerType::BinanceFutures | BrokerType::KrakenFutures
        )
    }

    /// Check if a broker supports leverage
    pub fn supports_leverage(broker_type: &BrokerType) -> bool {
        Self::supports_futures(broker_type)
    }

    /// Get default leverage limits for a broker
    pub fn get_leverage_limits(broker_type: &BrokerType) -> Option<(u32, u32)> {
        match broker_type {
            BrokerType::BinanceFutures => Some((1, 125)), // Min: 1x, Max: 125x
            BrokerType::KrakenFutures => Some((1, 50)),   // Min: 1x, Max: 50x
            _ => None,                                    // Spot trading doesn't support leverage
        }
    }

    /// Validate broker configuration
    pub fn validate_config(config: &BrokerConfig) -> Result<(), String> {
        match config.broker_type {
            BrokerType::PancakeSwap | BrokerType::SushiSwap => {
                let Some(onchain) = config.onchain.as_ref() else {
                    return Err("On-chain config is required for DEX brokers".to_string());
                };

                if onchain.rpc_url.is_empty() {
                    return Err("RPC URL is required for DEX brokers".to_string());
                }
            }
            _ => {
                if config.api_key.is_empty() {
                    return Err("API key is required".to_string());
                }

                if config.secret_key.is_empty() {
                    return Err("Secret key is required".to_string());
                }

                if matches!(
                    config.broker_type,
                    BrokerType::Coinbase | BrokerType::OKX | BrokerType::KuCoin
                ) {
                    if config.passphrase.is_none() || config.passphrase.as_ref().unwrap().is_empty()
                    {
                        return Err("Passphrase is required for this broker".to_string());
                    }
                }
            }
        }

        Ok(())
    }
}
