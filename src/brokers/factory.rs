use crate::brokers::{
    traits::*,
    binance_spot::BinanceSpotBroker,
    binance_futures::BinanceFuturesBroker,
    bybit::BybitBroker,
    bitget::BitgetBroker,
    blofin::BloFinBroker,
    coinbase::CoinbaseBroker,
    onchain::OnChainConfig,
    kraken::KrakenBroker,
    kucoin::KuCoinBroker,
    coinex::CoinExBroker,
    coinw::CoinWBroker,
    mexc::MexcBroker,
    okx::OkxBroker,
    gmx_v2::GmxV2Broker,
    hyperliquid::HyperliquidBroker,
    pacifica::PacificaBroker,
    pancakeswap::PancakeSwapBroker,
    sushiswap::SushiSwapBroker,
};
use std::sync::Arc;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerConfig {
    pub broker_type: BrokerType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>, // For Coinbase
    pub is_testnet: bool,
    pub onchain: Option<OnChainConfig>,
    /// For GMX V2: which EVM chain (Arbitrum=42161, Avalanche=43114). Defaults to Arbitrum.
    pub gmx_chain_id: Option<u64>,
}

pub struct BrokerFactory;

impl BrokerFactory {
    /// Create a new broker instance based on the configuration
    pub fn create_broker(config: BrokerConfig) -> Result<Arc<dyn Broker>, Box<dyn std::error::Error + Send + Sync>> {
        let broker: Arc<dyn Broker> = match config.broker_type {
            BrokerType::BinanceSpot => {
                if config.is_testnet {
                    Arc::new(BinanceSpotBroker::new_testnet(config.api_key, config.secret_key))
                } else {
                    Arc::new(BinanceSpotBroker::new(config.api_key, config.secret_key))
                }
            },
            BrokerType::BinanceFutures => {
                if config.is_testnet {
                    Arc::new(BinanceFuturesBroker::new_testnet(config.api_key, config.secret_key))
                } else {
                    Arc::new(BinanceFuturesBroker::new(config.api_key, config.secret_key))
                }
            },
            BrokerType::Coinbase => {
                let passphrase = config.passphrase
                    .ok_or("Passphrase required for Coinbase")?;
                    
                if config.is_testnet {
                    Arc::new(CoinbaseBroker::new_sandbox(config.api_key, config.secret_key, passphrase))
                } else {
                    Arc::new(CoinbaseBroker::new(config.api_key, config.secret_key, passphrase))
                }
            },
            BrokerType::Kraken => {
                Arc::new(KrakenBroker::new(config.api_key, config.secret_key))
            },
            BrokerType::KrakenFutures => {
                return Err("Kraken Futures not yet implemented".into());
            },
            BrokerType::KuCoin => {
                let passphrase = config.passphrase
                    .ok_or("Passphrase required for KuCoin")?;
                Arc::new(KuCoinBroker::new(config.api_key, config.secret_key, passphrase))
            },
            BrokerType::CoinEx => {
                Arc::new(CoinExBroker::new(config.api_key, config.secret_key))
            },
            BrokerType::CoinW => {
                Arc::new(CoinWBroker::new(config.api_key, config.secret_key))
            },
            BrokerType::MEXC => {
                Arc::new(MexcBroker::new(config.api_key, config.secret_key))
            },
            BrokerType::OKX => {
                let passphrase = config.passphrase
                    .ok_or("Passphrase required for OKX")?;
                if config.is_testnet {
                    Arc::new(OkxBroker::new_demo(config.api_key, config.secret_key, passphrase))
                } else {
                    Arc::new(OkxBroker::new(config.api_key, config.secret_key, passphrase))
                }
            },
            BrokerType::Bybit => {
                if config.is_testnet {
                    Arc::new(BybitBroker::new_testnet(config.api_key, config.secret_key))
                } else {
                    Arc::new(BybitBroker::new(config.api_key, config.secret_key))
                }
            },
            BrokerType::Bitget => {
                let passphrase = config.passphrase
                    .ok_or("Passphrase required for Bitget")?;
                Arc::new(BitgetBroker::new(config.api_key, config.secret_key, passphrase))
            },
            BrokerType::BloFin => {
                let passphrase = config.passphrase
                    .ok_or("Passphrase required for BloFin")?;
                if config.is_testnet {
                    Arc::new(BloFinBroker::new_demo(config.api_key, config.secret_key, passphrase))
                } else {
                    Arc::new(BloFinBroker::new(config.api_key, config.secret_key, passphrase))
                }
            },
            BrokerType::GmxV2 => {
                let chain_id = config.gmx_chain_id.unwrap_or(42161);
                Arc::new(GmxV2Broker::new(chain_id))
            },
            BrokerType::Hyperliquid => {
                // api_key = the user's wallet address, secret_key = the approved
                // agent's private key (trade-only; cannot withdraw).
                Arc::new(HyperliquidBroker::new(config.api_key, config.secret_key, config.is_testnet)?)
            },
            BrokerType::Pacifica => {
                // api_key = the user's Solana wallet address, secret_key = the
                // bound agent's secret key (signs orders for that account).
                Arc::new(PacificaBroker::new(config.api_key, config.secret_key, config.is_testnet)?)
            },
            BrokerType::PancakeSwap => {
                match config.onchain {
                    Some(onchain) => Arc::new(PancakeSwapBroker::with_config(onchain)?),
                    None => Arc::new(PancakeSwapBroker::new()),
                }
            },
            BrokerType::SushiSwap => {
                match config.onchain {
                    Some(onchain) => Arc::new(SushiSwapBroker::with_config(onchain)?),
                    None => Arc::new(SushiSwapBroker::new()),
                }
            },
            BrokerType::OnChain => {
                // OnChain bots are user-funded: the bot wallet signs `BatchSwap()` on the
                // chain's Swap.sol contract, which pulls user-approved tokens. Per-bot
                // construction (chain selection + user-wallet lookup) happens in
                // `trading::execution::build_onchain_broker`, so this factory path is
                // only reached for catalog/symbol queries with no chain context.
                return Err("OnChain broker is constructed per-bot from execution::build_onchain_broker".into());
            },
        };

        Ok(broker)
    }

    /// Get supported broker types
    pub fn get_supported_brokers() -> Vec<BrokerType> {
        // Order is the order the bot form lists them in: on-chain first, so a
        // new user can start from a wallet instead of an exchange account.
        vec![
            BrokerType::Hyperliquid,
            BrokerType::Pacifica,
            BrokerType::BinanceSpot,
            BrokerType::BinanceFutures,
            BrokerType::Coinbase,
            BrokerType::Kraken,
            BrokerType::KuCoin,
            BrokerType::CoinEx,
            BrokerType::CoinW,
            BrokerType::MEXC,
            BrokerType::OKX,
            BrokerType::Bybit,
            BrokerType::Bitget,
            BrokerType::BloFin,
            BrokerType::OnChain,
            BrokerType::PancakeSwap,
            BrokerType::SushiSwap,
            BrokerType::GmxV2,
        ]
    }

    /// Check if a broker supports futures trading
    pub fn supports_futures(broker_type: &BrokerType) -> bool {
        matches!(
            broker_type,
            BrokerType::BinanceFutures
                | BrokerType::KrakenFutures
                | BrokerType::Bybit
                | BrokerType::Bitget
                | BrokerType::BloFin
                | BrokerType::GmxV2
                | BrokerType::Hyperliquid
                | BrokerType::Pacifica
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
            BrokerType::Bybit => Some((1, 100)),          // Bybit perp linear: 1x – 100x
            BrokerType::Bitget => Some((1, 125)),         // Bitget USDT-M perp: 1x – 125x
            // BloFin publishes maxLeverage per instrument (150x on BTC-USDT,
            // lower on alts); 150 is the venue-wide ceiling.
            BrokerType::BloFin => Some((1, 150)),
            BrokerType::GmxV2 => Some((1, 50)),           // GMX V2 caps vary per market; 50x is the practical ceiling
            // Per-asset caps from `meta` (40x BTC, 25x ETH, 3–20x alts); the
            // broker clamps each order to its coin's cap.
            BrokerType::Hyperliquid => Some((1, 40)),
            // Per-market caps from `info` (50x BTC, 20x SOL, lower on alts);
            // the broker clamps each order to its market's cap.
            BrokerType::Pacifica => Some((1, 50)),
            _ => None, // Spot trading doesn't support leverage
        }
    }
    
    /// Validate broker configuration
    pub fn validate_config(config: &BrokerConfig) -> Result<(), String> {
        match config.broker_type {
            BrokerType::GmxV2 => {
                // GMX V2 signs on the user's wallet (frontend MetaMask/WalletConnect),
                // so the bot does not need an API key/secret. Just validate the chain.
                match config.gmx_chain_id.unwrap_or(42161) {
                    42161 | 43114 => Ok(()),
                    other => Err(format!(
                        "GMX V2 supports Arbitrum (42161) and Avalanche (43114), got chain_id={}",
                        other
                    )),
                }?;
            }
            BrokerType::Hyperliquid => {
                let addr = config.api_key.trim();
                if !(addr.len() == 42 && addr.starts_with("0x")) {
                    return Err("Hyperliquid needs the wallet address of the account to trade".to_string());
                }
                if config.secret_key.trim().is_empty() {
                    return Err("Hyperliquid needs an approved agent wallet — connect your wallet to create one".to_string());
                }
            }
            BrokerType::Pacifica => {
                // A Solana address is 32 bytes in base58.
                let is_address = bs58::decode(config.api_key.trim())
                    .into_vec()
                    .is_ok_and(|bytes| bytes.len() == 32);
                if !is_address {
                    return Err("Solana Perps needs the Solana wallet address of the account to trade".to_string());
                }
                if config.secret_key.trim().is_empty() {
                    return Err("Solana Perps needs a bound agent wallet: connect your wallet to create one".to_string());
                }
            }
            BrokerType::PancakeSwap | BrokerType::SushiSwap => {
                if let Some(onchain) = config.onchain.as_ref() {
                    if onchain.rpc_url.trim().is_empty() {
                        return Err("RPC URL is required for DEX brokers".to_string());
                    }
                    if onchain.wallet_private_key.trim().is_empty() {
                        return Err("Wallet private key is required for DEX brokers".to_string());
                    }
                    if onchain.router_address.trim().is_empty() {
                        return Err("Router address is required for DEX brokers".to_string());
                    }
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
                    BrokerType::Coinbase
                        | BrokerType::KuCoin
                        | BrokerType::OKX
                        | BrokerType::Bitget
                        | BrokerType::BloFin
                ) {
                    if config.passphrase.is_none() || config.passphrase.as_ref().unwrap().is_empty() {
                        return Err("Passphrase is required for this broker".to_string());
                    }
                }
            }
        }
        
        Ok(())
    }
}
