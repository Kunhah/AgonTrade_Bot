use anyhow::{anyhow, Context, Result};
use ethers::types::{Address, U256};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashMap;
use std::env;
use std::str::FromStr;

use crate::web3::types::{DEX, OnChainConfig, OnChainTradingPair};

/// Per-chain on-chain trading configuration assembled from env vars.
///
/// All values are sourced from the `*__<CHAIN>` environment variables documented in `.env`:
///   * `REFERRAL_CHAIN_ID__<CHAIN>` - numeric EVM chain id
///   * `REFERRAL_RPC_HTTP__<CHAIN>` - HTTPS JSON-RPC endpoint
///   * `REFERRAL_OWNER_PRIVATE_KEY__<CHAIN>` - bot wallet that owns Swap.sol
///   * `ALLOWANCE_SPENDER_ADDRESS__<CHAIN>` - deployed Swap.sol address
///   * `ALLOWANCE_TOKENS__<CHAIN>` - JSON `[{"symbol":"USDC","address":"0x...","decimals":6}, ...]`
pub struct ChainOnChainConfig {
    pub chain: String,
    pub config: OnChainConfig,
    pub owner_private_key: String,
    pub tokens: Vec<TokenInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TokenInfo {
    pub symbol: String,
    pub address: String,
    pub decimals: u8,
}

impl ChainOnChainConfig {
    pub fn load(chain: &str) -> Result<Self> {
        let chain = normalize_chain(chain);
        let chain_id: u64 = env_chain_value("REFERRAL_CHAIN_ID", &chain)
            .ok_or_else(|| anyhow!("REFERRAL_CHAIN_ID__{} not set", suffix(&chain)))?
            .parse()
            .with_context(|| format!("invalid REFERRAL_CHAIN_ID for {chain}"))?;
        let rpc_url = env_chain_value("REFERRAL_RPC_HTTP", &chain).ok_or_else(|| {
            anyhow!("REFERRAL_RPC_HTTP__{} not set", suffix(&chain))
        })?;
        let owner_private_key = env_chain_value("REFERRAL_OWNER_PRIVATE_KEY", &chain)
            .ok_or_else(|| {
                anyhow!("REFERRAL_OWNER_PRIVATE_KEY__{} not set", suffix(&chain))
            })?;
        let swap_contract_address_raw = env_chain_value("ALLOWANCE_SPENDER_ADDRESS", &chain)
            .ok_or_else(|| {
                anyhow!("ALLOWANCE_SPENDER_ADDRESS__{} not set", suffix(&chain))
            })?;
        let swap_contract_address = Address::from_str(swap_contract_address_raw.trim())
            .with_context(|| format!("invalid ALLOWANCE_SPENDER_ADDRESS for {chain}"))?;
        let tokens = load_tokens(&chain)?;

        let config = OnChainConfig {
            swap_contract_address,
            rpc_url,
            private_rpc_url: env_chain_value("REFERRAL_PRIVATE_RPC_HTTP", &chain),
            chain_id,
            gas_limit: U256::from(500_000u64),
            // Default 50 gwei cap; can be tuned per chain later via ONCHAIN_MAX_GAS_PRICE_GWEI__<CHAIN>.
            max_gas_price: env_chain_value("ONCHAIN_MAX_GAS_PRICE_GWEI", &chain)
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(|gwei| U256::from(gwei) * U256::exp10(9))
                .unwrap_or_else(|| U256::from(50u64) * U256::exp10(9)),
            slippage_tolerance: env_chain_value("ONCHAIN_SLIPPAGE_TOLERANCE", &chain)
                .and_then(|v| Decimal::from_str(v.trim()).ok())
                .unwrap_or(Decimal::new(5, 3)), // 0.005 = 0.5%
        };

        Ok(Self {
            chain,
            config,
            owner_private_key,
            tokens,
        })
    }

    pub fn token_map(&self) -> HashMap<String, TokenInfo> {
        self.tokens
            .iter()
            .cloned()
            .map(|t| (t.symbol.to_uppercase(), t))
            .collect()
    }

    /// Resolve a "BASE/QUOTE" symbol into an OnChainTradingPair using this chain's token registry.
    pub fn trading_pair(&self, symbol: &str) -> Result<OnChainTradingPair> {
        let map = self.token_map();
        let normalized = symbol.replace('-', "/").replace('_', "/");
        let mut parts = normalized.split('/');
        let base_sym = parts
            .next()
            .ok_or_else(|| anyhow!("symbol missing base asset: {symbol}"))?;
        let quote_sym = parts
            .next()
            .ok_or_else(|| anyhow!("symbol missing quote asset: {symbol}"))?;
        if parts.next().is_some() {
            return Err(anyhow!("unsupported symbol format: {symbol}"));
        }
        let base = map
            .get(&base_sym.to_uppercase())
            .ok_or_else(|| anyhow!("token {base_sym} not configured on {}", self.chain))?;
        let quote = map
            .get(&quote_sym.to_uppercase())
            .ok_or_else(|| anyhow!("token {quote_sym} not configured on {}", self.chain))?;
        Ok(OnChainTradingPair {
            base_token: Address::from_str(base.address.trim())
                .with_context(|| format!("invalid address for {}", base.symbol))?,
            quote_token: Address::from_str(quote.address.trim())
                .with_context(|| format!("invalid address for {}", quote.symbol))?,
            preferred_dex: DEX::UniswapV3,
            min_trade_amount: U256::zero(),
        })
    }
}

fn normalize_chain(chain: &str) -> String {
    chain.trim().to_ascii_lowercase()
}

fn suffix(chain: &str) -> String {
    chain
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

fn env_chain_value(prefix: &str, chain: &str) -> Option<String> {
    let key = format!("{prefix}__{}", suffix(chain));
    env::var(key).ok().and_then(|v| {
        let trimmed = v.trim();
        if trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("0x0000000000000000000000000000000000000000")
        {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn load_tokens(chain: &str) -> Result<Vec<TokenInfo>> {
    let raw = env_chain_value("ALLOWANCE_TOKENS", chain)
        .ok_or_else(|| anyhow!("ALLOWANCE_TOKENS__{} not set", suffix(chain)))?;
    let trimmed = raw.trim();
    if !trimmed.starts_with('[') {
        return Err(anyhow!(
            "ALLOWANCE_TOKENS__{} must be a JSON array",
            suffix(chain)
        ));
    }
    let parsed: Vec<serde_json::Value> = serde_json::from_str(trimmed)
        .with_context(|| format!("ALLOWANCE_TOKENS__{} is not valid JSON", suffix(chain)))?;
    let mut tokens = Vec::with_capacity(parsed.len());
    for value in parsed {
        match value {
            serde_json::Value::Object(_) => {
                let token: TokenInfo = serde_json::from_value(value).with_context(|| {
                    format!("ALLOWANCE_TOKENS__{} entry missing symbol/address/decimals", suffix(chain))
                })?;
                tokens.push(token);
            }
            // Bare address strings are accepted by the frontend, but the bot needs symbol+decimals.
            other => {
                return Err(anyhow!(
                    "ALLOWANCE_TOKENS__{} entry must be an object with symbol/address/decimals (got {})",
                    suffix(chain),
                    other
                ));
            }
        }
    }
    Ok(tokens)
}
