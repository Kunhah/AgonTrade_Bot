use anyhow::{anyhow, Context, Result};
use ethers::types::{Address, U256};
use once_cell::sync::Lazy;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashMap;
use std::env;
use std::str::FromStr;

use crate::web3::types::{DEX, OnChainConfig, OnChainTradingPair};

/// Per-chain on-chain trading configuration.
///
/// Non-secret per-chain settings (contract address, chain id, RPC, tokens, gas
/// cap, slippage) live in `config/chains.yaml`, compiled in via `include_str!`.
/// The only secret — the operator wallet that signs and pays for `BatchSwap` —
/// is read from the environment per chain:
///   * `REFERRAL_OWNER_PRIVATE_KEY__<CHAIN>` - operator/owner of SwapNoFee.sol
///   * `REFERRAL_PRIVATE_RPC_HTTP__<CHAIN>`  - optional; overrides the YAML
///     `private_rpc_http` (used when the URL embeds an API key).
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

/// Root of `config/chains.yaml`.
#[derive(Debug, Clone, Deserialize)]
struct ChainsFile {
    chains: HashMap<String, ChainEntry>,
}

/// One chain's non-secret settings as declared in `config/chains.yaml`.
#[derive(Debug, Clone, Deserialize)]
struct ChainEntry {
    chain_id: u64,
    rpc_http: String,
    #[serde(default)]
    private_rpc_http: Option<String>,
    /// Deployed SwapNoFee address.
    swap_contract: String,
    #[serde(default = "default_max_gas_price_gwei")]
    max_gas_price_gwei: u64,
    #[serde(default = "default_slippage_str")]
    slippage_tolerance: String,
    #[serde(default)]
    tokens: Vec<TokenInfo>,
}

fn default_max_gas_price_gwei() -> u64 {
    50
}

fn default_slippage_str() -> String {
    "0.005".to_string()
}

/// The chain registry, parsed once from the compiled-in `config/chains.yaml`.
static CHAINS: Lazy<ChainsFile> = Lazy::new(|| {
    let raw = include_str!("../../config/chains.yaml");
    serde_yaml::from_str(raw).expect("config/chains.yaml is not valid YAML")
});

impl ChainOnChainConfig {
    pub fn load(chain: &str) -> Result<Self> {
        let chain = normalize_chain(chain);
        let entry = CHAINS
            .chains
            .get(&chain)
            .ok_or_else(|| anyhow!("chain '{chain}' is not defined in config/chains.yaml"))?;

        // The operator private key is the only value still sourced from env.
        let owner_private_key = env_chain_value("REFERRAL_OWNER_PRIVATE_KEY", &chain)
            .ok_or_else(|| anyhow!("REFERRAL_OWNER_PRIVATE_KEY__{} not set", suffix(&chain)))?;

        let swap_contract_address = Address::from_str(entry.swap_contract.trim())
            .with_context(|| format!("invalid swap_contract for {chain} in chains.yaml"))?;
        if swap_contract_address.is_zero() {
            return Err(anyhow!(
                "swap_contract for {chain} is the zero address in chains.yaml (deploy SwapNoFee and fill it in)"
            ));
        }

        let slippage_tolerance = Decimal::from_str(entry.slippage_tolerance.trim())
            .with_context(|| format!("invalid slippage_tolerance for {chain} in chains.yaml"))?;

        // A private RPC may carry an API key, so allow an env override of the
        // YAML value; otherwise fall back to whatever the YAML declares.
        let private_rpc_url = env_chain_value("REFERRAL_PRIVATE_RPC_HTTP", &chain)
            .or_else(|| entry.private_rpc_http.clone());

        let config = OnChainConfig {
            swap_contract_address,
            rpc_url: entry.rpc_http.clone(),
            private_rpc_url,
            chain_id: entry.chain_id,
            gas_limit: U256::from(500_000u64),
            max_gas_price: U256::from(entry.max_gas_price_gwei) * U256::exp10(9),
            slippage_tolerance,
        };

        Ok(Self {
            chain,
            config,
            owner_private_key,
            tokens: entry.tokens.clone(),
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

/// A token declared for `chain` in `config/chains.yaml`, by symbol (any case).
/// Read-only lookups for tools that need no operator key.
pub fn configured_token(chain: &str, symbol: &str) -> Option<TokenInfo> {
    let symbol = symbol.trim().to_ascii_uppercase();
    CHAINS
        .chains
        .get(&normalize_chain(chain))?
        .tokens
        .iter()
        .find(|t| t.symbol.to_ascii_uppercase() == symbol)
        .cloned()
}

/// The public RPC declared for `chain` in `config/chains.yaml`, if any.
pub fn configured_rpc(chain: &str) -> Option<String> {
    CHAINS.chains.get(&normalize_chain(chain)).map(|c| c.rpc_http.clone())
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

/// Read a per-chain secret from `<PREFIX>__<CHAIN>`. Used only for the operator
/// private key and the optional private-RPC override now; all other per-chain
/// settings live in `config/chains.yaml`.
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The compiled-in YAML must parse and expose the expected chains/fields.
    #[test]
    fn chains_yaml_parses() {
        let amoy = CHAINS.chains.get("amoy").expect("amoy chain present");
        assert_eq!(amoy.chain_id, 80002);
        let polygon = CHAINS.chains.get("polygon").expect("polygon chain present");
        assert_eq!(polygon.chain_id, 137);
        // Every declared token must be a parseable address with a non-empty symbol.
        for (name, entry) in &CHAINS.chains {
            Decimal::from_str(entry.slippage_tolerance.trim())
                .unwrap_or_else(|_| panic!("bad slippage for {name}"));
            for t in &entry.tokens {
                assert!(!t.symbol.is_empty(), "empty token symbol on {name}");
                Address::from_str(t.address.trim())
                    .unwrap_or_else(|_| panic!("bad token address {} on {name}", t.address));
            }
        }
    }
}
