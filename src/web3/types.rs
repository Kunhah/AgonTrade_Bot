use ethers::types::{Address, U256};
use serde::{Deserialize, Serialize};
use rust_decimal::Decimal;

/// Represents the different DEXs supported by the smart contract.
///
/// The discriminants must stay in lock-step with `PayTypes.DEX` in the
/// Solidity contract — they're used as the on-chain `uint8` dex tag inside
/// each SwapStep. `Aggregator` corresponds to the generic external-router
/// dispatch added in PR2-A and is what 1inch / 0x / Paraswap routes ride on.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum DEX {
    UniswapV2 = 0,
    UniswapV3 = 1,
    SushiSwap = 2,
    QuickSwap = 3,
    PancakeSwap = 4,
    Curve = 5,
    Balancer = 6,
    // Variants 7..=14 are reserved (dYdX, ONEinch, Compound, Aave, mStable,
    // GMX, BinanceDex, HuobiDex on the Solidity side); we don't dispatch on
    // them today.
    Aggregator = 15,
}

impl From<DEX> for u8 {
    fn from(dex: DEX) -> Self {
        dex as u8
    }
}

/// Represents a single swap step in a multi-hop swap
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwapStep {
    pub token_in: Address,
    pub token_out: Address,
    pub dex: DEX,
    pub data: Vec<u8>, // Additional data for the DEX call
}

/// Represents a complete swap transaction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Swap {
    pub swap_steps: Vec<SwapStep>,
    pub sender: Address,
    pub amount: U256,
}

/// Configuration for on-chain trading
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnChainConfig {
    pub swap_contract_address: Address,
    pub rpc_url: String,
    pub private_rpc_url: Option<String>,
    pub chain_id: u64,
    pub gas_limit: U256,
    pub max_gas_price: U256,
    pub slippage_tolerance: Decimal, // Percentage as decimal (e.g., 0.005 for 0.5%)
}

/// Represents an on-chain trading pair
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnChainTradingPair {
    pub base_token: Address,
    pub quote_token: Address,
    pub preferred_dex: DEX,
    pub min_trade_amount: U256,
}

/// Result of an on-chain swap
#[derive(Debug, Clone)]
pub struct SwapResult {
    pub success: bool,
    pub transaction_hash: String,
    pub amount_in: U256,
    pub amount_out: U256,
    pub gas_used: U256,
    pub error: Option<String>,
}

/// Aggregator interface for finding optimal swap routes
#[derive(Debug, Clone)]
pub struct SwapRoute {
    pub steps: Vec<SwapStep>,
    pub expected_output: U256,
    pub gas_estimate: U256,
    pub price_impact: Decimal,
}
