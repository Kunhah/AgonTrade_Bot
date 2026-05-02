use anyhow::Result;
use ethers::abi::Abi;
use ethers::abi::{Token, encode};
use ethers::contract::Contract;
use ethers::providers::{Http, Provider, Ws};
use ethers::types::{Address, U256};
use futures_util::future::join_all;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::str::FromStr;
use std::sync::Arc;

use crate::web3::types::{DEX, SwapRoute, SwapStep};

/// Aggregator interface for finding optimal swap routes
/// This is prepared for future integration with aggregation services
pub struct SwapAggregator {
    /// Whether to use external aggregator services (future implementation)
    use_external_aggregator: bool,
    /// Chain id used to decide chain-specific DEX candidates
    chain_id: u64,
    /// RPC URL for optional on-chain quote reads.
    rpc_url: String,
    /// DEX candidates valid for `chain_id`, computed once at construction.
    supported_dexes: Vec<DEX>,
    /// Bridge tokens valid for `chain_id`, parsed once at construction.
    bridge_tokens: Vec<Address>,
}

impl SwapAggregator {
    /// Create a new SwapAggregator
    pub fn new(use_external_aggregator: bool, chain_id: u64, rpc_url: String) -> Self {
        let supported_dexes = supported_dexes_for_chain(chain_id);
        let bridge_tokens = bridge_tokens_for_chain(chain_id);
        Self {
            use_external_aggregator,
            chain_id,
            rpc_url,
            supported_dexes,
            bridge_tokens,
        }
    }

    /// Find the optimal swap route between two tokens
    pub async fn find_optimal_route(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
    ) -> Result<SwapRoute> {
        if self.use_external_aggregator {
            // Future: Integrate with 1inch, 0x, ParaSwap, etc.
            self.get_aggregator_route(token_in, token_out, amount_in, max_slippage)
                .await
        } else {
            let routes = self
                .get_route_options(token_in, token_out, amount_in, max_slippage)
                .await?;
            self.select_best_route(routes, RoutePreferences::default())
                .ok_or_else(|| anyhow::anyhow!("No valid route found"))
        }
    }

    /// Get multiple route options for comparison.
    ///
    /// Each candidate (direct DEX + one-hop via bridge token) is queried in
    /// parallel via `join_all` so total latency is bounded by the slowest RPC
    /// quote rather than the sum of all of them.
    pub async fn get_route_options(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
    ) -> Result<Vec<SwapRoute>> {
        let mut direct_futs = Vec::with_capacity(self.supported_dexes.len());
        for dex in &self.supported_dexes {
            direct_futs.push(self.get_direct_route_via_dex(
                token_in,
                token_out,
                amount_in,
                max_slippage,
                *dex,
            ));
        }

        let mut hop_futs = Vec::new();
        for bridge in &self.bridge_tokens {
            if *bridge == token_in || *bridge == token_out {
                continue;
            }
            for dex in &self.supported_dexes {
                hop_futs.push(self.get_two_hop_route_same_dex(
                    token_in,
                    *bridge,
                    token_out,
                    amount_in,
                    max_slippage,
                    *dex,
                ));
            }
        }

        let (direct_results, hop_results) =
            futures_util::join!(join_all(direct_futs), join_all(hop_futs));

        let mut routes = Vec::with_capacity(direct_results.len() + hop_results.len());
        for r in direct_results.into_iter().chain(hop_results.into_iter()) {
            if let Ok(route) = r {
                routes.push(route);
            }
        }

        Ok(routes)
    }

    /// Compare different route options and select the best one
    pub fn select_best_route(
        &self,
        routes: Vec<SwapRoute>,
        preferences: RoutePreferences,
    ) -> Option<SwapRoute> {
        routes.into_iter().max_by(|a, b| {
            let sa = self.calculate_route_score(a, &preferences);
            let sb = self.calculate_route_score(b, &preferences);
            sa.partial_cmp(&sb).unwrap_or(std::cmp::Ordering::Equal)
        })
    }

    /// Calculate a score for a route based on preferences.
    /// Uses `low_u128` for U256 → f64 to avoid the panic `as_u64` triggers on
    /// values above 2^64 (any swap > ~18 ETH at 18 decimals).
    fn calculate_route_score(&self, route: &SwapRoute, preferences: &RoutePreferences) -> f64 {
        let output_f64 = route.expected_output.low_u128() as f64;
        let gas_f64 = route.gas_estimate.low_u128() as f64;

        let mut score = 0.0;
        score += (output_f64 / 1e18) * preferences.output_weight;
        score -= (gas_f64 / 1e6) * preferences.gas_weight;
        score -= route.price_impact.to_f64().unwrap_or(0.0) * preferences.price_impact_weight;
        score -= (route.steps.len() as f64) * preferences.complexity_weight;
        score
    }

    /// Get a direct route via specific DEX
    async fn get_direct_route_via_dex(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
        dex: DEX,
    ) -> Result<SwapRoute> {
        let expected_output = self
            .estimate_output(token_in, token_out, amount_in, &dex)
            .await?;
        let min_amount_out = min_amount_out_u256(expected_output, max_slippage)?;

        let step = SwapStep {
            token_in,
            token_out,
            dex,
            // For non-Curve swaps, step data encodes `uint256 minAmountOut`.
            data: encode(&[Token::Uint(min_amount_out)]),
        };

        Ok(SwapRoute {
            steps: vec![step],
            expected_output,
            gas_estimate: gas_estimate_single_hop(dex),
            price_impact: Decimal::new(5, 3), // 0.5% default
        })
    }

    async fn get_two_hop_route_same_dex(
        &self,
        token_in: Address,
        bridge: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
        dex: DEX,
    ) -> Result<SwapRoute> {
        let hop1_out = self
            .estimate_output(token_in, bridge, amount_in, &dex)
            .await?;
        let hop2_out = self
            .estimate_output(bridge, token_out, hop1_out, &dex)
            .await?;
        if hop2_out.is_zero() {
            return Err(anyhow::anyhow!("two-hop route output is zero"));
        }

        let hop1_min = min_amount_out_u256(hop1_out, max_slippage)?;
        let hop2_min = min_amount_out_u256(hop2_out, max_slippage)?;

        let step1 = SwapStep {
            token_in,
            token_out: bridge,
            dex,
            data: encode(&[Token::Uint(hop1_min)]),
        };
        let step2 = SwapStep {
            token_in: bridge,
            token_out,
            dex,
            data: encode(&[Token::Uint(hop2_min)]),
        };

        Ok(SwapRoute {
            steps: vec![step1, step2],
            expected_output: hop2_out,
            gas_estimate: gas_estimate_two_hop(dex),
            price_impact: Decimal::new(8, 3), // 0.8% conservative for two hops
        })
    }

    /// Future implementation for external aggregator integration
    async fn get_aggregator_route(
        &self,
        _token_in: Address,
        _token_out: Address,
        _amount_in: U256,
        _max_slippage: Decimal,
    ) -> Result<SwapRoute> {
        // TODO: Integrate with external aggregator APIs
        // - 1inch API
        // - 0x API
        // - ParaSwap API
        // - etc.

        Err(anyhow::anyhow!("External aggregator not yet implemented"))
    }

    /// Estimate output amount for a swap (simplified)
    async fn estimate_output(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        dex: &DEX,
    ) -> Result<U256> {
        if let Some(router) = self.router_for_v2_like_dex(dex) {
            if let Ok(quoted) = self.quote_v2_like(router, token_in, token_out, amount_in).await {
                return Ok(quoted);
            }
        }

        // Fallback conservative fee model by venue.
        let fee_bps: u64 = match dex {
            DEX::UniswapV2 | DEX::UniswapV3 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => {
                30
            } // 0.30%
            DEX::Curve => 4,    // 0.04%
            DEX::Balancer => 20, // ~0.20% placeholder
        };
        let fee = (amount_in * U256::from(fee_bps)) / U256::from(10_000u64);
        Ok(amount_in.saturating_sub(fee))
    }

    fn router_for_v2_like_dex(&self, dex: &DEX) -> Option<Address> {
        let addr = match (self.chain_id, dex) {
            // Ethereum
            (1, DEX::UniswapV2) => Some("0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D"),
            (1, DEX::SushiSwap) => Some("0xd9e1CE17f2641f24aE83637ab66a2cca9C378B9F"),
            // Polygon
            (137, DEX::UniswapV2) => Some("0xedf6066a2b290C185783862C7F4776A2C8077AD1"),
            (137, DEX::SushiSwap) => Some("0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"),
            (137, DEX::QuickSwap) => Some("0xa5E0829CaCEd8fFDD4De3c43696c57F7D7A678ff"),
            // BSC
            (56, DEX::PancakeSwap) => Some("0x10ED43C718714eb63d5aA57B78B54704E256024E"),
            _ => None,
        }?;
        Address::from_str(addr).ok()
    }

    async fn quote_v2_like(
        &self,
        router: Address,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
    ) -> Result<U256> {
        let abi: Abi = serde_json::from_str(
            r#"[{
                "type":"function",
                "name":"getAmountsOut",
                "stateMutability":"view",
                "inputs":[{"name":"amountIn","type":"uint256"},{"name":"path","type":"address[]"}],
                "outputs":[{"name":"amounts","type":"uint256[]"}]
            }]"#,
        )?;

        let path = vec![token_in, token_out];
        let amounts: Vec<U256> = if self.rpc_url.starts_with("ws://")
            || self.rpc_url.starts_with("wss://")
        {
            let provider = Provider::<Ws>::connect(&self.rpc_url).await?;
            let contract = Contract::new(router, abi, Arc::new(provider));
            contract
                .method::<_, Vec<U256>>("getAmountsOut", (amount_in, path))?
                .call()
                .await?
        } else {
            let provider = Provider::<Http>::try_from(self.rpc_url.as_str())?;
            let contract = Contract::new(router, abi, Arc::new(provider));
            contract
                .method::<_, Vec<U256>>("getAmountsOut", (amount_in, path))?
                .call()
                .await?
        };

        amounts
            .last()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("empty amountsOut"))
    }
}

fn supported_dexes_for_chain(chain_id: u64) -> Vec<DEX> {
    // Chain-aware candidates currently executable by Swap.sol.
    match chain_id {
        137 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::QuickSwap],
        56 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::PancakeSwap],
        _ => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap],
    }
}

fn bridge_tokens_for_chain(chain_id: u64) -> Vec<Address> {
    let raw: &[&str] = match chain_id {
        // Polygon: WETH, USDC, USDT, DAI, WMATIC
        137 => &[
            "0x7ceB23fD6bC0adD59E62ac25578270cFf1b9f619",
            "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
            "0xc2132D05D31c914a87C6611C10748AaCBdE6Ff31",
            "0x8f3Cf7ad23Cd3CaDbD9735AFf958023239c6A063",
            "0x0d500B1d8E8eF31E21C99d1Db9A6444d3ADf1270",
        ],
        // BSC: WBNB, USDT, USDC, DAI, BUSD
        56 => &[
            "0xBB4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",
            "0x55d398326f99059fF775485246999027B3197955",
            "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d",
            "0x1AF3F329e8BE154074D8769D1FFa4eE058B1DBc3",
            "0xe9e7cea3dedca5984780bafc599bd69add087d56",
        ],
        // Ethereum: WETH, USDC, USDT, DAI
        1 => &[
            "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
            "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            "0xdAC17F958D2ee523a2206206994597C13D831ec7",
            "0x6B175474E89094C44Da98b954EedeAC495271d0F",
        ],
        _ => &[],
    };
    raw.iter().filter_map(|s| Address::from_str(s).ok()).collect()
}

fn gas_estimate_single_hop(dex: DEX) -> U256 {
    match dex {
        DEX::UniswapV3 => U256::from(150_000),
        DEX::UniswapV2 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => U256::from(120_000),
        DEX::Curve => U256::from(200_000),
        DEX::Balancer => U256::from(220_000),
    }
}

fn gas_estimate_two_hop(dex: DEX) -> U256 {
    match dex {
        DEX::UniswapV3 => U256::from(260_000),
        DEX::UniswapV2 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => U256::from(210_000),
        DEX::Curve => U256::from(300_000),
        DEX::Balancer => U256::from(280_000),
    }
}

/// Compute `expected_output * (1 - max_slippage)` directly on U256 so values
/// above 2^128 do not lose precision (the previous Decimal-based version was
/// capped at u128).
fn min_amount_out_u256(expected_output: U256, max_slippage: Decimal) -> Result<U256> {
    if max_slippage < Decimal::ZERO || max_slippage >= Decimal::ONE {
        return Err(anyhow::anyhow!("max_slippage must be in [0,1)"));
    }
    // Slippage encoded in basis points (1 bp = 0.01%) for U256 arithmetic.
    let slip_bps_dec = (max_slippage * Decimal::from(10_000u64))
        .round_dp_with_strategy(0, rust_decimal::RoundingStrategy::ToZero);
    let slip_bps = slip_bps_dec
        .to_u64()
        .ok_or_else(|| anyhow::anyhow!("failed to convert slippage to bps"))?;
    let keep_bps = U256::from(10_000u64 - slip_bps);
    Ok(expected_output
        .saturating_mul(keep_bps)
        .checked_div(U256::from(10_000u64))
        .unwrap_or_default())
}

/// Preferences for route selection
#[derive(Debug, Clone)]
pub struct RoutePreferences {
    pub output_weight: f64,       // How much to prioritize higher output
    pub gas_weight: f64,          // How much to prioritize lower gas costs
    pub price_impact_weight: f64, // How much to prioritize lower price impact
    pub complexity_weight: f64,   // How much to prioritize simpler routes
}

impl Default for RoutePreferences {
    fn default() -> Self {
        Self {
            output_weight: 1.0,
            gas_weight: 0.3,
            price_impact_weight: 0.5,
            complexity_weight: 0.2,
        }
    }
}
