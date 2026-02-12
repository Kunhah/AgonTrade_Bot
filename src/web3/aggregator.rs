use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::prelude::FromPrimitive;
use ethers::types::{Address, U256};
use ethers::abi::{Token, encode};
use ethers::providers::{Http, Provider, Ws};
use ethers::contract::Contract;
use ethers::abi::Abi;
use std::sync::Arc;
use std::str::FromStr;

use crate::web3::types::{SwapRoute, SwapStep, DEX};

/// Aggregator interface for finding optimal swap routes
/// This is prepared for future integration with aggregation services
pub struct SwapAggregator {
    /// Whether to use external aggregator services (future implementation)
    use_external_aggregator: bool,
    /// Chain id used to decide chain-specific DEX candidates
    chain_id: u64,
    /// RPC URL for optional on-chain quote reads.
    rpc_url: String,
}

impl SwapAggregator {
    /// Create a new SwapAggregator
    pub fn new(use_external_aggregator: bool, chain_id: u64, rpc_url: String) -> Self {
        Self {
            use_external_aggregator,
            chain_id,
            rpc_url,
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
            self.get_aggregator_route(token_in, token_out, amount_in, max_slippage).await
        } else {
            // Local best-route selection across direct DEX candidates.
            let routes = self.get_route_options(token_in, token_out, amount_in, max_slippage).await?;
            self.select_best_route(routes, RoutePreferences::default())
                .ok_or_else(|| anyhow::anyhow!("No valid route found"))
        }
    }
    
    /// Get multiple route options for comparison
    pub async fn get_route_options(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
    ) -> Result<Vec<SwapRoute>> {
        let mut routes = Vec::new();

        // Direct routes through different DEXs (chain aware)
        for dex in self.supported_dexes_for_chain() {
            if let Ok(route) = self.get_direct_route_via_dex(token_in, token_out, amount_in, max_slippage, dex).await {
                routes.push(route);
            }
        }

        // One-intermediate multi-hop routes for deeper liquidity discovery.
        for bridge in self.bridge_tokens_for_chain() {
            if bridge == token_in || bridge == token_out {
                continue;
            }
            for dex in self.supported_dexes_for_chain() {
                if let Ok(route) = self.get_two_hop_route_same_dex(
                    token_in,
                    bridge,
                    token_out,
                    amount_in,
                    max_slippage,
                    dex,
                ).await {
                    routes.push(route);
                }
            }
        }
        
        // Sort by expected output (best first)
        routes.sort_by(|a, b| b.expected_output.cmp(&a.expected_output));
        
        Ok(routes)
    }
    
    /// Compare different route options and select the best one
    pub fn select_best_route(
        &self,
        routes: Vec<SwapRoute>,
        preferences: RoutePreferences,
    ) -> Option<SwapRoute> {
        if routes.is_empty() {
            return None;
        }
        
        // Score each route based on preferences
        let mut scored_routes: Vec<(SwapRoute, f64)> = routes
            .into_iter()
            .map(|route| {
                let score = self.calculate_route_score(&route, &preferences);
                (route, score)
            })
            .collect();
        
        // Sort by score (highest first)
        scored_routes.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        
        scored_routes.into_iter().map(|(route, _)| route).next()
    }
    
    /// Calculate a score for a route based on preferences
    fn calculate_route_score(&self, route: &SwapRoute, preferences: &RoutePreferences) -> f64 {
        let mut score = 0.0;
        
        // Output amount (normalized)
        let output_score = route.expected_output.as_u64() as f64 * preferences.output_weight;
        score += output_score / 1e18; // Normalize assuming 18 decimals
        
        // Gas cost (lower is better)
        let gas_score = -(route.gas_estimate.as_u64() as f64) * preferences.gas_weight;
        score += gas_score / 1e6; // Normalize
        
        // Price impact (lower is better)
        let impact_score = -(route.price_impact.to_f64().unwrap_or(0.0)) * preferences.price_impact_weight;
        score += impact_score;
        
        // Route complexity (fewer steps is better)
        let complexity_score = -(route.steps.len() as f64) * preferences.complexity_weight;
        score += complexity_score;
        
        score
    }
    
    /// Get a direct swap route (no aggregator)
    async fn get_direct_route(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
    ) -> Result<SwapRoute> {
        // Use Uniswap V3 as default for direct routes
        self.get_direct_route_via_dex(token_in, token_out, amount_in, max_slippage, DEX::UniswapV3).await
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
        // Estimate output amount before creating step (to avoid move issues)
        let expected_output = self.estimate_output(token_in, token_out, amount_in, &dex).await?;
        let min_amount_out = self.min_amount_out(expected_output, max_slippage)?;

        let step = SwapStep {
            token_in,
            token_out,
            dex,
            // For non-Curve swaps, step data encodes `uint256 minAmountOut`.
            data: encode(&[Token::Uint(min_amount_out)]),
        };
        
        // Estimate gas (simplified)
        let gas_estimate = match dex {
            DEX::UniswapV3 => U256::from(150_000),
            DEX::UniswapV2 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => U256::from(120_000),
            DEX::Curve => U256::from(200_000),
            DEX::Balancer => U256::from(220_000),
        };
        
        // Calculate price impact (simplified)
        let price_impact = Decimal::new(5, 3); // 0.5% default
        
        Ok(SwapRoute {
            steps: vec![step],
            expected_output,
            gas_estimate,
            price_impact,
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
        let hop1_out = self.estimate_output(token_in, bridge, amount_in, &dex).await?;
        let hop2_out = self.estimate_output(bridge, token_out, hop1_out, &dex).await?;
        if hop2_out.is_zero() {
            return Err(anyhow::anyhow!("two-hop route output is zero"));
        }

        let hop1_min = self.min_amount_out(hop1_out, max_slippage)?;
        let hop2_min = self.min_amount_out(hop2_out, max_slippage)?;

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

        let gas_estimate = match dex {
            DEX::UniswapV3 => U256::from(260_000),
            DEX::UniswapV2 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => U256::from(210_000),
            DEX::Curve => U256::from(300_000),
            DEX::Balancer => U256::from(280_000),
        };

        Ok(SwapRoute {
            steps: vec![step1, step2],
            expected_output: hop2_out,
            gas_estimate,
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
            DEX::UniswapV2 | DEX::UniswapV3 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => 30, // 0.30%
            DEX::Curve => 4, // 0.04%
            DEX::Balancer => 20, // ~0.20% placeholder
        };
        let fee = (amount_in * U256::from(fee_bps)) / U256::from(10_000u64);
        Ok(amount_in.saturating_sub(fee))
    }

    fn supported_dexes_for_chain(&self) -> Vec<DEX> {
        // Chain-aware candidates currently executable by Swap.sol.
        if self.chain_id == 137 {
            vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::QuickSwap]
        } else if self.chain_id == 56 {
            vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::PancakeSwap]
        } else {
            vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap]
        }
    }

    fn bridge_tokens_for_chain(&self) -> Vec<Address> {
        // Common bridge tokens per chain for one-hop route discovery.
        // These are intentionally small and conservative.
        let mut out = Vec::new();
        for addr in match self.chain_id {
            // Polygon: WETH, USDC, USDT, DAI, WMATIC
            137 => vec![
                "0x7ceB23fD6bC0adD59E62ac25578270cFf1b9f619",
                "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
                "0xc2132D05D31c914a87C6611C10748AaCBdE6Ff31",
                "0x8f3Cf7ad23Cd3CaDbD9735AFf958023239c6A063",
                "0x0d500B1d8E8eF31E21C99d1Db9A6444d3ADf1270",
            ],
            // BSC: WBNB, USDT, USDC, DAI, BUSD
            56 => vec![
                "0xBB4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",
                "0x55d398326f99059fF775485246999027B3197955",
                "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d",
                "0x1AF3F329e8BE154074D8769D1FFa4eE058B1DBc3",
                "0xe9e7cea3dedca5984780bafc599bd69add087d56",
            ],
            // Ethereum: WETH, USDC, USDT, DAI
            1 => vec![
                "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
                "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
                "0xdAC17F958D2ee523a2206206994597C13D831ec7",
                "0x6B175474E89094C44Da98b954EedeAC495271d0F",
            ],
            _ => vec![],
        } {
            if let Ok(parsed) = Address::from_str(addr) {
                out.push(parsed);
            }
        }
        out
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
        let amounts: Vec<U256> = if self.rpc_url.starts_with("ws://") || self.rpc_url.starts_with("wss://") {
            let provider = Provider::<Ws>::connect(&self.rpc_url).await?;
            let contract = Contract::new(router, abi, Arc::new(provider));
            contract.method::<_, Vec<U256>>("getAmountsOut", (amount_in, path))?.call().await?
        } else {
            let provider = Provider::<Http>::try_from(self.rpc_url.as_str())?;
            let contract = Contract::new(router, abi, Arc::new(provider));
            contract.method::<_, Vec<U256>>("getAmountsOut", (amount_in, path))?.call().await?
        };

        amounts.last().copied().ok_or_else(|| anyhow::anyhow!("empty amountsOut"))
    }

    fn min_amount_out(&self, expected_output: U256, max_slippage: Decimal) -> Result<U256> {
        if max_slippage < Decimal::ZERO || max_slippage >= Decimal::ONE {
            return Err(anyhow::anyhow!("max_slippage must be in [0,1)"));
        }

        let out_u128: u128 = expected_output.try_into()
            .map_err(|_| anyhow::anyhow!("expected_output too large to apply slippage safely"))?;
        let out_dec = Decimal::from_u128(out_u128)
            .ok_or_else(|| anyhow::anyhow!("failed to convert expected output to decimal"))?;

        let min_dec = (out_dec * (Decimal::ONE - max_slippage))
            .round_dp_with_strategy(0, rust_decimal::RoundingStrategy::ToZero);
        let min_u128 = min_dec.to_u128()
            .ok_or_else(|| anyhow::anyhow!("failed to convert min output to integer"))?;

        Ok(U256::from(min_u128))
    }
}

/// Preferences for route selection
#[derive(Debug, Clone)]
pub struct RoutePreferences {
    pub output_weight: f64,      // How much to prioritize higher output
    pub gas_weight: f64,         // How much to prioritize lower gas costs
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
