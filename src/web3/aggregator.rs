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

use crate::web3::external_aggregators::{
    ExternalAggregator, ExternalQuote, ExternalQuoteRequest, OneInchClient, ZeroXClient,
};
use crate::web3::types::{DEX, SwapRoute, SwapStep};

/// Route picker that ranks candidates from our own direct-DEX + bridge-token
/// quoting against any configured external aggregators (1inch, 0x).
///
/// "External" candidates ride on the smart contract's `DEX::Aggregator` step
/// and arrive as fully-formed (router, calldata, minOut) bundles from the
/// aggregator API. Internal candidates stay on the existing per-DEX
/// dispatch. The same scoring function in `select_best_route` ranks both.
pub struct SwapAggregator {
    /// Chain id used to decide chain-specific DEX candidates.
    chain_id: u64,
    /// RPC URL for optional on-chain quote reads.
    rpc_url: String,
    /// DEX candidates valid for `chain_id`, computed once at construction.
    supported_dexes: Vec<DEX>,
    /// Bridge tokens valid for `chain_id`, parsed once at construction.
    bridge_tokens: Vec<Address>,
    /// External aggregator clients consulted in parallel with our own
    /// direct/bridge route options. Empty when no API keys are configured.
    external_clients: Vec<Arc<dyn ExternalAggregator>>,
    /// Address used as `from` / `taker` when querying aggregator APIs.
    /// Some vendors require it to compute slippage/gas accurately.
    /// Defaults to the zero address; use `with_taker_address` to override.
    taker_address: Address,
}

impl SwapAggregator {
    /// Create a new SwapAggregator with default external clients sourced
    /// from env (`ONEINCH_API_KEY`, `ZEROX_API_KEY`). When neither key is
    /// set the aggregator falls back to internal-only routing.
    ///
    /// `_use_external_aggregator` is retained for source-compatibility with
    /// existing callers but no longer gates anything: the external clients
    /// are queried whenever they're configured.
    pub fn new(_use_external_aggregator: bool, chain_id: u64, rpc_url: String) -> Self {
        let one_inch: Arc<dyn ExternalAggregator> = Arc::new(OneInchClient::from_env());
        let zero_x: Arc<dyn ExternalAggregator> = Arc::new(ZeroXClient::from_env());
        let external_clients = vec![one_inch, zero_x];
        Self::with_external_clients(chain_id, rpc_url, external_clients)
    }

    /// Build with an explicit list of external clients. Useful for tests
    /// that want to inject mocks.
    pub fn with_external_clients(
        chain_id: u64,
        rpc_url: String,
        external_clients: Vec<Arc<dyn ExternalAggregator>>,
    ) -> Self {
        let supported_dexes = supported_dexes_for_chain(chain_id);
        let bridge_tokens = bridge_tokens_for_chain(chain_id);
        Self {
            chain_id,
            rpc_url,
            supported_dexes,
            bridge_tokens,
            external_clients,
            taker_address: Address::zero(),
        }
    }

    /// Set the address used as `from`/`taker` when querying aggregator APIs.
    /// Should be the bot owner / Swap-contract-caller so vendor quotes
    /// reflect the real signer's balance state.
    pub fn with_taker_address(mut self, taker: Address) -> Self {
        self.taker_address = taker;
        self
    }

    /// Find the optimal swap route between two tokens.
    pub async fn find_optimal_route(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        max_slippage: Decimal,
    ) -> Result<SwapRoute> {
        let routes = self
            .get_route_options(token_in, token_out, amount_in, max_slippage)
            .await?;
        self.select_best_route(routes, RoutePreferences::default())
            .ok_or_else(|| anyhow::anyhow!("No valid route found"))
    }

    /// Get multiple route options for comparison.
    ///
    /// Direct-DEX candidates, one-hop bridge-token routes, and external
    /// aggregator quotes (1inch / 0x) are all queried in parallel via
    /// `join_all` so total latency is bounded by the slowest individual
    /// vendor / RPC.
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

        // External aggregator quotes — same input shape per vendor.
        let slippage_bps = decimal_slippage_to_bps(max_slippage);
        let external_req = ExternalQuoteRequest {
            chain_id: self.chain_id,
            token_in,
            token_out,
            amount_in,
            slippage_bps,
            from_address: self.taker_address,
        };
        let mut external_futs = Vec::with_capacity(self.external_clients.len());
        for client in &self.external_clients {
            let client = client.clone();
            let req = external_req.clone();
            external_futs.push(async move {
                let vendor = client.vendor();
                match client.quote(&req).await {
                    Ok(opt) => opt,
                    Err(e) => {
                        tracing::warn!(vendor, error = %e, "external aggregator failed; ignoring");
                        None
                    }
                }
            });
        }

        let (direct_results, hop_results, external_results) = futures_util::join!(
            join_all(direct_futs),
            join_all(hop_futs),
            join_all(external_futs)
        );

        let mut routes = Vec::with_capacity(
            direct_results.len() + hop_results.len() + external_results.len(),
        );
        for r in direct_results.into_iter().chain(hop_results.into_iter()) {
            if let Ok(route) = r {
                routes.push(route);
            }
        }
        for q in external_results.into_iter().flatten() {
            routes.push(external_quote_to_route(q));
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
            // External aggregator routes never reach this internal estimator;
            // their expected output comes from the vendor's quote response.
            // The arm is here only to satisfy exhaustiveness.
            DEX::Aggregator => 30,
        };
        let fee = (amount_in * U256::from(fee_bps)) / U256::from(10_000u64);
        Ok(amount_in.saturating_sub(fee))
    }

    fn router_for_v2_like_dex(&self, dex: &DEX) -> Option<Address> {
        // V2-like routers per chain. Uniswap V3 doesn't show up here because
        // its quoting goes through QuoterV2 (handled separately by the
        // direct-route path). 1inch / 0x integration arrives in PR2-C and
        // bypasses these tables entirely.
        let addr = match (self.chain_id, dex) {
            // Ethereum mainnet
            (1, DEX::UniswapV2) => Some("0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D"),
            (1, DEX::SushiSwap) => Some("0xd9e1CE17f2641f24aE83637ab66a2cca9C378B9F"),
            // BSC
            (56, DEX::PancakeSwap) => Some("0x10ED43C718714eb63d5aA57B78B54704E256024E"),
            (56, DEX::SushiSwap) => Some("0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"),
            // Polygon
            (137, DEX::UniswapV2) => Some("0xedf6066a2b290C185783862C7F4776A2C8077AD1"),
            (137, DEX::SushiSwap) => Some("0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"),
            (137, DEX::QuickSwap) => Some("0xa5E0829CaCEd8fFDD4De3c43696c57F7D7A678ff"),
            // Optimism
            (10, DEX::SushiSwap) => Some("0x2ABf469074dc0b54d793850807E6eb5Faf2625b1"),
            // Arbitrum
            (42161, DEX::SushiSwap) => Some("0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"),
            (42161, DEX::UniswapV2) => Some("0x4752ba5DBc23f44D87826276BF6Fd6b1C372ad24"),
            // Base — Aerodrome is V2-fork; encoded as UniswapV2 dispatch.
            (8453, DEX::UniswapV2) => Some("0xcF77a3Ba9A5CA399B7c97c74d54e5b1Beb874E43"),
            // Avalanche — Trader Joe v1 reuses the V2 router shape.
            (43114, DEX::UniswapV2) => Some("0x60aE616a2155Ee3d9A68541Ba4544862310933d4"),
            (43114, DEX::SushiSwap) => Some("0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506"),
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
    // Chain-aware candidates currently executable by Swap.sol. Uniswap V3
    // is the cross-chain default; V2-likes are added per chain where they
    // exist as a meaningful liquidity source.
    match chain_id {
        1 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap],            // Ethereum
        56 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::PancakeSwap], // BSC
        137 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::QuickSwap],  // Polygon
        10 => vec![DEX::UniswapV3, DEX::SushiSwap],                            // Optimism
        42161 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap],         // Arbitrum
        8453 => vec![DEX::UniswapV3, DEX::UniswapV2],                          // Base (incl. Aerodrome)
        43114 => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap],         // Avalanche (incl. Trader Joe)
        _ => vec![DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap],
    }
}

fn bridge_tokens_for_chain(chain_id: u64) -> Vec<Address> {
    // Common bridge tokens used to construct one-hop routes when no direct
    // pool exists between (token_in, token_out). Order doesn't matter; we
    // try every combination in parallel.
    let raw: &[&str] = match chain_id {
        // Ethereum: WETH, USDC, USDT, DAI, WBTC
        1 => &[
            "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
            "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            "0xdAC17F958D2ee523a2206206994597C13D831ec7",
            "0x6B175474E89094C44Da98b954EedeAC495271d0F",
            "0x2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599",
        ],
        // BSC: WBNB, USDT, USDC, DAI, BUSD
        56 => &[
            "0xBB4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",
            "0x55d398326f99059fF775485246999027B3197955",
            "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d",
            "0x1AF3F329e8BE154074D8769D1FFa4eE058B1DBc3",
            "0xe9e7cea3dedca5984780bafc599bd69add087d56",
        ],
        // Polygon: WETH, USDC, USDT, DAI, WMATIC
        137 => &[
            "0x7ceB23fD6bC0adD59E62ac25578270cFf1b9f619",
            "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
            "0xc2132D05D31c914a87C6611C10748AaCBdE6Ff31",
            "0x8f3Cf7ad23Cd3CaDbD9735AFf958023239c6A063",
            "0x0d500B1d8E8eF31E21C99d1Db9A6444d3ADf1270",
        ],
        // Optimism: WETH, native USDC, USDT, DAI
        10 => &[
            "0x4200000000000000000000000000000000000006",
            "0x0b2C639c533813f4Aa9D7837CAf62653d097Ff85",
            "0x94b008aA00579c1307B0EF2c499aD98a8ce58e58",
            "0xDA10009cBd5D07dd0CeCc66161FC93D7c9000da1",
        ],
        // Arbitrum: WETH, native USDC, USDT, DAI, WBTC
        42161 => &[
            "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",
            "0xaf88d065e77c8cC2239327C5EDb3A432268e5831",
            "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9",
            "0xDA10009cBd5D07dd0CeCc66161FC93D7c9000da1",
            "0x2f2a2543B76A4166549F7aaB2e75Bef0aefC5B0f",
        ],
        // Base: WETH, USDC. No USDT yet on canonical Base.
        8453 => &[
            "0x4200000000000000000000000000000000000006",
            "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
        ],
        // Avalanche: WAVAX, native USDC, USDT, DAI.e, WBTC.e, WETH.e
        43114 => &[
            "0xB31f66AA3C1e785363F0875A1B74E27b85FD66c7",
            "0xB97EF9Ef8734C71904D8002F8b6Bc66Dd9c48a6E",
            "0x9702230A8Ea53601f5cD2dc00fDBc13d4dF4A8c7",
            "0xd586E7F844cEa2F87f50152665BCbc2C279D8d70",
            "0x50b7545627a5162F82A992c33b87aDc75187B218",
            "0x49D5c2BdFfac6CE2BFdB6640F4F80f226bc10bAB",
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
        // External aggregator: route can fan out across multiple pools, so
        // budget for the worst-case path. Real cost is reported by the
        // aggregator API and overrides this in the SwapRoute.gas_estimate.
        DEX::Aggregator => U256::from(350_000),
    }
}

fn gas_estimate_two_hop(dex: DEX) -> U256 {
    match dex {
        DEX::UniswapV3 => U256::from(260_000),
        DEX::UniswapV2 | DEX::SushiSwap | DEX::QuickSwap | DEX::PancakeSwap => U256::from(210_000),
        DEX::Curve => U256::from(300_000),
        DEX::Balancer => U256::from(280_000),
        // Aggregator paths are single dispatch from our contract's view
        // even when they internally fan out, so two-hop framing doesn't
        // really apply. Surface the same number as single-hop.
        DEX::Aggregator => U256::from(350_000),
    }
}

/// Wrap a single-step external aggregator quote into our `SwapRoute`
/// shape so the route picker can score it next to native candidates. The
/// price-impact is left at a conservative 0.3%, which the picker uses as a
/// soft penalty; aggregators don't surface a directly comparable number.
fn external_quote_to_route(quote: ExternalQuote) -> SwapRoute {
    SwapRoute {
        steps: vec![quote.swap_step],
        expected_output: quote.expected_output,
        gas_estimate: quote.gas_estimate,
        price_impact: Decimal::new(3, 3), // 0.3% placeholder
    }
}

/// Convert a `Decimal` slippage in `[0, 1)` (e.g. `0.005` for 0.5%) into a
/// bps `u16` (`50`). Saturates at 9999 bps because ≥10_000 bps means
/// "everything can be lost" and aggregators reject that anyway.
fn decimal_slippage_to_bps(slippage: Decimal) -> u16 {
    let bps_dec = (slippage * Decimal::from(10_000u64))
        .round_dp_with_strategy(0, rust_decimal::RoundingStrategy::ToZero);
    let bps = bps_dec.to_u64().unwrap_or(0).min(9_999);
    bps as u16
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
