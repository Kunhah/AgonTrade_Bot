use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use ethers::types::{Address, U256};

use crate::web3::types::{SwapRoute, SwapStep, DEX};

/// Aggregator interface for finding optimal swap routes
/// This is prepared for future integration with aggregation services
pub struct SwapAggregator {
    /// Whether to use external aggregator services (future implementation)
    use_external_aggregator: bool,
}

impl SwapAggregator {
    /// Create a new SwapAggregator
    pub fn new(use_external_aggregator: bool) -> Self {
        Self {
            use_external_aggregator,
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
            // For now, return a simple direct swap route
            self.get_direct_route(token_in, token_out, amount_in).await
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
        
        // Direct routes through different DEXs
        for dex in [DEX::UniswapV3, DEX::UniswapV2, DEX::SushiSwap, DEX::PancakeSwap] {
            if let Ok(route) = self.get_direct_route_via_dex(token_in, token_out, amount_in, dex).await {
                routes.push(route);
            }
        }
        
        // Future: Add multi-hop routes, aggregator routes, etc.
        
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
    ) -> Result<SwapRoute> {
        // Use Uniswap V3 as default for direct routes
        self.get_direct_route_via_dex(token_in, token_out, amount_in, DEX::UniswapV3).await
    }
    
    /// Get a direct route via specific DEX
    async fn get_direct_route_via_dex(
        &self,
        token_in: Address,
        token_out: Address,
        amount_in: U256,
        dex: DEX,
    ) -> Result<SwapRoute> {
        // Estimate output amount before creating step (to avoid move issues)
        let expected_output = self.estimate_output(token_in, token_out, amount_in, &dex).await?;
        
        let step = SwapStep {
            token_in,
            token_out,
            dex,
            data: Vec::new(), // No additional data for simple swaps
        };
        
        // Estimate gas (simplified)
        let gas_estimate = match dex {
            DEX::UniswapV3 => U256::from(150_000),
            DEX::UniswapV2 | DEX::SushiSwap | DEX::PancakeSwap => U256::from(120_000),
            DEX::Curve => U256::from(200_000),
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
        _token_in: Address,
        _token_out: Address,
        amount_in: U256,
        _dex: &DEX,
    ) -> Result<U256> {
        // Simplified estimation - in production, query actual DEX contracts
        // Assume roughly 1:1 ratio with 0.3% fee
        let fee = amount_in / 333; // ~0.3%
        Ok(amount_in - fee)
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