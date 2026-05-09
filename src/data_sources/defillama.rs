//! DefiLlama yields client.
//!
//! Used by the Stablecoin Yield featured-leader strategy to source the
//! current APY of a stable LP position. The endpoint is free, public, and
//! requires no auth: <https://yields.llama.fi/pools>. Response includes
//! all yield-bearing pools across hundreds of protocols; we filter to the
//! one we want by project + symbol + stablecoin flag.
//!
//! Phase 2 v1 uses *current* APY only. A richer implementation would pull
//! `https://yields.llama.fi/chart/<pool_id>` for the historical APY series
//! and use that to model variation over the backtest window.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;

const POOLS_URL: &str = "https://yields.llama.fi/pools";
const REQUEST_TIMEOUT_SECS: u64 = 15;

#[derive(Debug, Clone, Deserialize)]
struct PoolsEnvelope {
    pub status: String,
    pub data: Vec<Pool>,
}

/// One row from the DefiLlama pools endpoint. Field set is intentionally
/// minimal — we only deserialize what we use, and let serde drop the rest.
#[derive(Debug, Clone, Deserialize)]
pub struct Pool {
    /// DefiLlama-internal pool UUID. Stable across calls; the
    /// `chart/<id>` endpoint takes this if we ever want history.
    pub pool: String,
    pub project: String,
    pub symbol: String,
    pub chain: Option<String>,
    /// Total APY (base + rewards + IL adjustment if present).
    pub apy: Option<f64>,
    /// TVL in USD — used to break ties when multiple matches exist.
    #[serde(rename = "tvlUsd")]
    pub tvl_usd: Option<f64>,
    pub stablecoin: Option<bool>,
}

fn build_client() -> Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .user_agent("epochalquant-bot/featured-leaders")
        .build()
        .context("failed to build reqwest client")
}

/// Fetch the full list of pools currently tracked by DefiLlama.
pub async fn fetch_pools() -> Result<Vec<Pool>> {
    let client = build_client()?;
    let resp = client
        .get(POOLS_URL)
        .send()
        .await
        .context("defillama request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!(
            "defillama returned non-2xx: {}",
            resp.status()
        ));
    }
    let body: PoolsEnvelope = resp
        .json()
        .await
        .context("defillama response parse failed")?;
    if body.status != "success" {
        return Err(anyhow!("defillama returned status = {}", body.status));
    }
    Ok(body.data)
}

/// Pick the most likely Curve 3pool-style stablecoin LP from a pools
/// vector. Heuristic: project starts with "curve" (case-insensitive),
/// stablecoin == true, symbol contains all of USDC/USDT/DAI, and pick the
/// highest TVL match (3pool itself dominates TVL among these).
pub fn pick_stable_lp_pool(pools: &[Pool], hint_symbol: &str) -> Option<Pool> {
    let symbol_upper = hint_symbol.to_uppercase();
    pools
        .iter()
        .filter(|p| p.project.to_lowercase().contains("curve"))
        .filter(|p| p.stablecoin == Some(true))
        .filter(|p| {
            let s = p.symbol.to_uppercase();
            // Either the user asked for a specific symbol substring, or we
            // fall back to the canonical USDC + USDT pair (3pool's marker).
            if symbol_upper.contains('-') || symbol_upper.contains('/') {
                symbol_upper
                    .split(['-', '/'])
                    .all(|tok| s.contains(tok))
            } else {
                s.contains("USDC") && s.contains("USDT")
            }
        })
        .max_by(|a, b| {
            a.tvl_usd
                .unwrap_or(0.0)
                .partial_cmp(&b.tvl_usd.unwrap_or(0.0))
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(project: &str, symbol: &str, apy: f64, tvl: f64, stable: bool) -> Pool {
        Pool {
            pool: format!("uuid-{project}-{symbol}"),
            project: project.into(),
            symbol: symbol.into(),
            chain: Some("Ethereum".into()),
            apy: Some(apy),
            tvl_usd: Some(tvl),
            stablecoin: Some(stable),
        }
    }

    #[test]
    fn picks_highest_tvl_curve_stable_lp_with_usdc_and_usdt() {
        let pools = vec![
            pool("curve-dex", "DAI-USDC-USDT", 4.2, 100_000_000.0, true),
            pool("curve-dex", "USDC-USDT", 3.1, 200_000_000.0, true),
            pool("curve-dex", "FRAX-USDC", 2.8, 500_000_000.0, true),
            pool("balancer-v2", "DAI-USDC-USDT", 5.0, 300_000_000.0, true),
            pool("curve-dex", "ETH-stETH", 7.0, 1_000_000_000.0, false),
        ];
        let pick = pick_stable_lp_pool(&pools, "curve_3pool").expect("a curve pool");
        assert_eq!(pick.project, "curve-dex");
        assert!(pick.symbol.contains("USDC") && pick.symbol.contains("USDT"));
        // The two matching curve pools are USDC-USDT (200M) and DAI-USDC-USDT
        // (100M); the higher-TVL USDC-USDT wins.
        assert_eq!(pick.symbol, "USDC-USDT");
    }

    #[test]
    fn returns_none_when_no_stable_curve_pool_present() {
        let pools = vec![
            pool("curve-dex", "ETH-stETH", 7.0, 1_000_000_000.0, false),
            pool("aave-v3", "USDC", 3.0, 500_000_000.0, true),
        ];
        assert!(pick_stable_lp_pool(&pools, "curve_3pool").is_none());
    }

    #[test]
    fn hint_symbol_with_separator_is_honored() {
        // If the registry hint specifies tokens explicitly (e.g.
        // "USDC-DAI"), only pools containing both tokens should match.
        let pools = vec![
            pool("curve-dex", "USDC-USDT", 3.0, 200_000_000.0, true),
            pool("curve-dex", "USDC-DAI", 4.0, 50_000_000.0, true),
        ];
        let pick = pick_stable_lp_pool(&pools, "USDC-DAI").expect("dai-usdc pool");
        assert_eq!(pick.symbol, "USDC-DAI");
    }
}
