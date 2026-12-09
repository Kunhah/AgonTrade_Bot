//! Graveyard Test: a survivorship-free strategy gate for Solana tokens, on Coingecko onchain data.
//!
//! Takes every Solana pool launched in a window, dead ones included, replays AgonTrade's
//! shield presets (and a breakout rule) on each, compares the survivors-only view with the
//! full cohort, and runs the publication gate (G1/G2/G3, Bonferroni-adjusted). Also checks
//! the tokens in a Solana wallet one by one.
//!
//! Built for the Coingecko "Long Tail" hackathon on Solana (Dec 2026). See docs/GRAVEYARD_TEST.md.
//!
//! Entry points: the `graveyard` binary (src/bin/graveyard.rs) and the read-only API routes
//! in src/api/graveyard.rs.

pub mod coingecko;
pub mod engine;
pub mod gate;
pub mod study;
pub mod wallet;

use anyhow::{bail, Context, Result};
use std::path::{Path, PathBuf};

/// API response cache (git-ignored).
pub const DEFAULT_CACHE_DIR: &str = "past_data/coingecko";
/// Reports written by `graveyard study` and served by `/api/graveyard/report` (git-ignored).
pub const DEFAULT_REPORT: &str = "saved_results/graveyard/report.json";
pub const DEFAULT_COHORT: &str = "saved_results/graveyard/cohort.json";
pub const DEFAULT_RPC: &str = "https://api.mainnet-beta.solana.com";

pub fn cache_dir() -> PathBuf {
    env_nonempty("GRAVEYARD_CACHE_DIR").map(PathBuf::from).unwrap_or_else(|| DEFAULT_CACHE_DIR.into())
}

pub fn report_path() -> PathBuf {
    env_nonempty("GRAVEYARD_REPORT").map(PathBuf::from).unwrap_or_else(|| DEFAULT_REPORT.into())
}

pub fn rpc_url() -> String {
    env_nonempty("GRAVEYARD_SOLANA_RPC_URL").unwrap_or_else(|| DEFAULT_RPC.to_string())
}

pub fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|s| !s.trim().is_empty())
}

/// Default study settings: hourly bars, 0.25% pool fee, impact 0.1×√(order/24h volume) on a
/// $1,000 account, dead = under $1,000 traded in the final 7 days, nothing recovered from a
/// dead pool, 30 days of post-warm-up history to enter the gate, 1,000 placebo paths.
pub fn default_config() -> study::Config {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    study::Config {
        timeframe: "hour".into(),
        end_ts: now,
        dead_after_days: 7.0,
        dead_volume_usd: 1000.0,
        min_eval_days: 30.0,
        costs: engine::Costs { fee: 0.0025, impact_k: 0.1, impact_cap: 0.5, capital_usd: 1000.0, recovery: 0.0 },
        runs: 1000,
        prior_tests: 0,
        seed: 7,
    }
}

pub fn source_label(c: &coingecko::Client) -> String {
    match c.plan() {
        coingecko::Plan::Pro => "Coingecko API (Analyst plan or above)",
        coingecko::Plan::Demo => "Coingecko API (Demo plan: last 180 days only)",
        coingecko::Plan::Public => "GeckoTerminal public API by Coingecko (last 180 days only)",
    }
    .to_string()
}

/// Pools from a cohort JSON (from `graveyard cohort`) or a text file of pool addresses.
pub async fn read_pools(c: &coingecko::Client, path: &Path) -> Result<Vec<coingecko::PoolMeta>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    if let Ok(p) = serde_json::from_str::<Vec<coingecko::PoolMeta>>(&text) {
        return Ok(p);
    }
    let mut out = Vec::new();
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
        if !wallet::is_pubkey(line) {
            bail!("not a pool address: {line}");
        }
        match c.pool(line).await? {
            Some(m) => out.push(m),
            None => eprintln!("skipping {line}: Coingecko doesn't know this pool"),
        }
    }
    Ok(out)
}

pub fn write_json<T: serde::Serialize>(path: &Path, v: &T) -> Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(path, serde_json::to_vec_pretty(v)?)?;
    Ok(())
}
