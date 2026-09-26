//! Real copy trading: follow live exchange lead traders and mirror their
//! position deltas into a user's own account.
//!
//! Layers:
//!   - [`source`]  — `LeadTraderSource` trait + normalized types (`LeadTrader`, `LeaderPosition`).
//!   - [`okx`] / [`bitget`] — per-exchange read adapters.
//!   - [`mirror`] — turns a leader's position delta into a scaled, capped order.
//!
//! The `copy_leaderboard_ingestor` worker (see `crate::workers`) drives this:
//! it refreshes leaderboards into `lead_traders`, snapshots followed leaders'
//! positions into `lead_trader_positions`, and hands deltas to the mirror engine.

pub mod bitget;
pub mod mirror;
pub mod okx;
pub mod source;

use std::sync::Arc;
use std::time::Duration;

use source::{Exchange, LeadTraderSource};

/// Build a read source for an exchange, or `None` if we don't have a working
/// adapter for it yet (Bybit/Binance leaderboard trade data is restricted).
pub fn build_source(exchange: Exchange, client: reqwest::Client) -> Option<Arc<dyn LeadTraderSource>> {
    match exchange {
        Exchange::Okx => Some(Arc::new(okx::OkxCopySource::new(client))),
        Exchange::Bitget => Some(Arc::new(bitget::BitgetCopySource::new(client))),
        // Not yet available via a stable public API.
        Exchange::Bybit | Exchange::Binance => None,
    }
}

/// Exchanges that currently have a working lead-trader source.
pub fn enabled_exchanges() -> Vec<Exchange> {
    Exchange::all()
        .into_iter()
        .filter(|e| matches!(e, Exchange::Okx | Exchange::Bitget))
        .collect()
}

/// Shared HTTP client for all copy-trade reads (separate from the low-latency
/// trading client; leaderboard polling is not latency-critical).
pub fn http_client() -> reqwest::Client {
    // One shared instance, cloned per caller. `copytrade_live` builds a source
    // per API request and the leaderboard ingestor builds one per cycle; a
    // fresh client each time re-created the TLS config and started with an
    // empty pool, so every poll re-handshook to venues we already hold warm
    // sockets to.
    static SHARED: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    SHARED
        .get_or_init(|| {
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .user_agent("EpochalQuant-CopyTrade/1.0")
                .build()
                .unwrap_or_default()
        })
        .clone()
}

/// Composite ranking score for ordering leaders in the UI. Rewards risk-adjusted
/// return (ROI tempered by drawdown) and a minimum track record, lightly boosted
/// by follower count as a popularity prior. Pure function of the cached metrics.
pub fn leader_score(roi_pct: f64, max_drawdown_pct: f64, win_rate_pct: f64, trade_days: i64, followers: i64) -> f64 {
    let dd = max_drawdown_pct.abs().max(1.0);
    let risk_adjusted = roi_pct / dd; // Calmar-ish
    let tenure = (trade_days as f64).clamp(0.0, 365.0) / 365.0;
    let popularity = ((followers.max(0) as f64) + 1.0).ln();
    risk_adjusted * 1.0 + (win_rate_pct / 100.0) * 0.5 + tenure * 0.5 + popularity * 0.1
}
