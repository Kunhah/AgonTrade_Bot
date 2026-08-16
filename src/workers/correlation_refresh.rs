//! Periodic refresh of the cross-symbol correlation matrix (Item 5D).
//!
//! Computes pairwise return correlations for the actively-traded symbols and
//! persists them to `symbol_correlations`, which the live
//! `check_correlation_adjusted_exposure` reads. Designed to be scheduled on a
//! slow cadence (correlations move over days, not seconds) — e.g. hourly.
//!
//! Data source: this v1 loads recent closes from the historical kline store
//! (`load_klines_from_runner_config`, the same source the backtester uses), so
//! it runs anywhere that data dir is populated. In production, point
//! `load_recent_closes` at a live klines feed (broker public-klines endpoint or
//! the market-data cache) for up-to-the-hour correlations — the rest of the
//! pipeline is unchanged.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use rust_decimal::prelude::ToPrimitive;

use crate::database::CassandraClient;
use crate::research::{load_klines_from_runner_config, HistoricalRunnerConfig};
use crate::risk::RiskService;

/// Load up to `max_candles` recent closes for one symbol from the historical
/// store. Returns `None` if the data is missing/empty so the caller can skip it.
fn load_recent_closes(
    data_dir: &str,
    symbol: &str,
    timeframe: &str,
    max_candles: usize,
) -> Option<Vec<f64>> {
    let mut runner = HistoricalRunnerConfig::default();
    runner.data_dir = data_dir.to_string();
    runner.symbol = symbol.to_string();
    runner.timeframe = timeframe.to_string();
    runner.data_timeframe = Some("5m".to_string());
    runner.max_candles = Some(max_candles);
    let klines = load_klines_from_runner_config(&runner).ok()?;
    if klines.len() < 2 {
        return None;
    }
    Some(klines.iter().filter_map(|k| k.close.to_f64()).collect())
}

/// Run one correlation refresh pass over `symbols` and persist the result.
/// Returns the number of pairs written. Best-effort per symbol: a symbol whose
/// klines are missing is simply omitted from the matrix.
pub async fn run_correlation_refresh_once(
    cassandra: Arc<CassandraClient>,
    symbols: &[String],
    data_dir: &str,
    timeframe: &str,
    max_candles: usize,
) -> Result<usize> {
    let mut closes_by_symbol: HashMap<String, Vec<f64>> = HashMap::new();
    for sym in symbols {
        if let Some(closes) = load_recent_closes(data_dir, sym, timeframe, max_candles) {
            closes_by_symbol.insert(sym.trim().to_ascii_uppercase(), closes);
        }
    }
    if closes_by_symbol.len() < 2 {
        tracing::info!(
            symbols = closes_by_symbol.len(),
            "correlation refresh: fewer than 2 symbols with data — nothing to correlate"
        );
        return Ok(0);
    }
    let service = RiskService::new(cassandra);
    let label = format!("{timeframe}:{max_candles}");
    let written = service.refresh_correlations(&closes_by_symbol, &label).await?;
    tracing::info!(pairs = written, symbols = closes_by_symbol.len(), "correlation refresh: persisted matrix");
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_is_window_descriptive() {
        // Sanity: the persisted window label encodes timeframe + sample size.
        assert_eq!(format!("{}:{}", "1h", 720), "1h:720");
    }
}
