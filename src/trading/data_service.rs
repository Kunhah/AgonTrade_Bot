//! Live-side resolution of `FeatureSpec`s with per-kind cadence caching.
//!
//! One instance rides on the `TradingEngine`. Handlers ask for series (or
//! ready-made current-bar `ext:` values) instead of calling `data_sources::*`
//! fetchers directly; the service enforces the same polite cadences the
//! handlers used to hand-roll (hourly funding checks etc.) and shares one
//! fetch across every bot on the same (symbol, kind).
//!
//! Column math goes through `data::columns_for_spec` — the same pure function
//! training and research use — which is what keeps a live `ext:funding_z`
//! equal to the one the model was trained on.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use dashmap::DashMap;

use crate::data::{
    columns_for_spec, source_for_spec, DataRegistry, FeatureSpec, FrameContext, SeriesData,
    SeriesKind,
};
use crate::research::bar_duration_ms;

#[derive(Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    symbol: String,
    kind: SeriesKind,
    timeframe: String,
    dataset: Option<String>,
}

struct CachedSeries {
    fetched_ms: i64,
    data: Arc<SeriesData>,
}

pub struct EngineDataService {
    registry: DataRegistry,
    cache: DashMap<CacheKey, CachedSeries>,
}

impl EngineDataService {
    pub fn new(data_dir: impl Into<String>) -> Self {
        Self {
            registry: DataRegistry::new(data_dir.into()),
            cache: DashMap::new(),
        }
    }

    fn ctx(&self, symbol: &str, timeframe: &str) -> FrameContext {
        FrameContext {
            registry: self.registry.clone(),
            symbol: symbol.to_string(),
            // Live sources never read the raw 5m corpus; disk kinds (macro,
            // liquidations) are timeframe-independent files.
            base_timeframe_dir: "5m".to_string(),
            timeframe: timeframe.to_string(),
        }
    }

    /// Kinds served by public REST live; everything else is read from the
    /// shared data volume (which the collectors keep appending to).
    fn is_live_kind(kind: SeriesKind) -> bool {
        matches!(
            kind,
            SeriesKind::Funding | SeriesKind::TakerFlow | SeriesKind::OpenInterest
        )
    }

    /// Refresh cadence per kind — mirrors the polite cadences the handlers
    /// hand-rolled before (funding/OI hourly; flow per bar; slow disk series
    /// hourly re-read).
    fn cadence_ms(kind: SeriesKind, bar_ms: i64) -> i64 {
        match kind {
            SeriesKind::Funding | SeriesKind::OpenInterest => 3_600_000,
            SeriesKind::TakerFlow => bar_ms.max(60_000),
            SeriesKind::Klines | SeriesKind::PerpKlines | SeriesKind::Basis => bar_ms.max(60_000),
            SeriesKind::Macro
            | SeriesKind::Custom
            | SeriesKind::Liquidations
            | SeriesKind::Events => 3_600_000,
        }
    }

    /// Resolve a spec's points, cached per (symbol, kind, timeframe, dataset)
    /// within the kind's cadence window.
    pub async fn series(
        &self,
        spec: &FeatureSpec,
        symbol: &str,
        timeframe: &str,
        now_ms: i64,
    ) -> Result<Arc<SeriesData>> {
        let ctx = self.ctx(symbol, timeframe);
        let bar_ms = ctx.bar_ms();
        let key = CacheKey {
            symbol: symbol.to_string(),
            kind: spec.kind,
            timeframe: timeframe.to_string(),
            dataset: spec.dataset.clone(),
        };
        if let Some(hit) = self.cache.get(&key) {
            if now_ms - hit.fetched_ms < Self::cadence_ms(spec.kind, bar_ms) {
                return Ok(hit.data.clone());
            }
        }
        let source = source_for_spec(spec, &ctx)?;
        let data = if Self::is_live_kind(spec.kind) {
            source.fetch_live(symbol, now_ms).await?
        } else {
            source.load(symbol, None)?
        };
        if data.is_empty() {
            return Err(anyhow!("{:?} for {symbol}: no observations", spec.kind));
        }
        let data = Arc::new(data);
        self.cache.insert(
            key,
            CachedSeries { fetched_ms: now_ms, data: data.clone() },
        );
        Ok(data)
    }

    /// Current-bar `ext:` column values for a set of specs — the live twin of
    /// `ml::build_ext_features_for_candles`. Builds a closed-bar time grid
    /// covering the largest configured window and reads the most recent
    /// defined value per column (matching `fetch_recent_ofi_z`'s
    /// last-closed-bar semantics).
    ///
    /// Fail-closed by construction: any unresolvable spec is an error, and the
    /// caller (strategy ML term / divergence filter) skips rather than guesses.
    pub async fn ext_values(
        &self,
        specs: &[FeatureSpec],
        symbol: &str,
        timeframe: &str,
        now_ms: i64,
    ) -> Result<HashMap<String, f64>> {
        let bar_ms = bar_duration_ms(timeframe);
        if bar_ms <= 0 {
            return Err(anyhow!("invalid timeframe {timeframe}"));
        }
        let lookback = specs
            .iter()
            .map(|s| {
                let p = s.effective_params();
                p.z_window + p.cum_window
            })
            .max()
            .unwrap_or(104)
            .clamp(16, 1000)
            + 10;
        // Only CLOSED bars: the newest grid point is the open of the last bar
        // whose close is <= now.
        let last_closed_open = (now_ms / bar_ms) * bar_ms - bar_ms;
        let times: Vec<i64> = (0..lookback)
            .rev()
            .map(|i| last_closed_open - i as i64 * bar_ms)
            .collect();

        let mut out = HashMap::new();
        for spec in specs {
            let sym = spec.symbol.as_deref().unwrap_or(symbol);
            let cols = if spec.kind == SeriesKind::Custom {
                // Per-column disk resolution (user datasets have no live feed).
                crate::data::frame::resolve_custom_columns(
                    spec,
                    &self.ctx(sym, timeframe),
                    &times,
                    bar_ms,
                    None,
                )?
            } else {
                let data = self.series(spec, sym, timeframe, now_ms).await?;
                // No spot closes live → Basis specs correctly error out here.
                columns_for_spec(spec, &times, bar_ms, None, &data)?
            };
            for (name, col) in cols {
                // Train/live parity: training (`build_dataset_for_target_ext`)
                // requires THIS bar's feature value to be finite and drops the
                // sample otherwise. Live must match — use the current (last)
                // grid bar's value, NOT the latest finite value from some
                // earlier bar. The old `find(finite)` fed the model a stale
                // value it never trained on and could source different columns
                // from different bars. On a genuine gap we error, which the
                // caller treats as "feature unavailable → skip", mirroring the
                // row-drop.
                match col.last().copied().filter(|x| x.is_finite()) {
                    Some(v) => {
                        out.insert(name, v);
                    }
                    None => {
                        return Err(anyhow!("{name}: current bar has no defined value in live window"));
                    }
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cadence_matches_legacy_handler_gates() {
        assert_eq!(EngineDataService::cadence_ms(SeriesKind::Funding, 300_000), 3_600_000);
        assert_eq!(EngineDataService::cadence_ms(SeriesKind::OpenInterest, 300_000), 3_600_000);
        assert_eq!(EngineDataService::cadence_ms(SeriesKind::TakerFlow, 3_600_000), 3_600_000);
    }
}
