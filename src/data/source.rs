//! `SeriesSource` — one interface over the two ingestion worlds (disk CSV for
//! research/backtest, public REST for the live engine), per series kind.
//!
//! Implementations are thin wrappers over the existing `data_sources::*` free
//! functions and `research::ic` loaders; the point is a single dispatch/caching
//! surface (the engine data service, the frame builder, the catalog) rather
//! than new fetch logic.

use anyhow::{bail, Result};
use async_trait::async_trait;

use crate::data::events::load_liquidations_csv;
use crate::data::kline::{load_klines_full, taker_flow_from_klines};
use crate::data::series::{ScalarPoint, SeriesData, SeriesKind};
use crate::data_sources::{binance_funding, bybit_open_interest};
use crate::research::ic;

/// A resolvable series. `load` is the disk path (backtest/research);
/// `fetch_live` is the live-engine path and defaults to unsupported so
/// disk-only kinds (macro, liquidation history, custom) fail loudly rather
/// than silently serving stale data.
#[async_trait]
pub trait SeriesSource: Send + Sync {
    fn kind(&self) -> SeriesKind;

    /// Read from the on-disk corpus. `range` filters on observation time,
    /// inclusive; `None` = full history.
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData>;

    /// Fetch the recent live window ending at `now_ms`.
    async fn fetch_live(&self, _symbol: &str, _now_ms: i64) -> Result<SeriesData> {
        bail!("{:?} has no live source", self.kind())
    }
}

fn clip_range<T>(mut v: Vec<T>, range: Option<(i64, i64)>, time: impl Fn(&T) -> i64) -> Vec<T> {
    if let Some((lo, hi)) = range {
        v.retain(|p| {
            let t = time(p);
            t >= lo && t <= hi
        });
    }
    v
}

/// Spot (or any directory-named) klines as the lossless 12-column form.
pub struct KlineSource {
    pub data_dir: String,
    /// Directory under the symbol, e.g. "5m" or "perp_5m".
    pub timeframe_dir: String,
}

#[async_trait]
impl SeriesSource for KlineSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::Klines
    }
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        Ok(SeriesData::Klines(load_klines_full(
            &self.data_dir,
            symbol,
            &self.timeframe_dir,
            range,
        )?))
    }
}

/// Funding settlements: CSV backfill on disk, `fundingRate` endpoint live.
pub struct FundingSource {
    pub data_dir: String,
}

#[async_trait]
impl SeriesSource for FundingSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::Funding
    }
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        let pts = binance_funding::load_funding_csv(&self.data_dir, symbol)?;
        Ok(SeriesData::Funding(clip_range(pts, range, |p| p.time_ms)))
    }
    async fn fetch_live(&self, symbol: &str, _now_ms: i64) -> Result<SeriesData> {
        // Most recent ~1000 settlements (≈333 days at 8h) — covers every live
        // z-window/gate in use.
        let pts = binance_funding::fetch_funding_history(symbol, 1000).await?;
        Ok(SeriesData::Funding(pts))
    }
}

/// Taker-buy order flow: derived from kline flow columns on disk, recent
/// klines endpoint live. Both sides produce base-unit `TakerFlowPoint`s
/// bucketed onto the target bar grid.
pub struct TakerFlowSource {
    pub data_dir: String,
    /// On-disk base kline dir, e.g. "5m".
    pub base_timeframe_dir: String,
    /// Target bar duration to bucket onto (the run/bot timeframe).
    pub target_ms: i64,
    /// Live kline interval string for the same target, e.g. "1h".
    pub live_interval: String,
}

#[async_trait]
impl SeriesSource for TakerFlowSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::TakerFlow
    }
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        let klines = load_klines_full(&self.data_dir, symbol, &self.base_timeframe_dir, range)?;
        Ok(SeriesData::TakerFlow(taker_flow_from_klines(
            &klines,
            self.target_ms,
        )?))
    }
    async fn fetch_live(&self, symbol: &str, now_ms: i64) -> Result<SeriesData> {
        let pts =
            binance_funding::fetch_recent_taker_flow(symbol, &self.live_interval, now_ms).await?;
        Ok(SeriesData::TakerFlow(pts))
    }
}

/// Open interest: merged backfill+live-capture CSV on disk, Bybit range
/// endpoint live (daily granularity, matching the validated z-window's grid).
pub struct OiSource {
    pub data_dir: String,
}

#[async_trait]
impl SeriesSource for OiSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::OpenInterest
    }
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        let pts = bybit_open_interest::load_oi_csv(&self.data_dir, symbol)?;
        Ok(SeriesData::OpenInterest(clip_range(pts, range, |p| p.time_ms)))
    }
    async fn fetch_live(&self, symbol: &str, now_ms: i64) -> Result<SeriesData> {
        // 120 daily points ≈ 4 months — plenty for the 14-day change z-score.
        let start = now_ms - 120 * 86_400_000;
        let pts = bybit_open_interest::fetch_oi_range(symbol, "1d", start, now_ms).await?;
        Ok(SeriesData::OpenInterest(pts))
    }
}

/// Forced-liquidation tape captured by the live collector. Disk only — the
/// free WS feed has no history endpoint, which is why the collector exists.
pub struct LiquidationSource {
    pub data_dir: String,
}

#[async_trait]
impl SeriesSource for LiquidationSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::Liquidations
    }
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        let evs = load_liquidations_csv(&self.data_dir, symbol)?;
        Ok(SeriesData::Events(clip_range(evs, range, |e| e.time_ms)))
    }
}

/// USDT-perp closes for the basis leg (disk `perp_5m`, bucketed to target).
pub struct PerpCloseSource {
    pub data_dir: String,
    pub perp_timeframe_dir: String,
    pub target_ms: i64,
}

#[async_trait]
impl SeriesSource for PerpCloseSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::Basis
    }
    fn load(&self, symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        let pts = ic::load_perp_close_csv(
            &self.data_dir,
            symbol,
            &self.perp_timeframe_dir,
            self.target_ms,
        )?;
        let scalars: Vec<ScalarPoint> = pts
            .into_iter()
            .map(|p| ScalarPoint { time_ms: p.time_ms, value: p.perp_close })
            .collect();
        Ok(SeriesData::Scalar(clip_range(scalars, range, |p| p.time_ms)))
    }
}

/// A daily FRED-format macro series (symbol-independent; `series` is the file
/// name under `{data_dir}/macro/`). Points carry the +1-day causal stamp the
/// loader applies.
pub struct MacroSource {
    pub data_dir: String,
    pub series: String,
}

#[async_trait]
impl SeriesSource for MacroSource {
    fn kind(&self) -> SeriesKind {
        SeriesKind::Macro
    }
    fn load(&self, _symbol: &str, range: Option<(i64, i64)>) -> Result<SeriesData> {
        let pts = ic::load_macro_csv(&self.data_dir, &self.series)?;
        let scalars: Vec<ScalarPoint> = pts
            .into_iter()
            .map(|p| ScalarPoint { time_ms: p.date_ms, value: p.value })
            .collect();
        Ok(SeriesData::Scalar(clip_range(scalars, range, |p| p.time_ms)))
    }
}
