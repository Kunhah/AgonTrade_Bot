//! Series kinds and typed payloads.
//!
//! One enum per axis of data the platform knows how to ingest. Payloads stay
//! typed (matching the `research::ic` aligner inputs) rather than flattened to
//! generic `(time, value)` rows — the aligners encode per-kind causality rules
//! (settlement sweeps, forward-fill, +1-day macro stamps) that need the type.

use serde::{Deserialize, Serialize};

use crate::data::kline::KlineFull;
use crate::data_sources::binance_funding::FundingPoint;
use crate::data_sources::bybit_open_interest::OpenInterestPoint;
use crate::research::ic::TakerFlowPoint;

/// Every kind of series the data layer can resolve for a symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeriesKind {
    /// Spot OHLCV klines (the 12-column lossless form).
    Klines,
    /// USDT-perp klines (basis leg).
    PerpKlines,
    /// Funding-rate settlements.
    Funding,
    /// Taker-buy order-flow imbalance derived from kline flow columns.
    TakerFlow,
    /// Open interest observations.
    OpenInterest,
    /// Forced-liquidation event tape.
    Liquidations,
    /// Spot–perp basis (derived: needs spot closes + perp closes).
    Basis,
    /// External macro series (FRED format: SP500, VIXCLS, …).
    Macro,
    /// User-uploaded dataset (namespaced, Phase 3).
    Custom,
    /// Generic irregular event stream (news/calendar later; liquidations are
    /// the first concrete consumer via [`SeriesKind::Liquidations`]).
    Events,
}

/// A generic scalar observation — macro closes, perp closes, custom columns.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ScalarPoint {
    pub time_ms: i64,
    pub value: f64,
}

/// One irregular event. `sign` carries direction where the kind has one
/// (liquidations: +1 = short liquidated / forced buying, -1 = long liquidated
/// / forced selling); `value` is the magnitude (e.g. notional).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct EventPoint {
    pub time_ms: i64,
    pub value: f64,
    pub sign: i8,
}

/// Typed payload returned by a source. Variant must match what the kind's
/// aligner expects; `Scalar` serves macro/basis/custom.
#[derive(Debug, Clone)]
pub enum SeriesData {
    Klines(Vec<KlineFull>),
    Funding(Vec<FundingPoint>),
    TakerFlow(Vec<TakerFlowPoint>),
    OpenInterest(Vec<OpenInterestPoint>),
    Scalar(Vec<ScalarPoint>),
    Events(Vec<EventPoint>),
}

impl SeriesData {
    pub fn len(&self) -> usize {
        match self {
            SeriesData::Klines(v) => v.len(),
            SeriesData::Funding(v) => v.len(),
            SeriesData::TakerFlow(v) => v.len(),
            SeriesData::OpenInterest(v) => v.len(),
            SeriesData::Scalar(v) => v.len(),
            SeriesData::Events(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// First/last observation time, if any — catalog metadata.
    pub fn time_span_ms(&self) -> Option<(i64, i64)> {
        let times: Box<dyn Iterator<Item = i64> + '_> = match self {
            SeriesData::Klines(v) => Box::new(v.iter().map(|k| k.open_time)),
            SeriesData::Funding(v) => Box::new(v.iter().map(|p| p.time_ms)),
            SeriesData::TakerFlow(v) => Box::new(v.iter().map(|p| p.time_ms)),
            SeriesData::OpenInterest(v) => Box::new(v.iter().map(|p| p.time_ms)),
            SeriesData::Scalar(v) => Box::new(v.iter().map(|p| p.time_ms)),
            SeriesData::Events(v) => Box::new(v.iter().map(|p| p.time_ms)),
        };
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        let mut any = false;
        for t in times {
            any = true;
            lo = lo.min(t);
            hi = hi.max(t);
        }
        any.then_some((lo, hi))
    }
}
