//! Unified data layer: one ingestion + alignment surface shared by the live
//! engine, the backtester, and the ML/research tooling.
//!
//! Design contract: feature columns are pure functions of
//! `(bar timestamps, source points, alignment params)` — the *same* code path
//! serves disk-loaded history and live fetches, which is what guarantees
//! train-time and live-time features match. The typed aligners themselves live
//! in `crate::research::ic`; this module owns ingestion (sources, registry)
//! and assembly (frames, specs).

pub mod events;
pub mod frame;
pub mod kline;
pub mod registry;
pub mod series;
pub mod source;
pub mod spec;
pub mod user_datasets;

pub use frame::{
    attach_columns_disk, build_frame_disk, columns_for_spec, source_for_spec, FeatureFrame,
    FrameContext,
};
pub use kline::{load_klines_full, resample_klines_full, taker_flow_from_klines, KlineFull};
pub use registry::{CatalogEntry, DataRegistry};
pub use series::{EventPoint, ScalarPoint, SeriesData, SeriesKind};
pub use source::SeriesSource;
pub use spec::{AlignParams, EventAgg, FeatureSpec, Namespace};
