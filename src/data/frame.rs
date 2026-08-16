//! `FeatureFrame` assembly: klines as the time spine, external series joined
//! on as NaN-padded causal columns.
//!
//! The load-bearing guarantee: [`columns_for_spec`] is a pure function of
//! `(bar timestamps, source points, params)` and is the ONLY place spec →
//! columns happens — the research screens, ML training, the feature-screen
//! API, and the live engine all pass through it, so a feature is the same
//! number everywhere regardless of whether its points came from disk or a
//! live fetch.

use anyhow::{anyhow, bail, Result};

use crate::data::events::{align_events, align_liquidation_events};
use crate::data::kline::{load_klines_full, resample_klines_full, KlineFull};
use crate::data::registry::DataRegistry;
use crate::data::series::{ScalarPoint, SeriesData, SeriesKind};
use crate::data::source::{
    FundingSource, KlineSource, LiquidationSource, MacroSource, OiSource, PerpCloseSource,
    SeriesSource, TakerFlowSource,
};
use crate::data::spec::FeatureSpec;
use crate::research::bar_duration_ms;
use crate::research::ic::{
    align_basis, align_funding, align_macro, align_open_interest, align_taker_flow, BasisPoint,
    MacroPoint,
};

/// Everything needed to resolve specs for one run/bot.
#[derive(Debug, Clone)]
pub struct FrameContext {
    pub registry: DataRegistry,
    /// Default symbol for specs that don't name one.
    pub symbol: String,
    /// On-disk base kline directory, e.g. "5m".
    pub base_timeframe_dir: String,
    /// Target timeframe the frame's bars are on, e.g. "1h".
    pub timeframe: String,
}

impl FrameContext {
    pub fn bar_ms(&self) -> i64 {
        bar_duration_ms(&self.timeframe)
    }
}

/// A kline-time-indexed multi-column dataset.
#[derive(Debug, Clone)]
pub struct FeatureFrame {
    pub symbol: String,
    pub timeframe: String,
    /// Bar open times, strictly increasing; the join key for every column.
    pub times_ms: Vec<i64>,
    /// Same length as `times_ms`.
    pub klines: Vec<KlineFull>,
    /// NaN-padded causal feature columns, each `times_ms.len()` long.
    pub columns: Vec<(String, Vec<f64>)>,
    /// Provenance: the specs that produced `columns`.
    pub specs: Vec<FeatureSpec>,
}

impl FeatureFrame {
    pub fn len(&self) -> usize {
        self.times_ms.len()
    }

    pub fn is_empty(&self) -> bool {
        self.times_ms.is_empty()
    }

    pub fn column(&self, name: &str) -> Option<&[f64]> {
        self.columns
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_slice())
    }

    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|(n, _)| n.as_str()).collect()
    }
}

/// Construct the source for a spec. The registry resolves the namespace to its
/// corpus root, so a `User` spec can never read core paths' siblings and vice
/// versa.
pub fn source_for_spec(spec: &FeatureSpec, ctx: &FrameContext) -> Result<Box<dyn SeriesSource>> {
    let data_dir = ctx.registry.data_dir(&spec.namespace);
    let target_ms = ctx.bar_ms();
    Ok(match spec.kind {
        SeriesKind::Klines => Box::new(KlineSource {
            data_dir,
            timeframe_dir: ctx.base_timeframe_dir.clone(),
        }),
        SeriesKind::PerpKlines => Box::new(KlineSource {
            data_dir,
            timeframe_dir: "perp_5m".to_string(),
        }),
        SeriesKind::Funding => Box::new(FundingSource { data_dir }),
        SeriesKind::TakerFlow => Box::new(TakerFlowSource {
            data_dir,
            base_timeframe_dir: ctx.base_timeframe_dir.clone(),
            target_ms,
            live_interval: ctx.timeframe.clone(),
        }),
        SeriesKind::OpenInterest => Box::new(OiSource { data_dir }),
        SeriesKind::Liquidations | SeriesKind::Events => {
            Box::new(LiquidationSource { data_dir })
        }
        SeriesKind::Basis => Box::new(PerpCloseSource {
            data_dir,
            perp_timeframe_dir: "perp_5m".to_string(),
            target_ms,
        }),
        SeriesKind::Macro => Box::new(MacroSource {
            data_dir,
            series: spec
                .dataset
                .clone()
                .ok_or_else(|| anyhow!("macro spec requires `dataset`"))?,
        }),
        SeriesKind::Custom => bail!("custom datasets resolve via the dataset API (phase 3)"),
    })
}

/// Turn one spec's typed points into its named feature columns — pure, causal,
/// shared by the disk and live paths.
///
/// `publish_lag_ms` shifts as-of-joined observations (funding, OI, macro,
/// custom, events) later in time; it is deliberately NOT applied to the
/// exact-grid joins (taker flow, basis), whose stamps are the bar grid itself.
pub fn columns_for_spec(
    spec: &FeatureSpec,
    times_ms: &[i64],
    bar_ms: i64,
    spot_close: Option<&[f64]>,
    data: &SeriesData,
) -> Result<Vec<(String, Vec<f64>)>> {
    let p = spec.effective_params();
    let lag = spec.publish_lag_ms.max(0);
    let names = spec.column_names();

    let cols: Vec<Vec<f64>> = match (spec.kind, data) {
        (SeriesKind::Funding, SeriesData::Funding(pts)) => {
            let pts = shift_times(pts.clone(), lag, |q| &mut q.time_ms);
            let f = align_funding(times_ms, &pts, p.z_window, p.cum_window);
            vec![f.rate, f.zscore, f.cumulative]
        }
        (SeriesKind::TakerFlow, SeriesData::TakerFlow(pts)) => {
            let f = align_taker_flow(times_ms, pts, p.z_window, p.cum_window);
            vec![f.ofi, f.ofi_z, f.ofi_cum]
        }
        (SeriesKind::OpenInterest, SeriesData::OpenInterest(pts)) => {
            let pts = shift_times(pts.clone(), lag, |q| &mut q.time_ms);
            let f = align_open_interest(times_ms, &pts, p.z_window);
            vec![f.level, f.change, f.change_z]
        }
        (SeriesKind::Basis, SeriesData::Scalar(pts)) => {
            let spot = spot_close
                .ok_or_else(|| anyhow!("basis features need the frame's spot closes"))?;
            let perp: Vec<BasisPoint> = pts
                .iter()
                .map(|s| BasisPoint { time_ms: s.time_ms, perp_close: s.value })
                .collect();
            let f = align_basis(times_ms, spot, &perp, p.z_window, p.cum_window);
            vec![f.basis, f.basis_z, f.basis_mom]
        }
        (SeriesKind::Macro, SeriesData::Scalar(pts)) => {
            let macro_pts: Vec<MacroPoint> = pts
                .iter()
                .map(|s| MacroPoint { date_ms: s.time_ms + lag, value: s.value })
                .collect();
            // cum_window doubles as change-days for scalar series (default 1).
            let f = align_macro(times_ms, &macro_pts, p.cum_window, p.z_window);
            let mut cols = vec![f.chg, f.chg_z];
            if names.len() == 3 {
                cols.push(f.level_z);
            }
            cols
        }
        (SeriesKind::Custom, SeriesData::Scalar(pts)) => {
            // One scalar column per spec resolution; naming comes from
            // custom_columns (exactly one for a resolved column). Level +
            // change + change-z, the align_macro transform family.
            if names.is_empty() {
                bail!("custom spec has no custom_columns metadata");
            }
            let macro_pts: Vec<MacroPoint> = pts
                .iter()
                .map(|s| MacroPoint { date_ms: s.time_ms + lag, value: s.value })
                .collect();
            let f = align_macro(times_ms, &macro_pts, p.cum_window, p.z_window);
            // Emission order per column triple: lvl, chg, chgz.
            vec![f.level_z, f.chg, f.chg_z]
        }
        (SeriesKind::Liquidations | SeriesKind::Events, SeriesData::Events(evs)) => {
            match spec.event_agg {
                None => {
                    let f = align_liquidation_events(times_ms, bar_ms, evs, &p, lag);
                    vec![f.count, f.net, f.decay, f.net_z]
                }
                Some(agg) => vec![align_events(times_ms, bar_ms, evs, agg, &p, lag)],
            }
        }
        (SeriesKind::Klines | SeriesKind::PerpKlines, _) => Vec::new(),
        (kind, _) => bail!("series payload does not match spec kind {kind:?}"),
    };

    if cols.len() != names.len() {
        bail!(
            "{:?} produced {} columns for {} names",
            spec.kind,
            cols.len(),
            names.len()
        );
    }
    Ok(names.into_iter().zip(cols).collect())
}

/// Custom (user-uploaded) datasets carry several value columns; each resolves
/// independently through the per-column loader and the same pure
/// `columns_for_spec`. Requires a `User` namespace — a Core-namespaced Custom
/// spec is a hard error (tenant-safety invariant, not a fallback).
pub fn resolve_custom_columns(
    spec: &FeatureSpec,
    ctx: &FrameContext,
    times_ms: &[i64],
    bar_ms: i64,
    spot_close: Option<&[f64]>,
) -> Result<Vec<(String, Vec<f64>)>> {
    let crate::data::spec::Namespace::User { user_id } = &spec.namespace else {
        bail!("custom datasets require a user namespace");
    };
    let slug = spec
        .dataset
        .as_deref()
        .ok_or_else(|| anyhow!("custom spec requires `dataset`"))?;
    let cols = spec
        .custom_columns
        .as_deref()
        .filter(|c| !c.is_empty())
        .ok_or_else(|| anyhow!("custom spec requires `custom_columns`"))?;
    let mut out = Vec::new();
    for col in cols {
        let pts = crate::data::user_datasets::load_user_dataset_column(
            ctx.registry.root(),
            *user_id,
            slug,
            col,
        )?;
        if pts.is_empty() {
            bail!("dataset {slug} column {col}: no observations");
        }
        let sub = FeatureSpec {
            custom_columns: Some(vec![col.clone()]),
            ..spec.clone()
        };
        out.extend(columns_for_spec(
            &sub,
            times_ms,
            bar_ms,
            spot_close,
            &SeriesData::Scalar(pts),
        )?);
    }
    Ok(out)
}

fn shift_times<T: Clone>(mut pts: Vec<T>, lag: i64, time_mut: impl Fn(&mut T) -> &mut i64) -> Vec<T> {
    if lag > 0 {
        for p in &mut pts {
            *time_mut(p) += lag;
        }
    }
    pts
}

/// Resolve + align every spec against an existing bar grid (disk sources).
/// `strict=false` reproduces the research screens' best-effort behaviour
/// (missing file → note, keep going); `strict=true` is for ML training and
/// bot data requirements, where silently missing features must be an error.
pub fn attach_columns_disk(
    ctx: &FrameContext,
    times_ms: &[i64],
    spot_close: Option<&[f64]>,
    specs: &[FeatureSpec],
    strict: bool,
) -> Result<(Vec<(String, Vec<f64>)>, Vec<String>)> {
    let bar_ms = ctx.bar_ms();
    let mut columns: Vec<(String, Vec<f64>)> = Vec::new();
    let mut notes: Vec<String> = Vec::new();

    for spec in specs {
        let symbol = spec.symbol.as_deref().unwrap_or(&ctx.symbol);
        let resolved = if spec.kind == SeriesKind::Custom {
            resolve_custom_columns(spec, ctx, times_ms, bar_ms, spot_close)
        } else {
            source_for_spec(spec, ctx)
                .and_then(|s| s.load(symbol, None))
                .and_then(|data| {
                    if data.is_empty() {
                        bail!("no observations");
                    }
                    columns_for_spec(spec, times_ms, bar_ms, spot_close, &data)
                })
        };
        match resolved {
            Ok(cols) => {
                for (name, col) in cols {
                    if columns.iter().any(|(n, _)| *n == name) {
                        notes.push(format!("{name}: duplicate column skipped"));
                        continue;
                    }
                    columns.push((name, col));
                }
            }
            Err(e) if strict => {
                return Err(anyhow!("{:?} ({symbol}): {e}", spec.kind));
            }
            Err(e) => notes.push(format!("{:?} ({symbol}): skipped — {e}", spec.kind)),
        }
    }
    Ok((columns, notes))
}

/// Load the kline spine from disk and attach every spec's columns.
pub fn build_frame_disk(
    ctx: &FrameContext,
    range: Option<(i64, i64)>,
    max_candles: Option<usize>,
    specs: &[FeatureSpec],
    strict: bool,
) -> Result<(FeatureFrame, Vec<String>)> {
    let base_ms = bar_duration_ms(&ctx.base_timeframe_dir);
    let target_ms = ctx.bar_ms();
    if base_ms <= 0 || target_ms <= 0 {
        bail!(
            "invalid timeframes base={} target={}",
            ctx.base_timeframe_dir,
            ctx.timeframe
        );
    }
    let data_dir = ctx.registry.data_dir(&crate::data::spec::Namespace::Core);
    let mut klines = load_klines_full(&data_dir, &ctx.symbol, &ctx.base_timeframe_dir, range)?;
    if target_ms != base_ms {
        klines = resample_klines_full(&klines, base_ms, target_ms)?;
    }
    if let Some(max) = max_candles {
        if klines.len() > max {
            klines.drain(..klines.len() - max);
        }
    }
    let times_ms: Vec<i64> = klines.iter().map(|k| k.open_time).collect();
    let spot_close: Vec<f64> = klines.iter().map(|k| k.close).collect();

    let (columns, notes) = attach_columns_disk(ctx, &times_ms, Some(&spot_close), specs, strict)?;
    Ok((
        FeatureFrame {
            symbol: ctx.symbol.clone(),
            timeframe: ctx.timeframe.clone(),
            times_ms,
            klines,
            columns,
            specs: specs.to_vec(),
        },
        notes,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::series::EventPoint;
    use crate::data::spec::{AlignParams, Namespace};
    use crate::data_sources::binance_funding::FundingPoint;

    fn ctx_for(dir: &str) -> FrameContext {
        FrameContext {
            registry: DataRegistry::new(dir.to_string()),
            symbol: "TESTUSDT".into(),
            base_timeframe_dir: "5m".into(),
            timeframe: "5m".into(),
        }
    }

    #[test]
    fn funding_columns_match_direct_aligner_call() {
        let times: Vec<i64> = (0..50).map(|i| i * 300_000).collect();
        let pts: Vec<FundingPoint> = (0..10)
            .map(|i| FundingPoint { time_ms: i * 1_500_000, rate: 0.0001 * (i % 3) as f64 })
            .collect();
        let spec = FeatureSpec {
            params: Some(AlignParams { z_window: 5, cum_window: 3 }),
            ..FeatureSpec::new(SeriesKind::Funding)
        };
        let via_frame = columns_for_spec(
            &spec,
            &times,
            300_000,
            None,
            &SeriesData::Funding(pts.clone()),
        )
        .unwrap();
        let direct = align_funding(&times, &pts, 5, 3);
        assert_eq!(via_frame[0].0, "funding");
        assert_eq!(via_frame[1].0, "funding_z");
        for (a, b) in via_frame[1].1.iter().zip(direct.zscore.iter()) {
            assert!(a.is_nan() && b.is_nan() || (a - b).abs() < 1e-15);
        }
    }

    #[test]
    fn publish_lag_delays_funding_visibility() {
        // One settlement exactly at bar 1's open: visible at bar 1 without lag,
        // only at bar 2 with 1ms lag.
        let times: Vec<i64> = (0..4).map(|i| i * 300_000).collect();
        let pts = vec![FundingPoint { time_ms: 300_000, rate: 0.01 }];
        let mk = |lag: i64| FeatureSpec {
            publish_lag_ms: lag,
            ..FeatureSpec::new(SeriesKind::Funding)
        };
        let no_lag = columns_for_spec(&mk(0), &times, 300_000, None, &SeriesData::Funding(pts.clone())).unwrap();
        let lagged = columns_for_spec(&mk(1), &times, 300_000, None, &SeriesData::Funding(pts)).unwrap();
        assert!(!no_lag[0].1[1].is_nan());
        assert!(lagged[0].1[1].is_nan(), "lagged settlement must not be visible at bar 1");
        assert!(!lagged[0].1[2].is_nan());
    }

    #[test]
    fn payload_kind_mismatch_is_an_error() {
        let times = vec![0i64, 300_000];
        let spec = FeatureSpec::new(SeriesKind::Funding);
        let wrong = SeriesData::Events(vec![EventPoint { time_ms: 0, value: 1.0, sign: 1 }]);
        assert!(columns_for_spec(&spec, &times, 300_000, None, &wrong).is_err());
    }

    #[test]
    fn attach_is_best_effort_unless_strict() {
        let tmp = std::env::temp_dir().join(format!("frame_test_{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let ctx = ctx_for(tmp.to_str().unwrap());
        let times = vec![0i64, 300_000];
        let specs = vec![FeatureSpec::new(SeriesKind::Funding)];

        let (cols, notes) = attach_columns_disk(&ctx, &times, None, &specs, false).unwrap();
        assert!(cols.is_empty());
        assert_eq!(notes.len(), 1, "missing file becomes a note: {notes:?}");

        assert!(attach_columns_disk(&ctx, &times, None, &specs, true).is_err());
        std::fs::remove_dir_all(&tmp).ok();
        let _ = Namespace::Core; // silence unused import in cfg(test)
    }
}
