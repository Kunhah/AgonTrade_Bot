//! `FeatureSpec` — the single serialized contract for "give me these feature
//! columns", plus the alignment parameters shared by every computation site.
//!
//! The same JSON spec drives `ml_test` research screens, `MlConfig`
//! training, live bots (`data_requirements`), and the research API — so a
//! feature validated offline is, by construction, the same number the live
//! engine computes.
//!
//! Historically the z-score / smoothing windows were hardcoded separately in
//! `ml_test`'s research screens, the live OFI fetcher, and the funding-fade
//! config defaults — a drift between them silently breaks that guarantee. All
//! defaults live here; per-spec params may still override explicitly.

use serde::{Deserialize, Serialize};

use crate::data::series::SeriesKind;

/// Trailing z-score window (bars or settlement events, per the series' native
/// grid). 96 five-minute bars = 8h — the window the validated OFI divergence
/// filter and live `fetch_recent_ofi_z` both use.
pub const DEFAULT_Z_WINDOW: usize = 96;

/// Trailing smoothing/cumulative window. 8 events for funding (≈2.7 days of
/// 8h settlements), 8 bars for flow.
pub const DEFAULT_CUM_WINDOW: usize = 8;

/// Windows for aligning an external series onto bar timestamps.
///
/// `z_window` is always the z-score window. `cum_window` is the kind's
/// "secondary" window: smoothing for funding/flow, momentum lookback for
/// basis, change-days for macro, rolling-sum window for events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct AlignParams {
    pub z_window: usize,
    pub cum_window: usize,
}

impl Default for AlignParams {
    fn default() -> Self {
        Self {
            z_window: DEFAULT_Z_WINDOW,
            cum_window: DEFAULT_CUM_WINDOW,
        }
    }
}

/// How an irregular event stream is aggregated into a bar-aligned column.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "agg")]
pub enum EventAgg {
    /// Rolling count of events over `cum_window` bars.
    Count,
    /// Rolling sum of |value| over `cum_window` bars.
    Sum,
    /// Rolling sum of sign×value over `cum_window` bars.
    NetSum,
    /// Exponentially decayed sum of sign×value.
    DecayedSum { half_life_bars: f64 },
}

/// Which corpus a spec resolves against. `Core` is the shared `past_data`
/// tree; `User` is a tenant's private uploads (Phase 3) and must never be
/// reachable from a `Core` resolution.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case", tag = "ns")]
pub enum Namespace {
    #[default]
    Core,
    User {
        user_id: uuid::Uuid,
    },
}

/// One declared feature-column group. Serializes to JSON and rides inside
/// `MlConfig.feature_specs`, `IndicatorConfig.data_requirements`, research API
/// requests, and `MlModelSnapshot` (so live inference reconstructs training
/// columns exactly).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeatureSpec {
    pub kind: SeriesKind,
    #[serde(default)]
    pub namespace: Namespace,
    /// None = the bot's / run's own symbol.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Macro series name (e.g. "VIXCLS") or user dataset slug. Required for
    /// `Macro` and `Custom`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<String>,
    /// None = the kind's validated defaults (see [`FeatureSpec::effective_params`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<AlignParams>,
    /// Events/Liquidations only; None = the packaged liquidation column set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_agg: Option<EventAgg>,
    /// Milliseconds after an observation's own timestamp before it is
    /// considered knowable. Defense against lookahead in data whose stamps
    /// are optimistic (user uploads especially). 0 for exchange feeds whose
    /// stamps are exact.
    #[serde(default)]
    pub publish_lag_ms: i64,
    /// Column names of a `Custom` dataset (filled from its metadata at
    /// registration time so `column_names()` stays deterministic).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_columns: Option<Vec<String>>,
}

impl FeatureSpec {
    pub fn new(kind: SeriesKind) -> Self {
        Self {
            kind,
            namespace: Namespace::Core,
            symbol: None,
            dataset: None,
            params: None,
            event_agg: None,
            publish_lag_ms: 0,
            custom_columns: None,
        }
    }

    /// Per-kind validated default windows — the exact values the research
    /// screens established (`ml_test --ic` et al.):
    /// funding 30/8 (settlement events), flow 96/8 (bars), OI 14 (daily),
    /// basis 96/24, macro 60 z / 1 change-day, events 96/8.
    pub fn effective_params(&self) -> AlignParams {
        if let Some(p) = self.params {
            return p;
        }
        match self.kind {
            SeriesKind::Funding => AlignParams { z_window: 30, cum_window: 8 },
            SeriesKind::OpenInterest => AlignParams { z_window: 14, cum_window: 1 },
            SeriesKind::Basis => AlignParams { z_window: 96, cum_window: 24 },
            SeriesKind::Macro | SeriesKind::Custom => AlignParams { z_window: 60, cum_window: 1 },
            _ => AlignParams::default(),
        }
    }

    /// The deterministic column names this spec emits, in emission order.
    /// These match the research vocabulary `ml_test --ic` established, so IC
    /// tables, `ext:` feature keys, and API results all speak the same names.
    pub fn column_names(&self) -> Vec<String> {
        match self.kind {
            SeriesKind::Funding => {
                vec!["funding".into(), "funding_z".into(), "funding_cum".into()]
            }
            SeriesKind::TakerFlow => vec!["ofi".into(), "ofi_z".into(), "ofi_cum".into()],
            SeriesKind::OpenInterest => {
                vec!["oi_level".into(), "oi_change".into(), "oi_change_z".into()]
            }
            SeriesKind::Basis => vec!["basis".into(), "basis_z".into(), "basis_mom".into()],
            SeriesKind::Macro => {
                let tag = macro_tag(self.dataset.as_deref().unwrap_or(""));
                let mut cols = vec![format!("{tag}_chg"), format!("{tag}_chgz")];
                if macro_wants_level(self.dataset.as_deref().unwrap_or("")) {
                    cols.push(format!("{tag}_lvl"));
                }
                cols
            }
            SeriesKind::Liquidations | SeriesKind::Events => match self.event_agg {
                None => vec![
                    "liq_count".into(),
                    "liq_net".into(),
                    "liq_decay".into(),
                    "liq_net_z".into(),
                ],
                Some(EventAgg::Count) => vec!["evt_count".into()],
                Some(EventAgg::Sum) => vec!["evt_sum".into()],
                Some(EventAgg::NetSum) => vec!["evt_net".into()],
                Some(EventAgg::DecayedSum { .. }) => vec!["evt_decay".into()],
            },
            SeriesKind::Custom => {
                let slug = self.dataset.as_deref().unwrap_or("dataset");
                self.custom_columns
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .flat_map(|c| {
                        [
                            format!("user_{slug}_{c}_lvl"),
                            format!("user_{slug}_{c}_chg"),
                            format!("user_{slug}_{c}_chgz"),
                        ]
                    })
                    .collect()
            }
            // Raw kline kinds are the frame's spine, not derived columns.
            SeriesKind::Klines | SeriesKind::PerpKlines => Vec::new(),
        }
    }
}

/// Short research tag for a FRED/macro series file name — the vocabulary
/// `ml_test --ic` established. Unknown series fall back to the lowercased name.
pub fn macro_tag(series: &str) -> String {
    match series {
        "SP500" => "spx".into(),
        "NASDAQCOM" => "ndx".into(),
        "VIXCLS" => "vix".into(),
        "DTWEXBGS" => "dxy".into(),
        "DGS10" => "y10".into(),
        "DGS2" => "y2".into(),
        "FNG" => "fng".into(),
        "SSUPPLY" => "ssup".into(),
        other => other.to_ascii_lowercase(),
    }
}

/// Whether the level z-score is a meaningful column for this macro series
/// (crypto-native sentiment/flow where the level itself matters, per the
/// original screen: extreme fear/greed, stablecoin supply above/below trend).
pub fn macro_wants_level(series: &str) -> bool {
    matches!(series, "FNG" | "SSUPPLY")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_roundtrips_through_json() {
        let spec = FeatureSpec {
            symbol: Some("ETHUSDT".into()),
            dataset: None,
            params: Some(AlignParams { z_window: 48, cum_window: 4 }),
            ..FeatureSpec::new(SeriesKind::Funding)
        };
        let json = serde_json::to_string(&spec).unwrap();
        let back: FeatureSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(spec, back);
    }

    #[test]
    fn minimal_json_uses_defaults() {
        let spec: FeatureSpec = serde_json::from_str(r#"{"kind":"taker_flow"}"#).unwrap();
        assert_eq!(spec.kind, SeriesKind::TakerFlow);
        assert_eq!(spec.namespace, Namespace::Core);
        assert_eq!(spec.effective_params().z_window, DEFAULT_Z_WINDOW);
        assert_eq!(spec.column_names(), vec!["ofi", "ofi_z", "ofi_cum"]);
    }

    #[test]
    fn column_names_match_research_vocabulary() {
        let f = FeatureSpec::new(SeriesKind::Funding);
        assert_eq!(f.column_names(), vec!["funding", "funding_z", "funding_cum"]);
        assert_eq!(f.effective_params().z_window, 30);

        let m = FeatureSpec {
            dataset: Some("VIXCLS".into()),
            ..FeatureSpec::new(SeriesKind::Macro)
        };
        assert_eq!(m.column_names(), vec!["vix_chg", "vix_chgz"]);

        let fng = FeatureSpec {
            dataset: Some("FNG".into()),
            ..FeatureSpec::new(SeriesKind::Macro)
        };
        assert_eq!(fng.column_names(), vec!["fng_chg", "fng_chgz", "fng_lvl"]);

        let l = FeatureSpec::new(SeriesKind::Liquidations);
        assert_eq!(
            l.column_names(),
            vec!["liq_count", "liq_net", "liq_decay", "liq_net_z"]
        );
    }
}
