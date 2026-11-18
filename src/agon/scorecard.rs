//! Readiness: whether the desk has earned the right to touch open positions.
//!
//! Levels 4 and 5 stay shadow-only for every user until **both** hold:
//!
//! 1. The operator sets `AGON_ALLOW_POSITION_ACTIONS=1`.
//! 2. The settled record says the desk's position calls were sound: at least
//!    `AGON_READY_MIN_SAMPLES` (default 30) proposals at level 4+ whose
//!    evidence also supported level 4+, settled at 24h, with
//!    * helped / (helped + hurt) ≥ `AGON_READY_MIN_HIT_RATE` (default 0.6), and
//!    * mean effect after costs > 0.
//!
//! Either missing keeps the cap at level 3. The scorecard is published by the
//! API with every number it used, so the decision can be checked.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;

use super::policy::Level;
use super::store::SettledRow;

pub const READY_HORIZON_MINUTES: i64 = 24 * 60;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct HorizonStats {
    pub horizon_minutes: i64,
    pub settled: usize,
    pub helped: usize,
    pub hurt: usize,
    pub no_difference: usize,
    pub mean_effect: Option<f64>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Scorecard {
    /// Level 4+ calls only, at every horizon.
    pub position_calls: Vec<HorizonStats>,
    /// Every proposal, at every horizon, for context.
    pub all_calls: Vec<HorizonStats>,
    /// Level 4+ calls at 24h, split by what price they were scored on, so a
    /// record built on BTC stand-ins is visible as such.
    pub position_calls_by_basis: Vec<(String, HorizonStats)>,
    pub min_samples: usize,
    pub min_hit_rate: f64,
    pub record_passes: bool,
    pub operator_allows: bool,
    /// Both of the above. What the gate reads.
    pub position_actions_unlocked: bool,
    pub reasons: Vec<String>,
}

fn env_f64(k: &str, default: f64) -> f64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

pub fn operator_allows() -> bool {
    std::env::var("AGON_ALLOW_POSITION_ACTIONS").map(|v| v == "1" || v.eq_ignore_ascii_case("true")).unwrap_or(false)
}

fn stats(rows: &[&SettledRow], horizon: i64) -> HorizonStats {
    let at: Vec<_> = rows.iter().filter(|r| r.horizon_minutes == horizon).collect();
    let count = |v: &str| at.iter().filter(|r| r.verdict == v).count();
    let mean = (!at.is_empty()).then(|| {
        let sum: Decimal = at.iter().map(|r| r.effect).sum();
        (sum / Decimal::from(at.len())).to_f64().unwrap_or(0.0)
    });
    HorizonStats {
        horizon_minutes: horizon,
        settled: at.len(),
        helped: count("helped"),
        hurt: count("hurt"),
        no_difference: count("no_difference"),
        mean_effect: mean,
    }
}

pub fn build(rows: &[SettledRow], operator_allows: bool) -> Scorecard {
    let min_samples = env_f64("AGON_READY_MIN_SAMPLES", 30.0).max(1.0) as usize;
    let min_hit_rate = env_f64("AGON_READY_MIN_HIT_RATE", 0.6).clamp(0.0, 1.0);
    build_with(rows, operator_allows, min_samples, min_hit_rate)
}

pub fn build_with(rows: &[SettledRow], operator_allows: bool, min_samples: usize, min_hit_rate: f64) -> Scorecard {
    let horizons = [60, READY_HORIZON_MINUTES, 7 * 24 * 60];
    let all: Vec<&SettledRow> = rows.iter().collect();
    let position: Vec<&SettledRow> = rows
        .iter()
        .filter(|r| r.level >= Level::ReducePositions && r.evidence_level >= Level::ReducePositions)
        .collect();
    let position_calls: Vec<HorizonStats> = horizons.iter().map(|h| stats(&position, *h)).collect();
    let all_calls = horizons.iter().map(|h| stats(&all, *h)).collect();
    let mut bases: Vec<String> = position.iter().map(|r| r.basis.clone()).collect();
    bases.sort();
    bases.dedup();
    let position_calls_by_basis = bases
        .into_iter()
        .map(|b| {
            let rows: Vec<&SettledRow> = position.iter().copied().filter(|r| r.basis == b).collect();
            let st = stats(&rows, READY_HORIZON_MINUTES);
            (b, st)
        })
        .collect();

    let day = &position_calls[1];
    let decided = day.helped + day.hurt;
    let hit_rate = (decided > 0).then(|| day.helped as f64 / decided as f64);
    let mut reasons = Vec::new();
    if day.settled < min_samples {
        reasons.push(format!("{} of {min_samples} required level-4+ calls settled at 24h", day.settled));
    }
    match hit_rate {
        Some(h) if h < min_hit_rate => reasons.push(format!("hit rate {:.0}% below {:.0}%", h * 100.0, min_hit_rate * 100.0)),
        None => reasons.push("no decided level-4+ calls yet".into()),
        _ => {}
    }
    if day.mean_effect.map(|m| m <= 0.0).unwrap_or(true) {
        reasons.push("mean effect after costs is not positive".into());
    }
    let record_passes = reasons.is_empty();
    if !operator_allows {
        reasons.push("operator flag AGON_ALLOW_POSITION_ACTIONS is off".into());
    }
    Scorecard {
        position_calls,
        all_calls,
        position_calls_by_basis,
        min_samples,
        min_hit_rate,
        record_passes,
        operator_allows,
        position_actions_unlocked: record_passes && operator_allows,
        reasons,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn row(level: Level, evidence: Level, verdict: &str, effect: Decimal) -> SettledRow {
        SettledRow { level, evidence_level: evidence, horizon_minutes: READY_HORIZON_MINUTES, effect, verdict: verdict.into(), basis: "asset".into() }
    }

    #[test]
    fn locked_without_samples_or_flag() {
        let s = build_with(&[], true, 30, 0.6);
        assert!(!s.position_actions_unlocked);
        let rows: Vec<_> = (0..30).map(|_| row(Level::Flatten, Level::Flatten, "helped", dec!(0.02))).collect();
        assert!(!build_with(&rows, false, 30, 0.6).position_actions_unlocked, "operator flag required");
        assert!(build_with(&rows, true, 30, 0.6).position_actions_unlocked);
    }

    #[test]
    fn only_evidence_backed_position_calls_count() {
        let mut rows: Vec<_> = (0..30).map(|_| row(Level::Flatten, Level::BlockEntries, "helped", dec!(0.02))).collect();
        rows.extend((0..5).map(|_| row(Level::BlockEntries, Level::Flatten, "helped", dec!(0.02))));
        let s = build_with(&rows, true, 30, 0.6);
        assert_eq!(s.position_calls[1].settled, 0);
        assert!(!s.position_actions_unlocked);
    }

    #[test]
    fn bad_record_stays_locked() {
        let mut rows: Vec<_> = (0..20).map(|_| row(Level::Flatten, Level::Flatten, "hurt", dec!(-0.03))).collect();
        rows.extend((0..20).map(|_| row(Level::Flatten, Level::Flatten, "helped", dec!(0.01))));
        let s = build_with(&rows, true, 30, 0.6);
        assert!(!s.record_passes);
        assert!(s.reasons.iter().any(|r| r.contains("hit rate")));
    }
}
