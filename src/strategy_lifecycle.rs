//! Strategy lifecycle state machine.
//!
//! A strategy is a first-class research object that moves through a fixed
//! pipeline:
//!
//! ```text
//! Research → Validated → Paper → Live → Deprecated
//! ```
//!
//! The rules below are the platform's core promise — a strategy can NEVER
//! reach live money without (a) sitting in paper trading first and (b) holding
//! passing walk-forward evidence produced from the *exact* config it will
//! trade. This module is pure (no I/O) so every rule is unit-testable; the
//! API layer supplies the evidence lookup.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyStatus {
    /// Being designed / iterated. The only state where config edits are free.
    Research,
    /// Holds passing walk-forward evidence for its current config hash.
    Validated,
    /// Running against live market data with simulated fills.
    Paper,
    /// Trading real money.
    Live,
    /// Retired. History and reports remain queryable forever; the strategy
    /// can be revived, but only back into Research (the pipeline restarts).
    Deprecated,
}

impl StrategyStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Research => "research",
            Self::Validated => "validated",
            Self::Paper => "paper",
            Self::Live => "live",
            Self::Deprecated => "deprecated",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "research" => Some(Self::Research),
            "validated" => Some(Self::Validated),
            "paper" => Some(Self::Paper),
            "live" => Some(Self::Live),
            "deprecated" => Some(Self::Deprecated),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyCategory {
    /// Seeks excess return (funding fade, mean reversion, trend…).
    Alpha,
    /// Seeks risk reduction, not alpha (drawdown shield, vol targeting…).
    RiskOverlay,
}

impl StrategyCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Alpha => "alpha",
            Self::RiskOverlay => "risk_overlay",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "alpha" => Some(Self::Alpha),
            "risk_overlay" | "overlay" | "risk" => Some(Self::RiskOverlay),
            _ => None,
        }
    }
}

/// What a transition demands before it may be committed. The API layer is
/// responsible for actually checking the evidence exists; this module only
/// declares what is required so the rule set lives in one testable place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    /// No evidence needed (the move reduces or maintains risk).
    None,
    /// A persisted walk-forward validation run with verdict "Validated" whose
    /// config_hash matches the strategy's CURRENT config hash. Stale evidence
    /// (from an earlier config) does not count — that's the anti-drift rule.
    PassingWalkForward,
}

/// Decide whether `from → to` is a legal lifecycle move and, if so, what
/// evidence it requires. Errors are complete sentences intended to be shown
/// to the user verbatim — the platform explains WHY, it doesn't just refuse.
pub fn transition_requirement(
    from: StrategyStatus,
    to: StrategyStatus,
) -> Result<Evidence, String> {
    use StrategyStatus::*;
    if from == to {
        return Err(format!(
            "Strategy is already in the '{}' state.",
            from.as_str()
        ));
    }
    match (from, to) {
        // ── Risk-increasing moves: evidence required. ──
        // Promotion to Validated always needs passing walk-forward evidence
        // for the current config.
        (Research, Validated) | (Paper, Validated) => Ok(Evidence::PassingWalkForward),
        // Live is reachable ONLY from Paper, and still re-checks the
        // walk-forward evidence at promotion time. This is the "no strategy
        // jumps from backtest to live" guarantee.
        (Paper, Live) => Ok(Evidence::PassingWalkForward),
        (Research, Live) | (Validated, Live) | (Deprecated, Live) => Err(format!(
            "A strategy cannot go from '{}' directly to 'live'. The pipeline is \
             research → validated → paper → live: it must run in paper trading \
             first, and hold passing walk-forward evidence for its current \
             configuration.",
            from.as_str()
        )),

        // ── Risk-neutral / risk-reducing moves: free. ──
        // Paper trading is simulated fills — it's a research activity, safe
        // from any state that isn't retired.
        (Research, Paper) | (Validated, Paper) | (Live, Paper) => Ok(Evidence::None),
        // Anything can step back to Research (config iteration, demotion).
        (Validated, Research) | (Paper, Research) | (Live, Research) => Ok(Evidence::None),
        // Anything can retire. Nothing is deleted; reports stay.
        (Research, Deprecated)
        | (Validated, Deprecated)
        | (Paper, Deprecated)
        | (Live, Deprecated) => Ok(Evidence::None),
        // Revival restarts the pipeline from the beginning.
        (Deprecated, Research) => Ok(Evidence::None),
        (Deprecated, _) => Err(
            "A deprecated strategy can only be revived back into 'research' — \
             the validation pipeline restarts from the beginning."
                .to_string(),
        ),
        // Same-state moves were rejected before the match; spelled out (not a
        // wildcard) so adding a future status forces this match to be revisited.
        (Research, Research) | (Validated, Validated) | (Paper, Paper) | (Live, Live) => {
            unreachable!("same-state transitions are rejected before the match")
        }
        // Live → Validated would skip the explicit demotion decision; demote
        // to paper or research instead.
        (Live, Validated) => Err(
            "A live strategy cannot move to 'validated' directly. Demote it to \
             'paper' (keep watching it) or 'research' (rework it) instead."
                .to_string(),
        ),
    }
}

/// The verdict string a walk-forward run must carry to count as passing
/// evidence. Single source of truth shared by the transition handler and the
/// walk-forward endpoint (which produces the verdicts).
pub const PASSING_WALK_FORWARD_VERDICT: &str = "Validated";

#[cfg(test)]
mod tests {
    use super::*;
    use StrategyStatus::*;

    #[test]
    fn live_is_only_reachable_from_paper() {
        assert!(transition_requirement(Research, Live).is_err());
        assert!(transition_requirement(Validated, Live).is_err());
        assert!(transition_requirement(Deprecated, Live).is_err());
        assert_eq!(
            transition_requirement(Paper, Live),
            Ok(Evidence::PassingWalkForward)
        );
    }

    #[test]
    fn validation_always_requires_walk_forward_evidence() {
        assert_eq!(
            transition_requirement(Research, Validated),
            Ok(Evidence::PassingWalkForward)
        );
        assert_eq!(
            transition_requirement(Paper, Validated),
            Ok(Evidence::PassingWalkForward)
        );
    }

    #[test]
    fn risk_reducing_moves_are_free() {
        assert_eq!(transition_requirement(Research, Paper), Ok(Evidence::None));
        assert_eq!(transition_requirement(Validated, Paper), Ok(Evidence::None));
        assert_eq!(transition_requirement(Live, Paper), Ok(Evidence::None));
        assert_eq!(transition_requirement(Live, Research), Ok(Evidence::None));
    }

    #[test]
    fn anything_can_deprecate_and_revival_restarts_pipeline() {
        for from in [Research, Validated, Paper, Live] {
            assert_eq!(
                transition_requirement(from, Deprecated),
                Ok(Evidence::None)
            );
        }
        assert_eq!(
            transition_requirement(Deprecated, Research),
            Ok(Evidence::None)
        );
        assert!(transition_requirement(Deprecated, Paper).is_err());
        assert!(transition_requirement(Deprecated, Validated).is_err());
    }

    #[test]
    fn self_transition_is_rejected() {
        assert!(transition_requirement(Paper, Paper).is_err());
    }

    #[test]
    fn live_cannot_slide_back_to_validated() {
        assert!(transition_requirement(Live, Validated).is_err());
    }

    #[test]
    fn status_round_trips_through_strings() {
        for s in [Research, Validated, Paper, Live, Deprecated] {
            assert_eq!(StrategyStatus::parse(s.as_str()), Some(s));
        }
        assert_eq!(StrategyStatus::parse("bogus"), None);
    }
}
