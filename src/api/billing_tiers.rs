//! Single source of truth for the tiered performance-fee ladder.
//!
//! The ladder is inverted relative to traditional SaaS pricing: higher tiers
//! (more volume) pay a *lower* performance fee. This rewards heavy users who
//! generate more absolute fee revenue at smaller percentages, and matches the
//! ladder enforced on-chain by the `SwapPerformance` smart contract.
//!
//! Numbers are kept in basis points to match the on-chain contract's
//! `feeBpsPerSwap` argument and the `users.performance_fee_bps` column.
//! Anything user-facing (descriptions, JSON responses) should derive from
//! these helpers rather than re-stating the rates inline.

/// Master switch for the performance-fee monetization. When `false`, no user
/// is charged a performance fee anywhere (trade accrual, options accrual, and
/// on-chain swap quotes all resolve to 0 bps) and the advertised fee copy reads
/// as disabled. The ladder below is preserved so re-enabling is a one-line flip
/// back to `true`; per-user `users.performance_fee_bps` rows are untouched and
/// resume automatically when this is re-enabled.
pub const PERFORMANCE_FEES_ENABLED: bool = false;

/// Effective performance fee (bps) actually charged to a user. Honors the
/// [`PERFORMANCE_FEES_ENABLED`] master switch first, then the per-user override
/// (`stored_bps`, set on the `users` row), then the tier default. This is the
/// only function charge sites should call.
pub fn effective_performance_fee_bps(stored_bps: i32, tier: i32) -> i32 {
    if !PERFORMANCE_FEES_ENABLED {
        return 0;
    }
    if stored_bps > 0 {
        stored_bps
    } else {
        performance_fee_bps_for_tier(tier)
    }
}

/// Advertised performance-fee percentage for the given tier, honoring the
/// master switch. Reads "0%" while fees are disabled.
pub fn effective_performance_fee_percent_for_tier(tier: i32) -> &'static str {
    if !PERFORMANCE_FEES_ENABLED {
        "0%"
    } else {
        performance_fee_percent_for_tier(tier)
    }
}

/// Advertised fee summary, honoring the master switch.
pub fn effective_tiered_performance_summary() -> &'static str {
    if !PERFORMANCE_FEES_ENABLED {
        "No performance fee — you keep 100% of realized profits."
    } else {
        tiered_performance_summary()
    }
}

/// Inverted performance-fee ladder, in basis points.
///
/// 1 bps = 0.01%. Tier 6+ is treated as enterprise/negotiated and resolves to
/// 0 here; admins set the negotiated value directly on the user row.
pub fn performance_fee_bps_for_tier(tier: i32) -> i32 {
    match tier {
        0 => 1990, // Starter:  19.9%
        1 => 1690, // Basic:    16.9%
        2 => 1390, // Pro:      13.9%
        3 => 990,  // Advanced:  9.9%
        4 => 590,  // VIP:       5.9%
        5 => 290,  // Fund:      2.9%
        _ => 0,    // Enterprise / unknown -> negotiated
    }
}

/// Default fee used by unauthenticated quote endpoints (Starter base).
pub const STARTER_PERFORMANCE_FEE_BPS: u16 = 1990;

/// Human-readable percentage string (e.g. "13.9%") for the given tier. Used in
/// JSON responses so the displayed copy never drifts from the bps value.
pub fn performance_fee_percent_for_tier(tier: i32) -> &'static str {
    match tier {
        0 => "19.9%",
        1 => "16.9%",
        2 => "13.9%",
        3 => "9.9%",
        4 => "5.9%",
        5 => "2.9%",
        _ => "negotiated",
    }
}

pub fn tier_label(tier: i32) -> &'static str {
    match tier {
        0 => "Starter",
        1 => "Basic",
        2 => "Pro",
        3 => "Advanced",
        4 => "VIP",
        5 => "Fund",
        _ => "Enterprise",
    }
}

/// Stable summary string used by docs / public_trading / evm_swaps responses.
/// Inverted relative to the prior schedule.
pub fn tiered_performance_summary() -> &'static str {
    "Tiered performance fee on realized profits (higher tier = lower fee): \
     Starter 19.9%, Basic 16.9%, Pro 13.9%, Advanced 9.9%, VIP 5.9%, Fund 2.9%; \
     enterprise custom."
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ladder_is_strictly_decreasing_through_fund() {
        let ladder: Vec<i32> = (0..=5).map(performance_fee_bps_for_tier).collect();
        for window in ladder.windows(2) {
            assert!(window[0] > window[1], "ladder not strictly decreasing: {:?}", ladder);
        }
        assert_eq!(performance_fee_bps_for_tier(0), 1990);
        assert_eq!(performance_fee_bps_for_tier(5), 290);
        assert_eq!(performance_fee_bps_for_tier(6), 0); // enterprise
    }

    #[test]
    fn percent_strings_match_bps() {
        for tier in 0..=5 {
            let bps = performance_fee_bps_for_tier(tier);
            let expected = format!("{:.1}%", (bps as f64) / 100.0);
            assert_eq!(performance_fee_percent_for_tier(tier), expected.as_str());
        }
    }

    #[test]
    fn effective_fee_respects_master_switch() {
        if PERFORMANCE_FEES_ENABLED {
            // Ladder + per-user override apply when enabled.
            assert_eq!(effective_performance_fee_bps(0, 2), performance_fee_bps_for_tier(2));
            assert_eq!(effective_performance_fee_bps(750, 2), 750);
            assert_eq!(effective_performance_fee_percent_for_tier(0), "19.9%");
        } else {
            // Disabled: nobody is charged regardless of tier or stored override.
            assert_eq!(effective_performance_fee_bps(0, 0), 0);
            assert_eq!(effective_performance_fee_bps(1990, 4), 0);
            assert_eq!(effective_performance_fee_percent_for_tier(0), "0%");
        }
    }

    #[test]
    fn starter_constant_matches_tier_zero() {
        assert_eq!(
            STARTER_PERFORMANCE_FEE_BPS as i32,
            performance_fee_bps_for_tier(0)
        );
    }
}
