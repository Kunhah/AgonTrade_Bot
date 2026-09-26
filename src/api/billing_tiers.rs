//! Single source of truth for the tiered **volume-fee** ladder.
//!
//! The platform monetizes with a small fee on *trade volume* (the notional
//! traded), not on realized profit. The ladder is inverted relative to
//! traditional SaaS pricing: higher tiers (more volume) pay a *lower* fee per
//! trade. This rewards heavy users who generate more absolute fee revenue at
//! smaller percentages, and matches the ladder enforced on-chain by the
//! `epochal_swap` Solana program and the `ArbitrageExecutor` EVM contract.
//!
//! Numbers are kept in basis points to match the on-chain contracts'
//! `fee_bps` argument and the `users.performance_fee_bps` column (retained
//! under its historical name; it now stores the per-user *volume*-fee
//! override in bps). Anything user-facing (descriptions, JSON responses)
//! should derive from these helpers rather than re-stating the rates inline.

/// Master switch for volume-fee monetization. When `false`, no user is
/// charged a volume fee anywhere (trade accrual, options accrual, and on-chain
/// swap quotes all resolve to 0 bps) and the advertised fee copy reads as
/// disabled. The ladder below is preserved so enabling is a one-line flip to
/// `true`; per-user `users.performance_fee_bps` rows are untouched and resume
/// automatically when this is enabled.
pub const VOLUME_FEES_ENABLED: bool = false;

/// Effective volume fee (bps) actually charged to a user, applied to trade
/// notional. Honors the [`VOLUME_FEES_ENABLED`] master switch first, then the
/// per-user override (`stored_bps`, set on the `users` row), then the tier
/// default. This is the only function charge sites should call.
pub fn effective_volume_fee_bps(stored_bps: i32, tier: i32) -> i32 {
    if !VOLUME_FEES_ENABLED {
        return 0;
    }
    if stored_bps > 0 {
        stored_bps
    } else {
        volume_fee_bps_for_tier(tier)
    }
}

/// Advertised volume-fee percentage for the given tier, honoring the master
/// switch. Reads "0%" while fees are disabled.
pub fn effective_volume_fee_percent_for_tier(tier: i32) -> &'static str {
    if !VOLUME_FEES_ENABLED {
        "0%"
    } else {
        volume_fee_percent_for_tier(tier)
    }
}

/// Advertised fee summary, honoring the master switch.
pub fn effective_tiered_volume_summary() -> &'static str {
    if !VOLUME_FEES_ENABLED {
        "No platform fee — you keep 100% of your trades."
    } else {
        tiered_volume_summary()
    }
}

/// Inverted volume-fee ladder, in basis points, charged on trade notional.
///
/// 1 bps = 0.01%. Deliberately ~2 orders of magnitude below a performance
/// fee: a volume fee bites every trade (win or lose), so it must be small.
/// Tier 6+ is treated as enterprise/negotiated and resolves to 0 here; admins
/// set the negotiated value directly on the user row.
pub fn volume_fee_bps_for_tier(tier: i32) -> i32 {
    match tier {
        0 => 25, // Starter:  0.25%
        1 => 20, // Basic:    0.20%
        2 => 15, // Pro:      0.15%
        3 => 10, // Advanced: 0.10%
        4 => 6,  // VIP:      0.06%
        5 => 3,  // Fund:     0.03%
        _ => 0,  // Enterprise / unknown -> negotiated
    }
}

/// Default fee used by unauthenticated quote endpoints (Starter base).
pub const STARTER_VOLUME_FEE_BPS: u16 = 25;

/// Human-readable percentage string (e.g. "0.15%") for the given tier. Used in
/// JSON responses so the displayed copy never drifts from the bps value.
pub fn volume_fee_percent_for_tier(tier: i32) -> &'static str {
    match tier {
        0 => "0.25%",
        1 => "0.20%",
        2 => "0.15%",
        3 => "0.10%",
        4 => "0.06%",
        5 => "0.03%",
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
        6 => "Enterprise",
        // Unknown/out-of-range ints are untrusted input, not the top tier.
        _ => "Starter",
    }
}

/// Stable summary string used by docs / public_trading / evm_swaps responses.
pub fn tiered_volume_summary() -> &'static str {
    "Tiered volume fee on trade notional (higher tier = lower fee): \
     Starter 0.25%, Basic 0.20%, Pro 0.15%, Advanced 0.10%, VIP 0.06%, Fund 0.03%; \
     enterprise custom."
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ladder_is_strictly_decreasing_through_fund() {
        let ladder: Vec<i32> = (0..=5).map(volume_fee_bps_for_tier).collect();
        for window in ladder.windows(2) {
            assert!(
                window[0] > window[1],
                "ladder not strictly decreasing: {:?}",
                ladder
            );
        }
        assert_eq!(volume_fee_bps_for_tier(0), 25);
        assert_eq!(volume_fee_bps_for_tier(5), 3);
        assert_eq!(volume_fee_bps_for_tier(6), 0); // enterprise
    }

    #[test]
    fn volume_fee_is_far_below_a_performance_fee() {
        // Sanity: a volume fee bites every trade, so the whole ladder must
        // stay tiny (well under 1%). Starter is the ceiling.
        assert!(
            volume_fee_bps_for_tier(0) <= 100,
            "starter volume fee too high"
        );
    }

    #[test]
    fn percent_strings_match_bps() {
        for tier in 0..=5 {
            let bps = volume_fee_bps_for_tier(tier);
            let expected = format!("{:.2}%", (bps as f64) / 100.0);
            assert_eq!(volume_fee_percent_for_tier(tier), expected.as_str());
        }
    }

    #[test]
    fn effective_fee_respects_master_switch() {
        if VOLUME_FEES_ENABLED {
            // Ladder + per-user override apply when enabled.
            assert_eq!(effective_volume_fee_bps(0, 2), volume_fee_bps_for_tier(2));
            assert_eq!(effective_volume_fee_bps(40, 2), 40);
            assert_eq!(effective_volume_fee_percent_for_tier(0), "0.25%");
        } else {
            // Disabled: nobody is charged regardless of tier or stored override.
            assert_eq!(effective_volume_fee_bps(0, 0), 0);
            assert_eq!(effective_volume_fee_bps(25, 4), 0);
            assert_eq!(effective_volume_fee_percent_for_tier(0), "0%");
        }
    }

    #[test]
    fn starter_constant_matches_tier_zero() {
        assert_eq!(STARTER_VOLUME_FEE_BPS as i32, volume_fee_bps_for_tier(0));
    }
}
