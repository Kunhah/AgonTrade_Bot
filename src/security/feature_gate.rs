//! Feature gates for the tier-restricted capabilities.
//!
//! One small table mapping each gateable capability to the tier it unlocks at,
//! plus a uniform refusal so every gate produces the same frontend-parseable
//! shape. This is intentionally scoped to the features that are actually gated
//! today rather than a whole-product entitlement registry — add a variant when
//! a new capability needs a gate.
//!
//! # Why 402, not 403
//!
//! Live-trading risk acknowledgement and org policy already return 403. If an
//! "upgrade your plan" refusal shared that code the frontend could not tell
//! "pay us" apart from "accept the disclosure" apart from "your org blocked
//! this". A distinct 402 Payment Required keeps the upgrade prompt
//! unambiguous.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use serde_json::json;

use crate::security::auth::UserTier;

/// A capability whose availability depends on tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Feature {
    /// Inbound TradingView / Pine Script trade webhooks. 3Commas gives this
    /// away; we pair it with the risk layer and charge from Pro.
    InboundWebhooks,
    /// Creating any event-based trigger (notify or trade).
    MarketTriggers,
    /// A trigger whose action places an order (as opposed to notify-only).
    /// Higher than plain triggers because it moves real money on autopilot.
    TradeTriggers,
}

impl Feature {
    /// The lowest tier that unlocks this feature.
    pub fn min_tier(&self) -> UserTier {
        match self {
            // Notify-only alerts are free — a generous entry hook. What scales
            // with tier is how MANY you can run (see triggers API).
            Feature::MarketTriggers => UserTier::Free,
            // Webhooks and autonomous trade triggers both move money without a
            // human in the loop — Pro and up.
            Feature::InboundWebhooks => UserTier::Pro,
            Feature::TradeTriggers => UserTier::Pro,
        }
    }

    /// Stable snake_case identifier used in the refusal payload so the frontend
    /// can key an upgrade prompt off it.
    pub fn key(&self) -> &'static str {
        match self {
            Feature::InboundWebhooks => "inbound_webhooks",
            Feature::MarketTriggers => "market_triggers",
            Feature::TradeTriggers => "trade_triggers",
        }
    }

    /// One-line, user-facing description of what the feature is.
    pub fn label(&self) -> &'static str {
        match self {
            Feature::InboundWebhooks => "TradingView / webhook trade alerts",
            Feature::MarketTriggers => "Event-based triggers",
            Feature::TradeTriggers => "Triggers that place trades",
        }
    }
}

/// Concurrent open-options-position cap per tier. `None` = unlimited.
///
/// Options are available on EVERY tier — the tier decides HOW MANY positions
/// you can hold at once, not whether you can trade them at all. This mirrors how
/// bots/exchanges are packaged: capacity, not access.
pub fn options_position_cap(tier: &UserTier) -> Option<u32> {
    match tier {
        UserTier::Free => Some(3),
        UserTier::Basic => Some(10),
        UserTier::Pro => Some(30),
        UserTier::Advanced => Some(100),
        UserTier::VIP => Some(300),
        UserTier::Fund => Some(1000),
        UserTier::Enterprise => None,
    }
}

/// Concurrent arbitrage-strategy cap per tier. `None` = unlimited.
///
/// Like options, arbitrage is available on every tier and scales by capacity.
/// (The arbitrage MODULE is still globally gated by `ARBITRAGE_MODULE_LOCKED`
/// for contractual reasons; this is the per-tier allowance that applies once it
/// is switched on.) Kept in sync with `TierLimits::for_tier.arbitrage_strategies`.
pub fn arbitrage_strategy_cap(tier: &UserTier) -> Option<u32> {
    match tier {
        UserTier::Free => Some(1),
        UserTier::Basic => Some(2),
        UserTier::Pro => Some(5),
        UserTier::Advanced => Some(15),
        UserTier::VIP => Some(40),
        UserTier::Fund => Some(100),
        UserTier::Enterprise => None,
    }
}

/// True when `tier` may use `feature`.
pub fn allows(tier: &UserTier, feature: Feature) -> bool {
    tier.at_least(feature.min_tier())
}

/// Lowest tier that may CREATE a bot of this strategy type.
///
/// Mirrors how the competitors package strategies — the commodity strategies are
/// cheap, the differentiated ones cost more (Cryptohopper puts market-making and
/// arbitrage on its top tier). `funding_fade` is deliberately Pro: it is our one
/// research-ratified edge, so it is the headline reason to upgrade, but pricing
/// it too high would bury the thing we most want people to find.
///
/// Unknown / plain `signal` bots are ungated (Starter) — the on-ramp must never
/// be blocked. This gates CREATION only; an existing bot of any type keeps
/// running after a downgrade.
pub fn bot_type_min_tier(bot_type: &str) -> UserTier {
    match bot_type {
        // Grid & Donchian are now free — commodity strategies, generous on-ramp.
        // funding_fade (our ratified edge) is the first paid unlock at Basic;
        // the two-sided / basis strategies land at Pro.
        "funding_fade" => UserTier::Basic,
        "market_making" | "cash_carry" => UserTier::Pro,
        // "signal", "grid", "donchian" and anything unrecognised are free.
        _ => UserTier::Free,
    }
}

/// The most-liquid markets, in roughly descending liquidity (base assets only,
/// quote-agnostic). Lower tiers may only trade a prefix of this list; Pro and
/// above trade the full long-tail.
///
/// This is a SOFT gate on purpose: the list is deliberately generous (all the
/// majors + large caps), so it only ever bites on genuinely thin, long-tail
/// names — where slippage and bad fills hurt beginners most. It is not a
/// hard paywall on "real" trading, which stays free on the majors everyone
/// actually starts with.
const MAJOR_PAIRS: &[&str] = &[
    // Top 20 — available to every tier, including Starter.
    "BTC", "ETH", "SOL", "BNB", "XRP", "ADA", "DOGE", "AVAX", "DOT", "MATIC",
    "LINK", "LTC", "BCH", "ATOM", "UNI", "ETC", "XLM", "NEAR", "APT", "FIL",
    // 21–32 — large caps, unlocked at Basic.
    "ARB", "OP", "INJ", "SUI", "TIA", "SEI", "RUNE", "AAVE", "FTM", "ALGO",
    "GRT", "CRV",
];

/// How many of `MAJOR_PAIRS` (the prefix) a tier may trade. `None` means "no
/// restriction — the full long-tail".
fn pair_prefix_for_tier(tier: &UserTier) -> Option<usize> {
    match tier {
        UserTier::Free => Some(20),                 // majors
        UserTier::Basic => Some(MAJOR_PAIRS.len()), // majors + large caps (32)
        // Pro and above: the whole market.
        _ => None,
    }
}

/// Extract the quote-agnostic base asset from a market symbol, e.g.
/// `BTCUSDT`/`BTC-USD`/`btc/usdc` → `BTC`. Longest quote suffix wins so `USDT`
/// isn't mistaken for `USD`.
fn base_asset(symbol: &str) -> String {
    let s: String = symbol
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(|c| c.to_uppercase())
        .collect();
    const QUOTES: &[&str] = &[
        "FDUSD", "BUSD", "TUSD", "USDC", "USDT", "USDD", "DAI", "USD", "EUR", "GBP",
    ];
    for quote in QUOTES {
        if s.len() > quote.len() && s.ends_with(quote) {
            return s[..s.len() - quote.len()].to_string();
        }
    }
    s
}

/// The lowest tier that may trade `symbol`. Long-tail (anything not in
/// `MAJOR_PAIRS`) needs Pro; the large-cap slice needs Basic; the top majors are
/// free.
pub fn pair_min_tier(symbol: &str) -> UserTier {
    let base = base_asset(symbol);
    match MAJOR_PAIRS.iter().position(|m| *m == base) {
        Some(i) if i < 20 => UserTier::Free,
        Some(_) => UserTier::Basic,
        None => UserTier::Pro,
    }
}

/// True when `tier` may trade `symbol`.
pub fn pair_allowed(tier: &UserTier, symbol: &str) -> bool {
    match pair_prefix_for_tier(tier) {
        None => true, // Pro+ — full long-tail
        Some(limit) => {
            let base = base_asset(symbol);
            MAJOR_PAIRS.iter().take(limit).any(|m| *m == base)
        }
    }
}

/// Uniform 402 refusal for creating a bot on a market above the caller's tier.
/// `Ok(())` when allowed.
pub fn require_pair(tier: &UserTier, symbol: &str) -> Result<(), Response> {
    if pair_allowed(tier, symbol) {
        return Ok(());
    }
    let required = pair_min_tier(symbol);
    let body = json!({
        "success": false,
        "error": "upgrade_required",
        "feature": "market_access",
        "feature_label": format!("Trading {symbol}"),
        "current_tier": tier.display_name().to_lowercase(),
        "required_tier": required.display_name().to_lowercase(),
        "message": format!(
            "{} is a longer-tail market available on {} and above. The most-liquid majors are open to every plan.",
            symbol,
            required.display_name()
        ),
    });
    Err((StatusCode::PAYMENT_REQUIRED, Json(body)).into_response())
}

/// Uniform 402 refusal for creating a gated bot type. `Ok(())` when allowed.
pub fn require_bot_type(tier: &UserTier, bot_type: &str) -> Result<(), Response> {
    let required = bot_type_min_tier(bot_type);
    if tier.at_least(required) {
        return Ok(());
    }
    let body = json!({
        "success": false,
        "error": "upgrade_required",
        "feature": format!("bot_type_{bot_type}"),
        "feature_label": format!("{bot_type} strategy"),
        "current_tier": tier.display_name().to_lowercase(),
        "required_tier": required.display_name().to_lowercase(),
        "message": format!(
            "The {} strategy is available on {} and above. Upgrade to create one.",
            bot_type,
            required.display_name()
        ),
    });
    Err((StatusCode::PAYMENT_REQUIRED, Json(body)).into_response())
}

/// A uniform 402 refusal for a gated feature. Returns `Ok(())` when allowed, so
/// a handler reads `require(&tier, Feature::X)?;`.
pub fn require(tier: &UserTier, feature: Feature) -> Result<(), Response> {
    if allows(tier, feature) {
        return Ok(());
    }
    let required = feature.min_tier();
    let body = json!({
        "success": false,
        "error": "upgrade_required",
        "feature": feature.key(),
        "feature_label": feature.label(),
        "current_tier": tier.display_name().to_lowercase(),
        "required_tier": required.display_name().to_lowercase(),
        "message": format!(
            "{} is available on {} and above. Upgrade to unlock it.",
            feature.label(),
            required.display_name()
        ),
    });
    Err((StatusCode::PAYMENT_REQUIRED, Json(body)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhooks_require_pro() {
        assert!(!allows(&UserTier::Free, Feature::InboundWebhooks));
        assert!(!allows(&UserTier::Basic, Feature::InboundWebhooks));
        assert!(allows(&UserTier::Pro, Feature::InboundWebhooks));
        assert!(allows(&UserTier::VIP, Feature::InboundWebhooks));
    }

    #[test]
    fn notify_triggers_are_free_trade_triggers_need_pro() {
        // Notify alerts are a free entry hook (count scales with tier).
        assert!(allows(&UserTier::Free, Feature::MarketTriggers));
        // A trade trigger still needs Pro — it moves money on autopilot.
        assert!(!allows(&UserTier::Basic, Feature::TradeTriggers));
        assert!(allows(&UserTier::Pro, Feature::TradeTriggers));
    }

    #[test]
    fn enterprise_passes_every_gate() {
        for feature in [
            Feature::InboundWebhooks,
            Feature::MarketTriggers,
            Feature::TradeTriggers,
        ] {
            assert!(allows(&UserTier::Enterprise, feature));
        }
    }

    #[test]
    fn options_and_arbitrage_are_available_on_every_tier_but_capacity_scales() {
        // No hard access gate — everyone gets some, and the cap grows.
        assert!(options_position_cap(&UserTier::Free).unwrap() >= 1);
        assert!(
            options_position_cap(&UserTier::Free).unwrap()
                < options_position_cap(&UserTier::Pro).unwrap()
        );
        assert_eq!(options_position_cap(&UserTier::Enterprise), None); // unlimited

        assert!(arbitrage_strategy_cap(&UserTier::Free).unwrap() >= 1);
        assert!(
            arbitrage_strategy_cap(&UserTier::Basic).unwrap()
                < arbitrage_strategy_cap(&UserTier::Advanced).unwrap()
        );
        assert_eq!(arbitrage_strategy_cap(&UserTier::Enterprise), None);
    }

    #[test]
    fn require_returns_ok_when_allowed_and_refuses_otherwise() {
        assert!(require(&UserTier::Pro, Feature::InboundWebhooks).is_ok());
        assert!(require(&UserTier::Free, Feature::InboundWebhooks).is_err());
    }

    #[test]
    fn bot_type_gates_match_the_packaging() {
        // Signal, grid and donchian are all free; funding_fade (our ratified
        // edge) is the first paid unlock at Basic; the two-sided / basis
        // strategies land at Pro.
        assert_eq!(bot_type_min_tier("signal"), UserTier::Free);
        assert_eq!(bot_type_min_tier("grid"), UserTier::Free);
        assert_eq!(bot_type_min_tier("donchian"), UserTier::Free);
        assert_eq!(bot_type_min_tier("funding_fade"), UserTier::Basic);
        assert_eq!(bot_type_min_tier("market_making"), UserTier::Pro);
        assert_eq!(bot_type_min_tier("cash_carry"), UserTier::Pro);
        // Unknown types default to the on-ramp, never accidentally locked.
        assert_eq!(bot_type_min_tier("something_new"), UserTier::Free);
    }

    #[test]
    fn require_bot_type_blocks_below_and_allows_at_or_above() {
        assert!(require_bot_type(&UserTier::Free, "funding_fade").is_err());
        assert!(require_bot_type(&UserTier::Basic, "funding_fade").is_ok());
        assert!(require_bot_type(&UserTier::Free, "market_making").is_err());
        assert!(require_bot_type(&UserTier::Pro, "market_making").is_ok());
        // Signal and grid are always allowed, even on Free.
        assert!(require_bot_type(&UserTier::Free, "signal").is_ok());
        assert!(require_bot_type(&UserTier::Free, "grid").is_ok());
    }

    #[test]
    fn base_asset_strips_any_quote_and_separator() {
        assert_eq!(base_asset("BTCUSDT"), "BTC");
        assert_eq!(base_asset("BTC-USD"), "BTC");
        assert_eq!(base_asset("btc/usdc"), "BTC");
        assert_eq!(base_asset("ETHFDUSD"), "ETH");
        // Longest quote wins: USDT must not be read as USD leaving "BTCT".
        assert_eq!(base_asset("SOLUSDT"), "SOL");
    }

    #[test]
    fn majors_are_open_to_every_tier() {
        for sym in ["BTCUSDT", "ETHUSDT", "SOLUSDT", "LINKUSDT"] {
            assert!(pair_allowed(&UserTier::Free, sym), "{sym} should be free");
        }
    }

    #[test]
    fn large_caps_need_basic_long_tail_needs_pro() {
        // CRV is in the 21–32 large-cap slice → Basic, not Free.
        assert!(!pair_allowed(&UserTier::Free, "CRVUSDT"));
        assert!(pair_allowed(&UserTier::Basic, "CRVUSDT"));
        assert_eq!(pair_min_tier("CRVUSDT"), UserTier::Basic);

        // A long-tail name not in the majors list → Pro.
        assert!(!pair_allowed(&UserTier::Free, "PEPEUSDT"));
        assert!(!pair_allowed(&UserTier::Basic, "PEPEUSDT"));
        assert!(pair_allowed(&UserTier::Pro, "PEPEUSDT"));
        assert_eq!(pair_min_tier("PEPEUSDT"), UserTier::Pro);
    }

    #[test]
    fn pro_and_above_trade_anything() {
        for tier in [UserTier::Pro, UserTier::Advanced, UserTier::VIP, UserTier::Enterprise] {
            assert!(pair_allowed(&tier, "SOMERANDOMTOKENUSDT"));
        }
    }

    #[test]
    fn require_pair_matches_allowance() {
        assert!(require_pair(&UserTier::Free, "BTCUSDT").is_ok());
        assert!(require_pair(&UserTier::Free, "PEPEUSDT").is_err());
        assert!(require_pair(&UserTier::Pro, "PEPEUSDT").is_ok());
    }

    #[test]
    fn trade_trigger_gate_is_at_least_as_strict_as_the_base_trigger_gate() {
        // A user who can place trade triggers can always create triggers.
        for tier in [
            UserTier::Free,
            UserTier::Basic,
            UserTier::Pro,
            UserTier::Advanced,
            UserTier::VIP,
        ] {
            if allows(&tier, Feature::TradeTriggers) {
                assert!(
                    allows(&tier, Feature::MarketTriggers),
                    "{tier:?} can trade-trigger but not create triggers"
                );
            }
        }
    }
}
