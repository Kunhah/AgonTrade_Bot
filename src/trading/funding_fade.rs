// Funding-fade strategy (contrarian funding-rate fade).
//
// This is the platform's one walk-forward-validated *return* edge (see
// `bin/ml_test --fpool/--fequity`, t≈3.36, Sharpe≈1.15 net of 10bps taker). It
// fades the crowd: when the trailing z-score of the perpetual funding rate is
// high (longs are crowded and paying), it goes SHORT; when it is very negative
// (shorts crowded), it goes LONG. Signal = -sign(funding_z), traded only when
// |z| clears a conviction gate (the 0.50 quantile of the historical |z|
// distribution — top half), held 24h non-overlapping, equal-weight across a
// curated majors pool (BTC+ETH), 1x notional.
//
// Like `grid.rs` and `funding_yield.rs`, the logic here is PURE and
// side-effect-free: "given the config, the current per-symbol funding z-scores
// and prices, and the positions we currently hold, what should the book do?".
// The async runner that turns these decisions into a (paper) ledger — and, in a
// later validated cut, into broker orders — lives in `engine.rs`.
//
// FAITHFULNESS: the z-score itself is computed by the SAME validated function
// the research uses (`research::ic::align_funding`, z_window=30 settlements ≈
// 10 days at 8h). This module only decides direction/sizing/holds from that z.
//
// SAFETY: live order placement is intentionally gated off in the engine handler
// (mirrors `cash_carry`). A `funding_fade` bot runs as a faithful paper
// simulation until the live-execution integration gate is cleared.

use std::collections::HashMap;

use rust_decimal::{prelude::ToPrimitive, Decimal};
use serde::{Deserialize, Serialize};

/// Conservative taker round-trip cost charged to every closed sleeve, matching
/// the research's 10bps assumption (`run_fequity` `taker_rt = 0.0010`).
pub const TAKER_RT: f64 = 0.0010;

/// Default trailing window (in funding settlement events) for the z-score. 30
/// settlements ≈ 10 days at Binance's 8h funding cadence — the validated value.
/// NOTE: settlement-count-based, deliberately NOT `data::spec::DEFAULT_Z_WINDOW`
/// (which is bar-based, used for flow/OFI series).
pub const DEFAULT_Z_WINDOW: usize = 30;
/// Default cumulative-pressure window passed to `align_funding` (unused by the
/// fade decision but part of the shared feature call).
pub const DEFAULT_CUM_WINDOW: usize = crate::data::spec::DEFAULT_CUM_WINDOW;
/// Default conviction gate: trade only the top 50% of |z| (0.50 quantile).
pub const DEFAULT_GATE_QUANTILE: f64 = 0.50;
/// Default non-overlapping hold, in hours.
pub const DEFAULT_HOLD_HOURS: u32 = 24;
/// Cumulative-funding window (in settlements) for the PERSISTENCE filter — ~7d at
/// Binance's 8h cadence (the validated `--fpersist`/`--fstack` value).
pub const DEFAULT_PERSIST_CUM_WINDOW: usize = 21;
/// Default persistence gate: skip when crowded-direction cumulative funding is in
/// the top 25% of its historical magnitude (0.75 quantile).
pub const DEFAULT_PERSIST_QUANTILE: f64 = 0.75;

/// User-facing configuration for a funding-fade bot. Rides on the
/// `indicator_config` JSON column (like `GridConfig`/`CashCarryConfig`) so it
/// needs no Cassandra schema change.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingFadeConfig {
    /// Pool to fade, equal-weighted. Validated for majors only (BTCUSDT,
    /// ETHUSDT) — funding_z is noise on smaller alts, so extra symbols are
    /// experimental.
    pub symbols: Vec<String>,
    /// Total quote (e.g. USDT) notional deployed across the pool. Each symbol
    /// gets an equal `total_quote / symbols.len()` sleeve at 1x.
    pub total_quote: Decimal,
    /// Trailing z-score window in settlement events. `None` → 30 (validated).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub z_window: Option<usize>,
    /// Conviction gate as a quantile of the historical |z| distribution.
    /// `None` → 0.50 (top half, validated).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate_quantile: Option<f64>,
    /// Non-overlapping hold in hours. `None` → 24 (validated).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_hours: Option<u32>,
    /// Decimal places to round base order quantity to for the venue LOT_SIZE
    /// (live execution only). `None` → 3 (fits BTC/ETH USDT-perp 0.001 lot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_scale: Option<u32>,
    /// Order-flow DIVERGENCE filter (research `ml_test --ofilter`): when `true`,
    /// only open a fade if the live order flow is turning AGAINST the crowded
    /// funding side — i.e. `sign(ofi_z) != sign(funding_z)`. This skips the
    /// "fade into momentum" entries (flow still confirming the crowd) that caused
    /// the funding fade's 2025 loss year. Validated to cut that year from ~−74%
    /// to ~−9% (1d hold) while keeping the bull years. `None`/`false` → off
    /// (baseline behaviour, fully backward-compatible). When on but the live OFI
    /// is unavailable for a symbol, that symbol does NOT open (fail-closed:
    /// require confirmation to enter).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ofi_divergence_filter: Option<bool>,
    /// Funding PERSISTENCE filter (research `ml_test --fstack`/`--fpersist`): when
    /// `true`, skip the fade when the trailing ~7-day CUMULATIVE funding is still
    /// piled up in the crowded direction beyond its typical magnitude — i.e.
    /// structural, sustained crowding (a trend) rather than a fresh transient
    /// spike (which reverts). Stacks with the OFI divergence filter: lifts the
    /// per-trade edge and the worst-year return further, at the cost of fewer
    /// trades. `None`/`false` → off. Needs the live cumulative funding + its
    /// historical gate; when unavailable it FAILS OPEN (does not block the fade).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence_filter: Option<bool>,
}

impl FundingFadeConfig {
    pub fn z_window(&self) -> usize {
        self.z_window.filter(|w| *w >= 2).unwrap_or(DEFAULT_Z_WINDOW)
    }
    pub fn gate_quantile(&self) -> f64 {
        self.gate_quantile
            .filter(|q| *q > 0.0 && *q < 1.0)
            .unwrap_or(DEFAULT_GATE_QUANTILE)
    }
    pub fn hold_hours(&self) -> u32 {
        self.hold_hours.filter(|h| *h >= 1).unwrap_or(DEFAULT_HOLD_HOURS)
    }
    pub fn hold_ms(&self) -> i64 {
        self.hold_hours() as i64 * 3_600_000
    }
    /// Decimal places for live order-quantity rounding (venue lot precision).
    pub fn quantity_scale(&self) -> u32 {
        self.quantity_scale.unwrap_or(3)
    }
    /// Whether the order-flow divergence filter is enabled (default off).
    pub fn ofi_divergence_filter(&self) -> bool {
        self.ofi_divergence_filter.unwrap_or(false)
    }
    /// Whether the funding persistence filter is enabled (default off).
    pub fn persistence_filter(&self) -> bool {
        self.persistence_filter.unwrap_or(false)
    }
    /// Equal-weight notional per sleeve, in quote units (f64 for the paper
    /// ledger). Empty pool → 0.
    pub fn sleeve_notional(&self) -> f64 {
        let n = self.symbols.len();
        if n == 0 {
            return 0.0;
        }
        self.total_quote.to_f64().unwrap_or(0.0) / n as f64
    }
}

/// One open paper sleeve.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FadePosition {
    pub symbol: String,
    /// +1.0 (long) or -1.0 (short).
    pub dir: f64,
    pub entry_ms: i64,
    pub entry_price: f64,
    pub notional: f64,
}

/// Per-bot persisted strategy state (paper ledger). Serialized to Valkey.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FundingFadeState {
    pub positions: Vec<FadePosition>,
    /// Per-symbol conviction gate threshold, recomputed periodically from the
    /// historical |z| distribution.
    #[serde(default)]
    pub gate: HashMap<String, f64>,
    /// Per-symbol PERSISTENCE gate (crowded-direction cumulative-funding quantile),
    /// recomputed alongside `gate`. Empty when the persistence filter is off.
    #[serde(default)]
    pub persist_gate: HashMap<String, f64>,
    /// Cumulative realized P&L of the paper ledger, in quote units.
    #[serde(default)]
    pub realized_pnl: f64,
    #[serde(default)]
    pub last_fetch_ms: i64,
    #[serde(default)]
    pub last_gate_ms: i64,
    #[serde(default)]
    pub initialized: bool,
}

/// A current observation for one pool symbol at decision time.
#[derive(Debug, Clone)]
pub struct SymbolObs {
    pub symbol: String,
    /// Current trailing funding z-score (from `align_funding`).
    pub z: f64,
    /// Conviction gate threshold for this symbol.
    pub gate: f64,
    /// Current mark/last price (quote per base).
    pub price: f64,
    /// Current live order-flow z-score (`ofi_z` from `align_taker_flow`), used by
    /// the divergence filter. `None` when the filter is off or live flow is
    /// unavailable for this symbol.
    pub ofi_z: Option<f64>,
    /// Current trailing ~7d cumulative funding (from `align_funding`), for the
    /// persistence filter. `None` when the filter is off / unavailable.
    pub cum: Option<f64>,
    /// Persistence gate: the typical magnitude of crowded-direction cumulative
    /// funding (historical quantile). Sustained crowding beyond it → skip.
    /// `None` when the filter is off / unavailable.
    pub persist_gate: Option<f64>,
}

/// What `decide` intends this tick. `decide` is a pure state-machine: it opens
/// and closes positions in `state` but does NOT book P&L — the caller decides
/// how (the paper ledger via [`paper_pnl`]; the live path via real fills). The
/// `Closed` variant carries everything needed to price the round trip.
#[derive(Debug, Clone, PartialEq)]
pub enum FadeAction {
    Opened {
        symbol: String,
        dir: f64,
        notional: f64,
        entry_price: f64,
    },
    Closed {
        symbol: String,
        dir: f64,
        entry_price: f64,
        exit_price: f64,
        notional: f64,
    },
}

/// Paper P&L of a `Closed` action, net of the taker round trip — the same
/// `dir*(exit/entry-1)*notional - taker_rt*notional` the research books. Returns
/// 0 for non-close actions or a degenerate entry price.
pub fn paper_pnl(action: &FadeAction) -> f64 {
    match action {
        FadeAction::Closed {
            dir,
            entry_price,
            exit_price,
            notional,
            ..
        } if *entry_price > 0.0 => {
            dir * (exit_price / entry_price - 1.0) * notional - TAKER_RT * notional
        }
        _ => 0.0,
    }
}

/// `q`-quantile of a slice (lifted verbatim from the `ml_test` research harness
/// so the gate matches the backtest). Input need not be sorted.
pub fn quantile_unsorted(values: &[f64]) -> impl Fn(f64) -> f64 {
    let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    move |q: f64| {
        if sorted.is_empty() {
            return f64::NAN;
        }
        if q <= 0.0 {
            return sorted[0];
        }
        if q >= 1.0 {
            return sorted[sorted.len() - 1];
        }
        let pos = q * (sorted.len() - 1) as f64;
        let lo = pos.floor() as usize;
        let hi = (lo + 1).min(sorted.len() - 1);
        let frac = pos - lo as f64;
        sorted[lo] * (1.0 - frac) + sorted[hi] * frac
    }
}

/// Conviction gate = `q`-quantile of the historical |z| distribution. Matches
/// the research's `quantile(train_abs, q)` (no look-ahead: feed only past z's).
pub fn gate_threshold(zscores: &[f64], q: f64) -> f64 {
    let abs: Vec<f64> = zscores
        .iter()
        .copied()
        .filter(|z| z.is_finite())
        .map(f64::abs)
        .collect();
    if abs.len() < 100 {
        // Too little history to trust the gate — return +inf so nothing trades
        // until enough settlements accumulate (fail closed, like the research's
        // `if train_abs.len() < 100 { continue }`).
        return f64::INFINITY;
    }
    quantile_unsorted(&abs)(q)
}

/// Persistence gate = `q`-quantile of the historical CROWDED-DIRECTION cumulative
/// funding (`cum · sign(z)`, positive side only). The `decide` filter skips a fade
/// when the current crowded-direction cumulative exceeds this — sustained crowding
/// (a trend) rather than a fresh spike. Returns `+inf` with < 100 samples so the
/// filter is INACTIVE (fails open) until enough history accumulates. `cumulative`
/// and `zscores` are the paired outputs of `align_funding`.
pub fn persist_gate_threshold(cumulative: &[f64], zscores: &[f64], q: f64) -> f64 {
    let crowded: Vec<f64> = cumulative
        .iter()
        .zip(zscores.iter())
        .filter_map(|(c, z)| {
            if c.is_finite() && z.is_finite() && *z != 0.0 {
                Some(c * z.signum())
            } else {
                None
            }
        })
        .filter(|v| *v > 0.0)
        .collect();
    if crowded.len() < 100 {
        return f64::INFINITY;
    }
    quantile_unsorted(&crowded)(q)
}

/// Advance the 24h non-overlapping state machine for the whole pool. Pure: no
/// IO, no broker calls, and it does NOT book P&L — it only opens/closes
/// positions in `state` and returns the intended actions. The caller books the
/// result (paper ledger via [`paper_pnl`]; live path via real fills), which lets
/// the same logic drive both modes.
pub fn decide(
    state: &mut FundingFadeState,
    cfg: &FundingFadeConfig,
    observations: &[SymbolObs],
    now_ms: i64,
) -> Vec<FadeAction> {
    let mut actions = Vec::new();
    let hold_ms = cfg.hold_ms();
    let sleeve = cfg.sleeve_notional();

    for obs in observations {
        // 1. Close an open sleeve whose hold has elapsed. P&L is booked by the
        //    caller from the `Closed` action (see `paper_pnl`).
        if let Some(idx) = state.positions.iter().position(|p| p.symbol == obs.symbol) {
            let expired = now_ms - state.positions[idx].entry_ms >= hold_ms;
            if expired && obs.price > 0.0 {
                // `positions` is only ever located by symbol (`.position()` /
                // `.any()`), never by index-order, so an O(1) swap_remove is
                // correct here and avoids shifting the tail on every close.
                let pos = state.positions.swap_remove(idx);
                actions.push(FadeAction::Closed {
                    symbol: pos.symbol,
                    dir: pos.dir,
                    entry_price: pos.entry_price,
                    exit_price: obs.price,
                    notional: pos.notional,
                });
            }
        }

        // 2. Open when flat, gated, and the z is a real, conviction-clearing
        //    fade signal. Non-overlapping: a just-closed sleeve can re-open this
        //    same tick if still gated (matches advancing by the hold horizon).
        let flat = !state.positions.iter().any(|p| p.symbol == obs.symbol);
        let gated = obs.z.is_finite()
            && obs.gate.is_finite()
            && obs.z != 0.0
            && obs.z.abs() >= obs.gate;
        // Order-flow divergence filter: only enter when live flow OPPOSES the
        // crowded funding side. Off → always passes. On but flow missing →
        // fail-closed (don't enter; we can't confirm divergence).
        let flow_ok = if cfg.ofi_divergence_filter() {
            obs.ofi_z
                .filter(|o| o.is_finite() && *o != 0.0)
                .map_or(false, |o| o.signum() != obs.z.signum())
        } else {
            true
        };
        // Persistence filter: skip when trailing cumulative funding is still piled
        // up in the crowded direction beyond its typical magnitude (sustained
        // crowding / trend). Off → always passes. On but data missing → fail-open
        // (we can't identify sustained crowding, so we don't block).
        let persist_ok = if cfg.persistence_filter() {
            match (obs.cum, obs.persist_gate) {
                (Some(cum), Some(g)) if cum.is_finite() && g.is_finite() => {
                    cum * obs.z.signum() < g
                }
                _ => true,
            }
        } else {
            true
        };
        if flat && gated && flow_ok && persist_ok && obs.price > 0.0 && sleeve > 0.0 {
            let dir = -obs.z.signum();
            state.positions.push(FadePosition {
                symbol: obs.symbol.clone(),
                dir,
                entry_ms: now_ms,
                entry_price: obs.price,
                notional: sleeve,
            });
            actions.push(FadeAction::Opened {
                symbol: obs.symbol.clone(),
                dir,
                notional: sleeve,
                entry_price: obs.price,
            });
        }
    }

    actions
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> FundingFadeConfig {
        FundingFadeConfig {
            symbols: vec!["BTCUSDT".into(), "ETHUSDT".into()],
            total_quote: Decimal::from(10000),
            z_window: None,
            gate_quantile: None,
            hold_hours: None,
            quantity_scale: None,
            ofi_divergence_filter: None,
            persistence_filter: None,
        }
    }

    /// Test helper: a SymbolObs with no live order flow (filter-off default).
    fn obs(symbol: &str, z: f64, gate: f64, price: f64) -> SymbolObs {
        SymbolObs { symbol: symbol.into(), z, gate, price, ofi_z: None, cum: None, persist_gate: None }
    }

    #[test]
    fn defaults_match_validated_config() {
        let c = cfg();
        assert_eq!(c.z_window(), 30);
        assert_eq!(c.gate_quantile(), 0.50);
        assert_eq!(c.hold_hours(), 24);
        assert_eq!(c.hold_ms(), 24 * 3_600_000);
        // Equal weight across 2 symbols.
        assert_eq!(c.sleeve_notional(), 5000.0);
    }

    #[test]
    fn fades_the_crowd_short_on_positive_z() {
        let mut st = FundingFadeState::default();
        let o = vec![obs("BTCUSDT", 2.0, 1.0, 100.0)];
        let acts = decide(&mut st, &cfg(), &o, 0);
        assert_eq!(acts.len(), 1);
        assert_eq!(st.positions.len(), 1);
        // Positive z (longs crowded) → SHORT.
        assert_eq!(st.positions[0].dir, -1.0);
        assert_eq!(st.positions[0].notional, 5000.0);
    }

    #[test]
    fn goes_long_on_negative_z() {
        let mut st = FundingFadeState::default();
        let o = vec![obs("BTCUSDT", -1.5, 1.0, 100.0)];
        decide(&mut st, &cfg(), &o, 0);
        assert_eq!(st.positions[0].dir, 1.0);
    }

    #[test]
    fn below_gate_does_not_trade() {
        let mut st = FundingFadeState::default();
        let o = vec![obs("BTCUSDT", 0.5, 1.0, 100.0)];
        let acts = decide(&mut st, &cfg(), &o, 0);
        assert!(acts.is_empty());
        assert!(st.positions.is_empty());
    }

    #[test]
    fn holds_until_expiry_then_closes_with_pnl_net_of_taker() {
        let mut st = FundingFadeState::default();
        let c = cfg();
        // Open short at 100.
        decide(&mut st, &c, &[obs("BTCUSDT", 2.0, 1.0, 100.0)], 0);
        // Before 24h: still holding, no action even if price moved.
        let acts = decide(&mut st, &c, &[obs("BTCUSDT", 2.0, 1.0, 90.0)], 3_600_000);
        assert!(acts.is_empty());
        assert_eq!(st.positions.len(), 1);
        // At 24h with price down to 90: short profits. The paper caller books it.
        // gross = (-1)*(90/100-1)*5000 = +500; net = 500 - 0.0010*5000 = 495.
        let acts = decide(&mut st, &c, &[obs("BTCUSDT", 2.0, 1.0, 90.0)], c.hold_ms());
        let closed = acts
            .iter()
            .find(|a| matches!(a, FadeAction::Closed { .. }))
            .expect("a close action");
        // decide() itself does not book P&L.
        assert_eq!(st.realized_pnl, 0.0);
        assert!((paper_pnl(closed) - 495.0).abs() < 1e-6);
        // Non-overlapping re-entry at the new price.
        assert_eq!(st.positions.len(), 1);
        assert_eq!(st.positions[0].entry_price, 90.0);
    }

    fn cfg_filtered() -> FundingFadeConfig {
        let mut c = cfg();
        c.ofi_divergence_filter = Some(true);
        c
    }

    #[test]
    fn divergence_filter_opens_when_flow_opposes_the_crowd() {
        // z=+2 (longs crowded → fade SHORT). Flow z negative (aggressive selling,
        // opposite sign) → DIVERGENCE → the entry is allowed.
        let mut st = FundingFadeState::default();
        let o = vec![SymbolObs {
            symbol: "BTCUSDT".into(),
            z: 2.0,
            gate: 1.0,
            price: 100.0,
            ofi_z: Some(-1.5),
            cum: None,
            persist_gate: None,
        }];
        let acts = decide(&mut st, &cfg_filtered(), &o, 0);
        assert_eq!(acts.len(), 1);
        assert_eq!(st.positions[0].dir, -1.0);
    }

    #[test]
    fn divergence_filter_blocks_when_flow_confirms_the_crowd() {
        // z=+2 and flow z ALSO positive (still aggressive buying = fading into
        // momentum, the 2025 failure mode) → AGREE → entry suppressed.
        let mut st = FundingFadeState::default();
        let o = vec![SymbolObs {
            symbol: "BTCUSDT".into(),
            z: 2.0,
            gate: 1.0,
            price: 100.0,
            ofi_z: Some(1.2),
            cum: None,
            persist_gate: None,
        }];
        let acts = decide(&mut st, &cfg_filtered(), &o, 0);
        assert!(acts.is_empty());
        assert!(st.positions.is_empty());
    }

    #[test]
    fn divergence_filter_fails_closed_when_flow_unavailable() {
        // Filter on but no live OFI → can't confirm divergence → don't enter.
        let mut st = FundingFadeState::default();
        let o = vec![SymbolObs {
            symbol: "BTCUSDT".into(),
            z: 2.0,
            gate: 1.0,
            price: 100.0,
            ofi_z: None,
            cum: None,
            persist_gate: None,
        }];
        let acts = decide(&mut st, &cfg_filtered(), &o, 0);
        assert!(acts.is_empty());
    }

    #[test]
    fn persistence_filter_skips_sustained_crowding_but_allows_fresh_spike() {
        // z=+2 (longs crowded → fade SHORT). Persistence gate = 0.01.
        let mut cfg_p = cfg();
        cfg_p.persistence_filter = Some(true);
        // Sustained: cumulative funding piled up in the crowded (+) direction past
        // the gate → skip (structural trend, the fade gets run over).
        let mut st = FundingFadeState::default();
        let o = vec![SymbolObs {
            symbol: "BTCUSDT".into(),
            z: 2.0,
            gate: 1.0,
            price: 100.0,
            ofi_z: None,
            cum: Some(0.02),
            persist_gate: Some(0.01),
        }];
        assert!(decide(&mut st, &cfg_p, &o, 0).is_empty());
        // Fresh transient spike: small/opposite cumulative → below the gate → fade allowed.
        let mut st2 = FundingFadeState::default();
        let o2 = vec![SymbolObs {
            symbol: "BTCUSDT".into(),
            z: 2.0,
            gate: 1.0,
            price: 100.0,
            ofi_z: None,
            cum: Some(0.001),
            persist_gate: Some(0.01),
        }];
        assert_eq!(decide(&mut st2, &cfg_p, &o2, 0).len(), 1);
    }

    #[test]
    fn filter_off_ignores_flow_entirely() {
        // Same agreeing flow that would block above, but filter off → still trades.
        let mut st = FundingFadeState::default();
        let o = vec![SymbolObs {
            symbol: "BTCUSDT".into(),
            z: 2.0,
            gate: 1.0,
            price: 100.0,
            ofi_z: Some(1.2),
            cum: None,
            persist_gate: None,
        }];
        let acts = decide(&mut st, &cfg(), &o, 0);
        assert_eq!(acts.len(), 1);
    }

    #[test]
    fn gate_threshold_fails_closed_without_enough_history() {
        // < 100 finite samples → +inf so nothing trades yet.
        let few: Vec<f64> = (0..50).map(|i| i as f64 * 0.01).collect();
        assert!(gate_threshold(&few, 0.5).is_infinite());
    }

    #[test]
    fn gate_threshold_is_median_of_abs_for_q_half() {
        // 201 symmetric values: |z| ranges 0..=100 twice over; median |z| ≈ 50.
        let mut zs: Vec<f64> = Vec::new();
        for i in 0..=100 {
            zs.push(i as f64);
            zs.push(-(i as f64));
        }
        let g = gate_threshold(&zs, 0.5);
        assert!((g - 50.0).abs() < 1.0, "median |z| ~50, got {g}");
    }
}
