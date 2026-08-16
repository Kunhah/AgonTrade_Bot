// Donchian-channel breakout (the classic "Turtle" trend-following system), with
// the optional last-trade *dependency* filter.
//
// Like `grid.rs`, `market_making.rs` and `funding_fade.rs`, the logic here is
// PURE and side-effect-free: "given the config, the current price and the
// Donchian channel levels (highest-high / lowest-low over the lookbacks), and
// the position we currently hold, what should the book do?". The async runner
// that turns these decisions into (paper) ledger entries or broker orders lives
// in `engine.rs` (`process_donchian_for_bot`).
//
// STRATEGY
//   - ENTRY: go long when price breaks ABOVE the highest high of the prior
//     `entry_period` bars (a new N-bar high); go short (only if `allow_short`)
//     when it breaks BELOW the lowest low. This is the Donchian channel breakout.
//   - EXIT: close a long when price breaks below the lowest low of the prior
//     `exit_period` bars (a shorter channel, so exits are quicker than entries),
//     and symmetrically for a short. An optional ATR ("N") stop closes earlier
//     if price runs `stop_atr_mult × ATR` against the entry.
//
// TRADE DEPENDENCY (the thing the requester asked about, explained)
//   The original Turtle System-1 had a filter: *skip a breakout entry if the
//   PREVIOUS breakout would have been a winning trade.* The reasoning is that a
//   long, clean trend usually gives ONE big winning breakout followed by a
//   whipsaw false breakout; taking every breakout means you keep getting chopped
//   up on the false ones after a winner. By only entering after the last signal
//   LOST, you position yourself for the next real trend leg while sitting out the
//   post-winner chop. So whether the current trade is taken *depends on the
//   outcome of the previous one* — hence "trade dependency".
//
//   The subtlety: the filter is keyed off the *last breakout*, whether or not it
//   was actually taken — otherwise, after one winner you'd skip forever and never
//   re-enter a trend. We implement this faithfully with a PHANTOM trade: when the
//   filter suppresses a real entry, we still open a *phantom* position (tracked in
//   state, but no order is sent) and follow it to its exit. Its win/loss becomes
//   the reference for the next breakout. So the sequence self-corrects: after a
//   real winner we phantom the next breakout; if that phantom loses, the breakout
//   after it is taken for real again. This is exactly Turtle System-1 behaviour.
//
//   `failsafe_period` is the optional Turtle escape hatch: a breakout beyond an
//   even LONGER channel (classically 55 bars) is ALWAYS taken for real, filter or
//   not, so a trade-dependency skip can never make you miss a major trend.
//
// When `trade_dependency` is off, every breakout is taken and no phantoms are
// ever created — the plain Donchian breakout.
//
// SAFETY: like `funding_fade`, live order placement is gated behind an operator
// env flag (`DONCHIAN_LIVE_ENABLED`) in the engine handler; a donchian bot runs
// as a faithful paper simulation until that gate is cleared.

use rust_decimal::{prelude::ToPrimitive, Decimal};
use serde::{Deserialize, Serialize};

/// Conservative taker round-trip cost charged to every closed paper trade,
/// matching the 10bps assumption used elsewhere in the platform (`funding_fade`).
/// Live fills carry their real venue fees on the recorded trade rows instead.
pub const TAKER_RT: f64 = 0.0010;

/// Default ATR multiple for the protective stop when `atr_period` is set but no
/// explicit multiple is given — the Turtle "2N" stop.
pub const DEFAULT_STOP_ATR_MULT: f64 = 2.0;

/// User-facing configuration for a donchian-breakout bot. Rides on the
/// `indicator_config` JSON column (like `GridConfig`/`FundingFadeConfig`) so it
/// needs no Cassandra schema change.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DonchianConfig {
    /// Entry channel lookback in bars: enter on a break beyond the highest high
    /// / lowest low of the prior `entry_period` bars. Classic Turtle: 20.
    pub entry_period: usize,
    /// Exit channel lookback in bars (should be < `entry_period` so exits are
    /// faster than entries). Classic Turtle: 10.
    pub exit_period: usize,
    /// Base-asset quantity per position.
    pub order_size_base: Decimal,
    /// Trade both directions. `false` (default) = long-only, which is spot-safe;
    /// `true` enables short entries (requires a venue/broker that supports shorts,
    /// e.g. perps — enforced by the live order path, not here).
    #[serde(default)]
    pub allow_short: bool,
    /// Enable the Turtle last-trade dependency filter (see module docs). `false`
    /// (default) = take every breakout.
    #[serde(default)]
    pub trade_dependency: bool,
    /// Optional failsafe channel lookback (classically 55). A break beyond this
    /// longer channel is ALWAYS taken for real, overriding a trade-dependency
    /// skip. `None` = no failsafe. Only meaningful with `trade_dependency` on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failsafe_period: Option<usize>,
    /// Optional ATR lookback for the protective stop. `None` = no ATR stop (exits
    /// only on the opposite `exit_period` channel).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atr_period: Option<usize>,
    /// ATR multiple for the stop distance. Only used when `atr_period` is set;
    /// `None` → `DEFAULT_STOP_ATR_MULT` (2N).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_atr_mult: Option<Decimal>,
    /// Decimal places to round base order quantity to for the venue LOT_SIZE
    /// (live execution only). `None` → the order path's own normalization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_scale: Option<u32>,
}

impl DonchianConfig {
    /// ATR stop multiple as f64 (defaults to 2N when the stop is enabled).
    pub fn stop_atr_mult(&self) -> f64 {
        self.stop_atr_mult
            .and_then(|d| d.to_f64())
            .filter(|m| *m > 0.0)
            .unwrap_or(DEFAULT_STOP_ATR_MULT)
    }
    /// Longest bar lookback the runner must fetch history for (channels + ATR).
    /// ATR needs one extra bar (previous close for the true-range calc).
    pub fn max_lookback(&self) -> usize {
        let mut m = self.entry_period.max(self.exit_period);
        if let Some(f) = self.failsafe_period {
            m = m.max(f);
        }
        if let Some(a) = self.atr_period {
            m = m.max(a + 1);
        }
        m.max(1)
    }
}

/// One open position (real or phantom).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DonchianPosition {
    /// +1.0 (long) or -1.0 (short).
    pub dir: f64,
    pub entry_price: f64,
    pub entry_ms: i64,
    pub quantity: Decimal,
    /// When true this is a trade-dependency PHANTOM: tracked to its exit so its
    /// win/loss updates the filter, but no real order was ever placed for it.
    #[serde(default)]
    pub phantom: bool,
    /// Fixed protective stop price set at entry from the ATR, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_price: Option<f64>,
}

/// Per-bot persisted strategy state. Serialized to Valkey.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DonchianState {
    pub initialized: bool,
    /// The currently open position (real or phantom), or `None` when flat.
    #[serde(default)]
    pub position: Option<DonchianPosition>,
    /// Outcome of the LAST completed trade (real or phantom) — the trade-
    /// dependency reference. `Some(true)` = the last breakout won, so the next
    /// one is skipped (phantomed) when the filter is on. `None` until the first
    /// trade completes (so the very first breakout is always taken).
    #[serde(default)]
    pub last_trade_won: Option<bool>,
    /// Cumulative realized P&L of the paper ledger, in quote units, net of the
    /// taker round trip. Real trades only (phantoms never book P&L).
    #[serde(default)]
    pub realized_quote_pnl: f64,
    /// Count of completed REAL trades and how many of them won (for a win rate).
    #[serde(default)]
    pub trades: u32,
    #[serde(default)]
    pub wins: u32,
}

/// The current-bar observation `decide` works from. Channel levels are computed
/// over the bars BEFORE the current one (no look-ahead); `price` is the current
/// close that the breakout is tested against.
#[derive(Debug, Clone)]
pub struct DonchianQuote {
    pub price: f64,
    /// Highest high / lowest low of the prior `entry_period` bars.
    pub entry_high: f64,
    pub entry_low: f64,
    /// Highest high / lowest low of the prior `exit_period` bars.
    pub exit_high: f64,
    pub exit_low: f64,
    /// Failsafe channel levels (prior `failsafe_period` bars), when configured.
    pub failsafe_high: Option<f64>,
    pub failsafe_low: Option<f64>,
    /// ATR over the prior `atr_period` bars, when configured.
    pub atr: Option<f64>,
    pub now_ms: i64,
    /// Whether a NEW breakout entry may be opened this bar. `false` means the
    /// user's volatility / volume filter
    /// ([`crate::trading::market_filter`]) has the market outside its trading
    /// band: exits still run normally, but a breakout is ignored rather than
    /// tracked, so the channel is re-tested on the next in-band bar. Default
    /// `true` via [`DonchianQuote::allow_entries_default`] for callers that
    /// don't use the filter.
    pub allow_entries: bool,
    /// Whether an open position may be CLOSED this bar. Only the opt-in
    /// `block_exits` filter setting ever sets this false; the classic Turtle
    /// behaviour is `true`.
    pub allow_exits: bool,
}

impl DonchianQuote {
    /// The unfiltered default for `allow_entries` / `allow_exits`: both true,
    /// i.e. the classic Turtle state machine with no market-condition gate.
    pub const fn allow_entries_default() -> bool {
        true
    }
}

/// Why a position closed — for the decision journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    /// Price broke the opposite `exit_period` channel.
    Channel,
    /// Price hit the ATR protective stop.
    Stop,
}

/// What `decide` intends this tick. Pure types — no broker calls. The runner
/// books the result (paper ledger, or real order for non-phantom actions).
#[derive(Debug, Clone, PartialEq)]
pub enum DonchianAction {
    Open {
        dir: f64,
        price: f64,
        quantity: Decimal,
        /// A phantom (trade-dependency skip): track it, but place no order.
        phantom: bool,
    },
    Close {
        dir: f64,
        entry_price: f64,
        exit_price: f64,
        quantity: Decimal,
        reason: ExitReason,
        phantom: bool,
        won: bool,
    },
}

/// Net paper P&L of a closed trade: `dir * (exit/entry - 1) * notional`, net of
/// the taker round trip, where `notional = entry_price * quantity`. Returns 0 for
/// a degenerate entry price.
pub fn donchian_pnl(dir: f64, entry_price: f64, exit_price: f64, quantity: Decimal) -> f64 {
    if entry_price <= 0.0 {
        return 0.0;
    }
    let qty = quantity.to_f64().unwrap_or(0.0);
    let notional = entry_price * qty;
    dir * (exit_price / entry_price - 1.0) * notional - TAKER_RT * notional
}

/// Advance the breakout state machine one bar. Pure: no IO, no broker calls. It
/// opens/closes the position in `state`, books paper realized P&L for real
/// closes, updates the trade-dependency reference (`last_trade_won`) on every
/// close (real OR phantom), and returns the intended actions for the runner.
pub fn decide(
    state: &mut DonchianState,
    cfg: &DonchianConfig,
    q: &DonchianQuote,
) -> Vec<DonchianAction> {
    let mut actions = Vec::new();
    if !q.price.is_finite() || q.price <= 0.0 {
        return actions;
    }

    // 1. Manage an open position (real or phantom): check for an exit.
    if let Some(pos) = state.position.clone() {
        let (channel_hit, stop_hit) = if pos.dir > 0.0 {
            (
                q.exit_low.is_finite() && q.price <= q.exit_low,
                pos.stop_price.map_or(false, |s| q.price <= s),
            )
        } else {
            (
                q.exit_high.is_finite() && q.price >= q.exit_high,
                pos.stop_price.map_or(false, |s| q.price >= s),
            )
        };
        if (channel_hit || stop_hit) && !q.allow_exits {
            // Market filter with `block_exits` on — hold the position and
            // re-test the exit next bar. The exit condition is derived from
            // price alone, so nothing is lost by deferring it.
            return actions;
        }
        if channel_hit || stop_hit {
            // Stop takes reason priority (it's the tighter, earlier trigger).
            let reason = if stop_hit { ExitReason::Stop } else { ExitReason::Channel };
            let won = pos.dir * (q.price - pos.entry_price) > 0.0;
            state.position = None;
            // The trade-dependency reference updates for BOTH real and phantom
            // closes — that's what keeps the filter self-correcting.
            state.last_trade_won = Some(won);
            if !pos.phantom {
                state.trades += 1;
                if won {
                    state.wins += 1;
                }
                state.realized_quote_pnl +=
                    donchian_pnl(pos.dir, pos.entry_price, q.price, pos.quantity);
            }
            actions.push(DonchianAction::Close {
                dir: pos.dir,
                entry_price: pos.entry_price,
                exit_price: q.price,
                quantity: pos.quantity,
                reason,
                phantom: pos.phantom,
                won,
            });
            // Fall through: now flat, we may immediately re-enter on a reversal
            // breakout this same bar.
        } else {
            // Still holding — nothing else to do this bar.
            return actions;
        }
    }

    // 2. Flat → look for a breakout entry.
    //
    // The market filter gates entries only. We return BEFORE touching
    // `state.last_trade_won` / `state.position`, so a breakout that happens
    // while the filter is blocking is neither taken nor recorded as a phantom
    // — the channel is simply re-tested on the next in-band bar.
    if !q.allow_entries {
        return actions;
    }
    let long_bo = q.entry_high.is_finite() && q.price > q.entry_high;
    let short_bo = cfg.allow_short && q.entry_low.is_finite() && q.price < q.entry_low;
    let failsafe_long = q.failsafe_high.map_or(false, |h| h.is_finite() && q.price > h);
    let failsafe_short =
        cfg.allow_short && q.failsafe_low.map_or(false, |l| l.is_finite() && q.price < l);

    let dir = if long_bo || failsafe_long {
        1.0
    } else if short_bo || failsafe_short {
        -1.0
    } else {
        return actions;
    };
    let failsafe = if dir > 0.0 { failsafe_long } else { failsafe_short };

    // Trade dependency: skip (phantom) the entry if the last trade won — unless a
    // failsafe breakout forces it real. Off → always real.
    let take_real =
        failsafe || !(cfg.trade_dependency && state.last_trade_won == Some(true));

    // Protective stop from the ATR, if configured.
    let stop_price = match q.atr {
        Some(atr) if cfg.atr_period.is_some() && atr.is_finite() && atr > 0.0 => {
            let dist = atr * cfg.stop_atr_mult();
            Some(if dir > 0.0 { q.price - dist } else { q.price + dist })
        }
        _ => None,
    };

    state.position = Some(DonchianPosition {
        dir,
        entry_price: q.price,
        entry_ms: q.now_ms,
        quantity: cfg.order_size_base,
        phantom: !take_real,
        stop_price,
    });
    actions.push(DonchianAction::Open {
        dir,
        price: q.price,
        quantity: cfg.order_size_base,
        phantom: !take_real,
    });
    actions
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> DonchianConfig {
        DonchianConfig {
            entry_period: 20,
            exit_period: 10,
            order_size_base: Decimal::from(1),
            allow_short: false,
            trade_dependency: false,
            failsafe_period: None,
            atr_period: None,
            stop_atr_mult: None,
            quantity_scale: None,
        }
    }

    /// A quote with only the channel levels that matter for a long-only test;
    /// exit_high defaults high (never hit) and failsafe/atr off.
    fn q(price: f64, entry_high: f64, exit_low: f64) -> DonchianQuote {
        DonchianQuote {
            price,
            entry_high,
            entry_low: 0.0,
            exit_high: f64::INFINITY,
            exit_low,
            failsafe_high: None,
            failsafe_low: None,
            atr: None,
            now_ms: 0,
            allow_entries: true,
            allow_exits: true,
        }
    }

    #[test]
    fn enters_long_on_break_above_entry_high() {
        let mut st = DonchianState::default();
        let acts = decide(&mut st, &cfg(), &q(105.0, 100.0, 90.0));
        assert_eq!(acts.len(), 1);
        let pos = st.position.as_ref().unwrap();
        assert_eq!(pos.dir, 1.0);
        assert!(!pos.phantom);
        assert_eq!(pos.entry_price, 105.0);
    }

    #[test]
    fn market_filter_blocks_entry_without_recording_a_phantom() {
        // Same breakout as `enters_long_on_break_above_entry_high`, but the
        // volatility / volume filter has entries closed: nothing opens, and the
        // trade-dependency reference must NOT move (a filtered-out bar is not a
        // trade that happened).
        let mut st = DonchianState::default();
        let mut quote = q(105.0, 100.0, 90.0);
        quote.allow_entries = false;
        let acts = decide(&mut st, &cfg(), &quote);
        assert!(acts.is_empty());
        assert!(st.position.is_none());
        assert_eq!(st.last_trade_won, None);

        // Once the market is back in band the same breakout is taken.
        let acts = decide(&mut st, &cfg(), &q(105.0, 100.0, 90.0));
        assert_eq!(acts.len(), 1);
        assert!(st.position.is_some());
    }

    #[test]
    fn market_filter_leaves_exits_open_by_default() {
        // Enter, then block entries (the default filter behaviour) and hit the
        // exit channel: the position must still be allowed out.
        let mut st = DonchianState::default();
        decide(&mut st, &cfg(), &q(105.0, 100.0, 90.0));
        assert!(st.position.is_some());

        let mut quote = q(85.0, 200.0, 90.0); // below exit_low → exit
        quote.allow_entries = false;
        quote.allow_exits = true;
        let acts = decide(&mut st, &cfg(), &quote);
        assert_eq!(acts.len(), 1);
        assert!(matches!(acts[0], DonchianAction::Close { .. }));
        assert!(st.position.is_none());
    }

    #[test]
    fn block_exits_defers_the_exit_to_the_next_in_band_bar() {
        let mut st = DonchianState::default();
        decide(&mut st, &cfg(), &q(105.0, 100.0, 90.0));

        let mut quote = q(85.0, 200.0, 90.0);
        quote.allow_exits = false;
        let acts = decide(&mut st, &cfg(), &quote);
        assert!(acts.is_empty());
        assert!(st.position.is_some(), "position must be held, not silently dropped");

        // Filter clears → the exit fires on the very next bar.
        let acts = decide(&mut st, &cfg(), &q(85.0, 200.0, 90.0));
        assert_eq!(acts.len(), 1);
        assert!(st.position.is_none());
    }

    #[test]
    fn no_entry_inside_the_channel() {
        let mut st = DonchianState::default();
        let acts = decide(&mut st, &cfg(), &q(99.0, 100.0, 90.0));
        assert!(acts.is_empty());
        assert!(st.position.is_none());
    }

    #[test]
    fn long_only_ignores_downside_break() {
        let mut st = DonchianState::default();
        // Below entry_low but allow_short is false → no short.
        let mut quote = q(80.0, 100.0, 90.0);
        quote.entry_low = 85.0;
        let acts = decide(&mut st, &cfg(), &quote);
        assert!(acts.is_empty());
        assert!(st.position.is_none());
    }

    #[test]
    fn exits_long_on_break_below_exit_low_and_books_pnl() {
        let mut st = DonchianState::default();
        decide(&mut st, &cfg(), &q(100.0, 99.0, 90.0)); // long @100
        assert!(st.position.is_some());
        // Price falls through the 10-bar low (95): exit.
        let acts = decide(&mut st, &cfg(), &q(94.0, 200.0, 95.0));
        let closed = acts
            .iter()
            .find(|a| matches!(a, DonchianAction::Close { .. }))
            .expect("a close");
        if let DonchianAction::Close { won, reason, .. } = closed {
            assert!(!*won, "100 -> 94 long is a loss");
            assert_eq!(*reason, ExitReason::Channel);
        }
        assert!(st.position.is_none());
        assert_eq!(st.last_trade_won, Some(false));
        assert_eq!(st.trades, 1);
        // gross = (94/100 - 1)*100 = -6; net = -6 - 0.001*100 = -6.1
        assert!((st.realized_quote_pnl - (-6.1)).abs() < 1e-6);
    }

    #[test]
    fn atr_stop_exits_before_the_channel() {
        let mut c = cfg();
        c.atr_period = Some(14);
        c.stop_atr_mult = Some(Decimal::from(2));
        let mut st = DonchianState::default();
        let mut quote = q(100.0, 99.0, 80.0);
        quote.atr = Some(5.0); // stop at 100 - 2*5 = 90
        decide(&mut st, &c, &quote);
        assert_eq!(st.position.as_ref().unwrap().stop_price, Some(90.0));
        // Price 88 hits the stop (90) but is still above the channel low (80).
        let mut ex = q(88.0, 200.0, 80.0);
        ex.atr = Some(5.0);
        let acts = decide(&mut st, &c, &ex);
        if let Some(DonchianAction::Close { reason, .. }) =
            acts.iter().find(|a| matches!(a, DonchianAction::Close { .. }))
        {
            assert_eq!(*reason, ExitReason::Stop);
        } else {
            panic!("expected a stop close");
        }
    }

    // ── Trade-dependency (the phantom mechanism) ─────────────────────────────

    fn dep_cfg() -> DonchianConfig {
        let mut c = cfg();
        c.trade_dependency = true;
        c
    }

    #[test]
    fn first_breakout_is_always_real_even_with_dependency_on() {
        let mut st = DonchianState::default();
        decide(&mut st, &dep_cfg(), &q(105.0, 100.0, 90.0));
        assert!(!st.position.as_ref().unwrap().phantom, "no prior trade → real");
    }

    #[test]
    fn after_a_winner_the_next_breakout_is_phantom() {
        let mut st = DonchianState::default();
        let c = dep_cfg();
        // Real long @100, then exit @120 (a WINNER).
        decide(&mut st, &c, &q(100.0, 99.0, 90.0));
        decide(&mut st, &c, &q(120.0, 130.0, 110.0)); // still holding (120 > exit_low 110)
        // Now break the exit channel to close as a winner.
        let acts = decide(&mut st, &c, &q(118.0, 200.0, 119.0));
        assert!(matches!(acts[0], DonchianAction::Close { won: true, .. }));
        assert_eq!(st.last_trade_won, Some(true));
        // Next breakout: filter suppresses it → PHANTOM (tracked, no order).
        let acts = decide(&mut st, &c, &q(130.0, 125.0, 100.0));
        assert!(matches!(acts[0], DonchianAction::Open { phantom: true, .. }));
        assert!(st.position.as_ref().unwrap().phantom);
        assert_eq!(st.trades, 1, "phantom entry must not count as a real trade");
    }

    #[test]
    fn a_losing_phantom_re_enables_the_next_real_entry() {
        let mut st = DonchianState::default();
        st.last_trade_won = Some(true); // pretend the last real trade won
        let c = dep_cfg();
        // Breakout → phantom (because last won).
        decide(&mut st, &c, &q(130.0, 125.0, 100.0));
        assert!(st.position.as_ref().unwrap().phantom);
        // Phantom loses (price breaks its exit low): reference flips to false,
        // and NO real P&L is booked.
        let acts = decide(&mut st, &c, &q(95.0, 200.0, 100.0));
        assert!(matches!(acts[0], DonchianAction::Close { won: false, phantom: true, .. }));
        assert_eq!(st.last_trade_won, Some(false));
        assert_eq!(st.realized_quote_pnl, 0.0, "phantom books no P&L");
        assert_eq!(st.trades, 0);
        // Next breakout is taken for REAL again (last trade lost).
        let acts = decide(&mut st, &c, &q(140.0, 135.0, 120.0));
        assert!(matches!(acts[0], DonchianAction::Open { phantom: false, .. }));
    }

    #[test]
    fn failsafe_breakout_overrides_a_dependency_skip() {
        let mut st = DonchianState::default();
        st.last_trade_won = Some(true);
        let mut c = dep_cfg();
        c.failsafe_period = Some(55);
        // Price clears the failsafe channel → real despite the winning last trade.
        let mut quote = q(200.0, 150.0, 100.0);
        quote.failsafe_high = Some(180.0);
        let acts = decide(&mut st, &c, &quote);
        assert!(matches!(acts[0], DonchianAction::Open { phantom: false, .. }));
    }

    #[test]
    fn dependency_off_never_phantoms() {
        let mut st = DonchianState::default();
        st.last_trade_won = Some(true);
        // Filter off (plain cfg) → real entry regardless of the last outcome.
        let acts = decide(&mut st, &cfg(), &q(130.0, 125.0, 100.0));
        assert!(matches!(acts[0], DonchianAction::Open { phantom: false, .. }));
    }

    #[test]
    fn short_entry_when_allowed() {
        let mut st = DonchianState::default();
        let mut c = cfg();
        c.allow_short = true;
        let mut quote = q(80.0, 100.0, 200.0);
        quote.entry_low = 85.0;
        quote.exit_high = 210.0; // not hit
        let acts = decide(&mut st, &c, &quote);
        assert_eq!(acts.len(), 1);
        assert_eq!(st.position.as_ref().unwrap().dir, -1.0);
    }

    // ── Historical backtest harness ──────────────────────────────────────────
    //
    // Drives the REAL `decide` state machine over real daily klines from
    // `past_data/`, marking to market each bar, netting a 5bps taker per side
    // (10bps round trip). It reports total return, trade count, win rate, max
    // drawdown and an annualized Sharpe, and compares against buy-and-hold — the
    // honest benchmark for a long-only trend follower.
    //
    // Run it explicitly (it's #[ignore]'d so it never runs in the normal suite):
    //   cargo test --lib donchian::tests::backtest -- --ignored --nocapture
    //
    // NOTE: reads files under `past_data/`; skips gracefully if absent.

    use crate::data::{load_klines_full, resample_klines_full, KlineFull};

    const DAY_MS: i64 = 86_400_000;
    const FIVE_MIN_MS: i64 = 300_000;
    /// Taker cost per side. 10bps round trip, matching `TAKER_RT`.
    const FEE_PER_SIDE: f64 = 0.0005;

    struct BtResult {
        symbol: String,
        total_return: f64,
        buyhold_return: f64,
        trades: u32,
        win_rate: f64,
        max_dd: f64,
        buyhold_max_dd: f64,
        sharpe: f64,
    }

    /// Load daily candles for `symbol` from `past_data/`, or `None` if missing.
    fn load_daily(symbol: &str) -> Option<Vec<KlineFull>> {
        let base = load_klines_full("past_data", symbol, "5m", None).ok()?;
        resample_klines_full(&base, FIVE_MIN_MS, DAY_MS).ok()
    }

    fn max_drawdown(equity: &[f64]) -> f64 {
        let mut peak = f64::MIN;
        let mut mdd = 0.0;
        for &e in equity {
            peak = peak.max(e);
            if peak > 0.0 {
                mdd = f64::max(mdd, (peak - e) / peak);
            }
        }
        mdd
    }

    /// Mark-to-market backtest of one config over one symbol's daily candles.
    /// Fully invested (100% of equity) while a REAL position is open; phantoms are
    /// tracked by `decide` but never earn/spend. Returns `None` if too little data.
    fn backtest(symbol: &str, klines: &[KlineFull], cfg: &DonchianConfig) -> Option<BtResult> {
        let warmup = cfg.max_lookback() + 1;
        if klines.len() < warmup + 30 {
            return None;
        }
        let n = klines.len();
        let win_high = |i: usize, p: usize| -> f64 {
            klines[(i - p)..i].iter().map(|k| k.high).fold(f64::NEG_INFINITY, f64::max)
        };
        let win_low = |i: usize, p: usize| -> f64 {
            klines[(i - p)..i].iter().map(|k| k.low).fold(f64::INFINITY, f64::min)
        };

        let mut state = DonchianState::default();
        let mut equity = 1.0_f64;
        let mut curve = vec![1.0_f64];
        let mut daily_rets: Vec<f64> = Vec::new();
        // Real position held going into the NEXT bar: dir (+1/-1) or 0.
        let mut held: f64 = 0.0;

        for i in warmup..n {
            // 1. Mark to market the position held over [i-1, i] on the close move.
            if held != 0.0 {
                let r = held * (klines[i].close / klines[i - 1].close - 1.0);
                equity *= 1.0 + r;
                daily_rets.push(r);
            } else {
                daily_rets.push(0.0);
            }

            // 2. Compute channels from the bars BEFORE i (no look-ahead) and decide.
            let atr = cfg.atr_period.and_then(|p| {
                if p == 0 || i < p + 1 {
                    return None;
                }
                let mut sum = 0.0;
                for j in (i - p)..i {
                    let h = klines[j].high;
                    let l = klines[j].low;
                    let pc = klines[j - 1].close;
                    sum += (h - l).max((h - pc).abs()).max((l - pc).abs());
                }
                Some(sum / p as f64)
            });
            let (fh, fl) = match cfg.failsafe_period {
                Some(p) if p > 0 && i >= p => (Some(win_high(i, p)), Some(win_low(i, p))),
                _ => (None, None),
            };
            let q = DonchianQuote {
                price: klines[i].close,
                entry_high: win_high(i, cfg.entry_period),
                entry_low: win_low(i, cfg.entry_period),
                exit_high: win_high(i, cfg.exit_period),
                exit_low: win_low(i, cfg.exit_period),
                failsafe_high: fh,
                failsafe_low: fl,
                atr,
                now_ms: klines[i].open_time,
                allow_entries: true,
                allow_exits: true,
            };
            let actions = decide(&mut state, cfg, &q);

            // 3. Charge a taker fee for each REAL fill this bar (entry + exit).
            for a in &actions {
                let real = !matches!(
                    a,
                    DonchianAction::Open { phantom: true, .. }
                        | DonchianAction::Close { phantom: true, .. }
                );
                if real {
                    equity *= 1.0 - FEE_PER_SIDE;
                }
            }

            // 4. Position carried into the next bar = current REAL position.
            held = match &state.position {
                Some(p) if !p.phantom => p.dir,
                _ => 0.0,
            };
            curve.push(equity);
        }

        // Buy-and-hold over the same [warmup, n) window.
        let bh_curve: Vec<f64> = klines[warmup..n]
            .iter()
            .map(|k| k.close / klines[warmup].close)
            .collect();
        let buyhold_return = bh_curve.last().copied().unwrap_or(1.0) - 1.0;

        let mean = daily_rets.iter().sum::<f64>() / daily_rets.len() as f64;
        let var = daily_rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>()
            / daily_rets.len().max(1) as f64;
        let sd = var.sqrt();
        let sharpe = if sd > 0.0 { mean / sd * (365.0_f64).sqrt() } else { 0.0 };

        Some(BtResult {
            symbol: symbol.to_string(),
            total_return: equity - 1.0,
            buyhold_return,
            trades: state.trades,
            win_rate: if state.trades > 0 {
                state.wins as f64 / state.trades as f64
            } else {
                0.0
            },
            max_dd: max_drawdown(&curve),
            buyhold_max_dd: max_drawdown(&bh_curve),
            sharpe,
        })
    }

    fn pct(x: f64) -> String {
        format!("{:+.1}%", x * 100.0)
    }

    fn print_table(title: &str, rows: &[BtResult]) {
        println!("\n{title}");
        println!(
            "  {:<10} {:>9} {:>9} {:>7} {:>7} {:>8} {:>8} {:>7}",
            "symbol", "strat", "buy&hold", "trades", "win%", "maxDD", "bhDD", "Sharpe"
        );
        for r in rows {
            println!(
                "  {:<10} {:>9} {:>9} {:>7} {:>6.0}% {:>7} {:>7} {:>7.2}",
                r.symbol,
                pct(r.total_return),
                pct(r.buyhold_return),
                r.trades,
                r.win_rate * 100.0,
                pct(-r.max_dd),
                pct(-r.buyhold_max_dd),
                r.sharpe,
            );
        }
        if rows.is_empty() {
            return;
        }
        let n = rows.len() as f64;
        let avg_s = rows.iter().map(|r| r.total_return).sum::<f64>() / n;
        let avg_bh = rows.iter().map(|r| r.buyhold_return).sum::<f64>() / n;
        let avg_dd = rows.iter().map(|r| r.max_dd).sum::<f64>() / n;
        let avg_bhdd = rows.iter().map(|r| r.buyhold_max_dd).sum::<f64>() / n;
        let beat = rows.iter().filter(|r| r.total_return > r.buyhold_return).count();
        println!(
            "  {:<10} {:>9} {:>9} {:>7} {:>7} {:>8} {:>8}",
            "AVERAGE",
            pct(avg_s),
            pct(avg_bh),
            "",
            "",
            pct(-avg_dd),
            pct(-avg_bhdd),
        );
        println!("  → beat buy&hold on total return: {beat}/{}", rows.len());
    }

    #[test]
    #[ignore = "reads past_data/; run with --ignored --nocapture"]
    fn backtest_does_it_profit() {
        let symbols = [
            "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
            "AVAXUSDT", "LINKUSDT", "DOGEUSDT", "LTCUSDT",
        ];
        let loaded: Vec<(String, Vec<KlineFull>)> = symbols
            .iter()
            .filter_map(|s| load_daily(s).map(|k| (s.to_string(), k)))
            .filter(|(_, k)| k.len() > 120)
            .collect();
        if loaded.is_empty() {
            eprintln!("SKIP: no past_data/ available");
            return;
        }
        let span = &loaded[0].1;
        println!(
            "\n=== Donchian backtest — daily bars, {} assets, ~{} days each ===",
            loaded.len(),
            span.len()
        );
        println!("(fully invested while in position; 10bps taker round trip)");

        // Classic Turtle System-1: 20-bar entry / 10-bar exit, long-only.
        let classic = DonchianConfig {
            entry_period: 20,
            exit_period: 10,
            order_size_base: Decimal::from(1),
            allow_short: false,
            trade_dependency: false,
            failsafe_period: None,
            atr_period: None,
            stop_atr_mult: None,
            quantity_scale: None,
        };
        let mut dep = classic.clone();
        dep.trade_dependency = true;
        dep.failsafe_period = Some(55);
        let mut classic_stop = classic.clone();
        classic_stop.atr_period = Some(20);
        classic_stop.stop_atr_mult = Some(Decimal::from(2));

        for (label, cfg) in [
            ("A) Classic 20/10, long-only, NO filter", &classic),
            ("B) 20/10 + trade_dependency + 55 failsafe", &dep),
            ("C) Classic 20/10 + 2N ATR stop", &classic_stop),
        ] {
            let rows: Vec<BtResult> = loaded
                .iter()
                .filter_map(|(s, k)| backtest(s, k, cfg))
                .collect();
            print_table(label, &rows);
        }

        // Per-year robustness for config A (no filter, so the sample isn't
        // thinned to a handful of trades/year). Is the edge stable, or is one
        // year carrying it? Pooled average across assets, per calendar year.
        use chrono::{TimeZone, Utc};
        println!("\nPer-year robustness — config A, pooled avg across assets");
        println!("  {:>6} {:>10} {:>10} {:>7}", "year", "strat", "buy&hold", "assets");
        for year in 2022..=2025 {
            let (lo, hi) = (
                Utc.with_ymd_and_hms(year, 1, 1, 0, 0, 0).unwrap().timestamp_millis(),
                Utc.with_ymd_and_hms(year, 12, 31, 23, 59, 59).unwrap().timestamp_millis(),
            );
            let mut srets = Vec::new();
            let mut brets = Vec::new();
            for (s, k) in &loaded {
                let slice: Vec<KlineFull> =
                    k.iter().filter(|x| x.open_time >= lo && x.open_time <= hi).cloned().collect();
                if let Some(r) = backtest(s, &slice, &classic) {
                    srets.push(r.total_return);
                    brets.push(r.buyhold_return);
                }
            }
            if srets.is_empty() {
                continue;
            }
            let avg = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
            println!(
                "  {:>6} {:>10} {:>10} {:>7}",
                year,
                pct(avg(&srets)),
                pct(avg(&brets)),
                srets.len()
            );
        }
    }
}
