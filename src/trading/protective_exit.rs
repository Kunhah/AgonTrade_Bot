//! Fully-parameterized protective exit engine (stop-loss / take-profit /
//! trailing / partial scale-out / break-even / time stop).
//!
//! This is the piece the platform was missing: a live protective stop that
//! actually watches an OPEN position and closes it — fully or by a settable
//! fraction — when a trigger is hit. It is bot-type agnostic: the config rides
//! on `IndicatorConfig` so any bot (signal, grid, donchian, funding-fade, …)
//! can carry one, and it is evaluated both on the bot's tick and by an
//! independent monitor worker so a fast move can't slip between bars.
//!
//! Everything here is PURE and deterministic — no I/O, no clock. The caller
//! supplies the current price, the persisted [`ExitState`], and the elapsed
//! bars/seconds; [`evaluate`] returns the action to take plus the state to
//! persist. That makes the whole trigger ladder unit-testable in isolation.
//!
//! Trigger priority within a single evaluation (first match wins, except that
//! protective exits always pre-empt take-profits):
//!   1. hard stop-loss (or break-even stop, once armed)
//!   2. trailing stop (once activated)
//!   3. time stop (max bars / max seconds held)
//!   4. take-profit ladder rung, else single take-profit
//!
//! All percentages are FRACTIONS of the entry price (`0.05` = 5%). Gains/losses
//! are measured in the position's favor/against, so the same config works for a
//! long or a short via [`ExitSide`].

use serde::{Deserialize, Serialize};

/// One rung of a take-profit ladder: close `close_fraction` of the position
/// *remaining at that moment* once the unrealized gain reaches `pct`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TakeProfitRung {
    /// Gain fraction that arms this rung (`0.02` = +2%).
    pub pct: f64,
    /// Fraction (0..1] of the currently-open position to close when it fires.
    pub close_fraction: f64,
}

/// Fully-settable protective-exit configuration. Every mechanism is optional;
/// a `None`/empty field is simply never evaluated, so an operator enables
/// exactly the protections they want. Rides on `IndicatorConfig` (the bot's
/// JSON config column) so it needs no schema change and works for every bot
/// type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct ProtectiveExitConfig {
    /// Master switch. When false the engine skips this bot entirely.
    #[serde(default)]
    pub enabled: bool,

    // ── Hard stop-loss ──
    /// Exit when price moves this fraction AGAINST entry (`0.05` = 5%).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_loss_pct: Option<f64>,
    /// Fraction (0..1] of the position to close the FIRST time the hard stop
    /// trips — the "amount out of position". Defaults to `1.0` (close it all).
    /// After a partial stop the remainder closes fully on the next breach, so a
    /// partial stop can't churn tick after tick.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_close_fraction: Option<f64>,

    // ── Take-profit ──
    /// Single take-profit: close the WHOLE position at this gain. Ignored when a
    /// ladder is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_profit_pct: Option<f64>,
    /// Scale-out ladder (evaluated low→high). Each rung fires at most once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_profit_ladder: Option<Vec<TakeProfitRung>>,

    // ── Trailing stop ──
    /// Arm the trailing stop once the gain first reaches this fraction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_activate_pct: Option<f64>,
    /// Once armed, exit if price retraces this fraction from the best price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trailing_distance_pct: Option<f64>,

    // ── Break-even + time ──
    /// Move the effective stop up to entry (break-even) after this gain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub break_even_after_pct: Option<f64>,
    /// Force a full exit after this many bars held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hold_bars: Option<u32>,
    /// Force a full exit after this many seconds held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hold_secs: Option<u64>,
}

impl ProtectiveExitConfig {
    /// True when no trigger is configured — lets callers skip evaluation (and
    /// the position poll it implies) even if `enabled` was left on.
    pub fn has_any_trigger(&self) -> bool {
        self.stop_loss_pct.is_some()
            || self.take_profit_pct.is_some()
            || self.take_profit_ladder.as_ref().map(|l| !l.is_empty()).unwrap_or(false)
            || (self.trailing_activate_pct.is_some() && self.trailing_distance_pct.is_some())
            || self.break_even_after_pct.is_some()
            || self.max_hold_bars.is_some()
            || self.max_hold_secs.is_some()
    }
}

/// Which way the position points. Spot bots are always `Long`; perps can be
/// either. Determines the sign of "in favor" vs "against".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExitSide {
    Long,
    Short,
}

/// Persisted per-position runtime state. Seeded when a position opens and
/// carried across ticks/restarts so trailing peaks and fired rungs survive.
#[derive(Debug, Clone, PartialEq)]
pub struct ExitState {
    pub entry_price: f64,
    pub entry_time_ms: i64,
    /// Best price seen since entry (high for longs, low for shorts).
    pub best_price: f64,
    pub break_even_armed: bool,
    pub trailing_armed: bool,
    /// True once a partial hard-stop has fired (next breach closes the rest).
    pub stop_partial_done: bool,
    /// Bitmask of take-profit ladder rungs already executed (bit i = rung i).
    pub rungs_done: u32,
}

impl ExitState {
    /// Seed state for a freshly-observed position.
    pub fn opened(entry_price: f64, entry_time_ms: i64) -> Self {
        ExitState {
            entry_price,
            entry_time_ms,
            best_price: entry_price,
            break_even_armed: false,
            trailing_armed: false,
            stop_partial_done: false,
            rungs_done: 0,
        }
    }
}

/// What the engine should do this tick.
#[derive(Debug, Clone, PartialEq)]
pub enum ExitAction {
    /// Hold — nothing triggered.
    Hold,
    /// Close `fraction` (0..1] of the currently-open position. `1.0` = full exit.
    Close { fraction: f64, reason: String },
}

/// Result of one evaluation: the action plus the state to persist.
#[derive(Debug, Clone, PartialEq)]
pub struct ExitEval {
    pub action: ExitAction,
    pub state: ExitState,
}

/// Signed gain fraction in the position's favor (`+` = profit, `-` = loss).
fn gain_fraction(side: ExitSide, entry: f64, price: f64) -> f64 {
    if entry <= 0.0 {
        return 0.0;
    }
    match side {
        ExitSide::Long => (price - entry) / entry,
        ExitSide::Short => (entry - price) / entry,
    }
}

/// Evaluate every configured trigger against the current price.
///
/// `bars_held` / `age_secs` are supplied by the caller (the pure core keeps no
/// clock). Returns the action to take and the updated state to persist — the
/// caller persists `eval.state` whether or not it also acts on `eval.action`.
pub fn evaluate(
    cfg: &ProtectiveExitConfig,
    side: ExitSide,
    current_price: f64,
    state: &ExitState,
    bars_held: u32,
    age_secs: u64,
) -> ExitEval {
    let mut s = state.clone();

    // 1. Roll the best-price high-water mark.
    match side {
        ExitSide::Long => {
            if current_price > s.best_price {
                s.best_price = current_price;
            }
        }
        ExitSide::Short => {
            if current_price < s.best_price || s.best_price <= 0.0 {
                s.best_price = current_price;
            }
        }
    }

    let gain = gain_fraction(side, s.entry_price, current_price);
    let best_gain = gain_fraction(side, s.entry_price, s.best_price);

    // 2. Arm break-even and trailing latches once their thresholds are reached.
    if let Some(be) = cfg.break_even_after_pct {
        if gain >= be {
            s.break_even_armed = true;
        }
    }
    if let (Some(act), Some(_)) = (cfg.trailing_activate_pct, cfg.trailing_distance_pct) {
        if best_gain >= act {
            s.trailing_armed = true;
        }
    }

    // ── Protective exits (pre-empt take-profits) ──

    // 3a. Hard stop / break-even stop. Break-even (once armed) lifts the stop to
    // entry; otherwise it's `stop_loss_pct` against entry.
    let stop_gain_threshold: Option<f64> = if s.break_even_armed {
        // Break-even: exit if the gain drops to/below 0. Use a stop "threshold"
        // of 0 so the shared comparison below works.
        Some(0.0)
    } else {
        cfg.stop_loss_pct.map(|p| -p)
    };
    if let Some(threshold) = stop_gain_threshold {
        if gain <= threshold {
            let reason = if s.break_even_armed && cfg.stop_loss_pct.map(|p| gain > -p).unwrap_or(true) {
                format!("break-even stop hit (gain {:.2}%)", gain * 100.0)
            } else {
                format!("stop-loss hit (loss {:.2}%)", gain * 100.0)
            };
            // Partial hard-stop only applies to the first genuine stop-loss
            // breach (not the break-even variant, which always fully exits).
            let partial = cfg
                .stop_close_fraction
                .filter(|f| *f > 0.0 && *f < 1.0 && !s.break_even_armed && !s.stop_partial_done);
            if let Some(frac) = partial {
                s.stop_partial_done = true;
                return ExitEval { action: ExitAction::Close { fraction: frac, reason }, state: s };
            }
            return ExitEval { action: ExitAction::Close { fraction: 1.0, reason }, state: s };
        }
    }

    // 3b. Trailing stop.
    if s.trailing_armed {
        if let Some(dist) = cfg.trailing_distance_pct {
            let retrace = gain_fraction(side, s.best_price, current_price); // ≤ 0 as we fall from best
            if retrace <= -dist {
                let reason = format!(
                    "trailing stop hit ({:.2}% off peak, best gain {:.2}%)",
                    retrace * 100.0,
                    best_gain * 100.0
                );
                return ExitEval { action: ExitAction::Close { fraction: 1.0, reason }, state: s };
            }
        }
    }

    // 3c. Time stop.
    if let Some(max_bars) = cfg.max_hold_bars {
        if bars_held >= max_bars {
            return ExitEval {
                action: ExitAction::Close { fraction: 1.0, reason: format!("time stop ({} bars held)", bars_held) },
                state: s,
            };
        }
    }
    if let Some(max_secs) = cfg.max_hold_secs {
        if age_secs >= max_secs {
            return ExitEval {
                action: ExitAction::Close { fraction: 1.0, reason: format!("time stop ({}s held)", age_secs) },
                state: s,
            };
        }
    }

    // ── Take-profit (scale-out) ──

    // 4a. Ladder: fire the lowest not-yet-done rung whose threshold is met.
    if let Some(ladder) = cfg.take_profit_ladder.as_ref().filter(|l| !l.is_empty()) {
        // Sort indices by pct ascending so bit i maps to a stable rung.
        let mut idx: Vec<usize> = (0..ladder.len()).collect();
        idx.sort_by(|a, b| ladder[*a].pct.partial_cmp(&ladder[*b].pct).unwrap_or(std::cmp::Ordering::Equal));
        for (bit, &i) in idx.iter().enumerate() {
            let already = (s.rungs_done >> bit) & 1 == 1;
            let rung = &ladder[i];
            if !already && rung.close_fraction > 0.0 && gain >= rung.pct {
                s.rungs_done |= 1 << bit;
                let frac = rung.close_fraction.clamp(0.0, 1.0);
                let reason = format!("take-profit rung +{:.2}% (close {:.0}%)", rung.pct * 100.0, frac * 100.0);
                return ExitEval { action: ExitAction::Close { fraction: frac, reason }, state: s };
            }
        }
    } else if let Some(tp) = cfg.take_profit_pct {
        // 4b. Single take-profit: full exit.
        if gain >= tp {
            let reason = format!("take-profit hit (+{:.2}%)", gain * 100.0);
            return ExitEval { action: ExitAction::Close { fraction: 1.0, reason }, state: s };
        }
    }

    ExitEval { action: ExitAction::Hold, state: s }
}

// ── Persistence (`position_exit_state`) ────────────────────────────────────
//
// One row per open position. Free functions over a `PgPool` (the caller owns
// the pool), mirroring how the risk layer persists its state.

use sqlx::PgPool;
use uuid::Uuid;

fn side_str(side: ExitSide) -> &'static str {
    match side {
        ExitSide::Long => "long",
        ExitSide::Short => "short",
    }
}

/// Load the persisted exit state for a bot's position, if any.
pub async fn load_exit_state(
    pool: &PgPool,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: &str,
) -> anyhow::Result<Option<ExitState>> {
    #[derive(sqlx::FromRow)]
    struct Row {
        entry_price: f64,
        entry_time_ms: i64,
        best_price: f64,
        break_even_armed: bool,
        trailing_armed: bool,
        stop_partial_done: bool,
        rungs_done: i32,
    }
    let row = sqlx::query_as::<_, Row>(
        "SELECT entry_price, entry_time_ms, best_price, break_even_armed, trailing_armed, \
                stop_partial_done, rungs_done \
         FROM position_exit_state WHERE user_id = $1 AND bot_id = $2 AND symbol = $3",
    )
    .bind(user_id)
    .bind(bot_id)
    .bind(symbol)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| ExitState {
        entry_price: r.entry_price,
        entry_time_ms: r.entry_time_ms,
        best_price: r.best_price,
        break_even_armed: r.break_even_armed,
        trailing_armed: r.trailing_armed,
        stop_partial_done: r.stop_partial_done,
        rungs_done: r.rungs_done as u32,
    }))
}

/// Upsert the exit state, setting `bars_held` explicitly (the caller advances it
/// only on a true bar close, not on every monitor poll).
pub async fn save_exit_state(
    pool: &PgPool,
    user_id: Uuid,
    bot_id: Uuid,
    symbol: &str,
    side: ExitSide,
    state: &ExitState,
    bars_held: u32,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        INSERT INTO position_exit_state (
            user_id, bot_id, symbol, side, entry_price, entry_time_ms, best_price,
            break_even_armed, trailing_armed, stop_partial_done, rungs_done, bars_held, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
        ON CONFLICT (user_id, bot_id, symbol)
        DO UPDATE SET
            side = EXCLUDED.side,
            entry_price = EXCLUDED.entry_price,
            entry_time_ms = EXCLUDED.entry_time_ms,
            best_price = EXCLUDED.best_price,
            break_even_armed = EXCLUDED.break_even_armed,
            trailing_armed = EXCLUDED.trailing_armed,
            stop_partial_done = EXCLUDED.stop_partial_done,
            rungs_done = EXCLUDED.rungs_done,
            bars_held = EXCLUDED.bars_held,
            updated_at = NOW()
        "#,
    )
    .bind(user_id)
    .bind(bot_id)
    .bind(symbol)
    .bind(side_str(side))
    .bind(state.entry_price)
    .bind(state.entry_time_ms)
    .bind(state.best_price)
    .bind(state.break_even_armed)
    .bind(state.trailing_armed)
    .bind(state.stop_partial_done)
    .bind(state.rungs_done as i32)
    .bind(bars_held as i32)
    .execute(pool)
    .await?;
    Ok(())
}

/// Read the persisted `bars_held` counter (0 when no row yet).
pub async fn load_bars_held(pool: &PgPool, user_id: Uuid, bot_id: Uuid, symbol: &str) -> u32 {
    sqlx::query_scalar::<_, i32>(
        "SELECT bars_held FROM position_exit_state WHERE user_id = $1 AND bot_id = $2 AND symbol = $3",
    )
    .bind(user_id)
    .bind(bot_id)
    .bind(symbol)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
    .unwrap_or(0) as u32
}

/// Drop the state when a position is fully closed (or the bot no longer holds
/// the symbol), so the next entry starts a fresh stop.
pub async fn delete_exit_state(pool: &PgPool, user_id: Uuid, bot_id: Uuid, symbol: &str) -> anyhow::Result<()> {
    sqlx::query("DELETE FROM position_exit_state WHERE user_id = $1 AND bot_id = $2 AND symbol = $3")
        .bind(user_id)
        .bind(bot_id)
        .bind(symbol)
        .execute(pool)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> ProtectiveExitConfig {
        ProtectiveExitConfig { enabled: true, ..Default::default() }
    }
    fn st(entry: f64) -> ExitState {
        ExitState::opened(entry, 0)
    }

    #[test]
    fn has_any_trigger_gates_evaluation() {
        assert!(!base().has_any_trigger());
        assert!(ProtectiveExitConfig { stop_loss_pct: Some(0.05), ..base() }.has_any_trigger());
    }

    #[test]
    fn hard_stop_full_exit_long() {
        let cfg = ProtectiveExitConfig { stop_loss_pct: Some(0.05), ..base() };
        let e = evaluate(&cfg, ExitSide::Long, 94.0, &st(100.0), 0, 0); // -6%
        assert_eq!(fraction(&e.action), Some(1.0));
        assert!(matches!(&e.action, ExitAction::Close { reason, .. } if reason.contains("stop-loss")));
    }

    #[test]
    fn hard_stop_not_triggered_above_threshold() {
        let cfg = ProtectiveExitConfig { stop_loss_pct: Some(0.05), ..base() };
        let e = evaluate(&cfg, ExitSide::Long, 96.0, &st(100.0), 0, 0); // -4%
        assert_eq!(e.action, ExitAction::Hold);
    }

    #[test]
    fn partial_stop_closes_fraction_then_rest() {
        let cfg = ProtectiveExitConfig { stop_loss_pct: Some(0.05), stop_close_fraction: Some(0.5), ..base() };
        let e1 = evaluate(&cfg, ExitSide::Long, 94.0, &st(100.0), 0, 0);
        assert_eq!(fraction(&e1.action), Some(0.5));
        assert!(e1.state.stop_partial_done);
        // Still breaching next tick → full close of the remainder.
        let e2 = evaluate(&cfg, ExitSide::Long, 93.0, &e1.state, 0, 0);
        assert_eq!(fraction(&e2.action), Some(1.0));
    }

    #[test]
    fn short_stop_triggers_on_price_up() {
        let cfg = ProtectiveExitConfig { stop_loss_pct: Some(0.05), ..base() };
        let e = evaluate(&cfg, ExitSide::Short, 106.0, &st(100.0), 0, 0); // +6% against a short
        assert_eq!(fraction(&e.action), Some(1.0));
    }

    #[test]
    fn take_profit_full_exit() {
        let cfg = ProtectiveExitConfig { take_profit_pct: Some(0.10), ..base() };
        let e = evaluate(&cfg, ExitSide::Long, 111.0, &st(100.0), 0, 0);
        assert_eq!(fraction(&e.action), Some(1.0));
    }

    #[test]
    fn ladder_fires_rungs_once_each_low_to_high() {
        let cfg = ProtectiveExitConfig {
            take_profit_ladder: Some(vec![
                TakeProfitRung { pct: 0.02, close_fraction: 0.5 },
                TakeProfitRung { pct: 0.05, close_fraction: 1.0 },
            ]),
            ..base()
        };
        // +3% → first rung fires (close 50%), sets bit 0.
        let e1 = evaluate(&cfg, ExitSide::Long, 103.0, &st(100.0), 0, 0);
        assert_eq!(fraction(&e1.action), Some(0.5));
        // Same +3% again → first rung already done, second not reached → hold.
        let e2 = evaluate(&cfg, ExitSide::Long, 103.0, &e1.state, 0, 0);
        assert_eq!(e2.action, ExitAction::Hold);
        // +6% → second rung fires (close remaining).
        let e3 = evaluate(&cfg, ExitSide::Long, 106.0, &e2.state, 0, 0);
        assert_eq!(fraction(&e3.action), Some(1.0));
    }

    #[test]
    fn trailing_stop_arms_then_exits_on_retrace() {
        let cfg = ProtectiveExitConfig { trailing_activate_pct: Some(0.03), trailing_distance_pct: Some(0.02), ..base() };
        // Rise to +5% → arms, best=105, no exit.
        let e1 = evaluate(&cfg, ExitSide::Long, 105.0, &st(100.0), 0, 0);
        assert_eq!(e1.action, ExitAction::Hold);
        assert!(e1.state.trailing_armed);
        assert_eq!(e1.state.best_price, 105.0);
        // Retrace to 102.5 = -2.38% off the 105 peak → exit.
        let e2 = evaluate(&cfg, ExitSide::Long, 102.5, &e1.state, 0, 0);
        assert_eq!(fraction(&e2.action), Some(1.0));
    }

    #[test]
    fn trailing_not_armed_below_activation() {
        let cfg = ProtectiveExitConfig { trailing_activate_pct: Some(0.05), trailing_distance_pct: Some(0.02), ..base() };
        let e = evaluate(&cfg, ExitSide::Long, 103.0, &st(100.0), 0, 0); // +3%, not armed
        assert_eq!(e.action, ExitAction::Hold);
        assert!(!e.state.trailing_armed);
    }

    #[test]
    fn break_even_stop_exits_when_giving_back_gains() {
        let cfg = ProtectiveExitConfig { stop_loss_pct: Some(0.10), break_even_after_pct: Some(0.03), ..base() };
        // Up +4% → break-even armed.
        let e1 = evaluate(&cfg, ExitSide::Long, 104.0, &st(100.0), 0, 0);
        assert!(e1.state.break_even_armed);
        assert_eq!(e1.action, ExitAction::Hold);
        // Falls back to entry → break-even stop closes (even though -10% not hit).
        let e2 = evaluate(&cfg, ExitSide::Long, 99.9, &e1.state, 0, 0);
        assert_eq!(fraction(&e2.action), Some(1.0));
    }

    #[test]
    fn time_stop_bars_and_secs() {
        let cfg = ProtectiveExitConfig { max_hold_bars: Some(10), ..base() };
        assert_eq!(fraction(&evaluate(&cfg, ExitSide::Long, 100.0, &st(100.0), 10, 0).action), Some(1.0));
        let cfg2 = ProtectiveExitConfig { max_hold_secs: Some(3600), ..base() };
        assert_eq!(fraction(&evaluate(&cfg2, ExitSide::Long, 100.0, &st(100.0), 0, 3600).action), Some(1.0));
    }

    #[test]
    fn protective_exit_preempts_take_profit() {
        // Both a stop and a TP are configured; a hard down move must exit via
        // the stop, never the TP.
        let cfg = ProtectiveExitConfig { stop_loss_pct: Some(0.05), take_profit_pct: Some(0.10), ..base() };
        let e = evaluate(&cfg, ExitSide::Long, 94.0, &st(100.0), 0, 0);
        assert!(matches!(&e.action, ExitAction::Close { reason, .. } if reason.contains("stop-loss")));
    }

    // ── helpers ──
    fn fraction(a: &ExitAction) -> Option<f64> {
        match a {
            ExitAction::Close { fraction, .. } => Some(*fraction),
            ExitAction::Hold => None,
        }
    }
}
