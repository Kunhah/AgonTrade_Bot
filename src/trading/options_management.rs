//! Live options risk management: Greek aggregation, delta-hedge sizing, and
//! per-position exit/roll decisions.
//!
//! Pure decision functions only — no I/O. The HTTP layer (`api::options`)
//! gathers the inputs (open positions from `option_positions`, live Greeks +
//! mark from Deribit, the VRP z-score) and acts on the outputs (route a perp
//! hedge, close a position). This mirrors the split used by
//! [`crate::trading::options_strategy`] for entries.
//!
//! Sign convention (matches [`crate::trading::option_recording`]): a position's
//! `net_qty` is positive when long the instrument, negative when short. Selling
//! an option (net < 0) is short volatility.

/// Net Greek exposure of a book, in the underlying's coin units (Deribit option
/// Greeks are per-contract in coin terms; 1 BTC option ≈ 1 BTC notional).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GreeksExposure {
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
    pub theta: f64,
}

/// One position's signed size and per-contract Greeks.
#[derive(Debug, Clone, Copy)]
pub struct PositionGreeks {
    pub net_qty: f64,
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
    pub theta: f64,
}

/// Sum `net_qty * greek` across positions.
pub fn aggregate_greeks(positions: &[PositionGreeks]) -> GreeksExposure {
    let mut g = GreeksExposure {
        delta: 0.0,
        gamma: 0.0,
        vega: 0.0,
        theta: 0.0,
    };
    for p in positions {
        g.delta += p.net_qty * p.delta;
        g.gamma += p.net_qty * p.gamma;
        g.vega += p.net_qty * p.vega;
        g.theta += p.net_qty * p.theta;
    }
    g
}

/// A perp order that flattens the book's directional delta.
#[derive(Debug, Clone, PartialEq)]
pub struct HedgeOrder {
    /// "buy" or "sell" on the perpetual.
    pub side: String,
    /// Size of the hedge in coin units (BTC/ETH).
    pub coin: f64,
    /// Equivalent USD notional (`coin * spot`); the endpoint rounds this to the
    /// venue's contract size before routing.
    pub usd_notional: f64,
}

/// Suggest a perp order to neutralize `net_delta` (in coin units). Returns
/// `None` when the residual is inside the `min_coin` dead-band (avoids churning
/// on dust). A positive net delta is long the underlying, so the hedge SELLS the
/// perp; a negative net delta BUYS it.
pub fn delta_hedge(net_delta: f64, spot: f64, min_coin: f64) -> Option<HedgeOrder> {
    if !net_delta.is_finite() || spot <= 0.0 || net_delta.abs() < min_coin {
        return None;
    }
    let side = if net_delta > 0.0 { "sell" } else { "buy" };
    let coin = net_delta.abs();
    Some(HedgeOrder {
        side: side.to_string(),
        coin,
        usd_notional: coin * spot,
    })
}

/// What to do with an open position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitAction {
    Hold,
    Close,
    Roll,
}

impl ExitAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            ExitAction::Hold => "hold",
            ExitAction::Close => "close",
            ExitAction::Roll => "roll",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExitDecision {
    pub action: ExitAction,
    pub reason: String,
}

/// Thresholds for [`evaluate_position_exit`].
#[derive(Debug, Clone, Copy)]
pub struct ExitConfig {
    /// Close a SHORT-vol position once the z-score reverts to `<=` this.
    pub exit_short_zscore: f64,
    /// Close a LONG-vol position once the z-score reverts to `>=` this.
    pub exit_long_zscore: f64,
    /// Roll (rather than hold) when days-to-expiry drops to `<=` this.
    pub roll_days: f64,
    /// Take profit once captured P&L reaches this fraction of the entry credit
    /// (0.5 = 50%). This active profit-take is what made the strategy survive
    /// walk-forward on BTC AND ETH — it banks theta early and exits the position
    /// before expiry gamma can give the win back.
    pub take_profit_pct: f64,
    /// Stop out once the loss reaches this multiple of the entry credit
    /// (2.0 = 200%) — caps the per-trade tail on a naked short.
    pub stop_mult: f64,
}

impl Default for ExitConfig {
    fn default() -> Self {
        // Close when the premium has mean-reverted through zero; roll in the
        // last 5 days; take profit at 50% of credit; stop at 200% of credit.
        Self {
            exit_short_zscore: 0.0,
            exit_long_zscore: 0.0,
            roll_days: 5.0,
            take_profit_pct: 0.5,
            stop_mult: 2.0,
        }
    }
}

/// Decide hold/close/roll for ONE option position. Precedence:
///   expired → take-profit → stop → roll-near-expiry → z-reversion → hold.
///
/// `avg_entry` and `mark` are the position's entry and current premium per
/// contract (same unit; Deribit options = coin). They drive the take-profit /
/// stop. Pass `avg_entry <= 0` to skip the P&L-based rules (falls back to the
/// z-score / expiry logic only).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_position_exit(
    net_qty: f64,
    avg_entry: f64,
    mark: f64,
    zscore: Option<f64>,
    expiry_ms: i64,
    now_ms: i64,
    cfg: &ExitConfig,
) -> ExitDecision {
    let days = (expiry_ms - now_ms) as f64 / 86_400_000.0;
    if days <= 0.0 {
        return ExitDecision {
            action: ExitAction::Close,
            reason: "expired".to_string(),
        };
    }
    // Take-profit / stop on P&L as a fraction of the entry credit.
    if avg_entry > 0.0 && mark >= 0.0 {
        let pnl_frac = if net_qty < 0.0 {
            (avg_entry - mark) / avg_entry // short: profit as the mark falls
        } else {
            (mark - avg_entry) / avg_entry // long: profit as the mark rises
        };
        if pnl_frac >= cfg.take_profit_pct {
            return ExitDecision {
                action: ExitAction::Close,
                reason: format!(
                    "take-profit: captured {:.0}% of credit (≥ {:.0}%)",
                    pnl_frac * 100.0,
                    cfg.take_profit_pct * 100.0
                ),
            };
        }
        if pnl_frac <= -cfg.stop_mult {
            return ExitDecision {
                action: ExitAction::Close,
                reason: format!(
                    "stop: loss {:.0}% of credit (≥ {:.0}%)",
                    -pnl_frac * 100.0,
                    cfg.stop_mult * 100.0
                ),
            };
        }
    }
    if days <= cfg.roll_days {
        return ExitDecision {
            action: ExitAction::Roll,
            reason: format!("{days:.1}d to expiry ≤ {:.0}d roll window", cfg.roll_days),
        };
    }
    match zscore {
        Some(z) => {
            if net_qty < 0.0 && z <= cfg.exit_short_zscore {
                ExitDecision {
                    action: ExitAction::Close,
                    reason: format!("short-vol premium reverted (z {z:+.2} ≤ {:.2})", cfg.exit_short_zscore),
                }
            } else if net_qty > 0.0 && z >= cfg.exit_long_zscore {
                ExitDecision {
                    action: ExitAction::Close,
                    reason: format!("long-vol thesis reverted (z {z:+.2} ≥ {:.2})", cfg.exit_long_zscore),
                }
            } else {
                ExitDecision {
                    action: ExitAction::Hold,
                    reason: format!("z {z:+.2} — thesis intact, {days:.0}d to expiry"),
                }
            }
        }
        None => ExitDecision {
            action: ExitAction::Hold,
            reason: "no z-score (warming up)".to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_sums_signed_greeks() {
        // Short straddle: short 1 call (delta +0.5) and short 1 put (delta −0.5).
        // Net delta ≈ 0, net gamma negative (short gamma), vega negative.
        let g = aggregate_greeks(&[
            PositionGreeks { net_qty: -1.0, delta: 0.5, gamma: 0.001, vega: 0.1, theta: -0.2 },
            PositionGreeks { net_qty: -1.0, delta: -0.5, gamma: 0.001, vega: 0.1, theta: -0.2 },
        ]);
        assert!(g.delta.abs() < 1e-9);
        assert!((g.gamma - -0.002).abs() < 1e-9);
        assert!((g.vega - -0.2).abs() < 1e-9);
    }

    #[test]
    fn delta_hedge_sells_to_offset_long_delta() {
        let h = delta_hedge(0.4, 100_000.0, 0.05).unwrap();
        assert_eq!(h.side, "sell");
        assert!((h.coin - 0.4).abs() < 1e-9);
        assert!((h.usd_notional - 40_000.0).abs() < 1e-6);
    }

    #[test]
    fn delta_hedge_buys_to_offset_short_delta() {
        let h = delta_hedge(-0.4, 100_000.0, 0.05).unwrap();
        assert_eq!(h.side, "buy");
    }

    #[test]
    fn delta_hedge_dead_band() {
        assert!(delta_hedge(0.02, 100_000.0, 0.05).is_none());
        assert!(delta_hedge(0.0, 100_000.0, 0.05).is_none());
    }

    // Neutral premium (avg == mark) so the P&L-based rules don't fire — these
    // tests exercise the z-score / expiry logic only.
    const NEU_AVG: f64 = 0.05;
    const NEU_MARK: f64 = 0.05;

    #[test]
    fn exit_rolls_near_expiry() {
        let now = 1_000_000_000_000;
        let d = evaluate_position_exit(-1.0, NEU_AVG, NEU_MARK, Some(3.0), now + 2 * 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Roll);
    }

    #[test]
    fn exit_closes_short_vol_on_reversion() {
        let now = 1_000_000_000_000;
        let d = evaluate_position_exit(-1.0, NEU_AVG, NEU_MARK, Some(-0.3), now + 30 * 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Close);
    }

    #[test]
    fn exit_holds_short_vol_while_rich() {
        let now = 1_000_000_000_000;
        let d = evaluate_position_exit(-1.0, NEU_AVG, NEU_MARK, Some(2.0), now + 30 * 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Hold);
    }

    #[test]
    fn exit_closes_expired() {
        let now = 1_000_000_000_000;
        let d = evaluate_position_exit(1.0, NEU_AVG, NEU_MARK, None, now - 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Close);
    }

    #[test]
    fn exit_takes_profit_at_50pct() {
        let now = 1_000_000_000_000;
        // Short at 0.05, mark dropped to 0.02 → captured 60% of credit → take profit,
        // even though vol is still rich (z high) and there's plenty of time.
        let d = evaluate_position_exit(-1.0, 0.05, 0.02, Some(2.5), now + 25 * 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Close);
        assert!(d.reason.contains("take-profit"), "{}", d.reason);
    }

    #[test]
    fn exit_stops_at_200pct_loss() {
        let now = 1_000_000_000_000;
        // Short at 0.05, mark blew out to 0.20 → loss = 300% of credit → stop.
        let d = evaluate_position_exit(-1.0, 0.05, 0.20, Some(3.0), now + 25 * 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Close);
        assert!(d.reason.contains("stop"), "{}", d.reason);
    }

    #[test]
    fn exit_holds_when_pnl_between_tp_and_stop() {
        let now = 1_000_000_000_000;
        // Short at 0.05, mark 0.04 → only 20% captured, vol still rich → hold.
        let d = evaluate_position_exit(-1.0, 0.05, 0.04, Some(2.0), now + 25 * 86_400_000, now, &ExitConfig::default());
        assert_eq!(d.action, ExitAction::Hold);
    }
}
