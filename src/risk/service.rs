use anyhow::{anyhow, Result};
use chrono::{DateTime, Datelike, Duration, Utc};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::database::CassandraClient;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RiskLimits {
    pub max_position_size: Option<Decimal>,
    pub max_daily_loss: Option<Decimal>,
    pub max_notional_per_order: Option<Decimal>,
    pub max_daily_notional: Option<Decimal>,
    pub max_open_orders: Option<i32>,
    pub max_leverage: Option<i32>,
    pub allowed_margin_types: Option<Vec<String>>,
    pub kill_switch: Option<bool>,
    pub is_paused: Option<bool>,
    /// Cap on the sum of open-position notional across every bot the user runs
    /// on a single broker. Distinct from `max_notional_per_order` (which only
    /// looks at the order in-flight) and `max_daily_notional` (a *traded* cap
    /// — closing then re-opening doesn't decay it). Enforced live by polling
    /// `broker.get_positions()` at order time.
    pub max_aggregate_notional: Option<Decimal>,
    /// Cap on the open-position notional for a single symbol on a single
    /// broker — protects against three bots all loading up on the same
    /// asset and silently breaching `max_aggregate_notional` symbol-by-symbol.
    pub max_symbol_notional: Option<Decimal>,
    /// Auto circuit breaker: trip (and engage the kill switch) when a bot has
    /// this many consecutive losing closes. Counted from `trading_history`
    /// FILLED SELLs with realized PnL < 0. `None` disables it.
    pub max_consecutive_losses: Option<i32>,
    /// Auto circuit breaker: trip when the day's realized PnL gives back this
    /// fraction (0..1) of its intraday peak — e.g. 0.5 trips after handing back
    /// half the day's high-water profit. Complements the absolute
    /// `max_daily_loss`. `None` disables it.
    pub max_daily_drawdown_pct: Option<Decimal>,
    /// Cap on the variance-based *effective* exposure `sqrt(wᵀΣw)` across all
    /// open positions + the order in flight, using the cross-symbol correlation
    /// matrix. Prices in concentration that per-symbol notional caps miss.
    /// `None` disables it. See `risk::correlation`.
    pub max_correlation_adjusted_notional: Option<Decimal>,

    // ── Portfolio-level percentage limits ("Risk Management Layer" §1) ──
    /// Max total open-position exposure as a fraction (0..1) of portfolio value
    /// (cash + open exposure). `0.80` keeps ≥20% in cash. `None` disables.
    pub max_total_exposure_pct: Option<Decimal>,
    /// Max single-symbol exposure as a fraction (0..1) of portfolio value.
    /// `0.15` = 15%. `None` disables.
    pub max_single_position_pct: Option<Decimal>,
    /// Max number of concurrently open positions (distinct symbols on the
    /// broker). A new-symbol entry is denied once this many are already open.
    /// `None` disables.
    pub max_concurrent_positions: Option<i32>,
    /// Max FILLED entries per UTC day (a trade *count* cap, distinct from the
    /// notional-based `max_daily_notional`). `None` disables.
    pub max_daily_trades: Option<i32>,
    /// Max portfolio leverage as a decimal multiple (`exposure / equity`).
    /// `1.25` allows 1.25×. Distinct from the per-order integer `max_leverage`.
    /// `None` disables.
    pub max_portfolio_leverage: Option<Decimal>,

    // ── Position-level rules ("Risk Management Layer" §3) ──
    /// When true, entries are refused unless the bot carries a positive
    /// stop-loss. `None`/`false` leaves stops optional.
    pub require_stop_loss: Option<bool>,
    /// Reject any entry whose notional is below this many USD (venue dust /
    /// sub-scale guard). `None` disables.
    pub min_position_usd: Option<Decimal>,
    /// Overnight gap assumption: when gap sizing is engaged, an entry is sized
    /// as if its stop gaps through by this multiple (shrinks size). `3.0` =
    /// assume 3× stop gap. `None` disables gap-aware sizing.
    pub gap_risk_multiplier: Option<Decimal>,

    // ── Tiered equity-drawdown circuit breakers ("Risk Management Layer" §2) ──
    // All are fractions (0..1) of the relevant equity reference. They fire on
    // mark-to-market account equity, INDEPENDENT of any strategy signal.
    /// Daily equity DD that reduces new-order size (soft tier). `0.02` = 2%.
    pub daily_dd_reduce_pct: Option<Decimal>,
    /// Daily equity DD that halts new entries for the rest of the day. `0.03`.
    pub daily_dd_halt_pct: Option<Decimal>,
    /// Weekly equity DD that reduces new-order size for the rest of the week.
    pub weekly_dd_reduce_pct: Option<Decimal>,
    /// Weekly equity DD that halts new entries for the rest of the week.
    pub weekly_dd_halt_pct: Option<Decimal>,
    /// Peak (all-time high-water) equity DD that HARD-halts trading until an
    /// explicit manual reset. `0.10` = 10%.
    pub peak_dd_halt_pct: Option<Decimal>,
    /// Size multiplier applied while a "reduce" tier is active. `0.5` = half.
    pub dd_reduce_size_mult: Option<Decimal>,
    /// Action taken when a halt tier trips: `"halt_only"` (default — deny new
    /// entries + alert) or `"auto_liquidate"` (also flatten the bot's position).
    pub breaker_action: Option<String>,
    /// Hard-halt latch set by the peak-DD breaker. Requires an explicit manual
    /// reset (distinct from `kill_switch`, which normal ops may clear/re-arm).
    pub hard_halted: Option<bool>,
    /// Max tolerated slippage in basis points. When set, market orders are sent
    /// as LIMIT-IOC at `quote × (1 ± bps/10000)` so a thin book can't fill them
    /// arbitrarily far from the price the risk checks were computed against; the
    /// unfilled remainder simply doesn't execute. `None` = unbounded (plain
    /// MARKET). Operator floor: env `EQ_MAX_SLIPPAGE_BPS`.
    pub max_slippage_bps: Option<Decimal>,
}

/// Canonical breaker-action strings for [`RiskLimits::breaker_action`].
pub const BREAKER_ACTION_HALT_ONLY: &str = "halt_only";
pub const BREAKER_ACTION_AUTO_LIQUIDATE: &str = "auto_liquidate";

#[derive(Debug, Clone)]
pub enum RiskDecision {
    Allow,
    Deny { reason: String },
}

/// Live drawdown-breaker state for a scope, read cheaply from
/// `risk_equity_state` by the pre-trade gate and the sizing path. Distinct from
/// the *thresholds* in `RiskLimits`: this is the currently-active window a
/// past equity evaluation left behind.
#[derive(Debug, Clone, Default)]
pub struct BreakerRuntime {
    /// A halt window is active (rest-of-day or rest-of-week) — deny new entries.
    pub halted: bool,
    /// A reduce window is active — shrink new orders by the reduce multiplier.
    pub reduce_active: bool,
    /// The reason recorded when the window was last set.
    pub reason: Option<String>,
    /// On a BOT row: the exchange-account scope the bot trades on (see
    /// `account_scope_id` in `risk_equity_state`).
    pub account_scope_id: Option<Uuid>,
}

/// Scope type of the per-exchange-account equity curve. Distinct from the
/// "user" scope because one user may run several exchange accounts; mixing
/// their equities into one curve reads switching between them as a crash.
pub const ACCOUNT_EQUITY_SCOPE: &str = "account";

#[derive(Debug, Clone, FromRow)]
struct RiskLimitRow {
    pub max_position_size: Option<Decimal>,
    pub max_daily_loss: Option<Decimal>,
    pub max_notional_per_order: Option<Decimal>,
    pub max_daily_notional: Option<Decimal>,
    pub max_open_orders: Option<i32>,
    pub max_leverage: Option<i32>,
    pub allowed_margin_types: Option<Vec<String>>,
    pub kill_switch: Option<bool>,
    pub is_paused: Option<bool>,
    pub max_aggregate_notional: Option<Decimal>,
    pub max_symbol_notional: Option<Decimal>,
    pub max_consecutive_losses: Option<i32>,
    pub max_daily_drawdown_pct: Option<Decimal>,
    pub max_correlation_adjusted_notional: Option<Decimal>,
    pub max_total_exposure_pct: Option<Decimal>,
    pub max_single_position_pct: Option<Decimal>,
    pub max_concurrent_positions: Option<i32>,
    pub max_daily_trades: Option<i32>,
    pub max_portfolio_leverage: Option<Decimal>,
    pub require_stop_loss: Option<bool>,
    pub min_position_usd: Option<Decimal>,
    pub gap_risk_multiplier: Option<Decimal>,
    pub daily_dd_reduce_pct: Option<Decimal>,
    pub daily_dd_halt_pct: Option<Decimal>,
    pub weekly_dd_reduce_pct: Option<Decimal>,
    pub weekly_dd_halt_pct: Option<Decimal>,
    pub peak_dd_halt_pct: Option<Decimal>,
    pub dd_reduce_size_mult: Option<Decimal>,
    pub breaker_action: Option<String>,
    pub hard_halted: Option<bool>,
    pub max_slippage_bps: Option<Decimal>,
}

impl From<RiskLimitRow> for RiskLimits {
    fn from(r: RiskLimitRow) -> Self {
        RiskLimits {
            max_position_size: r.max_position_size,
            max_daily_loss: r.max_daily_loss,
            max_notional_per_order: r.max_notional_per_order,
            max_daily_notional: r.max_daily_notional,
            max_open_orders: r.max_open_orders,
            max_leverage: r.max_leverage,
            allowed_margin_types: r.allowed_margin_types,
            kill_switch: r.kill_switch,
            is_paused: r.is_paused,
            max_aggregate_notional: r.max_aggregate_notional,
            max_symbol_notional: r.max_symbol_notional,
            max_consecutive_losses: r.max_consecutive_losses,
            max_daily_drawdown_pct: r.max_daily_drawdown_pct,
            max_correlation_adjusted_notional: r.max_correlation_adjusted_notional,
            max_total_exposure_pct: r.max_total_exposure_pct,
            max_single_position_pct: r.max_single_position_pct,
            max_concurrent_positions: r.max_concurrent_positions,
            max_daily_trades: r.max_daily_trades,
            max_portfolio_leverage: r.max_portfolio_leverage,
            require_stop_loss: r.require_stop_loss,
            min_position_usd: r.min_position_usd,
            gap_risk_multiplier: r.gap_risk_multiplier,
            daily_dd_reduce_pct: r.daily_dd_reduce_pct,
            daily_dd_halt_pct: r.daily_dd_halt_pct,
            weekly_dd_reduce_pct: r.weekly_dd_reduce_pct,
            weekly_dd_halt_pct: r.weekly_dd_halt_pct,
            peak_dd_halt_pct: r.peak_dd_halt_pct,
            dd_reduce_size_mult: r.dd_reduce_size_mult,
            breaker_action: r.breaker_action,
            hard_halted: r.hard_halted,
            max_slippage_bps: r.max_slippage_bps,
        }
    }
}

#[derive(Debug, Clone, FromRow)]
struct RiskDailyRow {
    pub realized_pnl: Option<Decimal>,
    pub notional_traded: Option<Decimal>,
}

/// Intraday realized-PnL high-water mark, for the give-back breaker.
#[derive(Debug, Clone, FromRow)]
struct RiskDailyPeakRow {
    pub realized_pnl: Option<Decimal>,
    pub peak_realized_pnl: Option<Decimal>,
}

/// One bot's daily-loss budget and blocking gates, from
/// [`RiskService::bot_risk_usage`].
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BotRiskUsage {
    /// Bot-scope `max_daily_loss`, quote currency. `None` when no limit is set.
    pub max_daily_loss: Option<f64>,
    /// Today's (UTC) realized P&L at the bot scope.
    pub realized_today: Option<f64>,
    /// Share of the daily loss limit already lost, 0–100. `None` without a limit.
    pub used_pct: Option<f64>,
    pub kill_switch: bool,
    pub paused: bool,
    pub hard_halted: bool,
    /// A rest-of-day / rest-of-week drawdown window is open for this bot.
    pub breaker_halted: bool,
    pub breaker_reason: Option<String>,
}

pub struct RiskService {
    cassandra: std::sync::Arc<CassandraClient>,
    pg_pool: PgPool,
}

impl RiskService {
    /// The Cassandra client this service was built with.
    pub fn cassandra(&self) -> &std::sync::Arc<CassandraClient> {
        &self.cassandra
    }

    pub fn new(cassandra: std::sync::Arc<CassandraClient>) -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/agontrade".to_string());
        // Shared, memoized pool — built once per URL, reused across every
        // per-order RiskService (was a fresh single-connection pool per call).
        let pg_pool = crate::database::shared_pool(&database_url)
            .expect("Failed to initialize Postgres pool for RiskService");
        Self { cassandra, pg_pool }
    }

    pub async fn check_pre_trade(
        &self,
        org_id: Option<Uuid>,
        user_id: Uuid,
        bot_id: Option<Uuid>,
        strategy_id: Option<Uuid>,
        quantity: Decimal,
        notional: Option<Decimal>,
        leverage: Option<i32>,
        margin_type: Option<&str>,
    ) -> Result<RiskDecision> {
        let org_global = match org_id {
            Some(org_id) => self.load_org_limits(org_id, "org", org_id).await?,
            None => RiskLimits::default(),
        };

        // Resolve the bot's desk (if any) and load desk-scoped limits.
        // Desk limits sit between org-global and org-bot in precedence:
        // tighter than the org default, looser than per-bot overrides.
        let desk_id = match (org_id, bot_id) {
            (Some(org_id), Some(bot_id)) => {
                crate::desks::service::lookup_active_desk_for_bot(&self.pg_pool, org_id, bot_id)
                    .await
                    .map_err(|e| anyhow!("desk lookup for bot {bot_id}: {e}"))?
            }
            _ => None,
        };
        let org_desk = match (org_id, desk_id) {
            (Some(org_id), Some(desk_id)) => {
                self.load_org_limits(org_id, crate::desks::DESK_RISK_SCOPE, desk_id)
                    .await?
            }
            _ => RiskLimits::default(),
        };

        let org_bot = match (org_id, bot_id) {
            (Some(org_id), Some(bot_id)) => self.load_org_limits(org_id, "bot", bot_id).await?,
            _ => RiskLimits::default(),
        };
        let org_strategy = match (org_id, strategy_id) {
            (Some(org_id), Some(strategy_id)) => {
                self.load_org_limits(org_id, "strategy", strategy_id).await?
            }
            _ => RiskLimits::default(),
        };

        let user_limits = self.load_limits(user_id, "user", user_id).await?;
        let bot_limits = match bot_id {
            Some(bot_id) => self.load_limits(user_id, "bot", bot_id).await?,
            None => RiskLimits::default(),
        };
        let strategy_limits = match strategy_id {
            Some(strategy_id) => self.load_limits(user_id, "strategy", strategy_id).await?,
            None => RiskLimits::default(),
        };

        let effective = merge_limits(&[
            &org_global,
            &org_desk,
            &org_bot,
            &org_strategy,
            &user_limits,
            &bot_limits,
            &strategy_limits,
        ]);

        if effective.kill_switch.unwrap_or(false) {
            return Ok(RiskDecision::Deny {
                reason: "Kill switch enabled".to_string(),
            });
        }

        if effective.is_paused.unwrap_or(false) {
            return Ok(RiskDecision::Deny {
                reason: "Strategy or bot is paused by risk controls".to_string(),
            });
        }

        // Hard halt (peak-drawdown breaker): a latched stop that only an explicit
        // manual reset can clear. Checked before every other cap.
        if effective.hard_halted.unwrap_or(false) {
            return Ok(RiskDecision::Deny {
                reason: "Trading is HARD-HALTED by the peak-drawdown circuit breaker — manual reset required".to_string(),
            });
        }

        // Active equity-drawdown halt windows (rest-of-day / rest-of-week). The
        // breaker state is written by `evaluate_bot_equity` /
        // `evaluate_account_equity` (order path or the risk-monitor worker);
        // here we honour any open window on the bot's own curve, the exchange
        // account it trades on, or the legacy user-wide curve. A read failure
        // propagates (fail closed) instead of reading as "not halted".
        for rt in self.entry_breaker_windows(user_id, bot_id).await? {
            if rt.halted {
                return Ok(RiskDecision::Deny {
                    reason: rt
                        .reason
                        .unwrap_or_else(|| "Drawdown circuit breaker halted trading".to_string()),
                });
            }
        }

        // Max daily trades (a FILLED-entry *count* cap). Enforced at the
        // tightest scope that sets it: bot first, then account.
        if let Some(max_trades) = effective.max_daily_trades {
            if max_trades > 0 {
                let (stype, sid) = match bot_id {
                    Some(bid) => ("bot", bid),
                    None => ("user", user_id),
                };
                let count = self.current_daily_trades(user_id, stype, sid).await?;
                if count >= max_trades {
                    return Ok(RiskDecision::Deny {
                        reason: format!("Daily-trade cap reached: {} trades today (limit {})", count, max_trades),
                    });
                }
            }
        }

        if let Some(max_leverage) = effective.max_leverage {
            if let Some(requested) = leverage {
                if requested > max_leverage {
                    return Ok(RiskDecision::Deny {
                        reason: format!("Leverage {} exceeds limit {}", requested, max_leverage),
                    });
                }
            }
        }

        if let Some(allowed) = effective.allowed_margin_types.as_ref() {
            if let Some(margin) = margin_type {
                let allowed_match = allowed.iter().any(|m| m.eq_ignore_ascii_case(margin));
                if !allowed_match {
                    return Ok(RiskDecision::Deny {
                        reason: format!("Margin type {} is not permitted", margin),
                    });
                }
            }
        }

        if let Some(max_position_size) = effective.max_position_size {
            if quantity > max_position_size {
                return Ok(RiskDecision::Deny {
                    reason: format!(
                        "Order quantity {} exceeds limit {}",
                        quantity, max_position_size
                    ),
                });
            }
        }

        if let Some(max_notional) = effective.max_notional_per_order {
            if let Some(notional_val) = notional {
                if notional_val > max_notional {
                    return Ok(RiskDecision::Deny {
                        reason: format!(
                            "Order notional {} exceeds limit {}",
                            notional_val, max_notional
                        ),
                    });
                }
            }
        }

        if let Some(max_daily_notional) = effective.max_daily_notional {
            if let Some(notional_val) = notional {
                let current_user = self
                    .current_daily_notional(user_id, "user", user_id)
                    .await?
                    .unwrap_or(Decimal::ZERO);
                if current_user + notional_val > max_daily_notional {
                    self.set_kill_switch(user_id, "user", user_id).await.ok();
                    return Ok(RiskDecision::Deny {
                        reason: format!(
                            "Daily notional {} exceeds limit {}",
                            current_user + notional_val,
                            max_daily_notional
                        ),
                    });
                }
            }
        }

        // ── Auto circuit breaker: consecutive losing closes (per bot). ──
        // Reads trading_history (populated for engine bots too), so it works
        // regardless of the daily-metrics path. Trips the kill switch at the
        // most specific scope available.
        if let Some(max_streak) = effective.max_consecutive_losses {
            if max_streak > 0 {
                if let Some(bid) = bot_id {
                    // A DB error here previously read as "0 losses in a row",
                    // silently disabling the consecutive-loss breaker during the
                    // outage. Still fail-open (a transient blip must not halt all
                    // trading), but log LOUDLY so a persistent failure is visible
                    // rather than a silently-defanged safety control.
                    let streak = match self.recent_loss_streak(bid).await {
                        Ok(s) => s,
                        Err(err) => {
                            tracing::error!(%bid, error = %err,
                                "consecutive-loss breaker: could not read loss streak — breaker NOT enforced this order (failing open)");
                            0
                        }
                    };
                    if streak >= max_streak {
                        self.set_kill_switch(user_id, "bot", bid).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Consecutive-loss breaker: {} losing trades in a row (limit {})",
                                streak, max_streak
                            ),
                        });
                    }
                }
            }
        }

        // ── Auto circuit breaker: intraday give-back from peak realized PnL. ──
        if let Some(max_dd) = effective.max_daily_drawdown_pct {
            if max_dd > Decimal::ZERO {
                let (scope_type, scope_id) = match bot_id {
                    Some(bid) => ("bot", bid),
                    None => ("user", user_id),
                };
                if let Some((realized, peak)) = self.current_daily_peak(user_id, scope_type, scope_id).await? {
                    // Only meaningful once the day has been net-positive.
                    if peak > Decimal::ZERO && realized < peak * (Decimal::ONE - max_dd) {
                        self.set_kill_switch(user_id, scope_type, scope_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Daily give-back breaker: realized {} fell below {}% of intraday peak {}",
                                realized,
                                ((Decimal::ONE - max_dd) * Decimal::from(100)),
                                peak
                            ),
                        });
                    }
                }
            }
        }

        if let Some(limit) = user_limits.max_daily_loss {
            if let Some(loss) = self.current_daily_pnl(user_id, "user", user_id).await? {
                if loss <= -limit {
                    self.set_kill_switch(user_id, "user", user_id).await.ok();
                    return Ok(RiskDecision::Deny {
                        reason: format!("Daily loss {} exceeds limit {}", loss, limit),
                    });
                }
            }
        }

        if let Some(org_id) = org_id {
            if let Some(limit) = org_global.max_daily_loss {
                if let Some(loss) = self.current_org_daily_pnl(org_id, "org", org_id).await? {
                    if loss <= -limit {
                        self.set_org_kill_switch(org_id, "org", org_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!("Org daily loss {} exceeds limit {}", loss, limit),
                        });
                    }
                }
            }
            if let Some(max_daily_notional) = org_global.max_daily_notional {
                if let Some(notional_val) = notional {
                    let current = self
                        .current_org_daily_notional(org_id, "org", org_id)
                        .await?
                        .unwrap_or(Decimal::ZERO);
                    if current + notional_val > max_daily_notional {
                        self.set_org_kill_switch(org_id, "org", org_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Org daily notional {} exceeds limit {}",
                                current + notional_val,
                                max_daily_notional
                            ),
                        });
                    }
                }
            }
        }

        if let Some(bot_id) = bot_id {
            if let Some(limit) = bot_limits.max_daily_loss {
                if let Some(loss) = self.current_daily_pnl(user_id, "bot", bot_id).await? {
                    if loss <= -limit {
                        self.set_kill_switch(user_id, "bot", bot_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!("Bot daily loss {} exceeds limit {}", loss, limit),
                        });
                    }
                }
            }
            if let Some(max_daily_notional) = bot_limits.max_daily_notional {
                if let Some(notional_val) = notional {
                    let current = self
                        .current_daily_notional(user_id, "bot", bot_id)
                        .await?
                        .unwrap_or(Decimal::ZERO);
                    if current + notional_val > max_daily_notional {
                        self.set_kill_switch(user_id, "bot", bot_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Bot daily notional {} exceeds limit {}",
                                current + notional_val,
                                max_daily_notional
                            ),
                        });
                    }
                }
            }
            if let Some(org_id) = org_id {
                if let Some(limit) = org_bot.max_daily_loss {
                    if let Some(loss) = self.current_org_daily_pnl(org_id, "bot", bot_id).await? {
                        if loss <= -limit {
                            self.set_org_kill_switch(org_id, "bot", bot_id).await.ok();
                            return Ok(RiskDecision::Deny {
                                reason: format!(
                                    "Org bot daily loss {} exceeds limit {}",
                                    loss, limit
                                ),
                            });
                        }
                    }
                }
                if let Some(max_daily_notional) = org_bot.max_daily_notional {
                    if let Some(notional_val) = notional {
                        let current = self
                            .current_org_daily_notional(org_id, "bot", bot_id)
                            .await?
                            .unwrap_or(Decimal::ZERO);
                        if current + notional_val > max_daily_notional {
                            self.set_org_kill_switch(org_id, "bot", bot_id).await.ok();
                            return Ok(RiskDecision::Deny {
                                reason: format!(
                                    "Org bot daily notional {} exceeds limit {}",
                                    current + notional_val,
                                    max_daily_notional
                                ),
                            });
                        }
                    }
                }
            }
        }

        // Desk-scoped daily caps. We arm the desk kill-switch (not a
        // per-bot one) on breach so every bot under the desk halts at
        // once.
        if let (Some(org_id), Some(desk_id)) = (org_id, desk_id) {
            if let Some(limit) = org_desk.max_daily_loss {
                if let Some(loss) = self.current_org_desk_daily_pnl(org_id, desk_id).await? {
                    if loss <= -limit {
                        self.set_org_kill_switch(org_id, crate::desks::DESK_RISK_SCOPE, desk_id)
                            .await
                            .ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!("Desk daily loss {} exceeds limit {}", loss, limit),
                        });
                    }
                }
            }
            if let Some(max_daily_notional) = org_desk.max_daily_notional {
                if let Some(notional_val) = notional {
                    let current = self
                        .current_org_desk_daily_notional(org_id, desk_id)
                        .await?
                        .unwrap_or(Decimal::ZERO);
                    if current + notional_val > max_daily_notional {
                        self.set_org_kill_switch(org_id, crate::desks::DESK_RISK_SCOPE, desk_id)
                            .await
                            .ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Desk daily notional {} exceeds limit {}",
                                current + notional_val,
                                max_daily_notional
                            ),
                        });
                    }
                }
            }
        }

        if let Some(strategy_id) = strategy_id {
            if let Some(limit) = strategy_limits.max_daily_loss {
                if let Some(loss) = self
                    .current_daily_pnl(user_id, "strategy", strategy_id)
                    .await?
                {
                    if loss <= -limit {
                        self.set_kill_switch(user_id, "strategy", strategy_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Strategy daily loss {} exceeds limit {}",
                                loss, limit
                            ),
                        });
                    }
                }
            }
            if let Some(max_daily_notional) = strategy_limits.max_daily_notional {
                if let Some(notional_val) = notional {
                    let current = self
                        .current_daily_notional(user_id, "strategy", strategy_id)
                        .await?
                        .unwrap_or(Decimal::ZERO);
                    if current + notional_val > max_daily_notional {
                        self.set_kill_switch(user_id, "strategy", strategy_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!(
                                "Strategy daily notional {} exceeds limit {}",
                                current + notional_val,
                                max_daily_notional
                            ),
                        });
                    }
                }
            }
            if let Some(org_id) = org_id {
                if let Some(limit) = org_strategy.max_daily_loss {
                    if let Some(loss) = self
                        .current_org_daily_pnl(org_id, "strategy", strategy_id)
                        .await?
                    {
                        if loss <= -limit {
                            self.set_org_kill_switch(org_id, "strategy", strategy_id)
                                .await
                                .ok();
                            return Ok(RiskDecision::Deny {
                                reason: format!(
                                    "Org strategy daily loss {} exceeds limit {}",
                                    loss, limit
                                ),
                            });
                        }
                    }
                }
                if let Some(max_daily_notional) = org_strategy.max_daily_notional {
                    if let Some(notional_val) = notional {
                        let current = self
                            .current_org_daily_notional(org_id, "strategy", strategy_id)
                            .await?
                            .unwrap_or(Decimal::ZERO);
                        if current + notional_val > max_daily_notional {
                            self.set_org_kill_switch(org_id, "strategy", strategy_id)
                                .await
                                .ok();
                            return Ok(RiskDecision::Deny {
                                reason: format!(
                                    "Org strategy daily notional {} exceeds limit {}",
                                    current + notional_val,
                                    max_daily_notional
                                ),
                            });
                        }
                    }
                }
            }
        }

        if let Some(max_open) = effective.max_open_orders {
            if let Some(bot_id) = bot_id {
                let active = self.count_active_limit_orders(user_id, bot_id).await?;
                if active >= max_open {
                    return Ok(RiskDecision::Deny {
                        reason: format!("Active orders {} exceeds limit {}", active, max_open),
                    });
                }
            }
        }

        Ok(RiskDecision::Allow)
    }

    pub async fn record_daily_trade(
        &self,
        org_id: Option<Uuid>,
        user_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
        notional: Decimal,
        realized_pnl: Decimal,
    ) -> Result<()> {
        let date = Utc::now().date_naive();

        sqlx::query(
            r#"
            INSERT INTO risk_daily_metrics (user_id, date, scope_type, scope_id, realized_pnl, notional_traded, peak_realized_pnl, trades_count, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $5, 1, NOW())
            ON CONFLICT (user_id, date, scope_type, scope_id)
            DO UPDATE SET
                realized_pnl = risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl,
                notional_traded = risk_daily_metrics.notional_traded + EXCLUDED.notional_traded,
                peak_realized_pnl = GREATEST(
                    COALESCE(risk_daily_metrics.peak_realized_pnl, risk_daily_metrics.realized_pnl),
                    risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl
                ),
                trades_count = risk_daily_metrics.trades_count + 1,
                updated_at = NOW()
            "#,
        )
        .bind(user_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .bind(realized_pnl)
        .bind(notional)
        .execute(&self.pg_pool)
        .await?;

        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                INSERT INTO org_risk_daily_metrics (org_id, date, scope_type, scope_id, realized_pnl, notional_traded, peak_realized_pnl, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $5, NOW())
                ON CONFLICT (org_id, date, scope_type, scope_id)
                DO UPDATE SET
                    realized_pnl = org_risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl,
                    notional_traded = org_risk_daily_metrics.notional_traded + EXCLUDED.notional_traded,
                    peak_realized_pnl = GREATEST(
                        COALESCE(org_risk_daily_metrics.peak_realized_pnl, org_risk_daily_metrics.realized_pnl),
                        org_risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl
                    ),
                    updated_at = NOW()
                "#,
            )
            .bind(org_id)
            .bind(date)
            .bind(scope_type)
            .bind(scope_id)
            .bind(realized_pnl)
            .bind(notional)
            .execute(&self.pg_pool)
            .await?;
        }

        Ok(())
    }

    /// Load the full cross-symbol correlation matrix from `symbol_correlations`.
    /// The table is small (one row per actively-traded pair), so we read it whole
    /// and let `CorrelationMatrix` apply the conservative ρ = 1.0 fallback for any
    /// pair the worker hasn't computed yet.
    pub async fn load_correlation_matrix(&self) -> Result<crate::risk::correlation::CorrelationMatrix> {
        #[derive(FromRow)]
        struct CorrRow {
            symbol_a: String,
            symbol_b: String,
            correlation: f64,
        }
        let rows = sqlx::query_as::<_, CorrRow>(
            "SELECT symbol_a, symbol_b, correlation FROM symbol_correlations",
        )
        .fetch_all(&self.pg_pool)
        .await?;
        let mut matrix = crate::risk::correlation::CorrelationMatrix::new();
        for r in rows {
            matrix.set(&r.symbol_a, &r.symbol_b, r.correlation);
        }
        Ok(matrix)
    }

    /// Upsert one pairwise correlation (stored order-independently, uppercased).
    pub async fn upsert_correlation(
        &self,
        a: &str,
        b: &str,
        correlation: f64,
        sample_size: i32,
        window_label: &str,
    ) -> Result<()> {
        let (a, b) = (a.trim().to_ascii_uppercase(), b.trim().to_ascii_uppercase());
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        sqlx::query(
            r#"
            INSERT INTO symbol_correlations (symbol_a, symbol_b, correlation, sample_size, window_label, updated_at)
            VALUES ($1, $2, $3, $4, $5, NOW())
            ON CONFLICT (symbol_a, symbol_b)
            DO UPDATE SET correlation = EXCLUDED.correlation,
                          sample_size = EXCLUDED.sample_size,
                          window_label = EXCLUDED.window_label,
                          updated_at = NOW()
            "#,
        )
        .bind(lo)
        .bind(hi)
        .bind(correlation)
        .bind(sample_size)
        .bind(window_label)
        .execute(&self.pg_pool)
        .await?;
        Ok(())
    }

    /// Recompute the correlation matrix from per-symbol close series and persist
    /// every computed pair. Returns how many pairs were written. Called by the
    /// refresh worker; the closes come from the venue's recent klines.
    pub async fn refresh_correlations(
        &self,
        closes_by_symbol: &std::collections::HashMap<String, Vec<f64>>,
        window_label: &str,
    ) -> Result<usize> {
        let matrix = crate::risk::correlation::compute_correlation_matrix(closes_by_symbol);
        let sample = closes_by_symbol.values().map(|c| c.len()).min().unwrap_or(0) as i32;
        let mut written = 0;
        for (a, b, rho) in matrix.entries() {
            self.upsert_correlation(a, b, rho, sample, window_label).await?;
            written += 1;
        }
        Ok(written)
    }

    pub async fn upsert_limits(
        &self,
        user_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
        limits: RiskLimits,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO risk_limits (
                user_id, scope_type, scope_id,
                max_position_size, max_daily_loss, max_notional_per_order,
                max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                kill_switch, is_paused, max_aggregate_notional, max_symbol_notional,
                max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional,
                max_total_exposure_pct, max_single_position_pct, max_concurrent_positions,
                max_daily_trades, max_portfolio_leverage, require_stop_loss, min_position_usd,
                gap_risk_multiplier, daily_dd_reduce_pct, daily_dd_halt_pct, weekly_dd_reduce_pct,
                weekly_dd_halt_pct, peak_dd_halt_pct, dd_reduce_size_mult, breaker_action,
                hard_halted, max_slippage_bps, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
                      $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, NOW())
            ON CONFLICT (user_id, scope_type, scope_id)
            DO UPDATE SET
                max_position_size = EXCLUDED.max_position_size,
                max_daily_loss = EXCLUDED.max_daily_loss,
                max_notional_per_order = EXCLUDED.max_notional_per_order,
                max_daily_notional = EXCLUDED.max_daily_notional,
                max_open_orders = EXCLUDED.max_open_orders,
                max_leverage = EXCLUDED.max_leverage,
                allowed_margin_types = EXCLUDED.allowed_margin_types,
                kill_switch = EXCLUDED.kill_switch,
                is_paused = EXCLUDED.is_paused,
                max_aggregate_notional = EXCLUDED.max_aggregate_notional,
                max_symbol_notional = EXCLUDED.max_symbol_notional,
                max_consecutive_losses = EXCLUDED.max_consecutive_losses,
                max_daily_drawdown_pct = EXCLUDED.max_daily_drawdown_pct,
                max_correlation_adjusted_notional = EXCLUDED.max_correlation_adjusted_notional,
                max_total_exposure_pct = EXCLUDED.max_total_exposure_pct,
                max_single_position_pct = EXCLUDED.max_single_position_pct,
                max_concurrent_positions = EXCLUDED.max_concurrent_positions,
                max_daily_trades = EXCLUDED.max_daily_trades,
                max_portfolio_leverage = EXCLUDED.max_portfolio_leverage,
                require_stop_loss = EXCLUDED.require_stop_loss,
                min_position_usd = EXCLUDED.min_position_usd,
                gap_risk_multiplier = EXCLUDED.gap_risk_multiplier,
                daily_dd_reduce_pct = EXCLUDED.daily_dd_reduce_pct,
                daily_dd_halt_pct = EXCLUDED.daily_dd_halt_pct,
                weekly_dd_reduce_pct = EXCLUDED.weekly_dd_reduce_pct,
                weekly_dd_halt_pct = EXCLUDED.weekly_dd_halt_pct,
                peak_dd_halt_pct = EXCLUDED.peak_dd_halt_pct,
                dd_reduce_size_mult = EXCLUDED.dd_reduce_size_mult,
                breaker_action = EXCLUDED.breaker_action,
                hard_halted = EXCLUDED.hard_halted,
                max_slippage_bps = EXCLUDED.max_slippage_bps,
                updated_at = NOW()
            "#,
        )
        .bind(user_id)
        .bind(scope_type)
        .bind(scope_id)
        .bind(limits.max_position_size)
        .bind(limits.max_daily_loss)
        .bind(limits.max_notional_per_order)
        .bind(limits.max_daily_notional)
        .bind(limits.max_open_orders)
        .bind(limits.max_leverage)
        .bind(limits.allowed_margin_types)
        .bind(limits.kill_switch)
        .bind(limits.is_paused)
        .bind(limits.max_aggregate_notional)
        .bind(limits.max_symbol_notional)
        .bind(limits.max_consecutive_losses)
        .bind(limits.max_daily_drawdown_pct)
        .bind(limits.max_correlation_adjusted_notional)
        .bind(limits.max_total_exposure_pct)
        .bind(limits.max_single_position_pct)
        .bind(limits.max_concurrent_positions)
        .bind(limits.max_daily_trades)
        .bind(limits.max_portfolio_leverage)
        .bind(limits.require_stop_loss)
        .bind(limits.min_position_usd)
        .bind(limits.gap_risk_multiplier)
        .bind(limits.daily_dd_reduce_pct)
        .bind(limits.daily_dd_halt_pct)
        .bind(limits.weekly_dd_reduce_pct)
        .bind(limits.weekly_dd_halt_pct)
        .bind(limits.peak_dd_halt_pct)
        .bind(limits.dd_reduce_size_mult)
        .bind(limits.breaker_action)
        .bind(limits.hard_halted)
        .bind(limits.max_slippage_bps)
        .execute(&self.pg_pool)
        .await?;

        Ok(())
    }

    pub async fn upsert_org_limits(
        &self,
        org_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
        limits: RiskLimits,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO org_risk_limits (
                org_id, scope_type, scope_id,
                max_position_size, max_daily_loss, max_notional_per_order,
                max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                kill_switch, is_paused, max_aggregate_notional, max_symbol_notional,
                max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional,
                max_total_exposure_pct, max_single_position_pct, max_concurrent_positions,
                max_daily_trades, max_portfolio_leverage, require_stop_loss, min_position_usd,
                gap_risk_multiplier, daily_dd_reduce_pct, daily_dd_halt_pct, weekly_dd_reduce_pct,
                weekly_dd_halt_pct, peak_dd_halt_pct, dd_reduce_size_mult, breaker_action,
                hard_halted, max_slippage_bps, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
                      $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, NOW())
            ON CONFLICT (org_id, scope_type, scope_id)
            DO UPDATE SET
                max_position_size = EXCLUDED.max_position_size,
                max_daily_loss = EXCLUDED.max_daily_loss,
                max_notional_per_order = EXCLUDED.max_notional_per_order,
                max_daily_notional = EXCLUDED.max_daily_notional,
                max_open_orders = EXCLUDED.max_open_orders,
                max_leverage = EXCLUDED.max_leverage,
                allowed_margin_types = EXCLUDED.allowed_margin_types,
                kill_switch = EXCLUDED.kill_switch,
                is_paused = EXCLUDED.is_paused,
                max_aggregate_notional = EXCLUDED.max_aggregate_notional,
                max_symbol_notional = EXCLUDED.max_symbol_notional,
                max_consecutive_losses = EXCLUDED.max_consecutive_losses,
                max_daily_drawdown_pct = EXCLUDED.max_daily_drawdown_pct,
                max_correlation_adjusted_notional = EXCLUDED.max_correlation_adjusted_notional,
                max_total_exposure_pct = EXCLUDED.max_total_exposure_pct,
                max_single_position_pct = EXCLUDED.max_single_position_pct,
                max_concurrent_positions = EXCLUDED.max_concurrent_positions,
                max_daily_trades = EXCLUDED.max_daily_trades,
                max_portfolio_leverage = EXCLUDED.max_portfolio_leverage,
                require_stop_loss = EXCLUDED.require_stop_loss,
                min_position_usd = EXCLUDED.min_position_usd,
                gap_risk_multiplier = EXCLUDED.gap_risk_multiplier,
                daily_dd_reduce_pct = EXCLUDED.daily_dd_reduce_pct,
                daily_dd_halt_pct = EXCLUDED.daily_dd_halt_pct,
                weekly_dd_reduce_pct = EXCLUDED.weekly_dd_reduce_pct,
                weekly_dd_halt_pct = EXCLUDED.weekly_dd_halt_pct,
                peak_dd_halt_pct = EXCLUDED.peak_dd_halt_pct,
                dd_reduce_size_mult = EXCLUDED.dd_reduce_size_mult,
                breaker_action = EXCLUDED.breaker_action,
                hard_halted = EXCLUDED.hard_halted,
                max_slippage_bps = EXCLUDED.max_slippage_bps,
                updated_at = NOW()
            "#,
        )
        .bind(org_id)
        .bind(scope_type)
        .bind(scope_id)
        .bind(limits.max_position_size)
        .bind(limits.max_daily_loss)
        .bind(limits.max_notional_per_order)
        .bind(limits.max_daily_notional)
        .bind(limits.max_open_orders)
        .bind(limits.max_leverage)
        .bind(limits.allowed_margin_types)
        .bind(limits.kill_switch)
        .bind(limits.is_paused)
        .bind(limits.max_aggregate_notional)
        .bind(limits.max_symbol_notional)
        .bind(limits.max_consecutive_losses)
        .bind(limits.max_daily_drawdown_pct)
        .bind(limits.max_correlation_adjusted_notional)
        .bind(limits.max_total_exposure_pct)
        .bind(limits.max_single_position_pct)
        .bind(limits.max_concurrent_positions)
        .bind(limits.max_daily_trades)
        .bind(limits.max_portfolio_leverage)
        .bind(limits.require_stop_loss)
        .bind(limits.min_position_usd)
        .bind(limits.gap_risk_multiplier)
        .bind(limits.daily_dd_reduce_pct)
        .bind(limits.daily_dd_halt_pct)
        .bind(limits.weekly_dd_reduce_pct)
        .bind(limits.weekly_dd_halt_pct)
        .bind(limits.peak_dd_halt_pct)
        .bind(limits.dd_reduce_size_mult)
        .bind(limits.breaker_action)
        .bind(limits.hard_halted)
        .bind(limits.max_slippage_bps)
        .execute(&self.pg_pool)
        .await?;

        Ok(())
    }

    pub async fn get_limits(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        self.load_limits(user_id, scope_type, scope_id).await
    }

    /// Read-only view of one bot's risk state for analytics panels: how much of
    /// today's bot-scope loss limit is used, and whether any gate is currently
    /// blocking it. Reads the same rows `check_pre_trade` reads for the bot
    /// scope, so the panel and the gate cannot disagree. Never writes.
    pub async fn bot_risk_usage(&self, user_id: Uuid, bot_id: Uuid) -> Result<BotRiskUsage> {
        use rust_decimal::prelude::ToPrimitive;
        let limits = self.load_limits(user_id, "bot", bot_id).await?;
        let realized_today = self
            .current_daily_pnl(user_id, "bot", bot_id)
            .await?
            .and_then(|d| d.to_f64());
        let max_daily_loss = limits.max_daily_loss.and_then(|d| d.to_f64()).filter(|l| *l > 0.0);
        let used_pct = max_daily_loss.map(|limit| {
            let loss = (-realized_today.unwrap_or(0.0)).max(0.0);
            (loss / limit * 100.0).min(100.0)
        });
        let breaker = self.read_breaker_runtime(user_id, "user", "bot", bot_id).await?;
        Ok(BotRiskUsage {
            max_daily_loss,
            realized_today,
            used_pct,
            kill_switch: limits.kill_switch.unwrap_or(false),
            paused: limits.is_paused.unwrap_or(false),
            hard_halted: limits.hard_halted.unwrap_or(false),
            breaker_halted: breaker.halted,
            breaker_reason: breaker.reason,
        })
    }

    /// Resolve the *merged* effective limits a bot is operating under, walking
    /// the same hierarchy as `check_pre_trade` (org_global → org_desk → org_bot
    /// → org_strategy → user → bot → strategy). Used by callers that need the
    /// final merged value of one specific field (e.g. the aggregate-exposure
    /// check pulls `max_aggregate_notional`) without re-running every per-trade
    /// rule. Skips `kill_switch`/`is_paused` semantics — those still belong in
    /// `check_pre_trade`.
    pub async fn effective_limits_for_bot(
        &self,
        org_id: Option<Uuid>,
        user_id: Uuid,
        bot_id: Option<Uuid>,
        strategy_id: Option<Uuid>,
    ) -> Result<RiskLimits> {
        let org_global = match org_id {
            Some(org_id) => self.load_org_limits(org_id, "org", org_id).await?,
            None => RiskLimits::default(),
        };
        let desk_id = match (org_id, bot_id) {
            (Some(org_id), Some(bot_id)) => {
                crate::desks::service::lookup_active_desk_for_bot(&self.pg_pool, org_id, bot_id)
                    .await
                    .map_err(|e| anyhow!("desk lookup for bot {bot_id}: {e}"))?
            }
            _ => None,
        };
        let org_desk = match (org_id, desk_id) {
            (Some(org_id), Some(desk_id)) => {
                self.load_org_limits(org_id, crate::desks::DESK_RISK_SCOPE, desk_id)
                    .await?
            }
            _ => RiskLimits::default(),
        };
        let org_bot = match (org_id, bot_id) {
            (Some(org_id), Some(bot_id)) => self.load_org_limits(org_id, "bot", bot_id).await?,
            _ => RiskLimits::default(),
        };
        let org_strategy = match (org_id, strategy_id) {
            (Some(org_id), Some(strategy_id)) => {
                self.load_org_limits(org_id, "strategy", strategy_id).await?
            }
            _ => RiskLimits::default(),
        };
        let user_limits = self.load_limits(user_id, "user", user_id).await?;
        let bot_limits = match bot_id {
            Some(bot_id) => self.load_limits(user_id, "bot", bot_id).await?,
            None => RiskLimits::default(),
        };
        let strategy_limits = match strategy_id {
            Some(strategy_id) => self.load_limits(user_id, "strategy", strategy_id).await?,
            None => RiskLimits::default(),
        };
        Ok(merge_limits(&[
            &org_global,
            &org_desk,
            &org_bot,
            &org_strategy,
            &user_limits,
            &bot_limits,
            &strategy_limits,
        ]))
    }

    pub async fn get_org_limits(
        &self,
        org_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<RiskLimits> {
        self.load_org_limits(org_id, scope_type, scope_id).await
    }

    async fn load_limits(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        let row = sqlx::query_as::<_, RiskLimitRow>(
            r#"
            SELECT max_position_size, max_daily_loss, max_notional_per_order,
                   max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                   kill_switch, is_paused, max_aggregate_notional, max_symbol_notional,
                   max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional,
                   max_total_exposure_pct, max_single_position_pct, max_concurrent_positions,
                   max_daily_trades, max_portfolio_leverage, require_stop_loss, min_position_usd,
                   gap_risk_multiplier, daily_dd_reduce_pct, daily_dd_halt_pct, weekly_dd_reduce_pct,
                   weekly_dd_halt_pct, peak_dd_halt_pct, dd_reduce_size_mult, breaker_action, hard_halted,
                   max_slippage_bps
            FROM risk_limits
            WHERE user_id = $1 AND scope_type = $2 AND scope_id = $3
            "#,
        )
        .bind(user_id)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row.map(RiskLimits::from).unwrap_or_default())
    }

    async fn load_org_limits(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        let row = sqlx::query_as::<_, RiskLimitRow>(
            r#"
            SELECT max_position_size, max_daily_loss, max_notional_per_order,
                   max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                   kill_switch, is_paused, max_aggregate_notional, max_symbol_notional,
                   max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional,
                   max_total_exposure_pct, max_single_position_pct, max_concurrent_positions,
                   max_daily_trades, max_portfolio_leverage, require_stop_loss, min_position_usd,
                   gap_risk_multiplier, daily_dd_reduce_pct, daily_dd_halt_pct, weekly_dd_reduce_pct,
                   weekly_dd_halt_pct, peak_dd_halt_pct, dd_reduce_size_mult, breaker_action, hard_halted,
                   max_slippage_bps
            FROM org_risk_limits
            WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
            "#,
        )
        .bind(org_id)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row.map(RiskLimits::from).unwrap_or_default())
    }

    /// Number of consecutive most-recent FILLED SELL closes with realized PnL
    /// < 0 for a bot, read from `trading_history` (newest-first). Best-effort:
    /// any read error yields 0 so a transient store hiccup never blocks a trade.
    async fn recent_loss_streak(&self, bot_id: Uuid) -> Result<i32> {
        use crate::database::cassandra_helpers::from_cassandra_decimal;
        use rust_decimal::prelude::ToPrimitive;
        use scylla::statement::Consistency;
        #[derive(scylla::DeserializeRow)]
        struct Row {
            order_type: String,
            profit_loss: Option<scylla::value::CqlDecimal>,
            timestamp: scylla::value::CqlTimestamp,
            status: Option<String>,
        }
        let q = r#"SELECT order_type, profit_loss, timestamp, status FROM trading_history WHERE bot_id = ? LIMIT 200"#;
        let mut rows: Vec<Row> = match self.cassandra.execute_typed(q, (bot_id,), Consistency::One).await {
            Ok(r) => r,
            Err(_) => return Ok(0),
        };
        // trading_history clusters newest-first, but sort defensively.
        rows.sort_by(|a, b| b.timestamp.0.cmp(&a.timestamp.0));
        let mut streak = 0;
        for row in rows {
            if crate::trading::trade_recording::is_failed_status(row.status.as_deref()) {
                continue;
            }
            if !row.order_type.eq_ignore_ascii_case("SELL") {
                continue;
            }
            let pnl = row
                .profit_loss
                .and_then(|v| from_cassandra_decimal(v).ok())
                .and_then(|d| d.to_f64())
                .unwrap_or(0.0);
            if pnl < 0.0 {
                streak += 1;
            } else {
                break;
            }
        }
        Ok(streak)
    }

    /// Today's (realized_pnl, peak_realized_pnl) for the give-back breaker.
    async fn current_daily_peak(
        &self,
        user_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<Option<(Decimal, Decimal)>> {
        let date = Utc::now().date_naive();
        let row = sqlx::query_as::<_, RiskDailyPeakRow>(
            r#"
            SELECT realized_pnl, peak_realized_pnl
            FROM risk_daily_metrics
            WHERE user_id = $1 AND date = $2 AND scope_type = $3 AND scope_id = $4
            "#,
        )
        .bind(user_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;
        Ok(row.map(|r| {
            (
                r.realized_pnl.unwrap_or(Decimal::ZERO),
                r.peak_realized_pnl.unwrap_or(Decimal::ZERO),
            )
        }))
    }

    async fn current_daily_pnl(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<Option<Decimal>> {
        let date = Utc::now().date_naive();
        let row = sqlx::query_as::<_, RiskDailyRow>(
            r#"
            SELECT realized_pnl, notional_traded
            FROM risk_daily_metrics
            WHERE user_id = $1 AND date = $2 AND scope_type = $3 AND scope_id = $4
            "#,
        )
        .bind(user_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row.and_then(|r| r.realized_pnl))
    }

    async fn current_org_daily_pnl(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<Option<Decimal>> {
        let date = Utc::now().date_naive();
        let row = sqlx::query_as::<_, RiskDailyRow>(
            r#"
            SELECT realized_pnl, notional_traded
            FROM org_risk_daily_metrics
            WHERE org_id = $1 AND date = $2 AND scope_type = $3 AND scope_id = $4
            "#,
        )
        .bind(org_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row.and_then(|r| r.realized_pnl))
    }

    async fn current_daily_notional(
        &self,
        user_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<Option<Decimal>> {
        let date = Utc::now().date_naive();
        let row = sqlx::query_as::<_, RiskDailyRow>(
            r#"
            SELECT realized_pnl, notional_traded
            FROM risk_daily_metrics
            WHERE user_id = $1 AND date = $2 AND scope_type = $3 AND scope_id = $4
            "#,
        )
        .bind(user_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row.and_then(|r| r.notional_traded))
    }

    async fn current_org_daily_notional(
        &self,
        org_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<Option<Decimal>> {
        let date = Utc::now().date_naive();
        let row = sqlx::query_as::<_, RiskDailyRow>(
            r#"
            SELECT realized_pnl, notional_traded
            FROM org_risk_daily_metrics
            WHERE org_id = $1 AND date = $2 AND scope_type = $3 AND scope_id = $4
            "#,
        )
        .bind(org_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row.and_then(|r| r.notional_traded))
    }

    /// Desk-aggregated daily PnL. We don't write a separate `('desk',
    /// desk_id)` row in `org_risk_daily_metrics`; instead the daily
    /// metrics that already get recorded per-bot are SUM'd across the
    /// bots assigned to this desk.
    ///
    /// This keeps `record_daily_trade` unchanged and means rotating a
    /// bot to a different desk re-attributes its forward PnL
    /// automatically. Trade-off: aggregation per pre-trade check, but
    /// the bot-count per desk is small and the query is indexed.
    async fn current_org_desk_daily_pnl(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
    ) -> Result<Option<Decimal>> {
        let date = Utc::now().date_naive();
        let row: Option<(Option<Decimal>,)> = sqlx::query_as(
            r#"
            SELECT SUM(m.realized_pnl)
            FROM org_risk_daily_metrics m
            JOIN bot_desk_assignments a ON a.bot_id = m.scope_id
            WHERE m.org_id = $1
              AND m.date = $2
              AND m.scope_type = 'bot'
              AND a.org_id = $1
              AND a.desk_id = $3
            "#,
        )
        .bind(org_id)
        .bind(date)
        .bind(desk_id)
        .fetch_optional(&self.pg_pool)
        .await?;
        Ok(row.and_then(|(s,)| s))
    }

    async fn current_org_desk_daily_notional(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
    ) -> Result<Option<Decimal>> {
        let date = Utc::now().date_naive();
        let row: Option<(Option<Decimal>,)> = sqlx::query_as(
            r#"
            SELECT SUM(m.notional_traded)
            FROM org_risk_daily_metrics m
            JOIN bot_desk_assignments a ON a.bot_id = m.scope_id
            WHERE m.org_id = $1
              AND m.date = $2
              AND m.scope_type = 'bot'
              AND a.org_id = $1
              AND a.desk_id = $3
            "#,
        )
        .bind(org_id)
        .bind(date)
        .bind(desk_id)
        .fetch_optional(&self.pg_pool)
        .await?;
        Ok(row.and_then(|(s,)| s))
    }

    async fn set_kill_switch(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<()> {
        // UPSERT, not UPDATE: a limit can be breached at a scope that has no
        // explicit row (the effective limit was INHERITED from a broader
        // scope). A plain UPDATE matches 0 rows there and the trip is silently
        // lost — the exact case a kill-switch exists for. ON CONFLICT on the
        // (user_id, scope_type, scope_id) PK writes the flag whether or not a
        // row already existed.
        let result = sqlx::query(
            "INSERT INTO risk_limits (user_id, scope_type, scope_id, kill_switch, updated_at) \
             VALUES ($1, $2, $3, true, NOW()) \
             ON CONFLICT (user_id, scope_type, scope_id) \
             DO UPDATE SET kill_switch = true, updated_at = NOW()",
        )
        .bind(user_id)
        .bind(scope_type)
        .bind(scope_id)
        .execute(&self.pg_pool)
        .await;
        // Callers trip the switch with `.ok()`; a swallowed persistence failure
        // means a breaker fired but trading was NOT actually halted. Log loudly
        // here so it can never vanish silently.
        if let Err(err) = &result {
            tracing::error!(%user_id, scope_type, %scope_id, error = %err,
                "set_kill_switch: FAILED to persist kill switch — breaker tripped but halt NOT saved");
        }
        result?;

        Ok(())
    }

    /// Halt new entries for this bot after a confirmed execution-quality breach.
    /// The ordinary pre-trade gate observes this persisted switch; exits remain
    /// available so an operator can reduce exposure while investigating.
    pub async fn trip_bot_kill_switch(&self, user_id: Uuid, bot_id: Uuid) -> Result<()> {
        self.set_kill_switch(user_id, "bot", bot_id).await
    }

    async fn set_org_kill_switch(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<()> {
        // See `set_kill_switch`: UPSERT so an inherited-scope trip can't no-op.
        let result = sqlx::query(
            "INSERT INTO org_risk_limits (org_id, scope_type, scope_id, kill_switch, updated_at) \
             VALUES ($1, $2, $3, true, NOW()) \
             ON CONFLICT (org_id, scope_type, scope_id) \
             DO UPDATE SET kill_switch = true, updated_at = NOW()",
        )
        .bind(org_id)
        .bind(scope_type)
        .bind(scope_id)
        .execute(&self.pg_pool)
        .await;
        if let Err(err) = &result {
            tracing::error!(%org_id, scope_type, %scope_id, error = %err,
                "set_org_kill_switch: FAILED to persist kill switch — breaker tripped but halt NOT saved");
        }
        result?;

        Ok(())
    }

    async fn count_active_limit_orders(&self, user_id: Uuid, bot_id: Uuid) -> Result<i32> {
        let count = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*)::BIGINT FROM limit_orders WHERE user_id = $1 AND bot_id = $2 AND is_active = TRUE",
        )
        .bind(user_id)
        .bind(bot_id)
        .fetch_one(&self.pg_pool)
        .await?;

        Ok(count as i32)
    }

    /// Today's FILLED trade count for a scope (drives `max_daily_trades`).
    async fn current_daily_trades(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<i32> {
        let date = Utc::now().date_naive();
        let count = sqlx::query_scalar::<_, Option<i32>>(
            "SELECT trades_count FROM risk_daily_metrics WHERE user_id = $1 AND date = $2 AND scope_type = $3 AND scope_id = $4",
        )
        .bind(user_id)
        .bind(date)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;
        Ok(count.flatten().unwrap_or(0))
    }

    // ── Equity-drawdown breaker state (`risk_equity_state`) ─────────────────
    //
    // `owner_kind` is "user" or "org"; the (owner_id, owner_kind, scope_type,
    // scope_id) tuple mirrors `risk_limits` scoping so a bot, an account, or an
    // org can each carry an independent equity curve.

    /// Read the currently-active breaker window for a scope. Fast (one indexed
    /// row) and safe to call on the hot path. A read error is returned, not
    /// swallowed: callers on the entry path must fail closed, because "could not
    /// read the breaker" is not the same as "the breaker is not tripped".
    pub async fn read_breaker_runtime(
        &self,
        owner_id: Uuid,
        owner_kind: &str,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<BreakerRuntime> {
        #[derive(FromRow)]
        struct Row {
            reduce_until: Option<DateTime<Utc>>,
            halt_until: Option<DateTime<Utc>>,
            last_reason: Option<String>,
            account_scope_id: Option<Uuid>,
        }
        let row = sqlx::query_as::<_, Row>(
            "SELECT reduce_until, halt_until, last_reason, account_scope_id FROM risk_equity_state \
             WHERE owner_id = $1 AND owner_kind = $2 AND scope_type = $3 AND scope_id = $4",
        )
        .bind(owner_id)
        .bind(owner_kind)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await
        .map_err(|e| anyhow!("read breaker state ({scope_type}): {e}"))?;
        Ok(match row {
            Some(r) => {
                let now = Utc::now();
                BreakerRuntime {
                    halted: r.halt_until.map(|t| t > now).unwrap_or(false),
                    reduce_active: r.reduce_until.map(|t| t > now).unwrap_or(false),
                    reason: r.last_reason,
                    account_scope_id: r.account_scope_id,
                }
            }
            None => BreakerRuntime::default(),
        })
    }

    /// The breaker windows that bind a bot's (or, with `bot_id = None`, a
    /// user's manual) new entries, in severity-check order: the bot's own curve,
    /// the exchange account it trades on, and the legacy user-wide curve.
    ///
    /// Manual orders (`bot_id = None`) don't know which exchange account they
    /// hit, so they honour ANY of the user's account-scope windows —
    /// conservative, and the same blast radius the old user-wide curve had.
    pub async fn entry_breaker_windows(&self, user_id: Uuid, bot_id: Option<Uuid>) -> Result<Vec<BreakerRuntime>> {
        let mut out = Vec::with_capacity(3);
        match bot_id {
            Some(bid) => {
                let bot_rt = self.read_breaker_runtime(user_id, "user", "bot", bid).await?;
                let account = bot_rt.account_scope_id;
                out.push(bot_rt);
                if let Some(acct) = account {
                    out.push(self.read_breaker_runtime(user_id, "user", ACCOUNT_EQUITY_SCOPE, acct).await?);
                }
            }
            None => {
                #[derive(FromRow)]
                struct Row {
                    reduce_until: Option<DateTime<Utc>>,
                    halt_until: Option<DateTime<Utc>>,
                    last_reason: Option<String>,
                }
                let rows = sqlx::query_as::<_, Row>(
                    "SELECT reduce_until, halt_until, last_reason FROM risk_equity_state \
                     WHERE owner_id = $1 AND owner_kind = 'user' AND scope_type = $2",
                )
                .bind(user_id)
                .bind(ACCOUNT_EQUITY_SCOPE)
                .fetch_all(&self.pg_pool)
                .await
                .map_err(|e| anyhow!("read account breaker state: {e}"))?;
                let now = Utc::now();
                out.extend(rows.into_iter().map(|r| BreakerRuntime {
                    halted: r.halt_until.map(|t| t > now).unwrap_or(false),
                    reduce_active: r.reduce_until.map(|t| t > now).unwrap_or(false),
                    reason: r.last_reason,
                    account_scope_id: None,
                }));
            }
        }
        out.push(self.read_breaker_runtime(user_id, "user", "user", user_id).await?);
        Ok(out)
    }

    /// Load the persisted anchors + attribution columns for one scope.
    async fn load_equity_state(
        &self,
        owner_id: Uuid,
        owner_kind: &str,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<Option<EquityStateRow>> {
        sqlx::query_as::<_, EquityStateRow>(
            "SELECT peak_equity, day_date, day_start_equity, week_start, week_start_equity, \
                    capital_base, flows_applied_through \
             FROM risk_equity_state WHERE owner_id = $1 AND owner_kind = $2 AND scope_type = $3 AND scope_id = $4",
        )
        .bind(owner_id)
        .bind(owner_kind)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await
        .map_err(|e| anyhow!("load equity state ({scope_type}): {e}"))
    }

    /// Feed a BOT's equity curve: `capital_base + bot_pnl`, where `bot_pnl` is
    /// the bot's own mark-to-market PnL (realized + unrealized on what it
    /// holds). This keeps one bot's losses from halting its siblings on a shared
    /// account, and makes a bot's drawdown limit a fraction of *its* capital.
    ///
    /// `capital_base` is frozen at the first observation (from
    /// `base_candidate`). A legacy row with no base — anchored to the whole
    /// account's equity before this change — is re-anchored from scratch rather
    /// than compared against an unrelated curve.
    #[allow(clippy::too_many_arguments)]
    pub async fn evaluate_bot_equity(
        &self,
        user_id: Uuid,
        bot_id: Uuid,
        account_scope_id: Option<Uuid>,
        bot_pnl: Decimal,
        base_candidate: Decimal,
        thresholds: &crate::risk::circuit_breaker::BreakerThresholds,
    ) -> Result<EquityEvaluation> {
        let existing = self.load_equity_state(user_id, "user", "bot", bot_id).await?;
        let (capital_base, stored) = match existing.as_ref().and_then(|r| r.capital_base.map(|b| (b, r))) {
            Some((b, row)) => (b, Some(row.anchors())),
            None => (base_candidate, None),
        };
        if capital_base <= Decimal::ZERO {
            return Err(anyhow!("bot {bot_id}: no positive capital base to measure drawdown against"));
        }
        self.observe_equity(EquityObservation {
            owner_id: user_id,
            owner_kind: "user",
            scope_type: "bot",
            scope_id: bot_id,
            current_equity: capital_base + bot_pnl,
            stored,
            net_flow: Decimal::ZERO,
            capital_base: Some(capital_base),
            account_scope_id,
            flows_applied_through: None,
            latch: ("bot", bot_id),
            thresholds,
        })
        .await
    }

    /// Feed an exchange ACCOUNT's equity curve (one per credential, see
    /// [`account_scope_id`]). Net external cash flows recorded since the last
    /// observation shift the anchors so deposits/withdrawals aren't read as
    /// gains/losses. A peak breach latches the USER-scope hard halt (the account
    /// scope has no limits row of its own); resetting the user scope clears it.
    pub async fn evaluate_account_equity(
        &self,
        user_id: Uuid,
        account_scope_id: Uuid,
        current_equity: Decimal,
        thresholds: &crate::risk::circuit_breaker::BreakerThresholds,
    ) -> Result<EquityEvaluation> {
        let existing = self
            .load_equity_state(user_id, "user", ACCOUNT_EQUITY_SCOPE, account_scope_id)
            .await?;
        let (net_flow, through) = match existing.as_ref() {
            // First observation: history before it is already in the anchor.
            None => (Decimal::ZERO, Utc::now()),
            Some(row) => {
                let since = row.flows_applied_through.unwrap_or_else(Utc::now);
                let (sum, max_at) = self.cash_flows_since(user_id, account_scope_id, since).await?;
                (sum, max_at.unwrap_or(since))
            }
        };
        if !net_flow.is_zero() {
            tracing::info!(%user_id, %account_scope_id, %net_flow,
                "account breaker: shifting drawdown anchors by recorded external cash flow");
        }
        self.observe_equity(EquityObservation {
            owner_id: user_id,
            owner_kind: "user",
            scope_type: ACCOUNT_EQUITY_SCOPE,
            scope_id: account_scope_id,
            current_equity,
            stored: existing.as_ref().map(EquityStateRow::anchors),
            net_flow,
            capital_base: None,
            account_scope_id: None,
            flows_applied_through: Some(through),
            latch: ("user", user_id),
            thresholds,
        })
        .await
    }

    /// Roll anchors, evaluate the tiers, persist, and latch a hard halt.
    ///
    /// Windows only ever EXTEND here: a "halt for the rest of the day" stays in
    /// force even if equity recovers a little above the threshold before the
    /// day ends (previously the next evaluation overwrote it with NULL and the
    /// halt flapped off). Only `reset_hard_halt` clears an active window.
    async fn observe_equity(&self, obs: EquityObservation<'_>) -> Result<EquityEvaluation> {
        use crate::risk::circuit_breaker::{evaluate, roll_anchors, BreakerLevel};

        let now = Utc::now();
        let today = now.date_naive();
        // ISO week anchor: the Monday of the current week.
        let week_start_date = today - Duration::days(today.weekday().num_days_from_monday() as i64);

        let snapshot = roll_anchors(obs.stored.as_ref(), obs.current_equity, today, week_start_date, obs.net_flow);
        let outcome = evaluate(&snapshot, obs.thresholds);

        let end_of_day: DateTime<Utc> =
            (today + Duration::days(1)).and_hms_opt(0, 0, 0).unwrap().and_utc();
        let end_of_week: DateTime<Utc> =
            (week_start_date + Duration::days(7)).and_hms_opt(0, 0, 0).unwrap().and_utc();
        let (reduce_until, halt_until) = match outcome.level {
            BreakerLevel::None => (None, None),
            BreakerLevel::Reduce => (Some(end_of_day), None),
            BreakerLevel::HaltRestOfDay => (None, Some(end_of_day)),
            BreakerLevel::HaltRestOfWeek => (None, Some(end_of_week)),
            // Hard halt: a far-future window plus the latched `hard_halted` flag.
            BreakerLevel::HardHalt => (None, Some(now + Duration::days(3650))),
        };

        #[derive(FromRow)]
        struct Persisted {
            reduce_until: Option<DateTime<Utc>>,
            halt_until: Option<DateTime<Utc>>,
        }
        let persisted = sqlx::query_as::<_, Persisted>(
            r#"
            INSERT INTO risk_equity_state (
                owner_id, owner_kind, scope_type, scope_id,
                current_equity, peak_equity, day_date, day_start_equity,
                week_start, week_start_equity, reduce_until, halt_until, last_reason,
                capital_base, account_scope_id, flows_applied_through, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, NOW())
            ON CONFLICT (owner_id, owner_kind, scope_type, scope_id)
            DO UPDATE SET
                current_equity = EXCLUDED.current_equity,
                peak_equity = EXCLUDED.peak_equity,
                day_date = EXCLUDED.day_date,
                day_start_equity = EXCLUDED.day_start_equity,
                week_start = EXCLUDED.week_start,
                week_start_equity = EXCLUDED.week_start_equity,
                reduce_until = CASE WHEN risk_equity_state.reduce_until > NOW()
                    THEN GREATEST(risk_equity_state.reduce_until, EXCLUDED.reduce_until)
                    ELSE EXCLUDED.reduce_until END,
                halt_until = CASE WHEN risk_equity_state.halt_until > NOW()
                    THEN GREATEST(risk_equity_state.halt_until, EXCLUDED.halt_until)
                    ELSE EXCLUDED.halt_until END,
                last_reason = COALESCE(
                    EXCLUDED.last_reason,
                    CASE WHEN risk_equity_state.halt_until > NOW() OR risk_equity_state.reduce_until > NOW()
                         THEN risk_equity_state.last_reason END
                ),
                capital_base = COALESCE(EXCLUDED.capital_base, risk_equity_state.capital_base),
                account_scope_id = COALESCE(EXCLUDED.account_scope_id, risk_equity_state.account_scope_id),
                flows_applied_through = COALESCE(EXCLUDED.flows_applied_through, risk_equity_state.flows_applied_through),
                updated_at = NOW()
            RETURNING reduce_until, halt_until
            "#,
        )
        .bind(obs.owner_id)
        .bind(obs.owner_kind)
        .bind(obs.scope_type)
        .bind(obs.scope_id)
        .bind(obs.current_equity)
        .bind(snapshot.peak)
        .bind(today)
        .bind(snapshot.day_start)
        .bind(week_start_date)
        .bind(snapshot.week_start)
        .bind(reduce_until)
        .bind(halt_until)
        .bind(outcome.reason.clone())
        .bind(obs.capital_base)
        .bind(obs.account_scope_id)
        .bind(obs.flows_applied_through)
        .fetch_one(&self.pg_pool)
        .await
        .map_err(|e| anyhow!("persist equity state ({}): {e}", obs.scope_type))?;

        if outcome.level == BreakerLevel::HardHalt {
            let (latch_type, latch_id) = obs.latch;
            self.set_hard_halt(obs.owner_id, obs.owner_kind, latch_type, latch_id).await?;
        }

        let halted = persisted.halt_until.map(|t| t > now).unwrap_or(false);
        let reduce = persisted.reduce_until.map(|t| t > now).unwrap_or(false);
        Ok(EquityEvaluation { outcome, halted, reduce })
    }

    /// Net external cash flow recorded for an account after `since`, and the
    /// latest `recorded_at` among those rows (the new "applied through" mark).
    async fn cash_flows_since(
        &self,
        user_id: Uuid,
        account_scope_id: Uuid,
        since: DateTime<Utc>,
    ) -> Result<(Decimal, Option<DateTime<Utc>>)> {
        let row: (Option<Decimal>, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT SUM(amount), MAX(recorded_at) FROM risk_cash_flows \
             WHERE user_id = $1 AND account_scope_id = $2 AND recorded_at > $3",
        )
        .bind(user_id)
        .bind(account_scope_id)
        .bind(since)
        .fetch_one(&self.pg_pool)
        .await
        .map_err(|e| anyhow!("read cash flows: {e}"))?;
        Ok((row.0.unwrap_or(Decimal::ZERO), row.1))
    }

    /// Record an external cash flow (deposit `amount > 0`, withdrawal `< 0`) on
    /// an exchange account. Idempotent on `(source, external_id)`: returns
    /// `false` when that flow was already recorded.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_cash_flow(
        &self,
        user_id: Uuid,
        account_scope_id: Uuid,
        amount: Decimal,
        occurred_at: DateTime<Utc>,
        source: &str,
        external_id: &str,
        note: Option<&str>,
    ) -> Result<bool> {
        if amount.is_zero() {
            return Err(anyhow!("cash flow amount must be non-zero"));
        }
        let result = sqlx::query(
            "INSERT INTO risk_cash_flows (flow_id, user_id, account_scope_id, amount, occurred_at, source, external_id, note) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             ON CONFLICT (user_id, account_scope_id, source, external_id) DO NOTHING",
        )
        .bind(Uuid::new_v4())
        .bind(user_id)
        .bind(account_scope_id)
        .bind(amount)
        .bind(occurred_at)
        .bind(source)
        .bind(external_id)
        .bind(note)
        .execute(&self.pg_pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Most recent cash flows for an account (newest first).
    pub async fn list_cash_flows(&self, user_id: Uuid, account_scope_id: Uuid, limit: i64) -> Result<Vec<CashFlow>> {
        Ok(sqlx::query_as::<_, CashFlow>(
            "SELECT flow_id, amount, occurred_at, recorded_at, source, note FROM risk_cash_flows \
             WHERE user_id = $1 AND account_scope_id = $2 ORDER BY recorded_at DESC LIMIT $3",
        )
        .bind(user_id)
        .bind(account_scope_id)
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pg_pool)
        .await?)
    }

    /// Latch the hard-halt flag on the scope's limits row (UPSERT, like
    /// `set_kill_switch`, so an inherited-scope trip can't no-op).
    async fn set_hard_halt(&self, owner_id: Uuid, owner_kind: &str, scope_type: &str, scope_id: Uuid) -> Result<()> {
        let (table, id_col) = if owner_kind == "org" {
            ("org_risk_limits", "org_id")
        } else {
            ("risk_limits", "user_id")
        };
        let sql = format!(
            "INSERT INTO {table} ({id_col}, scope_type, scope_id, hard_halted, updated_at) \
             VALUES ($1, $2, $3, true, NOW()) \
             ON CONFLICT ({id_col}, scope_type, scope_id) \
             DO UPDATE SET hard_halted = true, updated_at = NOW()"
        );
        let result = sqlx::query(&sql)
            .bind(owner_id)
            .bind(scope_type)
            .bind(scope_id)
            .execute(&self.pg_pool)
            .await;
        if let Err(err) = &result {
            tracing::error!(%owner_id, owner_kind, scope_type, %scope_id, error = %err,
                "set_hard_halt: FAILED to persist hard halt — peak-DD breaker tripped but halt NOT saved");
        }
        result?;
        Ok(())
    }

    /// Clear the hard-halt latch AND any active halt/reduce windows for a scope.
    /// This is the explicit manual reset the peak-DD breaker requires.
    pub async fn reset_hard_halt(
        &self,
        owner_id: Uuid,
        owner_kind: &str,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<()> {
        let (table, id_col) = if owner_kind == "org" {
            ("org_risk_limits", "org_id")
        } else {
            ("risk_limits", "user_id")
        };
        let sql = format!(
            "UPDATE {table} SET hard_halted = false, updated_at = NOW() \
             WHERE {id_col} = $1 AND scope_type = $2 AND scope_id = $3"
        );
        sqlx::query(&sql)
            .bind(owner_id)
            .bind(scope_type)
            .bind(scope_id)
            .execute(&self.pg_pool)
            .await?;
        // Clear the windows AND re-anchor every reference to the current equity:
        // a reset means "the operator accepted this loss". Leaving the old peak
        // in place would re-trip the hard halt on the very next evaluation.
        // Resetting the USER scope also resets that user's exchange-account
        // curves, whose peak breaches latch the user-scope hard halt.
        sqlx::query(
            "UPDATE risk_equity_state SET halt_until = NULL, reduce_until = NULL, last_reason = NULL, \
                 peak_equity = current_equity, day_start_equity = current_equity, \
                 week_start_equity = current_equity, updated_at = NOW() \
             WHERE owner_id = $1 AND owner_kind = $2 \
               AND ((scope_type = $3 AND scope_id = $4) OR ($3 = 'user' AND scope_type = 'account'))",
        )
        .bind(owner_id)
        .bind(owner_kind)
        .bind(scope_type)
        .bind(scope_id)
        .execute(&self.pg_pool)
        .await?;
        Ok(())
    }
}

#[derive(Debug, Clone, FromRow)]
struct EquityStateRow {
    peak_equity: Option<Decimal>,
    day_date: Option<chrono::NaiveDate>,
    day_start_equity: Option<Decimal>,
    week_start: Option<chrono::NaiveDate>,
    week_start_equity: Option<Decimal>,
    capital_base: Option<Decimal>,
    flows_applied_through: Option<DateTime<Utc>>,
}

impl EquityStateRow {
    fn anchors(&self) -> crate::risk::circuit_breaker::StoredAnchors {
        crate::risk::circuit_breaker::StoredAnchors {
            peak: self.peak_equity,
            day_date: self.day_date,
            day_start: self.day_start_equity,
            week_start_date: self.week_start,
            week_start: self.week_start_equity,
        }
    }
}

struct EquityObservation<'a> {
    owner_id: Uuid,
    owner_kind: &'a str,
    scope_type: &'a str,
    scope_id: Uuid,
    current_equity: Decimal,
    /// `None` = treat as a first observation.
    stored: Option<crate::risk::circuit_breaker::StoredAnchors>,
    net_flow: Decimal,
    capital_base: Option<Decimal>,
    account_scope_id: Option<Uuid>,
    flows_applied_through: Option<DateTime<Utc>>,
    /// Limits-row scope whose `hard_halted` latch a peak breach sets.
    latch: (&'a str, Uuid),
    thresholds: &'a crate::risk::circuit_breaker::BreakerThresholds,
}

/// Result of one equity observation: the freshly-evaluated tier, plus whether
/// a halt / reduce window is in force after persisting (a window set earlier
/// today can outlive a slightly better reading).
#[derive(Debug, Clone)]
pub struct EquityEvaluation {
    pub outcome: crate::risk::circuit_breaker::BreakerOutcome,
    pub halted: bool,
    pub reduce: bool,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct CashFlow {
    pub flow_id: Uuid,
    pub amount: Decimal,
    pub occurred_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
    pub source: String,
    pub note: Option<String>,
}

/// Stable id of the exchange account a bot trades on — the key of the
/// account-scope equity curve and of its cash-flow ledger. A stored credential
/// identifies the account; legacy inline-key bots fall back to
/// (broker, encrypted key blob). Derived by hashing so no lookup table is
/// needed.
pub fn account_scope_id(
    user_id: Uuid,
    broker: &str,
    credential_id: Option<Uuid>,
    api_key_encrypted: Option<&str>,
) -> Uuid {
    use sha2::{Digest, Sha256};
    let material = match credential_id {
        Some(c) => format!("agontrade-account:cred:{user_id}:{c}"),
        None => format!(
            "agontrade-account:inline:{user_id}:{}:{}",
            broker.trim().to_ascii_lowercase(),
            api_key_encrypted.unwrap_or("")
        ),
    };
    let digest = Sha256::digest(material.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // Stamp RFC 4122 version 5-style bits so it reads as a name-based UUID.
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

#[cfg(test)]
mod account_scope_tests {
    use super::account_scope_id;
    use uuid::Uuid;

    #[test]
    fn same_credential_is_same_account_across_bots_and_brokers_labels() {
        let user = Uuid::new_v4();
        let cred = Uuid::new_v4();
        assert_eq!(
            account_scope_id(user, "binance_spot", Some(cred), Some("blob-a")),
            account_scope_id(user, "BINANCE_SPOT", Some(cred), Some("blob-b")),
        );
    }

    #[test]
    fn different_credentials_or_users_are_different_accounts() {
        let (u1, u2, c1, c2) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        assert_ne!(account_scope_id(u1, "bybit", Some(c1), None), account_scope_id(u1, "bybit", Some(c2), None));
        assert_ne!(account_scope_id(u1, "bybit", Some(c1), None), account_scope_id(u2, "bybit", Some(c1), None));
        assert_ne!(
            account_scope_id(u1, "bybit", None, Some("k")),
            account_scope_id(u1, "okx", None, Some("k")),
        );
    }
}

fn merge_limits(limits: &[&RiskLimits]) -> RiskLimits {
    let max_position_size = min_decimal(collect_decimals(limits, |l| l.max_position_size));
    let max_daily_loss = min_decimal(collect_decimals(limits, |l| l.max_daily_loss));
    let max_notional_per_order = min_decimal(collect_decimals(limits, |l| l.max_notional_per_order));
    let max_daily_notional = min_decimal(collect_decimals(limits, |l| l.max_daily_notional));
    let max_open_orders = min_i32(collect_i32(limits, |l| l.max_open_orders));
    let max_leverage = min_i32(collect_i32(limits, |l| l.max_leverage));
    // Aggregate caps merge with `min` — the tightest scope wins, matching
    // every other notional cap in this module.
    let max_aggregate_notional = min_decimal(collect_decimals(limits, |l| l.max_aggregate_notional));
    let max_symbol_notional = min_decimal(collect_decimals(limits, |l| l.max_symbol_notional));
    // Tightest scope wins: fewest allowed losses, smallest give-back tolerance.
    let max_consecutive_losses = min_i32(collect_i32(limits, |l| l.max_consecutive_losses));
    let max_daily_drawdown_pct = min_decimal(collect_decimals(limits, |l| l.max_daily_drawdown_pct));
    let max_correlation_adjusted_notional =
        min_decimal(collect_decimals(limits, |l| l.max_correlation_adjusted_notional));

    // Percentage caps, counts and the portfolio-leverage cap all tighten with
    // `min` — the strictest scope wins, matching every other cap here.
    let max_total_exposure_pct = min_decimal(collect_decimals(limits, |l| l.max_total_exposure_pct));
    let max_single_position_pct = min_decimal(collect_decimals(limits, |l| l.max_single_position_pct));
    let max_concurrent_positions = min_i32(collect_i32(limits, |l| l.max_concurrent_positions));
    let max_daily_trades = min_i32(collect_i32(limits, |l| l.max_daily_trades));
    let max_portfolio_leverage = min_decimal(collect_decimals(limits, |l| l.max_portfolio_leverage));

    // Position-level: a stop is required if ANY scope demands it. The dust floor
    // and the gap multiplier take the *most conservative* value (largest min
    // size, largest assumed gap). The reduce-size multiplier tightens with min.
    let require_stop_loss = limits.iter().any(|l| l.require_stop_loss.unwrap_or(false));
    let min_position_usd = max_decimal(collect_decimals(limits, |l| l.min_position_usd));
    let gap_risk_multiplier = max_decimal(collect_decimals(limits, |l| l.gap_risk_multiplier));

    // Drawdown breaker thresholds trip earliest at the tightest (smallest)
    // fraction, so `min` again.
    let daily_dd_reduce_pct = min_decimal(collect_decimals(limits, |l| l.daily_dd_reduce_pct));
    let daily_dd_halt_pct = min_decimal(collect_decimals(limits, |l| l.daily_dd_halt_pct));
    let weekly_dd_reduce_pct = min_decimal(collect_decimals(limits, |l| l.weekly_dd_reduce_pct));
    let weekly_dd_halt_pct = min_decimal(collect_decimals(limits, |l| l.weekly_dd_halt_pct));
    let peak_dd_halt_pct = min_decimal(collect_decimals(limits, |l| l.peak_dd_halt_pct));
    let dd_reduce_size_mult = min_decimal(collect_decimals(limits, |l| l.dd_reduce_size_mult));

    // Action: `auto_liquidate` is the stronger response, so any scope choosing
    // it wins over `halt_only`.
    let breaker_action = if limits.iter().any(|l| {
        l.breaker_action
            .as_deref()
            .map(|a| a.eq_ignore_ascii_case(BREAKER_ACTION_AUTO_LIQUIDATE))
            .unwrap_or(false)
    }) {
        Some(BREAKER_ACTION_AUTO_LIQUIDATE.to_string())
    } else if limits.iter().any(|l| l.breaker_action.is_some()) {
        Some(BREAKER_ACTION_HALT_ONLY.to_string())
    } else {
        None
    };

    let kill_switch = limits.iter().any(|l| l.kill_switch.unwrap_or(false));
    let is_paused = limits.iter().any(|l| l.is_paused.unwrap_or(false));
    let hard_halted = limits.iter().any(|l| l.hard_halted.unwrap_or(false));
    // Tightest slippage tolerance wins — the smallest configured bps.
    let max_slippage_bps = min_decimal(collect_decimals(limits, |l| l.max_slippage_bps));
    let allowed_margin_types = intersect_lists(limits);

    RiskLimits {
        max_position_size,
        max_daily_loss,
        max_notional_per_order,
        max_daily_notional,
        max_open_orders,
        max_leverage,
        allowed_margin_types,
        kill_switch: Some(kill_switch).filter(|v| *v),
        is_paused: Some(is_paused).filter(|v| *v),
        max_aggregate_notional,
        max_symbol_notional,
        max_consecutive_losses,
        max_daily_drawdown_pct,
        max_correlation_adjusted_notional,
        max_total_exposure_pct,
        max_single_position_pct,
        max_concurrent_positions,
        max_daily_trades,
        max_portfolio_leverage,
        require_stop_loss: Some(require_stop_loss).filter(|v| *v),
        min_position_usd,
        gap_risk_multiplier,
        daily_dd_reduce_pct,
        daily_dd_halt_pct,
        weekly_dd_reduce_pct,
        weekly_dd_halt_pct,
        peak_dd_halt_pct,
        dd_reduce_size_mult,
        breaker_action,
        hard_halted: Some(hard_halted).filter(|v| *v),
        max_slippage_bps,
    }
}

fn max_decimal(values: Vec<Decimal>) -> Option<Decimal> {
    values.into_iter().max()
}

fn collect_decimals<F>(limits: &[&RiskLimits], getter: F) -> Vec<Decimal>
where
    F: Fn(&RiskLimits) -> Option<Decimal>,
{
    limits.iter().filter_map(|l| getter(l)).collect()
}

fn collect_i32<F>(limits: &[&RiskLimits], getter: F) -> Vec<i32>
where
    F: Fn(&RiskLimits) -> Option<i32>,
{
    limits.iter().filter_map(|l| getter(l)).collect()
}

fn min_decimal(values: Vec<Decimal>) -> Option<Decimal> {
    values.into_iter().min()
}

fn min_i32(values: Vec<i32>) -> Option<i32> {
    values.into_iter().min()
}

fn intersect_lists(limits: &[&RiskLimits]) -> Option<Vec<String>> {
    let mut iter = limits
        .iter()
        .filter_map(|l| l.allowed_margin_types.as_ref())
        .map(|list| {
            list.iter()
                .map(|v| v.to_ascii_lowercase())
                .collect::<std::collections::HashSet<_>>()
        });

    let first = iter.next()?;
    let intersection = iter.fold(first, |acc, set| acc.intersection(&set).cloned().collect());

    Some(intersection.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(v: i64) -> Decimal {
        Decimal::from(v)
    }

    fn empty() -> RiskLimits {
        RiskLimits::default()
    }

    #[test]
    fn merge_takes_the_minimum_of_each_scope() {
        let org = RiskLimits {
            max_position_size: Some(dec(100)),
            max_notional_per_order: Some(dec(50_000)),
            max_daily_notional: Some(dec(1_000_000)),
            max_leverage: Some(10),
            ..empty()
        };
        let desk = RiskLimits {
            max_position_size: Some(dec(30)),
            max_notional_per_order: Some(dec(20_000)),
            max_leverage: Some(5),
            ..empty()
        };
        let bot = RiskLimits {
            max_position_size: Some(dec(20)),
            ..empty()
        };
        let merged = merge_limits(&[&org, &desk, &bot]);
        // Position: bot (20) is tighter than desk (30) and org (100)
        assert_eq!(merged.max_position_size, Some(dec(20)));
        // Notional: desk (20k) is tighter than org (50k); bot didn't set
        assert_eq!(merged.max_notional_per_order, Some(dec(20_000)));
        // Daily notional: only org set, so use it
        assert_eq!(merged.max_daily_notional, Some(dec(1_000_000)));
        // Leverage: desk (5x) tighter than org (10x)
        assert_eq!(merged.max_leverage, Some(5));
    }

    #[test]
    fn merge_desk_can_only_tighten_not_loosen() {
        // A desk that tries to set a HIGHER cap than the org cannot
        // loosen the effective limit, because merge_limits takes the
        // minimum.
        let org = RiskLimits {
            max_position_size: Some(dec(10)),
            ..empty()
        };
        let desk_overreach = RiskLimits {
            max_position_size: Some(dec(1_000)),
            ..empty()
        };
        let merged = merge_limits(&[&org, &desk_overreach]);
        assert_eq!(merged.max_position_size, Some(dec(10)), "desk can't loosen org cap");
    }

    #[test]
    fn merge_breaker_limits_take_tightest_scope() {
        let org = RiskLimits {
            max_consecutive_losses: Some(10),
            max_daily_drawdown_pct: Some(Decimal::new(6, 1)), // 0.6
            ..empty()
        };
        let bot = RiskLimits {
            max_consecutive_losses: Some(3),                  // tighter
            ..empty()
        };
        let merged = merge_limits(&[&org, &bot]);
        assert_eq!(merged.max_consecutive_losses, Some(3), "fewest allowed losses wins");
        // Only org set the give-back tolerance, so it carries through.
        assert_eq!(merged.max_daily_drawdown_pct, Some(Decimal::new(6, 1)));
    }

    #[test]
    fn merge_kill_switch_is_logical_or() {
        let org = RiskLimits { kill_switch: Some(true), ..empty() };
        let desk = RiskLimits { kill_switch: Some(false), ..empty() };
        let bot = empty();
        let merged = merge_limits(&[&org, &desk, &bot]);
        assert_eq!(merged.kill_switch, Some(true), "org armed → effective armed");

        let merged_all_off = merge_limits(&[&empty(), &empty()]);
        assert_eq!(merged_all_off.kill_switch, None);
    }

    #[test]
    fn merge_pause_is_logical_or() {
        let org = empty();
        let desk = RiskLimits { is_paused: Some(true), ..empty() };
        let merged = merge_limits(&[&org, &desk]);
        assert_eq!(merged.is_paused, Some(true));
    }

    #[test]
    fn merge_allowed_margins_intersection_with_desk() {
        let org = RiskLimits {
            allowed_margin_types: Some(vec!["isolated".into(), "cross".into()]),
            ..empty()
        };
        let desk = RiskLimits {
            allowed_margin_types: Some(vec!["ISOLATED".into()]),
            ..empty()
        };
        let merged = merge_limits(&[&org, &desk]);
        let merged_set: std::collections::HashSet<String> =
            merged.allowed_margin_types.unwrap().into_iter().collect();
        let expected: std::collections::HashSet<String> = ["isolated".to_string()].into_iter().collect();
        assert_eq!(merged_set, expected, "desk restricts to isolated; cross is no longer allowed");
    }

    #[test]
    fn merge_with_no_limits_set_returns_default() {
        let merged = merge_limits(&[&empty(), &empty(), &empty()]);
        assert!(merged.max_position_size.is_none());
        assert!(merged.max_daily_notional.is_none());
        assert!(merged.kill_switch.is_none());
        assert!(merged.is_paused.is_none());
    }

    #[test]
    fn merge_new_percentage_caps_take_minimum() {
        let account = RiskLimits {
            max_total_exposure_pct: Some(Decimal::new(80, 2)),   // 0.80
            max_single_position_pct: Some(Decimal::new(15, 2)),  // 0.15
            max_concurrent_positions: Some(5),
            max_daily_trades: Some(20),
            max_portfolio_leverage: Some(Decimal::new(125, 2)),  // 1.25
            ..empty()
        };
        let bot = RiskLimits {
            max_single_position_pct: Some(Decimal::new(10, 2)),  // tighter 0.10
            max_concurrent_positions: Some(3),                   // tighter
            ..empty()
        };
        let merged = merge_limits(&[&account, &bot]);
        assert_eq!(merged.max_total_exposure_pct, Some(Decimal::new(80, 2)));
        assert_eq!(merged.max_single_position_pct, Some(Decimal::new(10, 2)), "bot tightens single-name");
        assert_eq!(merged.max_concurrent_positions, Some(3));
        assert_eq!(merged.max_daily_trades, Some(20));
        assert_eq!(merged.max_portfolio_leverage, Some(Decimal::new(125, 2)));
    }

    #[test]
    fn merge_position_rules_take_most_conservative() {
        let account = RiskLimits {
            require_stop_loss: Some(false),
            min_position_usd: Some(dec(100)),
            gap_risk_multiplier: Some(dec(3)),
            dd_reduce_size_mult: Some(Decimal::new(5, 1)), // 0.5
            ..empty()
        };
        let bot = RiskLimits {
            require_stop_loss: Some(true),                 // any-true wins
            min_position_usd: Some(dec(250)),              // larger min wins
            gap_risk_multiplier: Some(dec(2)),             // larger gap wins → 3
            dd_reduce_size_mult: Some(Decimal::new(3, 1)), // 0.3 smaller wins
            ..empty()
        };
        let merged = merge_limits(&[&account, &bot]);
        assert_eq!(merged.require_stop_loss, Some(true));
        assert_eq!(merged.min_position_usd, Some(dec(250)));
        assert_eq!(merged.gap_risk_multiplier, Some(dec(3)));
        assert_eq!(merged.dd_reduce_size_mult, Some(Decimal::new(3, 1)));
    }

    #[test]
    fn merge_breaker_action_auto_liquidate_wins_and_hard_halt_is_or() {
        let a = RiskLimits { breaker_action: Some("halt_only".into()), ..empty() };
        let b = RiskLimits { breaker_action: Some("auto_liquidate".into()), hard_halted: Some(true), ..empty() };
        let merged = merge_limits(&[&a, &b]);
        assert_eq!(merged.breaker_action.as_deref(), Some("auto_liquidate"));
        assert_eq!(merged.hard_halted, Some(true));

        let none_set = merge_limits(&[&empty(), &empty()]);
        assert_eq!(none_set.breaker_action, None);
        assert_eq!(none_set.hard_halted, None);
    }

    #[test]
    fn merge_dd_breaker_thresholds_take_tightest() {
        let a = RiskLimits {
            daily_dd_halt_pct: Some(Decimal::new(3, 2)),  // 0.03
            peak_dd_halt_pct: Some(Decimal::new(10, 2)),  // 0.10
            ..empty()
        };
        let b = RiskLimits {
            daily_dd_halt_pct: Some(Decimal::new(2, 2)),  // tighter 0.02
            ..empty()
        };
        let merged = merge_limits(&[&a, &b]);
        assert_eq!(merged.daily_dd_halt_pct, Some(Decimal::new(2, 2)));
        assert_eq!(merged.peak_dd_halt_pct, Some(Decimal::new(10, 2)));
    }

    #[test]
    fn merge_order_does_not_matter_for_min() {
        // merge_limits should produce the same result regardless of
        // the slice order (precedence is by value, not by position).
        let a = RiskLimits { max_position_size: Some(dec(5)), ..empty() };
        let b = RiskLimits { max_position_size: Some(dec(10)), ..empty() };
        let c = RiskLimits { max_position_size: Some(dec(20)), ..empty() };
        let m1 = merge_limits(&[&a, &b, &c]);
        let m2 = merge_limits(&[&c, &a, &b]);
        let m3 = merge_limits(&[&b, &c, &a]);
        assert_eq!(m1.max_position_size, Some(dec(5)));
        assert_eq!(m2.max_position_size, Some(dec(5)));
        assert_eq!(m3.max_position_size, Some(dec(5)));
    }
}
