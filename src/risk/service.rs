use anyhow::{anyhow, Result};
use chrono::Utc;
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
}

#[derive(Debug, Clone)]
pub enum RiskDecision {
    Allow,
    Deny { reason: String },
}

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

pub struct RiskService {
    cassandra: std::sync::Arc<CassandraClient>,
    pg_pool: PgPool,
}

impl RiskService {
    pub fn new(cassandra: std::sync::Arc<CassandraClient>) -> Self {
        let database_url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/epochalquant".to_string());
        let pg_pool = crate::database::create_pool_disabled(&database_url)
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
                    .unwrap_or(None)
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
                    let streak = self.recent_loss_streak(bid).await.unwrap_or(0);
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
            INSERT INTO risk_daily_metrics (user_id, date, scope_type, scope_id, realized_pnl, notional_traded, peak_realized_pnl, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $5, NOW())
            ON CONFLICT (user_id, date, scope_type, scope_id)
            DO UPDATE SET
                realized_pnl = risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl,
                notional_traded = risk_daily_metrics.notional_traded + EXCLUDED.notional_traded,
                peak_realized_pnl = GREATEST(
                    COALESCE(risk_daily_metrics.peak_realized_pnl, risk_daily_metrics.realized_pnl),
                    risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl
                ),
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
                max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, NOW())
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
                max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, NOW())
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
        .execute(&self.pg_pool)
        .await?;

        Ok(())
    }

    pub async fn get_limits(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        self.load_limits(user_id, scope_type, scope_id).await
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
                    .unwrap_or(None)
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
                   max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional
            FROM risk_limits
            WHERE user_id = $1 AND scope_type = $2 AND scope_id = $3
            "#,
        )
        .bind(user_id)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row
            .map(|r| RiskLimits {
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
            })
            .unwrap_or_default())
    }

    async fn load_org_limits(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        let row = sqlx::query_as::<_, RiskLimitRow>(
            r#"
            SELECT max_position_size, max_daily_loss, max_notional_per_order,
                   max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                   kill_switch, is_paused, max_aggregate_notional, max_symbol_notional,
                   max_consecutive_losses, max_daily_drawdown_pct, max_correlation_adjusted_notional
            FROM org_risk_limits
            WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
            "#,
        )
        .bind(org_id)
        .bind(scope_type)
        .bind(scope_id)
        .fetch_optional(&self.pg_pool)
        .await?;

        Ok(row
            .map(|r| RiskLimits {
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
            })
            .unwrap_or_default())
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
        sqlx::query(
            "UPDATE risk_limits SET kill_switch = true, updated_at = NOW() WHERE user_id = $1 AND scope_type = $2 AND scope_id = $3",
        )
        .bind(user_id)
        .bind(scope_type)
        .bind(scope_id)
        .execute(&self.pg_pool)
        .await?;

        Ok(())
    }

    async fn set_org_kill_switch(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<()> {
        sqlx::query(
            "UPDATE org_risk_limits SET kill_switch = true, updated_at = NOW() WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3",
        )
        .bind(org_id)
        .bind(scope_type)
        .bind(scope_id)
        .execute(&self.pg_pool)
        .await?;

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

    let kill_switch = limits.iter().any(|l| l.kill_switch.unwrap_or(false));
    let is_paused = limits.iter().any(|l| l.is_paused.unwrap_or(false));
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
    }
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
