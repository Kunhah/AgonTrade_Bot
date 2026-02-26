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
}

#[derive(Debug, Clone, FromRow)]
struct RiskDailyRow {
    pub realized_pnl: Option<Decimal>,
    pub notional_traded: Option<Decimal>,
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
            INSERT INTO risk_daily_metrics (user_id, date, scope_type, scope_id, realized_pnl, notional_traded, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, NOW())
            ON CONFLICT (user_id, date, scope_type, scope_id)
            DO UPDATE SET
                realized_pnl = risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl,
                notional_traded = risk_daily_metrics.notional_traded + EXCLUDED.notional_traded,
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
                INSERT INTO org_risk_daily_metrics (org_id, date, scope_type, scope_id, realized_pnl, notional_traded, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, NOW())
                ON CONFLICT (org_id, date, scope_type, scope_id)
                DO UPDATE SET
                    realized_pnl = org_risk_daily_metrics.realized_pnl + EXCLUDED.realized_pnl,
                    notional_traded = org_risk_daily_metrics.notional_traded + EXCLUDED.notional_traded,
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
                kill_switch, is_paused, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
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
                kill_switch, is_paused, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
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
        .execute(&self.pg_pool)
        .await?;

        Ok(())
    }

    pub async fn get_limits(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        self.load_limits(user_id, scope_type, scope_id).await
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
                   kill_switch, is_paused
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
            })
            .unwrap_or_default())
    }

    async fn load_org_limits(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        let row = sqlx::query_as::<_, RiskLimitRow>(
            r#"
            SELECT max_position_size, max_daily_loss, max_notional_per_order,
                   max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                   kill_switch, is_paused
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
            })
            .unwrap_or_default())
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
