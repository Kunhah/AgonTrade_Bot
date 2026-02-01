use anyhow::{anyhow, Result};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal::prelude::{ToPrimitive, FromPrimitive};
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use scylla::value::CqlDecimal;
use uuid::Uuid;
use serde::{Serialize, Deserialize};

use crate::database::CassandraClient;
use crate::database::cassandra_helpers::{to_cassandra_decimal, from_cassandra_decimal};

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

#[derive(Debug, Clone, DeserializeRow)]
struct RiskLimitRow {
    pub max_position_size: Option<CqlDecimal>,
    pub max_daily_loss: Option<CqlDecimal>,
    pub max_notional_per_order: Option<CqlDecimal>,
    pub max_daily_notional: Option<CqlDecimal>,
    pub max_open_orders: Option<i32>,
    pub max_leverage: Option<i32>,
    pub allowed_margin_types: Option<Vec<String>>,
    pub kill_switch: Option<bool>,
    pub is_paused: Option<bool>,
}

#[derive(Debug, Clone, DeserializeRow)]
struct RiskDailyRow {
    pub realized_pnl: Option<f64>,
    pub notional_traded: Option<f64>,
}

pub struct RiskService {
    cassandra: std::sync::Arc<CassandraClient>,
}

impl RiskService {
    pub fn new(cassandra: std::sync::Arc<CassandraClient>) -> Self {
        Self { cassandra }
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
            (Some(org_id), Some(strategy_id)) => self.load_org_limits(org_id, "strategy", strategy_id).await?,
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
                let allowed_match = allowed
                    .iter()
                    .any(|m| m.eq_ignore_ascii_case(margin));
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
                    reason: format!("Order quantity {} exceeds limit {}", quantity, max_position_size),
                });
            }
        }

        if let Some(max_notional) = effective.max_notional_per_order {
            if let Some(notional_val) = notional {
                if notional_val > max_notional {
                    return Ok(RiskDecision::Deny {
                        reason: format!("Order notional {} exceeds limit {}", notional_val, max_notional),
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
                                reason: format!("Org bot daily loss {} exceeds limit {}", loss, limit),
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
                if let Some(loss) = self.current_daily_pnl(user_id, "strategy", strategy_id).await? {
                    if loss <= -limit {
                        self.set_kill_switch(user_id, "strategy", strategy_id).await.ok();
                        return Ok(RiskDecision::Deny {
                            reason: format!("Strategy daily loss {} exceeds limit {}", loss, limit),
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
                    if let Some(loss) = self.current_org_daily_pnl(org_id, "strategy", strategy_id).await? {
                        if loss <= -limit {
                            self.set_org_kill_switch(org_id, "strategy", strategy_id).await.ok();
                            return Ok(RiskDecision::Deny {
                                reason: format!("Org strategy daily loss {} exceeds limit {}", loss, limit),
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
                            self.set_org_kill_switch(org_id, "strategy", strategy_id).await.ok();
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
        let date = Utc::now().format("%Y-%m-%d").to_string();
        let existing = self
            .current_daily_metrics(user_id, scope_type, scope_id, &date)
            .await?
            .unwrap_or((Decimal::ZERO, Decimal::ZERO));
        let next_pnl = existing.0 + realized_pnl;
        let next_notional = existing.1 + notional;

        let query = r#"
            INSERT INTO risk_daily_metrics (user_id, date, scope_type, scope_id, realized_pnl, notional_traded, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        "#;

        self.cassandra
            .execute_void(
                query,
                (
                    user_id,
                    date.clone(),
                    scope_type,
                    scope_id,
                    next_pnl.to_f64().unwrap_or(0.0),
                    next_notional.to_f64().unwrap_or(0.0),
                    Utc::now().timestamp_millis(),
                ),
                Consistency::Quorum,
            )
            .await?;

        if let Some(org_id) = org_id {
            let org_query = r#"
                INSERT INTO org_risk_daily_metrics (org_id, date, scope_type, scope_id, realized_pnl, notional_traded, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            "#;
            self.cassandra
                .execute_void(
                    org_query,
                    (
                        org_id,
                        date.clone(),
                        scope_type,
                        scope_id,
                        next_pnl.to_f64().unwrap_or(0.0),
                        next_notional.to_f64().unwrap_or(0.0),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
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
        let query = r#"
            INSERT INTO risk_limits (
                user_id, scope_type, scope_id,
                max_position_size, max_daily_loss, max_notional_per_order,
                max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                kill_switch, is_paused, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#;

        let max_position_size = limits.max_position_size.as_ref().map(to_cassandra_decimal).transpose()?;
        let max_daily_loss = limits.max_daily_loss.as_ref().map(to_cassandra_decimal).transpose()?;
        let max_notional_per_order = limits
            .max_notional_per_order
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()?;
        let max_daily_notional = limits
            .max_daily_notional
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()?;

        self.cassandra
            .execute_void(
                query,
                (
                    user_id,
                    scope_type,
                    scope_id,
                    max_position_size,
                    max_daily_loss,
                    max_notional_per_order,
                    max_daily_notional,
                    limits.max_open_orders,
                    limits.max_leverage,
                    limits.allowed_margin_types,
                    limits.kill_switch,
                    limits.is_paused,
                    Utc::now().timestamp_millis(),
                ),
                Consistency::Quorum,
            )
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
        let query = r#"
            INSERT INTO org_risk_limits (
                org_id, scope_type, scope_id,
                max_position_size, max_daily_loss, max_notional_per_order,
                max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                kill_switch, is_paused, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#;

        let max_position_size = limits.max_position_size.as_ref().map(to_cassandra_decimal).transpose()?;
        let max_daily_loss = limits.max_daily_loss.as_ref().map(to_cassandra_decimal).transpose()?;
        let max_notional_per_order = limits
            .max_notional_per_order
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()?;
        let max_daily_notional = limits
            .max_daily_notional
            .as_ref()
            .map(to_cassandra_decimal)
            .transpose()?;

        self.cassandra
            .execute_void(
                query,
                (
                    org_id,
                    scope_type,
                    scope_id,
                    max_position_size,
                    max_daily_loss,
                    max_notional_per_order,
                    max_daily_notional,
                    limits.max_open_orders,
                    limits.max_leverage,
                    limits.allowed_margin_types,
                    limits.kill_switch,
                    limits.is_paused,
                    Utc::now().timestamp_millis(),
                ),
                Consistency::Quorum,
            )
            .await?;

        Ok(())
    }

    pub async fn get_limits(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        self.load_limits(user_id, scope_type, scope_id).await
    }

    pub async fn get_org_limits(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        self.load_org_limits(org_id, scope_type, scope_id).await
    }

    async fn load_limits(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        let query = r#"
            SELECT max_position_size, max_daily_loss, max_notional_per_order,
                   max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                   kill_switch, is_paused
            FROM risk_limits
            WHERE user_id = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskLimitRow> = self
            .cassandra
            .execute_typed(query, (user_id, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            Ok(RiskLimits {
                max_position_size: row.max_position_size.map(from_cassandra_decimal).transpose()?,
                max_daily_loss: row.max_daily_loss.map(from_cassandra_decimal).transpose()?,
                max_notional_per_order: row
                    .max_notional_per_order
                    .map(from_cassandra_decimal)
                    .transpose()?,
                max_daily_notional: row
                    .max_daily_notional
                    .map(from_cassandra_decimal)
                    .transpose()?,
                max_open_orders: row.max_open_orders,
                max_leverage: row.max_leverage,
                allowed_margin_types: row.allowed_margin_types,
                kill_switch: row.kill_switch,
                is_paused: row.is_paused,
            })
        } else {
            Ok(RiskLimits::default())
        }
    }

    async fn load_org_limits(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<RiskLimits> {
        let query = r#"
            SELECT max_position_size, max_daily_loss, max_notional_per_order,
                   max_daily_notional, max_open_orders, max_leverage, allowed_margin_types,
                   kill_switch, is_paused
            FROM org_risk_limits
            WHERE org_id = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskLimitRow> = self
            .cassandra
            .execute_typed(query, (org_id, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            Ok(RiskLimits {
                max_position_size: row.max_position_size.map(from_cassandra_decimal).transpose()?,
                max_daily_loss: row.max_daily_loss.map(from_cassandra_decimal).transpose()?,
                max_notional_per_order: row
                    .max_notional_per_order
                    .map(from_cassandra_decimal)
                    .transpose()?,
                max_daily_notional: row
                    .max_daily_notional
                    .map(from_cassandra_decimal)
                    .transpose()?,
                max_open_orders: row.max_open_orders,
                max_leverage: row.max_leverage,
                allowed_margin_types: row.allowed_margin_types,
                kill_switch: row.kill_switch,
                is_paused: row.is_paused,
            })
        } else {
            Ok(RiskLimits::default())
        }
    }

    async fn current_daily_pnl(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<Option<Decimal>> {
        let date = Utc::now().format("%Y-%m-%d").to_string();
        let query = r#"
            SELECT realized_pnl, notional_traded
            FROM risk_daily_metrics
            WHERE user_id = ? AND date = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskDailyRow> = self
            .cassandra
            .execute_typed(query, (user_id, date, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            let pnl = row.realized_pnl.unwrap_or(0.0);
            Ok(Some(Decimal::from_f64(pnl).ok_or_else(|| anyhow!("Invalid pnl value"))?))
        } else {
            Ok(None)
        }
    }

    async fn current_org_daily_pnl(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<Option<Decimal>> {
        let date = Utc::now().format("%Y-%m-%d").to_string();
        let query = r#"
            SELECT realized_pnl, notional_traded
            FROM org_risk_daily_metrics
            WHERE org_id = ? AND date = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskDailyRow> = self
            .cassandra
            .execute_typed(query, (org_id, date, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            let pnl = row.realized_pnl.unwrap_or(0.0);
            Ok(Some(Decimal::from_f64(pnl).ok_or_else(|| anyhow!("Invalid pnl value"))?))
        } else {
            Ok(None)
        }
    }

    async fn current_daily_notional(
        &self,
        user_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<Option<Decimal>> {
        let date = Utc::now().format("%Y-%m-%d").to_string();
        let query = r#"
            SELECT realized_pnl, notional_traded
            FROM risk_daily_metrics
            WHERE user_id = ? AND date = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskDailyRow> = self
            .cassandra
            .execute_typed(query, (user_id, date, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            let notional = row.notional_traded.unwrap_or(0.0);
            Ok(Some(Decimal::from_f64(notional).ok_or_else(|| anyhow!("Invalid notional value"))?))
        } else {
            Ok(None)
        }
    }

    async fn current_org_daily_notional(
        &self,
        org_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
    ) -> Result<Option<Decimal>> {
        let date = Utc::now().format("%Y-%m-%d").to_string();
        let query = r#"
            SELECT realized_pnl, notional_traded
            FROM org_risk_daily_metrics
            WHERE org_id = ? AND date = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskDailyRow> = self
            .cassandra
            .execute_typed(query, (org_id, date, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            let notional = row.notional_traded.unwrap_or(0.0);
            Ok(Some(Decimal::from_f64(notional).ok_or_else(|| anyhow!("Invalid notional value"))?))
        } else {
            Ok(None)
        }
    }

    async fn current_daily_metrics(
        &self,
        user_id: Uuid,
        scope_type: &str,
        scope_id: Uuid,
        date: &str,
    ) -> Result<Option<(Decimal, Decimal)>> {
        let query = r#"
            SELECT realized_pnl, notional_traded
            FROM risk_daily_metrics
            WHERE user_id = ? AND date = ? AND scope_type = ? AND scope_id = ?
        "#;

        let rows: Vec<RiskDailyRow> = self
            .cassandra
            .execute_typed(query, (user_id, date, scope_type, scope_id), Consistency::One)
            .await?;

        if let Some(row) = rows.into_iter().next() {
            let pnl = row.realized_pnl.unwrap_or(0.0);
            let notional = row.notional_traded.unwrap_or(0.0);
            Ok(Some((
                Decimal::from_f64(pnl).ok_or_else(|| anyhow!("Invalid pnl value"))?,
                Decimal::from_f64(notional).ok_or_else(|| anyhow!("Invalid notional value"))?,
            )))
        } else {
            Ok(None)
        }
    }

    async fn set_kill_switch(&self, user_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<()> {
        let query = r#"
            UPDATE risk_limits
            SET kill_switch = true, updated_at = ?
            WHERE user_id = ? AND scope_type = ? AND scope_id = ?
        "#;

        self.cassandra
            .execute_void(
                query,
                (Utc::now().timestamp_millis(), user_id, scope_type, scope_id),
                Consistency::Quorum,
            )
            .await?;

        Ok(())
    }

    async fn set_org_kill_switch(&self, org_id: Uuid, scope_type: &str, scope_id: Uuid) -> Result<()> {
        let query = r#"
            UPDATE org_risk_limits
            SET kill_switch = true, updated_at = ?
            WHERE org_id = ? AND scope_type = ? AND scope_id = ?
        "#;

        self.cassandra
            .execute_void(
                query,
                (Utc::now().timestamp_millis(), org_id, scope_type, scope_id),
                Consistency::Quorum,
            )
            .await?;

        Ok(())
    }

    async fn count_active_limit_orders(&self, user_id: Uuid, bot_id: Uuid) -> Result<i32> {
        let query = r#"
            SELECT order_id FROM limit_orders WHERE user_id = ? AND bot_id = ? AND is_active = true ALLOW FILTERING
        "#;

        let rows = self
            .cassandra
            .execute_rows(query, (user_id, bot_id), Consistency::One)
            .await?;

        Ok(rows.len() as i32)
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
    let intersection = iter.fold(first, |acc, set| {
        acc.intersection(&set).cloned().collect()
    });

    Some(intersection.into_iter().collect())
}
