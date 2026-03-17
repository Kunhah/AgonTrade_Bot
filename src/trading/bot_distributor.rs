use anyhow::{Context, Result};
use chrono::Utc;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use scylla::value::CqlDecimal;
use std::sync::Arc;
use uuid::Uuid;
use tracing::{debug, error, info};

use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::database::{BotCacheValkey, CassandraClient};
use crate::models::{PositionSizingMode, TradingBot};
use crate::utils::InstanceManager;

const DEFAULT_LEASE_SECONDS: u64 = 120;

#[derive(Debug, DeserializeRow)]
struct TradingBotRow {
    id: Uuid,
    user_id: Uuid,
    strategy_id: Option<Uuid>,
    org_id: Option<Uuid>,
    name: String,
    broker: String,
    symbol: String,
    watchlist: Option<Vec<String>>,
    only_best_signal: Option<bool>,
    is_active: bool,
    is_minimal: bool,
    simulation_mode: bool,
    sensitivity_buy: CqlDecimal,
    sensitivity_sell: CqlDecimal,
    threshold: CqlDecimal,
    quantity: CqlDecimal,
    position_sizing_mode: Option<String>,
    balance_allocation_pct: Option<CqlDecimal>,
    risk_per_trade_pct: Option<CqlDecimal>,
    stop_loss_partial: CqlDecimal,
    stop_loss_lower_half_average: CqlDecimal,
    stop_loss_last: CqlDecimal,
    stop_loss_trailing_start: CqlDecimal,
    stop_loss_trailing_end: CqlDecimal,
    take_profit_partial: CqlDecimal,
    take_profit_lower_half_average: CqlDecimal,
    take_profit_last: CqlDecimal,
    take_profit_trailing_start: CqlDecimal,
    take_profit_trailing_end: CqlDecimal,
    ema_short_period: i32,
    ema_long_period: i32,
    bollinger_period: i32,
    signal_period: i32,
    tenkan_period: i32,
    kijun_period: i32,
    senkou_span_b_period: i32,
    chikou_span_period: i32,
    ema_exponent: CqlDecimal,
    bollinger_exponent: CqlDecimal,
    macd_exponent: CqlDecimal,
    rsi_exponent: CqlDecimal,
    vwap_exponent: CqlDecimal,
    ichimoku_exponent: CqlDecimal,
    selling_exponent: CqlDecimal,
    api_key_encrypted: Option<String>,
    secret_key_encrypted: Option<String>,
    passphrase_encrypted: Option<String>,
    timeframe: String,
    leverage: Option<i32>,
    margin_type: Option<String>,
    position_side: Option<String>,
    profit: CqlDecimal,
    total_trades: i32,
    winning_trades: i32,
    instance_id: Option<String>,
    heartbeat_at: Option<i64>,
    lease_expires_at: Option<i64>,
    last_signal_at: Option<i64>,
    created_at: i64,
    updated_at: i64,
    indicator_config: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct LeaseRow {
    id: Uuid,
    user_id: Uuid,
    instance_id: Option<String>,
    lease_expires_at: Option<i64>,
}

#[derive(Clone)]
pub struct BotDistributor {
    cassandra: Arc<CassandraClient>,
    bot_cache: Arc<BotCacheValkey>,
    instance_manager: InstanceManager,
    lease_seconds: u64,
}

impl BotDistributor {
    pub fn new(
        cassandra: Arc<CassandraClient>,
        bot_cache: Arc<BotCacheValkey>,
        instance_manager: InstanceManager,
    ) -> Self {
        Self {
            cassandra,
            bot_cache,
            instance_manager,
            lease_seconds: DEFAULT_LEASE_SECONDS,
        }
    }

    fn to_decimal(value: CqlDecimal) -> Result<Decimal> {
        from_cassandra_decimal(value).context("Failed to parse decimal from Cassandra")
    }

    fn row_to_bot(row: TradingBotRow) -> Result<TradingBot> {
        let dec = |value: CqlDecimal| -> Result<Decimal> { Self::to_decimal(value) };
        let indicator_config = row
            .indicator_config
            .and_then(|cfg| serde_json::from_str(&cfg).ok());

        Ok(TradingBot {
            id: row.id,
            user_id: row.user_id,
            strategy_id: row.strategy_id,
            org_id: row.org_id,
            name: row.name,
            broker: row.broker,
            symbol: row.symbol,
            watchlist: row.watchlist,
            only_best_signal: row.only_best_signal.unwrap_or(false),
            is_active: row.is_active,
            is_minimal: row.is_minimal,
            simulation_mode: row.simulation_mode,
            sensitivity_buy: dec(row.sensitivity_buy)?,
            sensitivity_sell: dec(row.sensitivity_sell)?,
            threshold: dec(row.threshold)?,
            quantity: dec(row.quantity)?,
            position_sizing_mode: match row.position_sizing_mode.as_deref().unwrap_or("fixed_quantity") {
                "percent_of_equity" => PositionSizingMode::PercentOfEquity,
                "risk_per_trade" => PositionSizingMode::RiskPerTrade,
                _ => PositionSizingMode::FixedQuantity,
            },
            balance_allocation_pct: row
                .balance_allocation_pct
                .map(dec)
                .transpose()?,
            risk_per_trade_pct: row.risk_per_trade_pct.map(dec).transpose()?,
            stop_loss_partial: dec(row.stop_loss_partial)?,
            stop_loss_lower_half_average: dec(row.stop_loss_lower_half_average)?,
            stop_loss_last: dec(row.stop_loss_last)?,
            stop_loss_trailing_start: dec(row.stop_loss_trailing_start)?,
            stop_loss_trailing_end: dec(row.stop_loss_trailing_end)?,
            take_profit_partial: dec(row.take_profit_partial)?,
            take_profit_lower_half_average: dec(row.take_profit_lower_half_average)?,
            take_profit_last: dec(row.take_profit_last)?,
            take_profit_trailing_start: dec(row.take_profit_trailing_start)?,
            take_profit_trailing_end: dec(row.take_profit_trailing_end)?,
            ema_short_period: row.ema_short_period,
            ema_long_period: row.ema_long_period,
            bollinger_period: row.bollinger_period,
            signal_period: row.signal_period,
            tenkan_period: row.tenkan_period,
            kijun_period: row.kijun_period,
            senkou_span_b_period: row.senkou_span_b_period,
            chikou_span_period: row.chikou_span_period,
            ema_exponent: dec(row.ema_exponent)?,
            bollinger_exponent: dec(row.bollinger_exponent)?,
            macd_exponent: dec(row.macd_exponent)?,
            rsi_exponent: dec(row.rsi_exponent)?,
            vwap_exponent: dec(row.vwap_exponent)?,
            ichimoku_exponent: dec(row.ichimoku_exponent)?,
            selling_exponent: dec(row.selling_exponent)?,
            api_key_encrypted: row.api_key_encrypted,
            secret_key_encrypted: row.secret_key_encrypted,
            passphrase_encrypted: row.passphrase_encrypted,
            timeframe: row.timeframe,
            leverage: row.leverage,
            margin_type: row.margin_type,
            position_side: row.position_side,
            profit: dec(row.profit)?,
            total_trades: row.total_trades,
            winning_trades: row.winning_trades,
            instance_id: row.instance_id,
            heartbeat_at: row
                .heartbeat_at
                .and_then(|ms| chrono::DateTime::from_timestamp_millis(ms)),
            lease_expires_at: row
                .lease_expires_at
                .and_then(|ms| chrono::DateTime::from_timestamp_millis(ms)),
            last_signal_at: row
                .last_signal_at
                .and_then(|ms| chrono::DateTime::from_timestamp_millis(ms)),
            created_at: chrono::DateTime::from_timestamp_millis(row.created_at)
                .unwrap_or_else(|| chrono::Utc::now()),
            updated_at: chrono::DateTime::from_timestamp_millis(row.updated_at)
                .unwrap_or_else(|| chrono::Utc::now()),
            indicator_config,
        })
    }

    pub async fn reclaim_orphaned_bots(&self) -> Result<()> {
        info!("🔄 Reclaiming orphaned bots for instance {}", self.instance_manager.get_instance_id());
        let query = r#"
            SELECT id, user_id, instance_id, toUnixTimestamp(lease_expires_at) AS lease_expires_at
            FROM trading_bots
            WHERE is_active = true
            ALLOW FILTERING
        "#;

        let rows: Vec<LeaseRow> = self.cassandra
            .execute_typed(query, (), Consistency::Quorum)
            .await
            .inspect_err(|e| error!("❌ Failed to load bots for reclamation: {:?}", e))
            .context("Failed to load bots for reclamation")?;

        debug!("🔍 Found {} active bots to check for reclamation", rows.len());

        let now_ms = Utc::now().timestamp_millis();

        for row in rows {
            if let Some(expires_at) = row.lease_expires_at {
                if expires_at <= now_ms {
                    let clear_q = "UPDATE trading_bots SET instance_id = null, heartbeat_at = null, lease_expires_at = null WHERE id = ?";
                    self.cassandra
                        .execute_void(clear_q, (row.id,), Consistency::Quorum)
                        .await
                        .context("Failed to clear expired bot lease")?;

                    if let Some(instance_id) = row.instance_id.as_ref() {
                        let _ = self.bot_cache.remove_instance_bot(instance_id, &row.id).await;
                    }
                } else {
                    debug!("⏱️ Keeping lease for bot {} (expires_at={} now={})", row.id, expires_at, now_ms);
                }
            }
        }

        Ok(())
    }

    pub async fn claim_available_bots(&self) -> Result<Vec<TradingBot>> {
        info!("🤝 Claiming available bots for instance {}", self.instance_manager.get_instance_id());
        let query = r#"
            SELECT id, user_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_active, is_minimal, simulation_mode,
                   sensitivity_buy, sensitivity_sell, threshold, quantity, position_sizing_mode, balance_allocation_pct, risk_per_trade_pct,
                   stop_loss_partial, stop_loss_lower_half_average, stop_loss_last,
                   stop_loss_trailing_start, stop_loss_trailing_end,
                   take_profit_partial, take_profit_lower_half_average, take_profit_last,
                   take_profit_trailing_start, take_profit_trailing_end,
                   ema_short_period, ema_long_period, bollinger_period, signal_period,
                   tenkan_period, kijun_period, senkou_span_b_period, chikou_span_period,
            ema_exponent, bollinger_exponent, macd_exponent, rsi_exponent,
            vwap_exponent, ichimoku_exponent, selling_exponent,
            api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
            timeframe, leverage, margin_type, position_side,
            profit, total_trades, winning_trades,
            instance_id,
            toUnixTimestamp(heartbeat_at) AS heartbeat_at,
            toUnixTimestamp(lease_expires_at) AS lease_expires_at,
            toUnixTimestamp(last_signal_at) AS last_signal_at,
            toUnixTimestamp(created_at) AS created_at,
            toUnixTimestamp(updated_at) AS updated_at,
            indicator_config
            FROM trading_bots
            WHERE is_active = true
            ALLOW FILTERING
        "#;

        let rows: Vec<TradingBotRow> = self.cassandra
            .execute_typed(query, (), Consistency::Quorum)
            .await
            .inspect_err(|e| error!("❌ Failed to fetch active bots: {:?}", e))
            .context("Failed to fetch active bots")?;

        let instance_id = self.instance_manager.get_instance_id().to_string();
        let now_ms = Utc::now().timestamp_millis();
        let mut claimed = Vec::new();

        for row in rows {
            // Skip bots whose lease is still valid
            if let Some(expires_at) = row.lease_expires_at {
                if expires_at > now_ms && row.instance_id.is_some() {
                    debug!("⏩ Skipping bot {} (lease held until {})", row.id, expires_at);
                    continue;
                }
            }

            let bot_id = row.id;

            // Distributed lock in Valkey to avoid double-claiming
            let acquired = self
                .bot_cache
                .acquire_bot_lock(&bot_id, &instance_id, self.lease_seconds)
                .await
                .context("Failed to acquire bot lock")?;

            if !acquired {
                debug!("🔒 Skipped bot {} because lock not acquired", bot_id);
                continue;
            }

            let lease_expires_at = now_ms + (self.lease_seconds as i64 * 1000);
            let heartbeat_at = now_ms;

            let update_q = "UPDATE trading_bots SET instance_id = ?, heartbeat_at = ?, lease_expires_at = ? WHERE id = ?";
            self.cassandra
                .execute_void(
                    update_q,
                    (
                        instance_id.clone(),
                        heartbeat_at,
                        lease_expires_at,
                        bot_id,
                    ),
                    Consistency::Quorum,
                )
                .await
                .context("Failed to mark bot as claimed")?;

            let bot = Self::row_to_bot(row)?;

            // Cache the bot for cross-instance visibility
            self.bot_cache
                .set_bot(&crate::database::BotState::from_trading_bot(
                    &bot,
                    Some(instance_id.clone()),
                ))
                .await
                .ok();

            self.bot_cache
                .add_instance_bot(&instance_id, &bot.id)
                .await
                .ok();

            claimed.push(bot);
        }
        info!("✅ Claimed {} bots for instance {}", claimed.len(), instance_id);
        Ok(claimed)
    }

    pub async fn heartbeat_assigned_bots(&self) -> Result<()> {
        let instance_id = self.instance_manager.get_instance_id().to_string();
        let bot_ids = self
            .bot_cache
            .get_instance_bots(&instance_id)
            .await
            .unwrap_or_default();

        let now_ms = Utc::now().timestamp_millis();
        let lease_expires_at = now_ms + (self.lease_seconds as i64 * 1000);

        for bot_id in bot_ids {
            let extended = self
                .bot_cache
                .extend_bot_lock(&bot_id, &instance_id, self.lease_seconds)
                .await
                .unwrap_or(false);

            if extended {
                let update_q =
                    "UPDATE trading_bots SET heartbeat_at = ?, lease_expires_at = ? WHERE id = ?";
                self.cassandra
                    .execute_void(update_q, (now_ms, lease_expires_at, bot_id), Consistency::Quorum)
                    .await
                    .context("Failed to update bot heartbeat")?;

                let _ = self.bot_cache.update_bot_heartbeat(&bot_id).await;
            } else {
                // Lost the lock, release assignment
                let clear_q = "UPDATE trading_bots SET instance_id = null, heartbeat_at = null, lease_expires_at = null WHERE id = ?";
                self.cassandra
                    .execute_void(clear_q, (bot_id,), Consistency::Quorum)
                    .await
                    .context("Failed to release bot after lock loss")?;

                let _ = self
                    .bot_cache
                    .remove_instance_bot(&instance_id, &bot_id)
                    .await;
            }
        }

        Ok(())
    }
}
