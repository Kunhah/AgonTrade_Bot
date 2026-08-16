use anyhow::{Context, Result};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use scylla::value::CqlDecimal;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;
use tracing::{debug, info};

use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::database::CassandraClient;
use crate::models::{PositionSizingMode, TradingBot};
use crate::utils::{owns_bot, InstanceMembership};

const ACTIVE_BOTS_QUERY: &str = "SELECT id FROM trading_bots WHERE is_active = true ALLOW FILTERING";

const BOT_SELECT_COLUMNS: &str = r#"
    id, user_id, strategy_id, org_id, name, broker, symbol, watchlist, only_best_signal, is_active, is_minimal, simulation_mode,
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
"#;

#[derive(Debug, DeserializeRow)]
struct ActiveBotIdRow {
    id: Uuid,
}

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

#[derive(Clone)]
pub struct BotDistributor {
    cassandra: Arc<CassandraClient>,
    membership: InstanceMembership,
}

impl BotDistributor {
    pub fn new(cassandra: Arc<CassandraClient>, membership: InstanceMembership) -> Self {
        Self {
            cassandra,
            membership,
        }
    }

    pub fn instance_id(&self) -> &str {
        self.membership.instance_id()
    }

    /// Compute the set of bot ids this instance should be running, by querying
    /// active bot ids from Cassandra and filtering through HRW against the
    /// current live instance set.
    pub async fn desired_bot_ids(&self) -> Result<HashSet<Uuid>> {
        let live = self.membership.live_instances().await?;
        if live.is_empty() {
            // Surfacing this at info: when no live instances are visible to a
            // freshly-started engine, every bot reconcile is a no-op and the
            // platform looks dead. The most common cause is the membership
            // heartbeat not having landed yet.
            info!("desired_bot_ids: no live instances visible (membership empty) — owning nothing");
            return Ok(HashSet::new());
        }
        let rows: Vec<ActiveBotIdRow> = self
            .cassandra
            .execute_typed(ACTIVE_BOTS_QUERY, (), Consistency::One)
            .await
            .context("Failed to fetch active bot ids")?;
        let active_count = rows.len();

        let me = self.membership.instance_id();
        let mut owned = HashSet::with_capacity(rows.len() / live.len().max(1) + 1);
        for row in rows {
            if owns_bot(&row.id, me, &live) {
                owned.insert(row.id);
            }
        }
        debug!(
            instance = %me,
            live = live.len(),
            active = active_count,
            owned = owned.len(),
            "desired_bot_ids computed"
        );
        Ok(owned)
    }

    /// Decide whether a single bot should be running on this instance right
    /// now: the bot is active in Cassandra and the HRW winner among live
    /// instances is us.
    pub async fn should_own(&self, bot_id: &Uuid) -> Result<bool> {
        let live = self.membership.live_instances().await?;
        if !owns_bot(bot_id, self.membership.instance_id(), &live) {
            return Ok(false);
        }
        let rows: Vec<(bool,)> = self
            .cassandra
            .execute_typed(
                "SELECT is_active FROM trading_bots WHERE id = ?",
                (*bot_id,),
                Consistency::Quorum,
            )
            .await
            .context("Failed to read bot is_active")?;
        Ok(rows.into_iter().next().map(|(a,)| a).unwrap_or(false))
    }

    /// Load a single bot's full configuration from Cassandra. Returns None if
    /// the bot has been deleted.
    pub async fn fetch_bot(&self, bot_id: &Uuid) -> Result<Option<TradingBot>> {
        let query = format!(
            "SELECT {BOT_SELECT_COLUMNS} FROM trading_bots WHERE id = ?",
            BOT_SELECT_COLUMNS = BOT_SELECT_COLUMNS
        );
        let rows: Vec<TradingBotRow> = self
            .cassandra
            .execute_typed(&query, (*bot_id,), Consistency::Quorum)
            .await
            .context("Failed to fetch bot configuration")?;
        match rows.into_iter().next() {
            Some(row) => Ok(Some(row_to_bot(row)?)),
            None => Ok(None),
        }
    }

    /// Load all bots whose ids are in `ids`. Useful when reconciling against a
    /// large desired set.
    pub async fn fetch_bots(&self, ids: &[Uuid]) -> Result<Vec<TradingBot>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut bots = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(bot) = self.fetch_bot(id).await? {
                bots.push(bot);
            }
        }
        info!(
            "📥 Loaded {} bot configs from Cassandra for instance {}",
            bots.len(),
            self.membership.instance_id()
        );
        Ok(bots)
    }
}

fn row_to_bot(row: TradingBotRow) -> Result<TradingBot> {
    let dec = |value: CqlDecimal| -> Result<Decimal> {
        from_cassandra_decimal(value).context("Failed to parse decimal from Cassandra")
    };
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
        position_sizing_mode: match row
            .position_sizing_mode
            .as_deref()
            .unwrap_or("fixed_quantity")
        {
            "percent_of_equity" => PositionSizingMode::PercentOfEquity,
            "risk_per_trade" => PositionSizingMode::RiskPerTrade,
            "vol_targeted" => PositionSizingMode::VolTargeted,
            "fixed_notional" => PositionSizingMode::FixedNotional,
            _ => PositionSizingMode::FixedQuantity,
        },
        balance_allocation_pct: row.balance_allocation_pct.map(dec).transpose()?,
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
            .and_then(chrono::DateTime::from_timestamp_millis),
        lease_expires_at: row
            .lease_expires_at
            .and_then(chrono::DateTime::from_timestamp_millis),
        last_signal_at: row
            .last_signal_at
            .and_then(chrono::DateTime::from_timestamp_millis),
        created_at: chrono::DateTime::from_timestamp_millis(row.created_at)
            .unwrap_or_else(chrono::Utc::now),
        updated_at: chrono::DateTime::from_timestamp_millis(row.updated_at)
            .unwrap_or_else(chrono::Utc::now),
        indicator_config,
    })
}
