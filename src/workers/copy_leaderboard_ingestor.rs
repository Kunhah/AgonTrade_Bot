//! Copy-trading leaderboard ingestor + mirror driver.
//!
//! Every cycle this worker:
//!   1. Refreshes each enabled exchange's lead-trader leaderboard into the
//!      `lead_traders` cache (powers `GET /api/copy-trading/leaders`).
//!   2. For every active `copy_subscriptions` row, fetches the followed leader's
//!      current positions, diffs them against the last snapshot in
//!      `lead_trader_positions`, runs the mirror engine, and applies the
//!      resulting orders (simulation by default; live via the user's Vault
//!      credential when `simulation_mode = false`).
//!
//! Conservative first-snapshot rule: the first time we ever see a leader we
//! seed the snapshot WITHOUT mirroring, so subscribers only copy NEW position
//! changes — never a surprise mass-entry into the leader's pre-existing book.
//!
//! Disable entirely with `COPY_TRADING_INGEST_DISABLED=1`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rust_decimal::Decimal;
use scylla::DeserializeRow;
use scylla::statement::Consistency;
use scylla::value::{CqlDecimal, CqlTimestamp};
use uuid::Uuid;

use crate::brokers::factory::{BrokerConfig, BrokerFactory};
use crate::brokers::traits::{
    Broker, BrokerType, ContractType, OrderRequest, OrderSide, OrderType, TimeInForce,
};
use crate::copytrade::{
    self,
    mirror::{self, CopyMode, MirrorKind, MirrorSettings},
    source::{Exchange, LeaderPosition, PositionSide},
};
use crate::database::cassandra_helpers::{from_cassandra_decimal, to_cassandra_decimal};
use crate::security::vault::VaultService;
use crate::workers::WorkerContext;

const DEFAULT_INTERVAL_SECS: u64 = 20;

pub async fn run_copy_leaderboard_ingestor(context: Arc<WorkerContext>) {
    if std::env::var("COPY_TRADING_INGEST_DISABLED").as_deref() == Ok("1") {
        tracing::info!("copy_leaderboard_ingestor disabled via COPY_TRADING_INGEST_DISABLED=1");
        return;
    }
    let interval = std::env::var("COPY_TRADING_INGEST_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(DEFAULT_INTERVAL_SECS)
        .max(5);

    let client = copytrade::http_client();
    tracing::info!(interval_secs = interval, "copy_leaderboard_ingestor started");

    loop {
        if let Err(e) = refresh_leaderboards(&context, &client).await {
            tracing::warn!(error = %e, "copy_leaderboard_ingestor: leaderboard refresh failed");
        }
        if let Err(e) = mirror_active_subscriptions(&context, &client).await {
            tracing::warn!(error = %e, "copy_leaderboard_ingestor: mirror pass failed");
        }
        tokio::time::sleep(Duration::from_secs(interval)).await;
    }
}

// ---------------------------------------------------------------------------
// Leaderboard refresh
// ---------------------------------------------------------------------------

#[derive(scylla::SerializeRow)]
struct UpsertLeaderParams<'a> {
    exchange: &'a str,
    leader_uid: &'a str,
    display_name: &'a str,
    instrument_type: &'a str,
    roi_pct: f64,
    pnl_usd: f64,
    win_rate_pct: f64,
    aum_usd: f64,
    followers: i32,
    trade_days: i32,
    max_drawdown_pct: f64,
    symbols: &'a str,
    profile_url: Option<&'a str>,
    rank: i32,
    snapshot_at: CqlTimestamp,
}

const LEADER_UPSERT: &str = r#"
    INSERT INTO lead_traders (
        exchange, leader_uid, display_name, instrument_type,
        roi_pct, pnl_usd, win_rate_pct, aum_usd, followers, trade_days,
        max_drawdown_pct, symbols, profile_url, rank, snapshot_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"#;

async fn refresh_leaderboards(
    context: &Arc<WorkerContext>,
    client: &reqwest::Client,
) -> anyhow::Result<()> {
    let now = CqlTimestamp(chrono::Utc::now().timestamp_millis());
    for exchange in copytrade::enabled_exchanges() {
        let Some(source) = copytrade::build_source(exchange, client.clone()) else {
            continue;
        };
        let leaders = match source.list_leaders(&Default::default()).await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(error = %e, exchange = exchange.as_str(), "list_leaders failed");
                continue;
            }
        };
        for (idx, leader) in leaders.iter().enumerate() {
            let symbols = serde_json::to_string(&leader.symbols).unwrap_or_else(|_| "[]".into());
            let params = UpsertLeaderParams {
                exchange: exchange.as_str(),
                leader_uid: &leader.uid,
                display_name: &leader.display_name,
                instrument_type: &leader.instrument_type,
                roi_pct: leader.roi_pct,
                pnl_usd: leader.pnl_usd,
                win_rate_pct: leader.win_rate_pct,
                aum_usd: leader.aum_usd,
                followers: leader.followers.clamp(0, i32::MAX as i64) as i32,
                trade_days: leader.trade_days.clamp(0, i32::MAX as i64) as i32,
                max_drawdown_pct: leader.max_drawdown_pct,
                symbols: &symbols,
                profile_url: leader.profile_url.as_deref(),
                rank: idx as i32,
                snapshot_at: now,
            };
            if let Err(e) = context
                .cassandra
                .execute_void(LEADER_UPSERT, params, Consistency::One)
                .await
            {
                tracing::warn!(error = ?e, uid = %leader.uid, "lead_traders upsert failed");
            }
        }
        tracing::debug!(exchange = exchange.as_str(), count = leaders.len(), "leaderboard refreshed");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Mirror pass
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, DeserializeRow)]
struct ActiveSubRow {
    user_id: Uuid,
    sub_id: Uuid,
    exchange: String,
    leader_uid: String,
    follower_credential_id: Option<Uuid>,
    copy_mode: Option<String>,
    allocation: Option<CqlDecimal>,
    max_notional_per_trade: Option<CqlDecimal>,
    max_open_positions: Option<i32>,
    leverage_cap: Option<i32>,
    include_symbols: Option<String>,
    exclude_symbols: Option<String>,
    simulation_mode: Option<bool>,
    total_mirrored: Option<i32>,
    successful_mirrors: Option<i32>,
    failed_mirrors: Option<i32>,
}

#[derive(Debug, Clone, DeserializeRow)]
struct SnapshotRow {
    symbol: String,
    pos_side: String,
    size: CqlDecimal,
    entry_price: CqlDecimal,
    mark_price: CqlDecimal,
    leverage: Option<i32>,
}

async fn mirror_active_subscriptions(
    context: &Arc<WorkerContext>,
    client: &reqwest::Client,
) -> anyhow::Result<()> {
    let subs: Vec<ActiveSubRow> = context
        .cassandra
        .execute_typed(
            "SELECT user_id, sub_id, exchange, leader_uid, follower_credential_id, copy_mode, \
             allocation, max_notional_per_trade, max_open_positions, leverage_cap, \
             include_symbols, exclude_symbols, simulation_mode, total_mirrored, \
             successful_mirrors, failed_mirrors FROM copy_subscriptions WHERE is_active = true ALLOW FILTERING",
            (),
            Consistency::One,
        )
        .await?;

    if subs.is_empty() {
        return Ok(());
    }

    // Fetch each unique (exchange, leader) book once per cycle.
    let mut books: HashMap<(String, String), Vec<LeaderPosition>> = HashMap::new();
    for sub in &subs {
        let key = (sub.exchange.clone(), sub.leader_uid.clone());
        if books.contains_key(&key) {
            continue;
        }
        let Some(exchange) = Exchange::parse(&sub.exchange) else { continue };
        let Some(source) = copytrade::build_source(exchange, client.clone()) else { continue };
        match source.get_leader_positions(&sub.leader_uid).await {
            Ok(positions) => {
                books.insert(key, positions);
            }
            Err(e) => {
                tracing::warn!(error = %e, leader = %sub.leader_uid, "get_leader_positions failed");
            }
        }
    }

    // Per (exchange, leader): load prev snapshot, diff for each follower, then
    // persist the new snapshot once.
    let mut snapshot_written: HashMap<(String, String), bool> = HashMap::new();

    for sub in &subs {
        let key = (sub.exchange.clone(), sub.leader_uid.clone());
        let Some(next) = books.get(&key) else { continue };
        let prev = load_snapshot(context, &sub.exchange, &sub.leader_uid).await;

        // First sighting: seed snapshot, do not mirror.
        let first_sighting = prev.is_empty() && !next.is_empty()
            && !snapshot_seen(context, &sub.exchange, &sub.leader_uid).await;
        if first_sighting {
            if !snapshot_written.get(&key).copied().unwrap_or(false) {
                persist_snapshot(context, &sub.exchange, &sub.leader_uid, next).await;
                snapshot_written.insert(key.clone(), true);
            }
            tracing::info!(leader = %sub.leader_uid, "first snapshot seeded; not mirroring pre-existing book");
            continue;
        }

        let settings = sub_to_settings(sub);
        let diff = mirror::diff(&prev, next, &settings);
        for skipped in &diff.skipped {
            tracing::debug!(sub = %sub.sub_id, symbol = %skipped.symbol, reason = %skipped.reason, "mirror: skipped adjustment");
        }
        if !diff.plans.is_empty() {
            apply_plans(context, sub, &diff.plans).await;
        }

        if !snapshot_written.get(&key).copied().unwrap_or(false) {
            persist_snapshot(context, &sub.exchange, &sub.leader_uid, next).await;
            snapshot_written.insert(key.clone(), true);
        }
    }

    Ok(())
}

fn sub_to_settings(sub: &ActiveSubRow) -> MirrorSettings {
    let dec = |v: &Option<CqlDecimal>| {
        v.clone()
            .and_then(|d| from_cassandra_decimal(d).ok())
            .unwrap_or(Decimal::ZERO)
    };
    let decode = |s: &Option<String>| {
        s.clone()
            .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
            .unwrap_or_default()
    };
    MirrorSettings {
        copy_mode: CopyMode::parse(sub.copy_mode.as_deref().unwrap_or("fixed_notional")),
        allocation: dec(&sub.allocation),
        max_notional_per_trade: dec(&sub.max_notional_per_trade),
        leverage_cap: sub.leverage_cap.filter(|l| *l > 0).map(|l| l as u32),
        include_symbols: decode(&sub.include_symbols),
        exclude_symbols: decode(&sub.exclude_symbols),
    }
}

// ---------------------------------------------------------------------------
// Snapshot persistence (lead_trader_positions)
// ---------------------------------------------------------------------------

#[derive(scylla::SerializeRow)]
struct SnapshotInsertParams<'a> {
    exchange: &'a str,
    leader_uid: &'a str,
    symbol: &'a str,
    pos_side: &'a str,
    size: CqlDecimal,
    entry_price: CqlDecimal,
    mark_price: CqlDecimal,
    leverage: Option<i32>,
    updated_at: CqlTimestamp,
}

async fn snapshot_seen(context: &Arc<WorkerContext>, exchange: &str, uid: &str) -> bool {
    // A leader is "seen" if any snapshot row already exists.
    let rows: Result<Vec<SnapshotRow>, _> = context
        .cassandra
        .execute_typed(
            "SELECT symbol, pos_side, size, entry_price, mark_price, leverage FROM \
             lead_trader_positions WHERE exchange = ? AND leader_uid = ? LIMIT 1",
            (exchange, uid),
            Consistency::One,
        )
        .await;
    matches!(rows, Ok(r) if !r.is_empty())
}

async fn load_snapshot(context: &Arc<WorkerContext>, exchange: &str, uid: &str) -> Vec<LeaderPosition> {
    let rows: Vec<SnapshotRow> = context
        .cassandra
        .execute_typed(
            "SELECT symbol, pos_side, size, entry_price, mark_price, leverage FROM \
             lead_trader_positions WHERE exchange = ? AND leader_uid = ?",
            (exchange, uid),
            Consistency::One,
        )
        .await
        .unwrap_or_default();
    rows.into_iter()
        .filter_map(|r| {
            let side = PositionSide::parse(&r.pos_side)?;
            Some(LeaderPosition {
                symbol: r.symbol,
                side,
                size: from_cassandra_decimal(r.size).ok()?,
                entry_price: from_cassandra_decimal(r.entry_price).unwrap_or(Decimal::ZERO),
                mark_price: from_cassandra_decimal(r.mark_price).unwrap_or(Decimal::ZERO),
                leverage: r.leverage.filter(|l| *l > 0).map(|l| l as u32),
            })
        })
        .collect()
}

async fn persist_snapshot(
    context: &Arc<WorkerContext>,
    exchange: &str,
    uid: &str,
    positions: &[LeaderPosition],
) {
    // Clear the old book, then write the current one. (Bounded per leader.)
    let _ = context
        .cassandra
        .execute_void(
            "DELETE FROM lead_trader_positions WHERE exchange = ? AND leader_uid = ?",
            (exchange, uid),
            Consistency::One,
        )
        .await;
    let now = CqlTimestamp(chrono::Utc::now().timestamp_millis());
    for p in positions {
        let (Ok(size), Ok(entry), Ok(mark)) = (
            to_cassandra_decimal(&p.size),
            to_cassandra_decimal(&p.entry_price),
            to_cassandra_decimal(&p.mark_price),
        ) else {
            continue;
        };
        let params = SnapshotInsertParams {
            exchange,
            leader_uid: uid,
            symbol: &p.symbol,
            pos_side: p.side.as_str(),
            size,
            entry_price: entry,
            mark_price: mark,
            leverage: p.leverage.map(|l| l as i32),
            updated_at: now,
        };
        let _ = context
            .cassandra
            .execute_void(
                "INSERT INTO lead_trader_positions (exchange, leader_uid, symbol, pos_side, \
                 size, entry_price, mark_price, leverage, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params,
                Consistency::One,
            )
            .await;
    }
}

// ---------------------------------------------------------------------------
// Plan execution
// ---------------------------------------------------------------------------

fn exchange_to_broker_type(exchange: Exchange) -> Option<BrokerType> {
    match exchange {
        Exchange::Okx => Some(BrokerType::OKX),
        Exchange::Bybit => Some(BrokerType::Bybit),
        Exchange::Bitget => Some(BrokerType::Bitget),
        Exchange::Binance => Some(BrokerType::BinanceFutures),
    }
}

async fn apply_plans(context: &Arc<WorkerContext>, sub: &ActiveSubRow, plans: &[mirror::MirrorPlan]) {
    let simulation = sub.simulation_mode.unwrap_or(true);
    let mut ok = 0i32;
    let mut failed = 0i32;

    // Multi-replica safety: copy-mirror plans place real orders DIRECTLY (not
    // through the consumer-group event path), so without a lease every replica
    // would mirror the same plan. Only the lease holder for this subscription
    // executes live plans; simulation is side-effect-free so it's left ungated.
    // Keyed on sub_id since copy trading has no bot_id.
    if !simulation && !context.should_execute(sub.sub_id).await {
        tracing::debug!(sub = %sub.sub_id, "another replica holds the copy-mirror lease; skipping live apply");
        return;
    }

    // Build a live broker once if needed.
    let broker: Option<Arc<dyn Broker>> = if simulation {
        None
    } else {
        match build_follower_broker(sub).await {
            Ok(b) => Some(b),
            Err(e) => {
                tracing::warn!(sub = %sub.sub_id, error = %e, "live broker unavailable; counting plans as failed");
                None
            }
        }
    };

    for plan in plans {
        let result = if simulation {
            tracing::info!(
                sub = %sub.sub_id, symbol = %plan.symbol, kind = ?plan.kind,
                notional = %plan.target_notional_usd, "SIM mirror"
            );
            Ok(())
        } else if let Some(broker) = broker.as_ref() {
            execute_plan_live(broker.as_ref(), plan).await
        } else {
            Err("no live broker".to_string())
        };
        match result {
            Ok(()) => ok += 1,
            Err(e) => {
                failed += 1;
                tracing::warn!(sub = %sub.sub_id, symbol = %plan.symbol, error = %e, "mirror plan failed");
            }
        }
    }

    update_sub_stats(context, sub, ok, failed).await;
}

async fn build_follower_broker(sub: &ActiveSubRow) -> Result<Arc<dyn Broker>, String> {
    let exchange = Exchange::parse(&sub.exchange).ok_or("unknown exchange")?;
    let broker_type = exchange_to_broker_type(exchange)
        .ok_or("no execution broker for this exchange yet")?;
    let cred_id = sub.follower_credential_id.ok_or("no follower credential")?;

    let vault = VaultService::new();
    let creds = vault
        .load_credentials(sub.user_id, None, cred_id, Some(sub.user_id))
        .await
        .map_err(|e| format!("load credential: {e}"))?;

    let config = BrokerConfig {
        broker_type,
        api_key: creds.api_key,
        secret_key: creds.secret_key,
        passphrase: creds.passphrase,
        is_testnet: false,
        onchain: None,
        gmx_chain_id: None,
    };
    BrokerFactory::create_broker(config).map_err(|e| format!("create broker: {e}"))
}

/// Execute one mirror plan against the follower's live account.
async fn execute_plan_live(broker: &dyn Broker, plan: &mirror::MirrorPlan) -> Result<(), String> {
    match plan.kind {
        MirrorKind::Open => {
            let market = broker
                .get_market_data(&plan.symbol)
                .await
                .map_err(|e| format!("market data: {e}"))?;
            if market.price <= Decimal::ZERO {
                return Err("non-positive mark price".to_string());
            }
            let quantity = plan.target_notional_usd / market.price;
            if quantity <= Decimal::ZERO {
                return Err("computed quantity <= 0".to_string());
            }
            let order = OrderRequest {
                symbol: plan.symbol.clone(),
                side: plan.side,
                order_type: OrderType::Market,
                quantity,
                price: None,
                stop_price: None,
                time_in_force: Some(TimeInForce::IOC),
                leverage: plan.leverage,
                contract_type: ContractType::LinearPerpetual,
                margin_mode: None,
                collateral: None,
                client_order_id: None,
                maker_first: false,
            };
            broker
                .place_order(order)
                .await
                .map(|_| ())
                .map_err(|e| format!("place open: {e}"))
        }
        MirrorKind::Close => {
            // Close whatever the follower currently holds in this symbol.
            let positions = broker
                .get_positions()
                .await
                .map_err(|e| format!("get positions: {e}"))?;
            let Some(pos) = positions.iter().find(|p| p.symbol == plan.symbol && p.size > Decimal::ZERO)
            else {
                // Nothing to close — treat as a no-op success.
                return Ok(());
            };
            let close_side = match pos.side {
                OrderSide::Buy => OrderSide::Sell,
                OrderSide::Sell => OrderSide::Buy,
            };
            let order = OrderRequest {
                symbol: plan.symbol.clone(),
                side: close_side,
                order_type: OrderType::Market,
                quantity: pos.size,
                price: None,
                stop_price: None,
                time_in_force: Some(TimeInForce::IOC),
                leverage: None,
                contract_type: ContractType::LinearPerpetual,
                margin_mode: None,
                collateral: None,
                client_order_id: None,
                maker_first: false,
            };
            broker
                .place_order(order)
                .await
                .map(|_| ())
                .map_err(|e| format!("place close: {e}"))
        }
    }
}

async fn update_sub_stats(context: &Arc<WorkerContext>, sub: &ActiveSubRow, ok: i32, failed: i32) {
    if ok == 0 && failed == 0 {
        return;
    }
    let total = sub.total_mirrored.unwrap_or(0) + ok + failed;
    let successful = sub.successful_mirrors.unwrap_or(0) + ok;
    let failed_total = sub.failed_mirrors.unwrap_or(0) + failed;
    let now = CqlTimestamp(chrono::Utc::now().timestamp_millis());
    let _ = context
        .cassandra
        .execute_void(
            "UPDATE copy_subscriptions SET total_mirrored = ?, successful_mirrors = ?, \
             failed_mirrors = ?, last_mirrored_at = ?, last_leader_event_at = ? \
             WHERE user_id = ? AND sub_id = ?",
            (total, successful, failed_total, now, now, sub.user_id, sub.sub_id),
            Consistency::Quorum,
        )
        .await;
}
