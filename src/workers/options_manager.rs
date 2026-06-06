//! Autonomous options position manager.
//!
//! Periodically scans every user's open option positions and, per the SAME
//! exit/hedge logic the dashboard uses on-demand:
//!   * closes positions whose `evaluate_position_exit` returns Close/Roll
//!     (z-score reverted, or near expiry), and
//!   * flattens residual net delta with a perpetual hedge (live creds only).
//!
//! OPT-IN and OFF by default — set `OPTIONS_AUTO_MANAGE=1` to enable. Interval
//! via `OPTIONS_AUTO_MANAGE_INTERVAL_SECS` (default 60, floor 10).
//!
//! Scope/limitations (intentional for v1 operator tooling):
//!   * Scoped to an EXPLICIT operator allowlist: `OPTIONS_AUTO_MANAGE_USER_ID`
//!     is a comma/space-separated list of user IDs to manage. The loop refuses
//!     to run if it is empty, because it routes a single operator account
//!     (`DeribitBroker::from_env()`) and must never fan that account out across
//!     every user's bookkeeping positions. Each user is read by partition key,
//!     so there is no full-table scan.
//!   * Closes on both Close AND Roll signals (closing is the safe action; it
//!     does not auto-reopen — operators re-enter or use the roll endpoint).
//!   * Hedging requires live Deribit credentials (perp paper fills aren't
//!     modelled here); exits run in paper mode too so the loop is testable.
//!   * Does not accrue performance fees or daily risk metrics on auto-exits
//!     (no Postgres handle in the worker context); position state IS updated.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rust_decimal::prelude::ToPrimitive;
use scylla::statement::Consistency;
use scylla::value::CqlDecimal;
use scylla::DeserializeRow;
use tokio::time::sleep;
use tracing::{error, info, warn};

use crate::api::options::{fill_leg, live_zscore};
use crate::brokers::deribit::DeribitBroker;
use crate::brokers::options::OptionsMarketData;
use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::trading::option_recording::record_option_fill;
use crate::trading::options_management::{
    aggregate_greeks, delta_hedge, evaluate_position_exit, ExitAction, ExitConfig, PositionGreeks,
};
use crate::workers::WorkerContext;

const MIN_HEDGE_COIN: f64 = 0.05;

#[derive(DeserializeRow)]
struct ScanRow {
    instrument_name: String,
    underlying: String,
    net_quantity: CqlDecimal,
    avg_entry_price: CqlDecimal,
}

fn enabled() -> bool {
    matches!(
        std::env::var("OPTIONS_AUTO_MANAGE").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE")
    )
}

/// Explicit allowlist of user IDs the auto-manager may act on. Invalid UUIDs are
/// dropped (with a warning) so a malformed entry can't widen the scope.
fn managed_user_ids() -> Vec<String> {
    std::env::var("OPTIONS_AUTO_MANAGE_USER_ID")
        .unwrap_or_default()
        .split([',', ' ', '\n', '\t'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(|s| match uuid::Uuid::parse_str(s) {
            Ok(_) => Some(s.to_string()),
            Err(_) => {
                warn!("OPTIONS_AUTO_MANAGE_USER_ID: ignoring invalid user id '{s}'");
                None
            }
        })
        .collect()
}

fn interval_secs() -> u64 {
    std::env::var("OPTIONS_AUTO_MANAGE_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60)
        .max(10)
}

fn is_option(name: &str) -> bool {
    name.ends_with("-C") || name.ends_with("-P")
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub async fn run_options_manager(context: Arc<WorkerContext>) {
    if !enabled() {
        info!("Options auto-manager disabled (set OPTIONS_AUTO_MANAGE=1 to enable)");
        return;
    }
    let user_ids = managed_user_ids();
    if user_ids.is_empty() {
        error!(
            "OPTIONS_AUTO_MANAGE=1 but OPTIONS_AUTO_MANAGE_USER_ID is empty — refusing to run. \
             It would route the single operator account across EVERY user's positions. Set a \
             comma-separated allowlist of operator user IDs to enable."
        );
        return;
    }
    let interval = interval_secs();
    info!(
        "Options auto-manager started (interval {interval}s, {} managed user(s))",
        user_ids.len()
    );
    loop {
        if let Err(e) = manage_cycle(&context, &user_ids).await {
            error!("Options auto-manage cycle error: {e:?}");
        }
        sleep(Duration::from_secs(interval)).await;
    }
}

async fn manage_cycle(context: &WorkerContext, user_ids: &[String]) -> anyhow::Result<()> {
    // Read each managed user by partition key (`user_id` is the partition key of
    // option_positions), then group by (user, underlying). This is a bounded set
    // of single-partition lookups — NOT a full-table ALLOW FILTERING scan.
    let mut groups: HashMap<(String, String), Vec<(String, f64, f64)>> = HashMap::new();
    for user in user_ids {
        let rows: Vec<ScanRow> = context
            .cassandra
            .execute_typed(
                "SELECT instrument_name, underlying, net_quantity, avg_entry_price FROM option_positions WHERE user_id = ?",
                (user.as_str(),),
                Consistency::One,
            )
            .await
            .unwrap_or_default();
        for r in rows {
            let net = from_cassandra_decimal(r.net_quantity)
                .map(|d| d.to_f64().unwrap_or(0.0))
                .unwrap_or(0.0);
            if net.abs() < 1e-12 {
                continue;
            }
            let avg_entry = from_cassandra_decimal(r.avg_entry_price)
                .map(|d| d.to_f64().unwrap_or(0.0))
                .unwrap_or(0.0);
            groups
                .entry((user.clone(), r.underlying.to_ascii_uppercase()))
                .or_default()
                .push((r.instrument_name, net, avg_entry));
        }
    }
    if groups.is_empty() {
        return Ok(());
    }

    let broker = DeribitBroker::from_env();
    let live = broker.has_live_credentials();
    let cfg = ExitConfig::default();
    let now = now_ms();

    for ((user, underlying), positions) in groups {
        if underlying != "BTC" && underlying != "ETH" {
            continue;
        }
        let Ok(spot) = broker.fetch_spot_price(&underlying).await else {
            continue;
        };
        let instruments = broker.fetch_instruments(&underlying).await.unwrap_or_default();
        let zscore = live_zscore(&broker, &underlying).await;

        let mut greeks: Vec<PositionGreeks> = Vec::new();
        let mut perp_delta = 0.0;

        for (inst, net, avg_entry) in &positions {
            if !is_option(inst) {
                perp_delta += net;
                continue;
            }
            let expiry = instruments
                .iter()
                .find(|i| &i.instrument_name == inst)
                .map(|i| i.expiration_ms)
                .unwrap_or(now + 365 * 86_400_000);
            // Fetch the ticker once — its mark drives the take-profit / stop, and
            // its Greeks feed the residual-delta hedge if we keep the position.
            let ticker = broker.fetch_ticker(inst).await.ok();
            let mark = ticker.as_ref().map(|t| t.mark_price).unwrap_or(-1.0);
            let decision = evaluate_position_exit(*net, *avg_entry, mark, zscore, expiry, now, &cfg);

            if matches!(decision.action, ExitAction::Close | ExitAction::Roll) {
                let side = if *net > 0.0 { "sell" } else { "buy" };
                match fill_leg(&broker, inst, side, net.abs(), "market", None, live).await {
                    Ok(r) if r.filled_amount > 0.0 => {
                        if let Err(e) = record_option_fill(
                            &context.cassandra,
                            &user,
                            &r.instrument_name,
                            side,
                            r.filled_amount,
                            r.average_price,
                            r.paper,
                            &r.order_id,
                            Some("auto_exit"),
                        )
                        .await
                        {
                            warn!(user = %user, instrument = %inst, "auto-exit persist failed: {e}");
                        } else {
                            info!(user = %user, instrument = %inst, action = decision.action.as_str(), reason = %decision.reason, "auto-managed exit");
                        }
                    }
                    Ok(_) => {}
                    Err(e) => warn!(user = %user, instrument = %inst, "auto-exit order failed: {e}"),
                }
                continue; // closed — excluded from residual delta
            }

            // Still open → include in net-delta hedge calc.
            if let Some(t) = ticker {
                greeks.push(PositionGreeks {
                    net_qty: *net,
                    delta: t.delta,
                    gamma: t.gamma,
                    vega: t.vega,
                    theta: t.theta,
                });
            }
        }

        // Residual delta hedge (live only — perp paper fills aren't modelled).
        if live {
            let mut g = aggregate_greeks(&greeks);
            g.delta += perp_delta;
            if let Some(h) = delta_hedge(g.delta, spot, MIN_HEDGE_COIN) {
                let perp = format!("{underlying}-PERPETUAL");
                let contract_usd = if underlying == "ETH" { 1.0 } else { 10.0 };
                let usd = ((h.usd_notional / contract_usd).round() * contract_usd).max(contract_usd);
                match broker.place_live_order(&perp, &h.side, usd, "market", None).await {
                    Ok(r) => {
                        let avg = if r.average_price > 0.0 { r.average_price } else { spot };
                        let _ = record_option_fill(
                            &context.cassandra,
                            &user,
                            &perp,
                            &h.side,
                            h.coin,
                            avg,
                            false,
                            &r.order_id,
                            Some("auto_hedge"),
                        )
                        .await;
                        info!(user = %user, perp = %perp, side = %h.side, coin = h.coin, "auto-hedged delta");
                    }
                    Err(e) => warn!(user = %user, "auto-hedge failed: {e}"),
                }
            }
        }
    }
    Ok(())
}
