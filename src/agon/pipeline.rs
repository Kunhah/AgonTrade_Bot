//! One desk pass: collect, store, classify, propose, reduce, settle.
//!
//! Driven by `workers::agon_desk` once a minute on one replica. Each step's
//! cadence is a multiple of that minute, chosen against how fast its source
//! changes and what it costs (only X and the model calls cost money).

use anyhow::Result;
use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;
use sqlx::PgPool;

use super::collectors::{self, announcements, governance, peg, rss, status_pages, withdrawals::WithdrawalMonitor, x, Observation};
use super::llm::LlmConfig;
use super::policy::{AgonRiskPrefs, Level};
use super::settlement::{self, SettleInput};
use super::store::{self, SoftItemRow, StoredProposal};
use super::{classifier, desk};
use crate::risk::agon_overlay;
use crate::workers::WorkerContext;

pub struct Desk {
    withdrawals: WithdrawalMonitor,
    tick: u64,
    llm: Option<LlmConfig>,
}

impl Default for Desk {
    fn default() -> Self {
        Self::new()
    }
}

impl Desk {
    pub fn new() -> Self {
        let llm = LlmConfig::from_env();
        if llm.is_none() {
            tracing::info!("agon desk: no model configured (AGON_ANTHROPIC_API_KEY, or AGON_LLM_API_KEY with \
                AGON_LLM_FAST_MODEL and AGON_LLM_STRONG_MODEL); hard sources only, soft items stay queued");
        }
        if x::token().is_none() {
            tracing::info!("agon desk: X_BEARER_TOKEN not set; X collector off");
        }
        Self { withdrawals: WithdrawalMonitor::default(), tick: 0, llm }
    }

    pub async fn tick(&mut self, ctx: &WorkerContext, pool: &PgPool) -> Result<()> {
        let now = Utc::now();
        let t = self.tick;
        self.tick += 1;
        let every = |n: u64| t % n == 0;

        let mut obs: Vec<Observation> = Vec::new();
        if every(2) {
            obs.extend(peg::poll(now).await);
        }
        if every(3) {
            obs.extend(status_pages::poll(now).await);
        }
        if every(5) {
            obs.extend(self.withdrawals.poll(now).await);
        }
        apply_observations(pool, &obs).await?;

        let mut soft: Vec<SoftItemRow> = Vec::new();
        if every(5) {
            soft.extend(announcements::poll(now).await);
            soft.extend(rss::poll(now).await);
        }
        if every(30) {
            soft.extend(governance::poll(now).await);
        }
        soft.extend(x::poll(pool, now).await);
        let mut queued = 0;
        for item in &soft {
            if store::enqueue_soft_item(pool, item).await? {
                queued += 1;
            }
        }
        if queued > 0 {
            tracing::debug!(queued, "agon desk: soft items queued");
        }

        if let Some(cfg) = &self.llm {
            if let Err(e) = classifier::run(pool, cfg, 3).await {
                tracing::warn!(error = %e, "agon desk: classifier pass failed");
            }
        }

        let dirty = store::take_dirty_events(pool, 20).await?;
        let bots = if dirty.is_empty() { Vec::new() } else { ctx.bot_cache.get_active_bots().await.unwrap_or_default() };
        for id in dirty {
            if let Err(e) = desk::propose(pool, self.llm.as_ref(), id, Some(&bots), now).await {
                tracing::warn!(event_id = %id, error = %e, "agon desk: proposal failed");
            }
        }

        if let Err(e) = reduce(ctx, pool, now).await {
            tracing::warn!(error = %e, "agon desk: reducer pass failed");
        }
        if let Err(e) = super::notify::publish_user_rulings(pool, now).await {
            tracing::warn!(error = %e, "agon desk: publishing user rulings failed");
        }
        match super::notify::dispatch(ctx, pool).await {
            Ok(n) if n > 0 => tracing::info!(sent = n, "agon desk: alerts sent"),
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "agon desk: alert dispatch failed"),
        }
        if every(10) {
            if let Err(e) = settle_due(pool, now).await {
                tracing::warn!(error = %e, "agon desk: settlement pass failed");
            }
        }
        // Strategist: review opted-in bots every 30 minutes (each bot at most
        // once per its review interval), grade past switches hourly.
        if every(30) {
            if let Some(cfg) = &self.llm {
                match super::strategist::run(ctx, pool, cfg, now).await {
                    Ok(n) if n > 0 => tracing::info!(reviewed = n, "agon strategist: bots reviewed"),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "agon strategist: pass failed"),
                }
            }
        }
        if every(60) {
            if let Err(e) = super::strategist::settle(pool, now).await {
                tracing::warn!(error = %e, "agon strategist: grading pass failed");
            }
            if let Err(e) = super::trader::settle(pool, now).await {
                tracing::warn!(error = %e, "agon trader: grading pass failed");
            }
            if let Err(e) = super::value::settle_entry_checks(&ctx.cassandra, pool, now).await {
                tracing::warn!(error = %e, "agon value: entry-check grading failed");
            }
            if let Err(e) = super::value::evaluate(pool, now).await {
                tracing::warn!(error = %e, "agon value: evaluation failed");
            }
        }
        // AI trader bots: each re-decided on its own interval (default 4h).
        if every(15) {
            if let Some(cfg) = &self.llm {
                match super::trader::run(ctx, pool, cfg, now).await {
                    Ok(n) if n > 0 => tracing::info!(decided = n, "agon trader: decisions made"),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "agon trader: pass failed"),
                }
            }
        }
        Ok(())
    }
}

pub async fn apply_observations(pool: &PgPool, obs: &[Observation]) -> Result<()> {
    for o in obs {
        match o {
            Observation::Seen { kind, scope, title, evidence, dedupe_key } => {
                store::record_evidence(pool, *kind, scope, title, evidence, dedupe_key).await?;
            }
            Observation::Cleared { kind, scope } => {
                let n = store::resolve_events(pool, *kind, scope, Utc::now()).await?;
                if n > 0 {
                    tracing::info!(kind = %store::kind_str(*kind), scope = %store::scope_key(scope), "agon desk: condition cleared; events resolved");
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Levels 4–5
// ---------------------------------------------------------------------------

fn reduction_fraction(level: Level, prefs: &AgonRiskPrefs) -> Option<Decimal> {
    match level {
        Level::Flatten => Some(Decimal::ONE),
        Level::ReducePositions => Some(prefs.reduce_fraction.clamp(dec!(0.01), Decimal::ONE)),
        _ => None,
    }
}

/// For each active level-4+ proposal and each active bot in its scope: act if
/// the user's ruling grants it live, otherwise write a shadow row saying what
/// would have happened and what held it back. Each (proposal, bot) is handled
/// once.
async fn reduce(ctx: &WorkerContext, pool: &PgPool, now: DateTime<Utc>) -> Result<()> {
    let active: Vec<_> = agon_overlay::active_set()
        .await?
        .iter()
        .filter(|(p, _)| p.level >= Level::ReducePositions && p.evidence_level >= Level::ReducePositions)
        .cloned()
        .collect();
    if active.is_empty() {
        return Ok(());
    }
    let unlocked = agon_overlay::position_actions_unlocked().await;
    let bots = ctx.bot_cache.get_active_bots().await.unwrap_or_default();

    for (p, e) in &active {
        for bot in bots.iter().filter(|b| b.is_active) {
            let Some((base, quote)) = crate::brokers::symbols::split_symbol(&bot.symbol) else { continue };
            if !e.event.scope.matches(&agon_overlay::exchange_of(&bot.broker), &base, &quote) {
                continue;
            }
            let user_prefs = agon_overlay::user_prefs(bot.user_id).await;
            if !user_prefs.apply_to_bots {
                continue;
            }
            let set = [(p.clone(), e.clone())];
            let granted = agon_overlay::rulings(&set, &agon_overlay::effective_prefs(&user_prefs, unlocked))
                .pop()
                .filter(|r| r.executed && now < r.expires_at)
                .and_then(|r| r.granted)
                .filter(|l| *l >= Level::ReducePositions);

            match granted {
                Some(level) => {
                    let Some(fraction) = reduction_fraction(level, &user_prefs) else { continue };
                    if !store::claim_reduction(pool, p.id, bot.bot_id, bot.user_id, fraction, "pending", "").await? {
                        continue;
                    }
                    if !ctx.should_execute(bot.bot_id).await {
                        store::update_reduction(pool, p.id, bot.bot_id, "skipped", "another replica holds this bot's lease").await?;
                        continue;
                    }
                    let reason = format!("Agon risk desk ({:?}): {}", level, e.title);
                    let outcome = match crate::trading::execution::run_agon_reduction_for_bot(&ctx.cassandra, bot.user_id, bot.bot_id, fraction, &reason).await {
                        Ok(o) => o,
                        Err(err) => format!("error: {err}"),
                    };
                    tracing::warn!(bot_id = %bot.bot_id, user_id = %bot.user_id, %fraction, %outcome, title = %e.title, "agon desk: position reduction");
                    store::update_reduction(pool, p.id, bot.bot_id, "acted", &outcome).await?;
                }
                None => {
                    let held_by = if !unlocked {
                        "locked: the readiness scorecard has not unlocked position actions"
                    } else if !user_prefs.enabled {
                        "user has Agon off"
                    } else if user_prefs.shadow_only {
                        "user is in shadow mode"
                    } else {
                        "user's ceiling is below this level"
                    };
                    let fraction = reduction_fraction(p.level, &user_prefs).unwrap_or(Decimal::ONE);
                    store::claim_reduction(pool, p.id, bot.bot_id, bot.user_id, fraction, "shadow", held_by).await?;
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Settlement
// ---------------------------------------------------------------------------

/// Spot price path from `start`, as (time, price) points: each bar's open, a
/// mid-bar low and high (for the worst adverse move), and its close once the
/// bar has closed. Binance first, Bybit if Binance does not list the pair.
pub(crate) async fn price_path(symbol: &str, start: DateTime<Utc>, horizon: Duration, now: DateTime<Utc>) -> Vec<(DateTime<Utc>, Decimal)> {
    let (binance_iv, bybit_iv, ms) = if horizon <= Duration::hours(2) {
        ("5m", "5", 300_000i64)
    } else if horizon <= Duration::days(2) {
        ("1h", "60", 3_600_000)
    } else {
        ("4h", "240", 14_400_000)
    };
    let limit = (horizon.num_milliseconds() / ms + 3).clamp(3, 200);
    let start_ms = start.timestamp_millis();
    let num = |v: &Value| v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()).and_then(Decimal::from_f64);

    let mut bars: Vec<(i64, Decimal, Decimal, Decimal, Decimal)> = Vec::new();
    let url = format!("https://api.binance.com/api/v3/klines?symbol={symbol}&interval={binance_iv}&startTime={start_ms}&limit={limit}");
    if let Ok(body) = collectors::get_json(&url).await {
        for k in body.as_array().into_iter().flatten() {
            if let (Some(t), Some(o), Some(h), Some(l), Some(c)) = (k[0].as_i64(), num(&k[1]), num(&k[2]), num(&k[3]), num(&k[4])) {
                bars.push((t, o, h, l, c));
            }
        }
    }
    if bars.is_empty() {
        let url = format!("https://api.bybit.com/v5/market/kline?category=spot&symbol={symbol}&interval={bybit_iv}&start={start_ms}&limit={limit}");
        if let Ok(body) = collectors::get_json(&url).await {
            for k in body["result"]["list"].as_array().into_iter().flatten() {
                let t = k[0].as_str().and_then(|s| s.parse::<i64>().ok());
                if let (Some(t), Some(o), Some(h), Some(l), Some(c)) = (t, num(&k[1]), num(&k[2]), num(&k[3]), num(&k[4])) {
                    bars.push((t, o, h, l, c));
                }
            }
        }
    }
    let at = |ms: i64| Utc.timestamp_millis_opt(ms).single();
    let mut path = Vec::new();
    for (t, o, h, l, c) in bars {
        let (Some(open_at), Some(mid), Some(close_at)) = (at(t), at(t + ms / 2), at(t + ms)) else { continue };
        path.push((open_at, o));
        if close_at <= now {
            path.push((mid, l));
            path.push((mid, h));
            path.push((close_at, c));
        }
    }
    path
}

fn settle_fraction(p: &StoredProposal) -> Decimal {
    match p.level {
        Level::ReducePositions => AgonRiskPrefs::default().reduce_fraction,
        // Entry-level calls are scored as "was the market in scope worse to be
        // long in after the warning", on the whole would-be exposure.
        _ => Decimal::ONE,
    }
}

pub async fn settle_due(pool: &PgPool, now: DateTime<Utc>) -> Result<usize> {
    let mut done = 0;
    for horizon in settlement::standard_horizons() {
        for p in store::proposals_due_for_settlement(pool, horizon, now, 25).await? {
            let Some(symbol) = p.settle_symbol.as_deref() else { continue };
            let prices = price_path(symbol, p.decided_at, horizon, now).await;
            let input = SettleInput {
                decided_at: p.decided_at,
                horizon,
                prices: &prices,
                fraction: settle_fraction(&p),
                sign: 1,
                cost: dec!(0.002),
            };
            if let Some(s) = settlement::settle(&input) {
                store::insert_settlement(pool, p.id, &s).await?;
                done += 1;
            }
        }
    }
    if done > 0 {
        tracing::info!(settled = done, "agon desk: settlements recorded");
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fractions() {
        let prefs = AgonRiskPrefs { reduce_fraction: dec!(0.3), ..Default::default() };
        assert_eq!(reduction_fraction(Level::Flatten, &prefs), Some(Decimal::ONE));
        assert_eq!(reduction_fraction(Level::ReducePositions, &prefs), Some(dec!(0.3)));
        assert_eq!(reduction_fraction(Level::BlockEntries, &prefs), None);
    }
}
