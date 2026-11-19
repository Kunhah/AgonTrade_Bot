//! Does the AI add value? Measured, after fees and after its own cost, against
//! fair controls, judged by rules written down before the results exist.
//!
//! * **Twins.** Every AI trader bot is compared with two controls on the same
//!   coin, the same hours and the same fees: buy-and-hold, and the Drawdown
//!   Shield run by the platform's own backtest engine. The twins are computed,
//!   not separate bots, so users' bot lists stay clean.
//! * **Costs.** Exchange fees (6 bp + 10 bp slippage per side, the strategy
//!   matrix's baseline) and each bot's AI cost (recorded per call) are
//!   subtracted from the AI's result.
//! * **Confidence.** Daily results are averaged across bots per calendar day
//!   first, and the confidence range is computed over days: bots running on
//!   the same day share one market, so counting bot-days as independent would
//!   overstate certainty.
//! * **Pre-registered rules** ([`RULES`], versioned): a mode "adds value" only
//!   when the lower end of its 95% range is above zero after the minimum
//!   sample; it "adds no value" when the upper end is below zero, or when the
//!   average is still not positive after twice the minimum sample.
//! * **Automatic fallback.** A mode judged to add no value drops to shadow
//!   (recording only) for everyone, and live use stays locked. Results are
//!   published either way.

use std::collections::BTreeMap;
use std::time::{Duration as StdDuration, Instant};

use anyhow::Result;
use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::CqlDecimal;
use scylla::DeserializeRow;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::brokers::{BrokerType, Kline};
use crate::database::CassandraClient;

/// Per-side trading cost: 6 bp fee + 10 bp slippage.
pub const FEE_PER_SIDE: f64 = 0.0016;
pub const RULES_VERSION: &str = "2026-11-18.v1";

// ---------------------------------------------------------------------------
// Pre-registered rules
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    AiTrader,
    EntryCheck,
    Strategist,
}

impl Mode {
    pub const ALL: [Mode; 3] = [Mode::AiTrader, Mode::EntryCheck, Mode::Strategist];
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::AiTrader => "ai_trader",
            Mode::EntryCheck => "entry_check",
            Mode::Strategist => "strategist",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Rule {
    pub mode: Mode,
    /// What one observation is.
    pub unit: &'static str,
    /// What the observation is compared against.
    pub compared_with: &'static str,
    pub min_units: usize,
    pub min_days: i64,
}

pub const RULES: [Rule; 3] = [
    Rule {
        mode: Mode::AiTrader,
        unit: "calendar day (average across all AI trader bots that day)",
        compared_with: "the Drawdown Shield on the same coin and hours, after fees and the bot's AI cost",
        min_units: 28,
        min_days: 28,
    },
    Rule {
        mode: Mode::EntryCheck,
        unit: "entry the AI cut or skipped, graded over the whole trade",
        compared_with: "letting the strategy's entry through at full size",
        min_units: 30,
        min_days: 14,
    },
    Rule {
        mode: Mode::Strategist,
        unit: "strategy switch, graded 30 days later",
        compared_with: "keeping the old strategy",
        min_units: 20,
        min_days: 30,
    },
];

pub fn rule(mode: Mode) -> &'static Rule {
    RULES.iter().find(|r| r.mode == mode).expect("every mode has a rule")
}

// ---------------------------------------------------------------------------
// Statistics
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Estimate {
    pub n: usize,
    pub mean: f64,
    pub ci_low: f64,
    pub ci_high: f64,
}

/// Mean with a 95% range (normal approximation; needs at least 2 values).
pub fn estimate(xs: &[f64]) -> Option<Estimate> {
    let n = xs.len();
    if n < 2 {
        return None;
    }
    let mean = xs.iter().sum::<f64>() / n as f64;
    let var = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1) as f64;
    let half = 1.96 * (var / n as f64).sqrt();
    Some(Estimate { n, mean, ci_low: mean - half, ci_high: mean + half })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Not enough evidence yet.
    Collecting,
    AddsValue,
    NoValue,
}

pub fn judge(est: Option<&Estimate>, rule: &Rule, days_covered: i64) -> Verdict {
    let Some(e) = est else { return Verdict::Collecting };
    if e.n < rule.min_units || days_covered < rule.min_days {
        return Verdict::Collecting;
    }
    if e.ci_low > 0.0 {
        Verdict::AddsValue
    } else if e.ci_high < 0.0 || (e.n >= 2 * rule.min_units && e.mean <= 0.0) {
        Verdict::NoValue
    } else {
        Verdict::Collecting
    }
}

// ---------------------------------------------------------------------------
// AI trader path and its twins
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WeightChange {
    pub at_ms: i64,
    pub target: f64,
}

/// Hourly equity of a holding that follows `decisions` (weight in the coin,
/// rest in cash), starting at 1.0 at `bars[0]` with weight 0. A decision takes
/// effect at the first bar opening at or after it; each change pays
/// `|Δw| × FEE_PER_SIDE`. `bars` are (open time ms, close).
pub fn follow_weights(bars: &[(i64, f64)], decisions: &[WeightChange]) -> Vec<f64> {
    let mut eq = Vec::with_capacity(bars.len());
    let mut e = 1.0;
    let mut w = 0.0;
    let mut next = 0;
    for (i, &(t, close)) in bars.iter().enumerate() {
        if i > 0 {
            let prev = bars[i - 1].1;
            if prev > 0.0 {
                e *= 1.0 + w * (close / prev - 1.0);
            }
        }
        while next < decisions.len() && decisions[next].at_ms <= t {
            let nw = decisions[next].target.clamp(0.0, 1.0);
            e *= 1.0 - (nw - w).abs() * FEE_PER_SIDE;
            w = nw;
            next += 1;
        }
        eq.push(e);
    }
    eq
}

pub fn max_drawdown(eq: &[f64]) -> f64 {
    let mut peak = f64::MIN;
    let mut worst = 0.0_f64;
    for &e in eq {
        peak = peak.max(e);
        if peak > 0.0 {
            worst = worst.min(e / peak - 1.0);
        }
    }
    worst
}

/// Equity at the last bar of each UTC day.
pub fn day_ends(bars: &[(i64, f64)], eq: &[f64]) -> BTreeMap<NaiveDate, f64> {
    let mut out = BTreeMap::new();
    for (i, &(t, _)) in bars.iter().enumerate() {
        if let Some(d) = Utc.timestamp_millis_opt(t).single() {
            out.insert(d.date_naive(), eq[i]);
        }
    }
    out
}

/// Daily returns from day-end equities, starting from 1.0.
pub fn daily_returns(ends: &BTreeMap<NaiveDate, f64>) -> BTreeMap<NaiveDate, f64> {
    let mut out = BTreeMap::new();
    let mut prev = 1.0;
    for (d, e) in ends {
        if prev > 0.0 {
            out.insert(*d, e / prev - 1.0);
        }
        prev = *e;
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PathStats {
    pub return_pct: f64,
    pub max_drawdown_pct: f64,
}

fn stats(eq: &[f64]) -> PathStats {
    PathStats {
        return_pct: eq.last().map(|e| (e - 1.0) * 100.0).unwrap_or(0.0),
        max_drawdown_pct: max_drawdown(eq) * 100.0,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DayRow {
    pub date: NaiveDate,
    pub ai: f64,
    pub hold: f64,
    pub shield: Option<f64>,
    /// The day's AI cost as a fraction of the bot's budget.
    pub ai_cost: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BotReport {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub symbol: String,
    pub since: DateTime<Utc>,
    pub days: i64,
    pub decisions: usize,
    pub changes: usize,
    pub ai: PathStats,
    pub buy_and_hold: PathStats,
    pub drawdown_shield: Option<PathStats>,
    pub ai_cost_usd: f64,
    /// AI cost as a percentage of the bot's budget.
    pub ai_cost_pct: f64,
    /// AI result after AI cost, minus each twin, in percentage points.
    pub net_vs_hold_pts: f64,
    pub net_vs_shield_pts: Option<f64>,
    pub daily: Vec<DayRow>,
    pub label: String,
    pub computed_at: DateTime<Utc>,
}

/// Drawdown Shield equity at each day end, by the platform's backtest engine:
/// both runs share the warm-up prefix, so equity after the start is the ratio
/// of the two results.
fn shield_day_ends(symbol: &str, klines: &[Kline], start_idx: usize) -> Option<BTreeMap<NaiveDate, f64>> {
    let cfg = crate::strategy_library::build_config("drawdown_shield", &json!({})).ok()?;
    let pre = super::strategist::backtest_return(&cfg, symbol, &klines[..=start_idx])?;
    let mut out = BTreeMap::new();
    let mut last_day: Option<NaiveDate> = None;
    for i in start_idx..klines.len() {
        let day = Utc.timestamp_millis_opt(klines[i].open_time).single()?.date_naive();
        let is_last_of_day = i + 1 == klines.len()
            || Utc.timestamp_millis_opt(klines[i + 1].open_time).single().map(|d| d.date_naive()) != Some(day);
        if is_last_of_day && last_day != Some(day) {
            let full = super::strategist::backtest_return(&cfg, symbol, &klines[..=i])?;
            out.insert(day, super::strategist::post_return(full, pre)? + 1.0);
            last_day = Some(day);
        }
    }
    Some(out)
}

const WARMUP_BARS: usize = 900;
const MAX_DAYS: i64 = 60;

/// Build the report for one AI trader bot from its recorded decisions.
pub async fn bot_report(pool: &PgPool, bot_id: Uuid, now: DateTime<Utc>) -> Result<Option<BotReport>> {
    let Some(bot) = sqlx::query("SELECT user_id, enabled_at FROM agon_trader_bots WHERE bot_id = $1")
        .bind(bot_id)
        .fetch_optional(pool)
        .await?
    else {
        return Ok(None);
    };
    let user_id: Uuid = bot.get("user_id");
    let mut since: DateTime<Utc> = bot.get("enabled_at");
    since = since.max(now - Duration::days(MAX_DAYS));
    let rows = sqlx::query(
        "SELECT symbol, target_weight, created_at FROM agon_trader_decisions WHERE bot_id = $1 AND created_at >= $2 ORDER BY created_at",
    )
    .bind(bot_id)
    .bind(since)
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Ok(None);
    }
    let symbol: String = rows[0].get("symbol");
    let decisions: Vec<WeightChange> = rows
        .iter()
        .map(|r| WeightChange { at_ms: r.get::<DateTime<Utc>, _>("created_at").timestamp_millis(), target: r.get("target_weight") })
        .collect();
    let first_decision = Utc.timestamp_millis_opt(decisions[0].at_ms).single().unwrap_or(since);
    let hours = (now - first_decision).num_hours().max(1) as usize;
    let klines = crate::api::backtest::fetch_binance_klines_paginated(BrokerType::BinanceSpot, &symbol, "1h", hours + WARMUP_BARS + 2)
        .await
        .map_err(anyhow::Error::msg)?;
    // Start at the last bar that opened at or before the first decision.
    let Some(start_idx) = klines.iter().rposition(|k| k.open_time <= decisions[0].at_ms) else { return Ok(None) };
    let bars: Vec<(i64, f64)> = klines[start_idx..].iter().map(|k| (k.open_time, k.close.to_f64().unwrap_or(0.0))).collect();
    if bars.len() < 2 {
        return Ok(None);
    }
    let ai_eq = follow_weights(&bars, &decisions);
    let hold_eq = follow_weights(&bars, &[WeightChange { at_ms: bars[0].0, target: 1.0 }]);
    let shield_ends = (start_idx >= 200).then(|| shield_day_ends(&symbol, &klines, start_idx)).flatten();

    let costs: Vec<(NaiveDate, f64)> = sqlx::query(
        "SELECT (at AT TIME ZONE 'UTC')::date AS d, SUM(cost_usd) AS c FROM agon_bot_ai_costs WHERE bot_id = $1 AND at >= $2 GROUP BY 1",
    )
    .bind(bot_id)
    .bind(since)
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(|r| (r.get::<NaiveDate, _>("d"), r.get::<Decimal, _>("c").to_f64().unwrap_or(0.0)))
    .collect();
    let bankroll = crate::trading::execution::PAPER_BANKROLL_USD;
    let cost_by_day: BTreeMap<NaiveDate, f64> = costs.iter().map(|(d, c)| (*d, c / bankroll)).collect();
    let ai_cost_usd: f64 = costs.iter().map(|(_, c)| c).sum();

    let ai_daily = daily_returns(&day_ends(&bars, &ai_eq));
    let hold_daily = daily_returns(&day_ends(&bars, &hold_eq));
    let shield_daily = shield_ends.as_ref().map(daily_returns);
    let daily: Vec<DayRow> = ai_daily
        .iter()
        .map(|(d, a)| DayRow {
            date: *d,
            ai: *a,
            hold: hold_daily.get(d).copied().unwrap_or(0.0),
            shield: shield_daily.as_ref().and_then(|s| s.get(d).copied()),
            ai_cost: cost_by_day.get(d).copied().unwrap_or(0.0),
        })
        .collect();

    let ai = stats(&ai_eq);
    let buy_and_hold = stats(&hold_eq);
    let drawdown_shield = shield_ends.as_ref().map(|s| {
        let eq: Vec<f64> = s.values().copied().collect();
        PathStats { return_pct: eq.last().map(|e| (e - 1.0) * 100.0).unwrap_or(0.0), max_drawdown_pct: max_drawdown(&eq) * 100.0 }
    });
    let ai_cost_pct = ai_cost_usd / bankroll * 100.0;
    let net = ai.return_pct - ai_cost_pct;
    let changes = decisions.windows(2).filter(|w| (w[0].target - w[1].target).abs() > 1e-9).count() + usize::from(decisions[0].target > 0.0);
    let days = (now - first_decision).num_days();
    let net_vs_shield_pts = drawdown_shield.as_ref().map(|s| net - s.return_pct);
    let label = format!(
        "Past paper results over {days} day(s), after fees and AI cost; not a forecast. AI {:+.2}% vs holding {:+.2}%{}.",
        net,
        buy_and_hold.return_pct,
        drawdown_shield.as_ref().map(|s| format!(" vs Drawdown Shield {:+.2}%", s.return_pct)).unwrap_or_default()
    );
    Ok(Some(BotReport {
        bot_id,
        user_id,
        symbol,
        since: first_decision,
        days,
        decisions: decisions.len(),
        changes,
        net_vs_hold_pts: net - buy_and_hold.return_pct,
        net_vs_shield_pts,
        ai,
        buy_and_hold,
        drawdown_shield,
        ai_cost_usd,
        ai_cost_pct,
        daily,
        label,
        computed_at: now,
    }))
}

// ---------------------------------------------------------------------------
// Storage, AI cost per bot, mode status
// ---------------------------------------------------------------------------

pub async fn ensure_schema(pool: &PgPool) -> Result<()> {
    for sql in [
        r#"CREATE TABLE IF NOT EXISTS agon_bot_ai_costs (
            id BIGSERIAL PRIMARY KEY, bot_id UUID NOT NULL, user_id UUID NOT NULL, feature TEXT NOT NULL,
            cost_usd NUMERIC NOT NULL, at TIMESTAMPTZ NOT NULL)"#,
        "CREATE INDEX IF NOT EXISTS agon_bot_ai_costs_bot_idx ON agon_bot_ai_costs (bot_id, at)",
        r#"CREATE TABLE IF NOT EXISTS agon_value_reports (
            bot_id UUID PRIMARY KEY, user_id UUID NOT NULL, report JSONB NOT NULL, computed_at TIMESTAMPTZ NOT NULL)"#,
        r#"CREATE TABLE IF NOT EXISTS agon_mode_status (
            mode TEXT PRIMARY KEY, verdict TEXT NOT NULL, estimate JSONB, days_covered BIGINT NOT NULL,
            rules_version TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL)"#,
        "ALTER TABLE agon_entry_checks ADD COLUMN IF NOT EXISTS effect_trade NUMERIC",
        "ALTER TABLE agon_entry_checks ADD COLUMN IF NOT EXISTS horizon_end TIMESTAMPTZ",
        "ALTER TABLE agon_entry_checks ADD COLUMN IF NOT EXISTS horizon_basis TEXT",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    Ok(())
}

/// Attribute one AI call's cost to a bot.
pub async fn record_cost(pool: &PgPool, bot_id: Uuid, user_id: Uuid, feature: &str, cost_usd: f64) {
    if cost_usd <= 0.0 {
        return;
    }
    let _ = sqlx::query("INSERT INTO agon_bot_ai_costs (bot_id, user_id, feature, cost_usd, at) VALUES ($1, $2, $3, $4, NOW())")
        .bind(bot_id)
        .bind(user_id)
        .bind(feature)
        .bind(Decimal::from_f64(cost_usd).unwrap_or_default())
        .execute(pool)
        .await;
}

/// The cost of one reply at the configured price for its role.
pub fn reply_cost(cfg: &super::llm::LlmConfig, role: super::llm::Role, reply: &super::llm::Reply) -> f64 {
    let (pi, po) = cfg.price(role);
    (reply.input_tokens as f64 * pi + reply.output_tokens as f64 * po) / 1_000_000.0
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModeStatus {
    pub mode: Mode,
    pub verdict: Verdict,
    pub estimate: Option<Estimate>,
    pub days_covered: i64,
    pub rule: Value,
    pub rules_version: String,
    pub updated_at: DateTime<Utc>,
}

static STATUS: Lazy<DashMap<Mode, (Instant, Verdict)>> = Lazy::new(DashMap::new);

/// The current verdict for a mode (cached 5 minutes). `Collecting` when none
/// has been recorded.
pub async fn verdict(pool: &PgPool, mode: Mode) -> Verdict {
    if let Some(e) = STATUS.get(&mode) {
        if e.0.elapsed() < StdDuration::from_secs(300) {
            return e.1;
        }
    }
    let v = sqlx::query("SELECT verdict FROM agon_mode_status WHERE mode = $1")
        .bind(mode.as_str())
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .and_then(|r| serde_json::from_value(Value::String(r.get("verdict"))).ok())
        .unwrap_or(Verdict::Collecting);
    STATUS.insert(mode, (Instant::now(), v));
    v
}

pub async fn statuses(pool: &PgPool) -> Result<Vec<ModeStatus>> {
    let rows = sqlx::query("SELECT mode, verdict, estimate, days_covered, rules_version, updated_at FROM agon_mode_status")
        .fetch_all(pool)
        .await?;
    let mut out = Vec::new();
    for m in Mode::ALL {
        let row = rows.iter().find(|r| r.get::<String, _>("mode") == m.as_str());
        out.push(ModeStatus {
            mode: m,
            verdict: row
                .and_then(|r| serde_json::from_value(Value::String(r.get("verdict"))).ok())
                .unwrap_or(Verdict::Collecting),
            estimate: row.and_then(|r| r.get::<Option<Value>, _>("estimate")).and_then(|v| serde_json::from_value(v).ok()),
            days_covered: row.map(|r| r.get("days_covered")).unwrap_or(0),
            rule: serde_json::to_value(rule(m)).unwrap_or_default(),
            rules_version: row.map(|r| r.get("rules_version")).unwrap_or_else(|| RULES_VERSION.to_string()),
            updated_at: row.map(|r| r.get("updated_at")).unwrap_or_else(Utc::now),
        });
    }
    Ok(out)
}

async fn save_status(pool: &PgPool, mode: Mode, v: Verdict, est: Option<Estimate>, days: i64) -> Result<()> {
    let prev = verdict(pool, mode).await;
    sqlx::query(
        "INSERT INTO agon_mode_status (mode, verdict, estimate, days_covered, rules_version, updated_at) VALUES ($1, $2, $3, $4, $5, NOW()) \
         ON CONFLICT (mode) DO UPDATE SET verdict = EXCLUDED.verdict, estimate = EXCLUDED.estimate, \
         days_covered = EXCLUDED.days_covered, rules_version = EXCLUDED.rules_version, updated_at = NOW()",
    )
    .bind(mode.as_str())
    .bind(serde_json::to_value(v)?.as_str().unwrap_or("collecting"))
    .bind(est.map(|e| serde_json::to_value(e).unwrap_or_default()))
    .bind(days)
    .bind(RULES_VERSION)
    .execute(pool)
    .await?;
    STATUS.insert(mode, (Instant::now(), v));
    if prev != v {
        tracing::warn!(mode = mode.as_str(), ?prev, now = ?v, ?est, "agon value: verdict changed");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Full-trade grading of entry checks
// ---------------------------------------------------------------------------

#[derive(DeserializeRow)]
struct HistRow {
    timestamp: scylla::value::CqlTimestamp,
    order_type: String,
    price: Option<CqlDecimal>,
    status: Option<String>,
}

struct Fill {
    at_ms: i64,
    buy: bool,
    price: f64,
}

async fn fills(cassandra: &CassandraClient, bot_id: Uuid) -> Vec<Fill> {
    let rows: Vec<HistRow> = cassandra
        .execute_typed(
            "SELECT timestamp, order_type, price, status FROM trading_history WHERE bot_id = ? LIMIT 2000",
            (bot_id,),
            Consistency::One,
        )
        .await
        .unwrap_or_default();
    let mut out: Vec<Fill> = rows
        .into_iter()
        .filter(|r| !crate::trading::trade_recording::is_failed_status(r.status.as_deref()))
        .filter_map(|r| {
            let price = r.price.and_then(|d| crate::database::cassandra_helpers::from_cassandra_decimal(d).ok())?.to_f64()?;
            Some(Fill { at_ms: r.timestamp.0, buy: r.order_type.eq_ignore_ascii_case("BUY"), price })
        })
        .collect();
    out.sort_by_key(|f| f.at_ms);
    out
}

/// Typical holding time of this bot: median time from a buy to the next sell.
fn typical_hold(fills: &[Fill]) -> Duration {
    let mut holds: Vec<i64> = Vec::new();
    let mut open: Option<i64> = None;
    for f in fills {
        match (f.buy, open) {
            (true, None) => open = Some(f.at_ms),
            (false, Some(t)) => {
                holds.push(f.at_ms - t);
                open = None;
            }
            _ => {}
        }
    }
    if holds.is_empty() {
        return Duration::hours(72);
    }
    holds.sort();
    Duration::milliseconds(holds[holds.len() / 2]).clamp(Duration::hours(1), Duration::days(30))
}

/// Value of a cut or skipped entry over the trade: the part not taken, times
/// the move it avoided, plus the round-trip fees it saved.
pub fn trade_effect(mult: f64, sign: f64, ret: f64) -> f64 {
    let not_taken = 1.0 - mult.clamp(0.0, 1.0);
    not_taken * (-sign * ret) + not_taken * 2.0 * FEE_PER_SIDE
}

pub async fn settle_entry_checks(cassandra: &CassandraClient, pool: &PgPool, now: DateTime<Utc>) -> Result<usize> {
    let rows = sqlx::query(
        "SELECT id, bot_id, symbol, side, price, size_mult, decision, created_at FROM agon_entry_checks \
         WHERE effect_trade IS NULL AND decision <> 'full' AND created_at > $1 ORDER BY created_at LIMIT 25",
    )
    .bind(now - Duration::days(35))
    .fetch_all(pool)
    .await?;
    let mut done = 0;
    let mut cache: BTreeMap<Uuid, Vec<Fill>> = BTreeMap::new();
    for r in rows {
        let bot_id: Uuid = r.get("bot_id");
        let created: DateTime<Utc> = r.get("created_at");
        let is_buy = r.get::<String, _>("side") == "buy";
        let mult = r.get::<Decimal, _>("size_mult").to_f64().unwrap_or(1.0);
        let entry = r.get::<Decimal, _>("price").to_f64().unwrap_or(0.0);
        if !cache.contains_key(&bot_id) {
            cache.insert(bot_id, fills(cassandra, bot_id).await);
        }
        let f = &cache[&bot_id];
        // The trade's real exit: the first opposite fill after the check.
        let exit = f.iter().find(|x| x.at_ms > created.timestamp_millis() && x.buy != is_buy);
        let (end, exit_price, basis) = match exit {
            Some(x) => (Utc.timestamp_millis_opt(x.at_ms).single().unwrap_or(now), Some(x.price), "exit"),
            None => {
                let hold = typical_hold(f);
                if now - created >= Duration::days(30) {
                    (created + Duration::days(30), None, "30_day_cap")
                } else if now - created >= hold {
                    (created + hold, None, "typical_hold")
                } else {
                    continue; // the trade is still open: pending
                }
            }
        };
        let exit_price = match exit_price {
            Some(p) => p,
            None => {
                let path = super::pipeline::price_path(&r.get::<String, _>("symbol"), created, end - created, now).await;
                match path.iter().filter(|(t, _)| *t <= end).last().and_then(|(_, p)| p.to_f64()) {
                    Some(p) => p,
                    None => continue,
                }
            }
        };
        let start = if entry > 0.0 { entry } else { continue };
        let ret = exit_price / start - 1.0;
        let e = trade_effect(mult, if is_buy { 1.0 } else { -1.0 }, ret);
        let verdict = if e.abs() < 0.001 { "no_difference" } else if e > 0.0 { "helped" } else { "hurt" };
        sqlx::query(
            "UPDATE agon_entry_checks SET effect_trade = $2, effect_24h = $2, verdict = $3, horizon_end = $4, horizon_basis = $5 WHERE id = $1",
        )
        .bind(r.get::<Uuid, _>("id"))
        .bind(Decimal::from_f64(e).unwrap_or_default())
        .bind(verdict)
        .bind(end)
        .bind(basis)
        .execute(pool)
        .await?;
        done += 1;
    }
    Ok(done)
}

// ---------------------------------------------------------------------------
// The hourly evaluation pass
// ---------------------------------------------------------------------------

/// Rebuild every AI trader bot's report, then judge each mode by its rule.
pub async fn evaluate(pool: &PgPool, now: DateTime<Utc>) -> Result<()> {
    let bots: Vec<Uuid> = sqlx::query("SELECT bot_id FROM agon_trader_bots").fetch_all(pool).await?.into_iter().map(|r| r.get("bot_id")).collect();
    let mut by_day: BTreeMap<NaiveDate, Vec<f64>> = BTreeMap::new();
    for bot_id in bots {
        match bot_report(pool, bot_id, now).await {
            Ok(Some(rep)) => {
                for d in &rep.daily {
                    if let Some(s) = d.shield {
                        by_day.entry(d.date).or_default().push(d.ai - d.ai_cost - s);
                    }
                }
                sqlx::query(
                    "INSERT INTO agon_value_reports (bot_id, user_id, report, computed_at) VALUES ($1, $2, $3, $4) \
                     ON CONFLICT (bot_id) DO UPDATE SET report = EXCLUDED.report, computed_at = EXCLUDED.computed_at",
                )
                .bind(bot_id)
                .bind(rep.user_id)
                .bind(serde_json::to_value(&rep)?)
                .bind(now)
                .execute(pool)
                .await?;
            }
            Ok(None) => {}
            Err(e) => tracing::warn!(%bot_id, error = %e, "agon value: report failed"),
        }
    }
    // AI trader: one number per calendar day (the average across bots).
    let daily: Vec<f64> = by_day.values().map(|v| v.iter().sum::<f64>() / v.len() as f64).collect();
    let est = estimate(&daily);
    let days = by_day.len() as i64;
    save_status(pool, Mode::AiTrader, judge(est.as_ref(), rule(Mode::AiTrader), days), est, days).await?;

    // Entry check: one number per graded cut or skip.
    let rows = sqlx::query("SELECT effect_trade, created_at FROM agon_entry_checks WHERE effect_trade IS NOT NULL")
        .fetch_all(pool)
        .await?;
    let effects: Vec<f64> = rows.iter().map(|r| r.get::<Decimal, _>("effect_trade").to_f64().unwrap_or(0.0)).collect();
    let span = rows
        .iter()
        .map(|r| r.get::<DateTime<Utc>, _>("created_at"))
        .fold((None::<DateTime<Utc>>, None::<DateTime<Utc>>), |(lo, hi), t| (Some(lo.map_or(t, |l| l.min(t))), Some(hi.map_or(t, |h| h.max(t)))));
    let days = match span {
        (Some(lo), Some(hi)) => (hi - lo).num_days(),
        _ => 0,
    };
    let est = estimate(&effects);
    save_status(pool, Mode::EntryCheck, judge(est.as_ref(), rule(Mode::EntryCheck), days), est, days).await?;

    // Strategist: one number per graded switch.
    let rows = sqlx::query("SELECT effect_30d, created_at FROM agon_strategy_calls WHERE verdict_30d IS NOT NULL")
        .fetch_all(pool)
        .await?;
    let effects: Vec<f64> = rows.iter().map(|r| r.get::<Decimal, _>("effect_30d").to_f64().unwrap_or(0.0)).collect();
    let days = rows
        .iter()
        .map(|r| r.get::<DateTime<Utc>, _>("created_at"))
        .min()
        .map(|t| (now - t).num_days())
        .unwrap_or(0);
    let est = estimate(&effects);
    save_status(pool, Mode::Strategist, judge(est.as_ref(), rule(Mode::Strategist), days), est, days).await?;
    Ok(())
}

pub async fn reports_for_user(pool: &PgPool, user_id: Uuid) -> Result<Vec<BotReport>> {
    let rows = sqlx::query("SELECT report FROM agon_value_reports WHERE user_id = $1 ORDER BY computed_at DESC")
        .bind(user_id)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().filter_map(|r| serde_json::from_value(r.get("report")).ok()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bars(closes: &[f64]) -> Vec<(i64, f64)> {
        closes.iter().enumerate().map(|(i, c)| (i as i64 * 3_600_000, *c)).collect()
    }

    #[test]
    fn weights_follow_decisions_and_pay_fees() {
        let b = bars(&[100.0, 110.0, 121.0]);
        let hold = follow_weights(&b, &[WeightChange { at_ms: 0, target: 1.0 }]);
        assert!((hold[2] - 1.21 * (1.0 - FEE_PER_SIDE)).abs() < 1e-12);
        let half = follow_weights(&b, &[WeightChange { at_ms: 0, target: 0.5 }]);
        assert!(half[2] < hold[2] && half[2] > 1.0);
        let cash = follow_weights(&b, &[]);
        assert_eq!(cash, vec![1.0, 1.0, 1.0]);
        // A decision after the first bar starts applying from the next bar.
        let late = follow_weights(&b, &[WeightChange { at_ms: 3_600_000, target: 1.0 }]);
        assert!((late[2] - 1.1 * (1.0 - FEE_PER_SIDE)).abs() < 1e-12);
    }

    #[test]
    fn drawdown() {
        assert!((max_drawdown(&[1.0, 1.2, 0.9, 1.3]) - (0.9 / 1.2 - 1.0)).abs() < 1e-12);
        assert_eq!(max_drawdown(&[1.0, 1.1, 1.2]), 0.0);
    }

    #[test]
    fn estimate_and_rules() {
        assert!(estimate(&[0.1]).is_none());
        let e = estimate(&[0.01; 30]).unwrap();
        assert_eq!(e.n, 30);
        assert!((e.mean - 0.01).abs() < 1e-12 && (e.ci_low - 0.01).abs() < 1e-12);
        let r = rule(Mode::AiTrader);
        assert_eq!(judge(Some(&e), r, 10), Verdict::Collecting, "too few days");
        assert_eq!(judge(Some(&e), r, 30), Verdict::AddsValue);
        let bad = estimate(&vec![-0.01; 30]).unwrap();
        assert_eq!(judge(Some(&bad), r, 30), Verdict::NoValue);
        let noisy: Vec<f64> = (0..30).map(|i| if i % 2 == 0 { 0.05 } else { -0.05 }).collect();
        assert_eq!(judge(estimate(&noisy).as_ref(), r, 30), Verdict::Collecting, "an unclear result is not a verdict");
        let flat: Vec<f64> = (0..60).map(|i| if i % 2 == 0 { 0.05 } else { -0.0501 }).collect();
        assert_eq!(judge(estimate(&flat).as_ref(), r, 60), Verdict::NoValue, "still not positive after twice the sample");
    }

    #[test]
    fn daily_returns_from_day_ends() {
        let day = 86_400_000;
        let b = vec![(0, 100.0), (day / 2, 101.0), (day, 102.0), (day + 3_600_000, 104.04)];
        let eq: Vec<f64> = b.iter().map(|(_, c)| c / 100.0).collect();
        let d = daily_returns(&day_ends(&b, &eq));
        let v: Vec<f64> = d.values().copied().collect();
        assert!((v[0] - 0.01).abs() < 1e-12);
        assert!((v[1] - (1.0404 / 1.01 - 1.0)).abs() < 1e-12);
    }

    #[test]
    fn trade_effect_counts_saved_fees() {
        assert!((trade_effect(0.0, 1.0, -0.05) - (0.05 + 2.0 * FEE_PER_SIDE)).abs() < 1e-12);
        assert!(trade_effect(0.5, 1.0, 0.04) < 0.0);
        assert_eq!(trade_effect(1.0, 1.0, 0.1), 0.0);
    }

    #[test]
    fn typical_hold_is_the_median_round_trip() {
        let h = 3_600_000;
        let f = vec![
            Fill { at_ms: 0, buy: true, price: 1.0 },
            Fill { at_ms: 2 * h, buy: false, price: 1.0 },
            Fill { at_ms: 3 * h, buy: true, price: 1.0 },
            Fill { at_ms: 13 * h, buy: false, price: 1.0 },
            Fill { at_ms: 14 * h, buy: true, price: 1.0 },
            Fill { at_ms: 18 * h, buy: false, price: 1.0 },
        ];
        assert_eq!(typical_hold(&f), Duration::hours(4));
        assert_eq!(typical_hold(&[]), Duration::hours(72));
    }
}
