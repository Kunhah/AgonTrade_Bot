//! Agon risk desk API.
//!
//! * `GET  /api/agon/events?days=7&limit=50`: recent events, each with every
//!   piece of evidence, every proposal (with the skeptic's case), and the
//!   ruling the caller's own settings produce for it.
//! * `GET  /api/agon/prefs`, `PUT /api/agon/prefs`: the caller's opt-in. The
//!   reply always shows the ceiling actually in force, which stays at
//!   block-entries while position actions are locked.
//! * `GET  /api/agon/scorecard`: the settled record and the readiness
//!   decision, with every threshold it used, plus this month's X usage.
//! * `GET/PUT/DELETE /api/agon/alerts`, `POST /api/agon/alerts/test`: where
//!   the caller's alerts go (Discord, Slack or Telegram), masked on read.
//! * `GET  /api/agon/reductions`: every level 4–5 action on the caller's bots,
//!   live or shadow, with what held it back.
//! * `GET  /api/agon/options`: the event kinds, source kinds and levels a user
//!   can choose between, so the UI never drifts from the backend.

use axum::{
    extract::{Extension, Query, State},
    http::StatusCode,
    response::Json,
};
use chrono::{Duration, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::agon::policy::{self, AgonRiskPrefs, Level, Proposal, Ruling};
use crate::agon::store::{self, StoredProposal};
use crate::agon::{collectors::x, scorecard};
use crate::api::AppState;
use crate::risk::agon_overlay;
use crate::security::auth::UserInfo;

fn uid(user: &UserInfo) -> Result<Uuid, StatusCode> {
    Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)
}

fn internal<E: std::fmt::Display>(e: E) -> StatusCode {
    tracing::error!(error = %e, "agon api");
    StatusCode::INTERNAL_SERVER_ERROR
}

#[derive(Debug, Deserialize)]
pub struct EventsQuery {
    pub days: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct EventView {
    pub id: Uuid,
    pub title: String,
    pub kind: String,
    pub scope: crate::agon::event::Scope,
    pub first_observed_at: chrono::DateTime<Utc>,
    pub resolved_at: Option<chrono::DateTime<Utc>>,
    pub evidence: Vec<crate::agon::event::Evidence>,
    pub proposals: Vec<StoredProposal>,
    /// The latest proposal under the caller's settings, if any.
    pub your_ruling: Option<Ruling>,
}

pub async fn list_events(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(q): Query<EventsQuery>,
) -> Result<Json<Vec<EventView>>, StatusCode> {
    let user_id = uid(&user)?;
    let pool = app.pg_reader();
    let since = Utc::now() - Duration::days(q.days.unwrap_or(7).clamp(1, 90));
    let prefs = agon_overlay::effective_prefs(&agon_overlay::user_prefs(user_id).await, agon_overlay::position_actions_unlocked().await);
    let mut out = Vec::new();
    for id in store::recent_event_ids(pool, since, q.limit.unwrap_or(50).clamp(1, 200)).await.map_err(internal)? {
        let Some(e) = store::load_event(pool, id).await.map_err(internal)? else { continue };
        let proposals = store::proposals_for_event(pool, id).await.map_err(internal)?;
        let your_ruling = proposals.last().map(|p| {
            let proposal = Proposal {
                event_id: p.event_id,
                level: p.level,
                ttl_minutes: p.ttl_minutes,
                rationale: p.rationale.clone(),
                skeptic_case: p.skeptic_case.clone(),
            };
            let mut r = policy::rule(&proposal, &e.event, &prefs, p.decided_at);
            r.expires_at = p.expires_at;
            r
        });
        out.push(EventView {
            id,
            title: e.title,
            kind: store::kind_str(e.event.kind),
            scope: e.event.scope,
            first_observed_at: e.first_observed_at,
            resolved_at: e.resolved_at,
            evidence: e.event.evidence,
            proposals,
            your_ruling,
        });
    }
    Ok(Json(out))
}

#[derive(Debug, Serialize)]
pub struct PrefsView {
    pub saved: AgonRiskPrefs,
    /// The ceiling in force right now.
    pub effective_max_level: Level,
    pub position_actions_unlocked: bool,
}

async fn prefs_view(saved: AgonRiskPrefs) -> PrefsView {
    let unlocked = agon_overlay::position_actions_unlocked().await;
    PrefsView { effective_max_level: agon_overlay::effective_prefs(&saved, unlocked).max_level, saved, position_actions_unlocked: unlocked }
}

pub async fn get_prefs(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<PrefsView>, StatusCode> {
    let prefs = store::load_prefs(app.pg_reader(), uid(&user)?).await.map_err(internal)?;
    Ok(Json(prefs_view(prefs).await))
}

pub fn validate(p: &AgonRiskPrefs) -> Result<(), &'static str> {
    if p.size_mult <= Decimal::ZERO || p.size_mult > Decimal::ONE {
        return Err("size_mult must be in (0, 1]");
    }
    if p.reduce_fraction <= Decimal::ZERO || p.reduce_fraction > Decimal::ONE {
        return Err("reduce_fraction must be in (0, 1]");
    }
    if !(15..=1440).contains(&p.default_ttl_minutes) {
        return Err("default_ttl_minutes must be between 15 and 1440");
    }
    Ok(())
}

pub async fn put_prefs(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::Json(prefs): axum::Json<AgonRiskPrefs>,
) -> Result<Json<PrefsView>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    validate(&prefs).map_err(|m| (StatusCode::UNPROCESSABLE_ENTITY, m.to_string()))?;
    store::save_prefs(app.pg_writer(), user_id, &prefs)
        .await
        .map_err(|e| (internal(e), "could not save".into()))?;
    agon_overlay::forget_prefs(user_id);
    Ok(Json(prefs_view(prefs).await))
}

#[derive(Debug, Serialize)]
pub struct ScorecardView {
    pub scorecard: scorecard::Scorecard,
    pub x_month: String,
    pub x_posts_read: i64,
    pub x_users_read: i64,
    pub x_monthly_post_budget: i64,
    /// Model spend this month, per model, and the monthly cap.
    pub ai_usage: Vec<crate::agon::llm::UsageRow>,
    pub ai_monthly_budget_usd: Option<f64>,
}

pub async fn get_scorecard(State(app): State<AppState>, Extension(_user): Extension<UserInfo>) -> Result<Json<ScorecardView>, StatusCode> {
    let pool = app.pg_reader();
    let rows = store::settled_rows(pool).await.map_err(internal)?;
    let month = x::month_key(Utc::now());
    let (posts, users) = store::x_usage(pool, &month).await.map_err(internal)?;
    Ok(Json(ScorecardView {
        scorecard: scorecard::build(&rows, scorecard::operator_allows()),
        x_month: month,
        x_posts_read: posts,
        x_users_read: users,
        x_monthly_post_budget: x::monthly_budget(),
        ai_usage: crate::agon::llm::month_usage(pool).await.map_err(internal)?,
        ai_monthly_budget_usd: crate::agon::llm::LlmConfig::from_env().map(|c| c.monthly_budget_usd),
    }))
}

// ---------------------------------------------------------------------------
// Alerts
// ---------------------------------------------------------------------------

use crate::agon::notify::{self, AlertScope, Channel};

#[derive(Debug, Serialize)]
pub struct AlertView {
    pub configured: bool,
    pub channel: Option<Channel>,
    pub target_masked: Option<String>,
    pub scope: AlertScope,
    pub min_level: Level,
}

pub async fn get_alerts(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<AlertView>, StatusCode> {
    let cfg = notify::load_alert(app.pg_reader(), uid(&user)?).await.map_err(internal)?;
    Ok(Json(match cfg {
        Some(c) => AlertView {
            configured: true,
            channel: Some(c.channel),
            target_masked: Some(notify::mask(c.channel, &c.target)),
            scope: c.scope,
            min_level: c.min_level,
        },
        None => AlertView { configured: false, channel: None, target_masked: None, scope: AlertScope::MyMarkets, min_level: Level::Alert },
    }))
}

#[derive(Debug, Deserialize)]
pub struct AlertBody {
    pub channel: Channel,
    pub target: String,
    #[serde(default)]
    pub scope: AlertScope,
    #[serde(default = "default_min_level")]
    pub min_level: Level,
}

fn default_min_level() -> Level {
    Level::Alert
}

pub async fn put_alerts(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::Json(body): axum::Json<AlertBody>,
) -> Result<Json<AlertView>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    let target = notify::validate_target(body.channel, &body.target).map_err(|m| (StatusCode::UNPROCESSABLE_ENTITY, m.to_string()))?;
    notify::save_alert(app.pg_writer(), user_id, body.channel, &target, body.scope, body.min_level)
        .await
        .map_err(|e| (internal(e), "could not save".into()))?;
    Ok(Json(AlertView {
        configured: true,
        channel: Some(body.channel),
        target_masked: Some(notify::mask(body.channel, &target)),
        scope: body.scope,
        min_level: body.min_level,
    }))
}

pub async fn delete_alerts(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<StatusCode, StatusCode> {
    notify::delete_alert(app.pg_writer(), uid(&user)?).await.map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn test_alerts(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    let cfg = notify::load_alert(app.pg_reader(), user_id)
        .await
        .map_err(|e| (internal(e), "could not load".into()))?
        .ok_or((StatusCode::NOT_FOUND, "no alert channel saved".to_string()))?;
    notify::send(cfg.channel, &cfg.target, "Agon risk desk: test alert. If you can read this, alerts reach you here.")
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(Json(serde_json::json!({"sent": true})))
}

// ---------------------------------------------------------------------------
// Reductions and options
// ---------------------------------------------------------------------------

pub async fn list_reductions(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<store::ReductionRow>>, StatusCode> {
    Ok(Json(store::reductions_for_user(app.pg_reader(), uid(&user)?, 100).await.map_err(internal)?))
}

#[derive(Debug, Serialize)]
pub struct OptionsView {
    pub levels: Vec<Level>,
    pub event_kinds: Vec<crate::agon::event::EventKind>,
    pub source_kinds: Vec<crate::agon::event::SourceKind>,
    pub alert_channels: Vec<Channel>,
}

pub async fn options() -> Json<OptionsView> {
    use crate::agon::event::{EventKind as K, SourceKind as S};
    Json(OptionsView {
        levels: vec![Level::Alert, Level::CutSize, Level::BlockEntries, Level::ReducePositions, Level::Flatten],
        event_kinds: vec![
            K::WithdrawalsHalted, K::DepositsHalted, K::ExchangeOutage, K::StablecoinDepeg, K::Exploit, K::Delisting,
            K::RegulatoryAction, K::InsolvencyRumor, K::TokenUnlock, K::GovernanceProposal, K::Other,
        ],
        source_kinds: vec![
            S::ExchangeApi, S::OrderBook, S::OnChain, S::ExchangeAnnouncement, S::StatusPage, S::Governance, S::NewsWire, S::Social,
        ],
        alert_channels: vec![Channel::Discord, Channel::Slack, Channel::Telegram],
    })
}

// ---------------------------------------------------------------------------
// Strategist
// ---------------------------------------------------------------------------

use crate::agon::strategist::{self, StrategistPrefs};

#[derive(Debug, Serialize)]
pub struct StrategistPrefsView {
    pub saved: StrategistPrefs,
    pub live_changes_enabled_by_operator: bool,
    pub record_passes: bool,
}

pub async fn get_strategist_prefs(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<StrategistPrefsView>, StatusCode> {
    let saved = strategist::load_prefs(app.pg_reader(), uid(&user)?).await.map_err(internal)?;
    let record_passes = strategist::scorecard(app.pg_reader()).await.map(|s| s.record_passes).unwrap_or(false);
    Ok(Json(StrategistPrefsView { saved, live_changes_enabled_by_operator: strategist::operator_allows_live(), record_passes }))
}

pub async fn put_strategist_prefs(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::Json(prefs): axum::Json<StrategistPrefs>,
) -> Result<Json<StrategistPrefsView>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    prefs.validate().map_err(|m| (StatusCode::UNPROCESSABLE_ENTITY, m.to_string()))?;
    strategist::save_prefs(app.pg_writer(), user_id, &prefs).await.map_err(|e| (internal(e), "could not save".into()))?;
    let record_passes = strategist::scorecard(app.pg_reader()).await.map(|s| s.record_passes).unwrap_or(false);
    Ok(Json(StrategistPrefsView { saved: prefs, live_changes_enabled_by_operator: strategist::operator_allows_live(), record_passes }))
}

pub async fn list_strategist_calls(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<strategist::StrategyCall>>, StatusCode> {
    Ok(Json(strategist::calls_for_user(app.pg_reader(), uid(&user)?, 100).await.map_err(internal)?))
}

async fn owned_call(app: &AppState, user: &UserInfo, id: Uuid) -> Result<(Uuid, strategist::StrategyCall, strategist::BotInfo), (StatusCode, String)> {
    let user_id = uid(user).map_err(|s| (s, "bad user id".into()))?;
    let call = strategist::get_call(app.pg_writer(), id)
        .await
        .map_err(|e| (internal(e), "could not load".into()))?
        .ok_or((StatusCode::NOT_FOUND, "no such suggestion".to_string()))?;
    if call.user_id != user_id {
        return Err((StatusCode::NOT_FOUND, "no such suggestion".into()));
    }
    let bot = strategist::load_bot(&app.cassandra, call.bot_id)
        .await
        .map_err(|e| (internal(e), "could not load bot".into()))?
        .filter(|b| b.user_id == user_id)
        .ok_or((StatusCode::NOT_FOUND, "bot not found".to_string()))?;
    Ok((user_id, call, bot))
}

/// The user accepts a suggestion: switch now. The user's choice, so no auto
/// guardrail applies, but the bot must still be running the strategy the
/// suggestion was made for.
pub async fn accept_strategist_call(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(id): axum::extract::Path<Uuid>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let (_, call, bot) = owned_call(&app, &user, id).await?;
    if call.status != "suggested" || call.decision != "switch" {
        return Err((StatusCode::CONFLICT, format!("this suggestion is {}", call.status)));
    }
    if bot.template() != call.from_template {
        return Err((StatusCode::CONFLICT, "the bot's strategy changed since this suggestion; wait for a new review".into()));
    }
    let prev = strategist::apply_switch(&app.cassandra, &app.bot_cache, &bot, &call.to_template)
        .await
        .map_err(|e| (internal(e), "could not switch".into()))?;
    strategist::set_status(app.pg_writer(), id, "accepted", Some(&prev), Some(chrono::Utc::now()), None)
        .await
        .map_err(|e| (internal(e), "switched, but could not record it".into()))?;
    Ok(Json(serde_json::json!({"status": "accepted", "to": call.to_template})))
}

pub async fn reject_strategist_call(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(id): axum::extract::Path<Uuid>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let (_, call, _) = owned_call(&app, &user, id).await?;
    if call.status != "suggested" {
        return Err((StatusCode::CONFLICT, format!("this suggestion is {}", call.status)));
    }
    strategist::set_status(app.pg_writer(), id, "rejected", None, None, None).await.map_err(|e| (internal(e), "could not save".into()))?;
    Ok(Json(serde_json::json!({"status": "rejected"})))
}

/// Undo an applied or accepted switch: the previous config goes back.
pub async fn revert_strategist_call(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(id): axum::extract::Path<Uuid>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let (_, call, bot) = owned_call(&app, &user, id).await?;
    if !matches!(call.status.as_str(), "applied" | "accepted") {
        return Err((StatusCode::CONFLICT, format!("this switch is {}", call.status)));
    }
    let prev = call.prev_config.clone().ok_or((StatusCode::CONFLICT, "no previous config stored".to_string()))?;
    if bot.template().as_deref() != Some(call.to_template.as_str()) {
        return Err((StatusCode::CONFLICT, "the bot's strategy changed again since this switch".into()));
    }
    strategist::revert(&app.cassandra, &app.bot_cache, &bot, &prev).await.map_err(|e| (internal(e), "could not revert".into()))?;
    strategist::set_status(app.pg_writer(), id, "reverted", None, None, None).await.map_err(|e| (internal(e), "reverted, but could not record it".into()))?;
    Ok(Json(serde_json::json!({"status": "reverted"})))
}

pub async fn strategist_scorecard(State(app): State<AppState>, Extension(_user): Extension<UserInfo>) -> Result<Json<strategist::StrategistScorecard>, StatusCode> {
    Ok(Json(strategist::scorecard(app.pg_reader()).await.map_err(internal)?))
}

#[derive(Debug, Serialize)]
pub struct CatalogEntry {
    pub id: &'static str,
    pub name: &'static str,
    pub family: &'static str,
    pub best_when: &'static str,
    pub avoid_when: &'static str,
    pub validation: &'static str,
}

pub async fn strategist_catalog() -> Json<Vec<CatalogEntry>> {
    Json(
        crate::strategy_library::catalog()
            .into_iter()
            // Hidden templates are not offered to users or the AI strategist.
            .filter(|t| crate::strategy_library::publicly_validated(t.id))
            .map(|t| CatalogEntry { id: t.id, name: t.name, family: t.family, best_when: t.best_when, avoid_when: t.avoid_when, validation: t.validation })
            .collect(),
    )
}

// ---------------------------------------------------------------------------
// AI buy decisions (entry check + AI trader)
// ---------------------------------------------------------------------------

use crate::agon::trader::{self, TraderPrefs};

#[derive(Debug, Serialize)]
pub struct TraderView {
    pub saved: TraderPrefs,
    pub scorecard: trader::TraderScorecard,
    /// Bots currently run by the AI trader.
    pub ai_bots: Vec<Uuid>,
}

async fn trader_view(app: &AppState, user_id: Uuid, saved: TraderPrefs) -> Result<TraderView, StatusCode> {
    let ai_bots = sqlx::query("SELECT bot_id FROM agon_trader_bots WHERE user_id = $1 AND active")
        .bind(user_id)
        .fetch_all(app.pg_reader())
        .await
        .map_err(internal)?
        .into_iter()
        .map(|r| sqlx::Row::get::<Uuid, _>(&r, "bot_id"))
        .collect();
    Ok(TraderView { saved, scorecard: trader::scorecard(app.pg_reader()).await.map_err(internal)?, ai_bots })
}

pub async fn get_trader(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<TraderView>, StatusCode> {
    let user_id = uid(&user)?;
    let saved = trader::load_prefs(app.pg_reader(), user_id).await.map_err(internal)?;
    Ok(Json(trader_view(&app, user_id, saved).await?))
}

pub async fn put_trader(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::Json(prefs): axum::Json<TraderPrefs>,
) -> Result<Json<TraderView>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    prefs.validate().map_err(|m| (StatusCode::UNPROCESSABLE_ENTITY, m.to_string()))?;
    trader::save_prefs(app.pg_writer(), user_id, &prefs).await.map_err(|e| (internal(e), "could not save".into()))?;
    trader_view(&app, user_id, prefs).await.map(Json).map_err(|s| (s, "could not load".into()))
}

/// Put a bot under the AI trader. Spot bots only; live-money bots only once
/// the AI trader mode is unlocked for this user.
pub async fn enable_ai_trader(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(bot_id): axum::extract::Path<Uuid>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    let bot = strategist::load_bot(&app.cassandra, bot_id)
        .await
        .map_err(|e| (internal(e), "could not load bot".into()))?
        .filter(|b| b.user_id == user_id)
        .ok_or((StatusCode::NOT_FOUND, "bot not found".to_string()))?;
    if !crate::trading::execution::is_long_only_spot(&bot.broker, None) {
        return Err((StatusCode::UNPROCESSABLE_ENTITY, "the AI trader runs spot bots only (it holds the coin or cash, no shorts or leverage)".into()));
    }
    if trader::is_ai_bot(bot.indicator_config.as_deref()) {
        return Err((StatusCode::CONFLICT, "this bot is already run by the AI trader".into()));
    }
    if !bot.simulation {
        let prefs = trader::load_prefs(app.pg_reader(), user_id).await.map_err(|e| (internal(e), "could not load".into()))?;
        let passes = crate::agon::value::verdict(app.pg_reader(), crate::agon::value::Mode::AiTrader).await
            == crate::agon::value::Verdict::AddsValue;
        if !trader::live_unlocked(&prefs, passes) {
            return Err((
                StatusCode::CONFLICT,
                "live-money bots can use the AI trader only after its paper record passes, the platform enables it, and you allow live use; use a paper bot for now".into(),
            ));
        }
    }
    trader::enable_bot(app.pg_writer(), &app.cassandra, &app.bot_cache, &bot)
        .await
        .map_err(|e| (internal(e), "could not switch the bot".into()))?;
    Ok(Json(serde_json::json!({"status": "ai_trader_on"})))
}

pub async fn disable_ai_trader(
    State(app): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(bot_id): axum::extract::Path<Uuid>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let user_id = uid(&user).map_err(|s| (s, "bad user id".into()))?;
    let bot = strategist::load_bot(&app.cassandra, bot_id)
        .await
        .map_err(|e| (internal(e), "could not load bot".into()))?
        .filter(|b| b.user_id == user_id)
        .ok_or((StatusCode::NOT_FOUND, "bot not found".to_string()))?;
    trader::disable_bot(app.pg_writer(), &app.cassandra, &app.bot_cache, &bot)
        .await
        .map_err(|e| (StatusCode::CONFLICT, e.to_string()))?;
    Ok(Json(serde_json::json!({"status": "ai_trader_off"})))
}

#[derive(Debug, Serialize)]
pub struct TraderLogRow {
    pub kind: String,
    pub bot_id: Uuid,
    pub symbol: String,
    pub what: String,
    pub applied: bool,
    pub rationale: String,
    pub created_at: chrono::DateTime<Utc>,
    pub verdict: Option<String>,
    pub effect: Option<Decimal>,
}

/// Recent entry checks and AI trader decisions for the caller's bots.
pub async fn trader_log(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<Vec<TraderLogRow>>, StatusCode> {
    use sqlx::Row;
    let user_id = uid(&user)?;
    let pool = app.pg_reader();
    let mut out: Vec<TraderLogRow> = sqlx::query(
        "SELECT bot_id, symbol, side, decision, applied, rationale, created_at, verdict, effect_24h FROM agon_entry_checks          WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await
    .map_err(internal)?
    .into_iter()
    .map(|r| TraderLogRow {
        kind: "entry_check".into(),
        bot_id: r.get("bot_id"),
        symbol: r.get("symbol"),
        what: format!("{} entry: {}", r.get::<String, _>("side"), r.get::<String, _>("decision")),
        applied: r.get("applied"),
        rationale: r.get("rationale"),
        created_at: r.get("created_at"),
        verdict: r.get("verdict"),
        effect: r.get("effect_24h"),
    })
    .collect();
    out.extend(
        sqlx::query(
            "SELECT bot_id, symbol, prev_weight, target_weight, mode, rationale, change_mind, created_at, verdict, value_24h              FROM agon_trader_decisions WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50",
        )
        .bind(user_id)
        .fetch_all(pool)
        .await
        .map_err(internal)?
        .into_iter()
        .map(|r| TraderLogRow {
            kind: "ai_trader".into(),
            bot_id: r.get("bot_id"),
            symbol: r.get("symbol"),
            what: format!(
                "hold {:.0}% → {:.0}% ({})",
                r.get::<f64, _>("prev_weight") * 100.0,
                r.get::<f64, _>("target_weight") * 100.0,
                r.get::<String, _>("mode")
            ),
            applied: r.get::<String, _>("mode") != "shadow",
            rationale: format!("{} Would change its mind if: {}", r.get::<String, _>("rationale"), r.get::<String, _>("change_mind")),
            created_at: r.get("created_at"),
            verdict: r.get("verdict"),
            effect: r.get("value_24h"),
        }),
    );
    out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    out.truncate(60);
    Ok(Json(out))
}

// ---------------------------------------------------------------------------
// Value: is the AI adding value? (AI vs twins, after fees and AI cost)
// ---------------------------------------------------------------------------

use crate::agon::value;

pub async fn value_bots(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<Vec<value::BotReport>>, StatusCode> {
    Ok(Json(value::reports_for_user(app.pg_reader(), uid(&user)?).await.map_err(internal)?))
}

#[derive(Debug, Serialize)]
pub struct EntryCheckBotValue {
    pub bot_id: Uuid,
    pub symbol: String,
    pub checks: i64,
    pub changed: i64,
    pub graded: i64,
    pub helped: i64,
    pub hurt: i64,
    /// Sum of graded effects, in percent of the affected entries.
    pub net_effect_pct: f64,
    pub ai_cost_usd: f64,
}

#[derive(Debug, Serialize)]
pub struct ValueSummary {
    pub rules_version: &'static str,
    pub modes: Vec<value::ModeStatus>,
    pub entry_check_by_bot: Vec<EntryCheckBotValue>,
}

pub async fn value_summary(State(app): State<AppState>, Extension(user): Extension<UserInfo>) -> Result<Json<ValueSummary>, StatusCode> {
    use rust_decimal::prelude::ToPrimitive;
    use sqlx::Row;
    let user_id = uid(&user)?;
    let pool = app.pg_reader();
    let rows = sqlx::query(
        "SELECT c.bot_id, MAX(c.symbol) AS symbol, COUNT(*) AS checks, \
                COUNT(*) FILTER (WHERE c.decision <> 'full') AS changed, \
                COUNT(c.effect_trade) AS graded, \
                COUNT(*) FILTER (WHERE c.verdict = 'helped') AS helped, \
                COUNT(*) FILTER (WHERE c.verdict = 'hurt') AS hurt, \
                COALESCE(SUM(c.effect_trade), 0) AS net, \
                COALESCE((SELECT SUM(cost_usd) FROM agon_bot_ai_costs k WHERE k.bot_id = c.bot_id AND k.feature = 'entry_check'), 0) AS cost \
         FROM agon_entry_checks c WHERE c.user_id = $1 GROUP BY c.bot_id",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let entry_check_by_bot = rows
        .into_iter()
        .map(|r| EntryCheckBotValue {
            bot_id: r.get("bot_id"),
            symbol: r.get("symbol"),
            checks: r.get("checks"),
            changed: r.get("changed"),
            graded: r.get("graded"),
            helped: r.get("helped"),
            hurt: r.get("hurt"),
            net_effect_pct: r.get::<Decimal, _>("net").to_f64().unwrap_or(0.0) * 100.0,
            ai_cost_usd: r.get::<Decimal, _>("cost").to_f64().unwrap_or(0.0),
        })
        .collect();
    Ok(Json(ValueSummary {
        rules_version: value::RULES_VERSION,
        modes: value::statuses(pool).await.map_err(internal)?,
        entry_check_by_bot,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn prefs_validation() {
        assert!(validate(&AgonRiskPrefs::default()).is_ok());
        assert!(validate(&AgonRiskPrefs { size_mult: dec!(0), ..Default::default() }).is_err());
        assert!(validate(&AgonRiskPrefs { reduce_fraction: dec!(1.5), ..Default::default() }).is_err());
        assert!(validate(&AgonRiskPrefs { default_ttl_minutes: 5, ..Default::default() }).is_err());
    }
}
