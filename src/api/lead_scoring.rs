use axum::{
    extract::{Extension, Query, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use chrono::Utc;
use scylla::{statement::Consistency, value::CqlTimestamp, DeserializeRow};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use tracing::warn;
use uuid::Uuid;

use crate::{
    api::AppState,
    security::auth::{UserInfo, UserTier},
};

#[derive(Debug, Deserialize)]
pub struct RecordLeadEventRequest {
    pub event_type: String,
    pub user_id: Option<Uuid>,
    pub email: Option<String>,
    pub source: Option<String>,
    pub metadata: Option<Value>,
}

#[derive(Debug, Deserialize)]
pub struct ListHotLeadsQuery {
    pub bucket: Option<String>,
    pub limit: Option<usize>,
    pub include_email_only: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct LeadScoreResponse {
    pub user_id: String,
    pub email: Option<String>,
    pub tier: String,
    pub is_free_tier: bool,
    pub lead_score: i32,
    pub lead_bucket: String,
    pub last_activity_at: Option<i64>,
    pub updated_at: i64,
    pub counters: Value,
}

#[derive(Debug, Serialize)]
pub struct HotLeadUser {
    pub user_id: String,
    pub email: Option<String>,
    pub tier: String,
    pub lead_score: i32,
    pub lead_bucket: String,
    pub last_activity_at: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct HotLeadEmail {
    pub email: String,
    pub lead_score: i32,
    pub lead_bucket: String,
    pub last_activity_at: Option<i64>,
    pub newsletter_subscribed: bool,
    pub free_trial_started: bool,
    pub business_requests: i32,
}

#[derive(Debug, DeserializeRow)]
struct LeadUserProfileRow {
    user_id: Uuid,
    email: Option<String>,
    tier: Option<String>,
    newsletter_subscribed: Option<bool>,
    account_created_at: Option<CqlTimestamp>,
    first_login_at: Option<CqlTimestamp>,
    last_login_at: Option<CqlTimestamp>,
    login_count: Option<i32>,
    free_tier_enrolled: Option<bool>,
    free_trial_started: Option<bool>,
    free_trial_started_at: Option<CqlTimestamp>,
    pricing_page_views: Option<i32>,
    business_requests: Option<i32>,
    bots_created: Option<i32>,
    backtests_created: Option<i32>,
    monte_carlo_runs: Option<i32>,
    limit_orders_created: Option<i32>,
    dca_strategies_created: Option<i32>,
    copy_trading_configs_created: Option<i32>,
    sniper_configs_created: Option<i32>,
    trades_executed: Option<i32>,
    api_actions_30d: Option<i32>,
    last_activity_at: Option<CqlTimestamp>,
    lead_score: Option<i32>,
    lead_bucket: Option<String>,
    updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, DeserializeRow)]
struct LeadUserScoreIndexRow {
    user_id: Uuid,
    email: Option<String>,
    tier: Option<String>,
    lead_score: i32,
    lead_bucket: String,
    last_activity_at: Option<CqlTimestamp>,
}

#[derive(Debug, DeserializeRow)]
struct LeadEmailMetricsRow {
    email: String,
    newsletter_subscribed: Option<bool>,
    newsletter_subscribed_at: Option<CqlTimestamp>,
    free_trial_started: Option<bool>,
    free_trial_started_at: Option<CqlTimestamp>,
    pricing_page_views: Option<i32>,
    business_requests: Option<i32>,
    last_activity_at: Option<CqlTimestamp>,
    lead_score: Option<i32>,
    lead_bucket: Option<String>,
    updated_at: Option<CqlTimestamp>,
}

#[derive(Debug, DeserializeRow)]
struct LeadEmailScoreIndexRow {
    email: String,
    lead_score: i32,
    lead_bucket: String,
    last_activity_at: Option<CqlTimestamp>,
    newsletter_subscribed: Option<bool>,
    free_trial_started: Option<bool>,
    business_requests: Option<i32>,
}

pub async fn record_lead_event(
    State(app_state): State<AppState>,
    JsonBody(request): JsonBody<RecordLeadEventRequest>,
) -> Result<Json<Value>, StatusCode> {
    let normalized_event =
        normalize_event_name(&request.event_type).ok_or(StatusCode::BAD_REQUEST)?;

    if request.user_id.is_none()
        && request
            .email
            .as_deref()
            .unwrap_or_default()
            .trim()
            .is_empty()
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    if request.user_id.is_some() {
        return Err(StatusCode::FORBIDDEN);
    }

    let email = normalize_email_opt(request.email).ok_or(StatusCode::BAD_REQUEST)?;
    let profile = apply_email_event(
        &app_state,
        email.clone(),
        normalized_event,
        request.source,
        request.metadata,
    )
    .await?;

    Ok(Json(json!({
        "success": true,
        "scope": "email",
        "email": email,
        "lead_score": profile.lead_score,
        "lead_bucket": profile.lead_bucket
    })))
}

pub async fn get_my_lead_score(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<LeadScoreResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;

    let tier = user_tier_to_label(&user.tier).to_string();
    let refreshed = apply_user_event(
        &app_state,
        user_id,
        None,
        tier,
        "usage_snapshot",
        Some("self_check".to_string()),
        None,
    )
    .await?;

    Ok(Json(to_lead_score_response(refreshed)))
}

pub async fn list_hot_leads(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(query): Query<ListHotLeadsQuery>,
) -> Result<Json<Value>, StatusCode> {
    if !is_sales_operator(&user.tier) {
        return Err(StatusCode::FORBIDDEN);
    }

    let limit = query.limit.unwrap_or(50).clamp(1, 200) as i32;
    let bucket = query
        .bucket
        .clone()
        .unwrap_or_else(|| "hot".to_string())
        .to_lowercase();

    let user_rows: Vec<LeadUserScoreIndexRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id, email, tier, lead_score, lead_bucket, last_activity_at FROM lead_user_scores_by_bucket WHERE lead_bucket = ? LIMIT ?",
            (bucket.clone(), limit),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let users: Vec<HotLeadUser> = user_rows
        .into_iter()
        .map(|row| HotLeadUser {
            user_id: row.user_id.to_string(),
            email: row.email,
            tier: row.tier.unwrap_or_else(|| "free".to_string()),
            lead_score: row.lead_score,
            lead_bucket: row.lead_bucket,
            last_activity_at: row.last_activity_at.map(|t| t.0),
        })
        .collect();

    let include_email_only = query.include_email_only.unwrap_or(true);
    if !include_email_only {
        return Ok(Json(json!({
            "bucket": bucket,
            "users": users
        })));
    }

    let email_rows: Vec<LeadEmailScoreIndexRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT email, lead_score, lead_bucket, last_activity_at, newsletter_subscribed, free_trial_started, business_requests FROM lead_email_scores_by_bucket WHERE lead_bucket = ? LIMIT ?",
            (bucket.clone(), limit),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let emails: Vec<HotLeadEmail> = email_rows
        .into_iter()
        .map(|row| HotLeadEmail {
            email: row.email,
            lead_score: row.lead_score,
            lead_bucket: row.lead_bucket,
            last_activity_at: row.last_activity_at.map(|t| t.0),
            newsletter_subscribed: row.newsletter_subscribed.unwrap_or(false),
            free_trial_started: row.free_trial_started.unwrap_or(false),
            business_requests: row.business_requests.unwrap_or(0),
        })
        .collect();

    Ok(Json(json!({
        "bucket": bucket,
        "users": users,
        "emails": emails
    })))
}

pub async fn track_user_event_best_effort(
    app_state: &AppState,
    user_id: Uuid,
    email: Option<String>,
    tier: Option<String>,
    event_type: &str,
) {
    let normalized = normalize_event_name(event_type).unwrap_or("custom_engagement");
    let tier_value = match tier {
        Some(v) => v,
        None => match fetch_user_identity(app_state, user_id).await {
            Ok(Some((maybe_tier, _))) => maybe_tier.unwrap_or_else(|| "free".to_string()),
            _ => "free".to_string(),
        },
    };

    if let Err(err) = apply_user_event(
        app_state,
        user_id,
        email.and_then(normalize_email_str),
        tier_value,
        normalized,
        Some("system_hook".to_string()),
        None,
    )
    .await
    {
        warn!("failed to track user lead event {event_type}: {err}");
    }
}

pub async fn track_email_event_best_effort(app_state: &AppState, email: String, event_type: &str) {
    let normalized = normalize_event_name(event_type).unwrap_or("custom_engagement");
    if let Err(err) = apply_email_event(
        app_state,
        email,
        normalized,
        Some("system_hook".to_string()),
        None,
    )
    .await
    {
        warn!("failed to track email lead event {event_type}: {err}");
    }
}

#[derive(Clone)]
struct LeadUserProfile {
    user_id: Uuid,
    email: Option<String>,
    tier: String,
    newsletter_subscribed: bool,
    account_created_at: Option<i64>,
    first_login_at: Option<i64>,
    last_login_at: Option<i64>,
    login_count: i32,
    free_tier_enrolled: bool,
    free_trial_started: bool,
    free_trial_started_at: Option<i64>,
    pricing_page_views: i32,
    business_requests: i32,
    bots_created: i32,
    backtests_created: i32,
    monte_carlo_runs: i32,
    limit_orders_created: i32,
    dca_strategies_created: i32,
    copy_trading_configs_created: i32,
    sniper_configs_created: i32,
    trades_executed: i32,
    api_actions_30d: i32,
    last_activity_at: Option<i64>,
    lead_score: i32,
    lead_bucket: String,
    updated_at: i64,
}

#[derive(scylla::SerializeRow)]
struct InsertLeadUserMetricsParams {
    user_id: Uuid,
    email: Option<String>,
    tier: String,
    newsletter_subscribed: bool,
    account_created_at: Option<CqlTimestamp>,
    first_login_at: Option<CqlTimestamp>,
    last_login_at: Option<CqlTimestamp>,
    login_count: i32,
    free_tier_enrolled: bool,
    free_trial_started: bool,
    free_trial_started_at: Option<CqlTimestamp>,
    pricing_page_views: i32,
    business_requests: i32,
    bots_created: i32,
    backtests_created: i32,
    monte_carlo_runs: i32,
    limit_orders_created: i32,
    dca_strategies_created: i32,
    copy_trading_configs_created: i32,
    sniper_configs_created: i32,
    trades_executed: i32,
    api_actions_30d: i32,
    last_activity_at: Option<CqlTimestamp>,
    lead_score: i32,
    lead_bucket: String,
    updated_at: CqlTimestamp,
}

#[derive(Clone)]
struct LeadEmailProfile {
    email: String,
    newsletter_subscribed: bool,
    newsletter_subscribed_at: Option<i64>,
    free_trial_started: bool,
    free_trial_started_at: Option<i64>,
    pricing_page_views: i32,
    business_requests: i32,
    last_activity_at: Option<i64>,
    lead_score: i32,
    lead_bucket: String,
    updated_at: i64,
}

async fn fetch_user_identity(
    app_state: &AppState,
    user_id: Uuid,
) -> Result<Option<(Option<String>, Option<String>)>, StatusCode> {
    let row = sqlx::query(
        r#"
        SELECT
            CASE tier
                WHEN 1 THEN 'basic'
                WHEN 2 THEN 'pro'
                WHEN 3 THEN 'advanced'
                WHEN 4 THEN 'vip'
                WHEN 5 THEN 'enterprise'
                ELSE 'free'
            END AS tier,
            email
        FROM users
        WHERE id = $1
        "#,
    )
    .bind(user_id)
    .fetch_optional(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(row.map(|r| {
        (
            r.try_get::<Option<String>, _>("tier").unwrap_or(None),
            r.try_get::<Option<String>, _>("email").unwrap_or(None),
        )
    }))
}

async fn apply_user_event(
    app_state: &AppState,
    user_id: Uuid,
    email: Option<String>,
    tier: String,
    event_type: &str,
    source: Option<String>,
    metadata: Option<Value>,
) -> Result<LeadUserProfile, StatusCode> {
    let now = Utc::now().timestamp_millis();
    let old_profile = load_user_profile(app_state, user_id).await?;

    let mut profile = old_profile.clone().unwrap_or(LeadUserProfile {
        user_id,
        email: None,
        tier: tier.clone(),
        newsletter_subscribed: false,
        account_created_at: None,
        first_login_at: None,
        last_login_at: None,
        login_count: 0,
        free_tier_enrolled: false,
        free_trial_started: false,
        free_trial_started_at: None,
        pricing_page_views: 0,
        business_requests: 0,
        bots_created: 0,
        backtests_created: 0,
        monte_carlo_runs: 0,
        limit_orders_created: 0,
        dca_strategies_created: 0,
        copy_trading_configs_created: 0,
        sniper_configs_created: 0,
        trades_executed: 0,
        api_actions_30d: 0,
        last_activity_at: None,
        lead_score: 0,
        lead_bucket: "cold".to_string(),
        updated_at: now,
    });

    if let Some(new_email) = email {
        profile.email = Some(new_email);
    }

    profile.tier = tier.to_lowercase();
    profile.api_actions_30d = sum_api_actions_last_30d(app_state, user_id).await?;

    match event_type {
        "newsletter_subscribed" => {
            profile.newsletter_subscribed = true;
        }
        "account_created" => {
            profile.account_created_at = profile.account_created_at.or(Some(now));
            profile.free_tier_enrolled = profile.tier == "free";
        }
        "login" => {
            profile.first_login_at = profile.first_login_at.or(Some(now));
            profile.last_login_at = Some(now);
            profile.login_count = profile.login_count.saturating_add(1);
        }
        "free_tier_enrolled" => {
            profile.free_tier_enrolled = true;
        }
        "free_trial_started" => {
            profile.free_trial_started = true;
            profile.free_trial_started_at = profile.free_trial_started_at.or(Some(now));
        }
        "pricing_page_viewed" => {
            profile.pricing_page_views = profile.pricing_page_views.saturating_add(1);
        }
        "business_request_submitted" => {
            profile.business_requests = profile.business_requests.saturating_add(1);
        }
        "bot_created" => {
            profile.bots_created = profile.bots_created.saturating_add(1);
        }
        "backtest_created" => {
            profile.backtests_created = profile.backtests_created.saturating_add(1);
        }
        "monte_carlo_created" => {
            profile.monte_carlo_runs = profile.monte_carlo_runs.saturating_add(1);
        }
        "limit_order_created" => {
            profile.limit_orders_created = profile.limit_orders_created.saturating_add(1);
        }
        "dca_created" => {
            profile.dca_strategies_created = profile.dca_strategies_created.saturating_add(1);
        }
        "copy_trading_created" => {
            profile.copy_trading_configs_created =
                profile.copy_trading_configs_created.saturating_add(1);
        }
        "sniper_created" => {
            profile.sniper_configs_created = profile.sniper_configs_created.saturating_add(1);
        }
        "trade_executed" => {
            profile.trades_executed = profile.trades_executed.saturating_add(1);
        }
        "subscription_upgraded" => {
            if profile.tier == "free" {
                profile.tier = "basic".to_string();
            }
        }
        "usage_snapshot" | "custom_engagement" => {}
        _ => {}
    }

    profile.last_activity_at = Some(now);
    profile.updated_at = now;

    let is_free_tier = profile.tier == "free";
    profile.lead_score = compute_user_score(&profile, is_free_tier);
    profile.lead_bucket = to_bucket(profile.lead_score, is_free_tier);

    let old_score = old_profile.as_ref().map(|p| p.lead_score);
    let old_bucket = old_profile.as_ref().map(|p| p.lead_bucket.clone());

    let params = InsertLeadUserMetricsParams {
        user_id: profile.user_id,
        email: profile.email.clone(),
        tier: profile.tier.clone(),
        newsletter_subscribed: profile.newsletter_subscribed,
        account_created_at: profile.account_created_at.map(CqlTimestamp),
        first_login_at: profile.first_login_at.map(CqlTimestamp),
        last_login_at: profile.last_login_at.map(CqlTimestamp),
        login_count: profile.login_count,
        free_tier_enrolled: profile.free_tier_enrolled,
        free_trial_started: profile.free_trial_started,
        free_trial_started_at: profile.free_trial_started_at.map(CqlTimestamp),
        pricing_page_views: profile.pricing_page_views,
        business_requests: profile.business_requests,
        bots_created: profile.bots_created,
        backtests_created: profile.backtests_created,
        monte_carlo_runs: profile.monte_carlo_runs,
        limit_orders_created: profile.limit_orders_created,
        dca_strategies_created: profile.dca_strategies_created,
        copy_trading_configs_created: profile.copy_trading_configs_created,
        sniper_configs_created: profile.sniper_configs_created,
        trades_executed: profile.trades_executed,
        api_actions_30d: profile.api_actions_30d,
        last_activity_at: profile.last_activity_at.map(CqlTimestamp),
        lead_score: profile.lead_score,
        lead_bucket: profile.lead_bucket.clone(),
        updated_at: CqlTimestamp(profile.updated_at),
    };

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO lead_user_metrics (user_id, email, tier, newsletter_subscribed, account_created_at, first_login_at, last_login_at, login_count, free_tier_enrolled, free_trial_started, free_trial_started_at, pricing_page_views, business_requests, bots_created, backtests_created, monte_carlo_runs, limit_orders_created, dca_strategies_created, copy_trading_configs_created, sniper_configs_created, trades_executed, api_actions_30d, last_activity_at, lead_score, lead_bucket, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params,
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO lead_user_scores_by_bucket (lead_bucket, lead_score, user_id, email, tier, last_activity_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                profile.lead_bucket.clone(),
                profile.lead_score,
                profile.user_id,
                profile.email.clone(),
                profile.tier.clone(),
                profile.last_activity_at.map(CqlTimestamp),
                CqlTimestamp(profile.updated_at),
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let (Some(prev_bucket), Some(prev_score)) = (old_bucket, old_score) {
        if prev_bucket != profile.lead_bucket || prev_score != profile.lead_score {
            let _ = app_state
                .cassandra
                .execute_void(
                    "DELETE FROM lead_user_scores_by_bucket WHERE lead_bucket = ? AND lead_score = ? AND user_id = ?",
                    (prev_bucket, prev_score, profile.user_id),
                    Consistency::One,
                )
                .await;
        }
    }

    log_lead_user_event(app_state, user_id, event_type, source, metadata, now).await?;

    Ok(profile)
}

async fn apply_email_event(
    app_state: &AppState,
    email: String,
    event_type: &str,
    source: Option<String>,
    metadata: Option<Value>,
) -> Result<LeadEmailProfile, StatusCode> {
    let now = Utc::now().timestamp_millis();

    let old_profile = load_email_profile(app_state, email.clone()).await?;
    let mut profile = old_profile.clone().unwrap_or(LeadEmailProfile {
        email: email.clone(),
        newsletter_subscribed: false,
        newsletter_subscribed_at: None,
        free_trial_started: false,
        free_trial_started_at: None,
        pricing_page_views: 0,
        business_requests: 0,
        last_activity_at: None,
        lead_score: 0,
        lead_bucket: "cold".to_string(),
        updated_at: now,
    });

    match event_type {
        "newsletter_subscribed" => {
            profile.newsletter_subscribed = true;
            profile.newsletter_subscribed_at = profile.newsletter_subscribed_at.or(Some(now));
        }
        "free_tier_enrolled" => {
            profile.newsletter_subscribed = true;
            profile.newsletter_subscribed_at = profile.newsletter_subscribed_at.or(Some(now));
            profile.pricing_page_views = profile.pricing_page_views.saturating_add(1);
        }
        "free_trial_started" => {
            profile.free_trial_started = true;
            profile.free_trial_started_at = profile.free_trial_started_at.or(Some(now));
        }
        "pricing_page_viewed" => {
            profile.pricing_page_views = profile.pricing_page_views.saturating_add(1);
        }
        "business_request_submitted" => {
            profile.business_requests = profile.business_requests.saturating_add(1);
        }
        _ => {}
    }

    profile.last_activity_at = Some(now);
    profile.updated_at = now;
    profile.lead_score = compute_email_score(&profile);
    profile.lead_bucket = to_bucket(profile.lead_score, true);

    let old_score = old_profile.as_ref().map(|p| p.lead_score);
    let old_bucket = old_profile.as_ref().map(|p| p.lead_bucket.clone());

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO lead_email_metrics (email, newsletter_subscribed, newsletter_subscribed_at, free_trial_started, free_trial_started_at, pricing_page_views, business_requests, last_activity_at, lead_score, lead_bucket, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                profile.email.clone(),
                profile.newsletter_subscribed,
                profile.newsletter_subscribed_at.map(CqlTimestamp),
                profile.free_trial_started,
                profile.free_trial_started_at.map(CqlTimestamp),
                profile.pricing_page_views,
                profile.business_requests,
                profile.last_activity_at.map(CqlTimestamp),
                profile.lead_score,
                profile.lead_bucket.clone(),
                CqlTimestamp(profile.updated_at),
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO lead_email_scores_by_bucket (lead_bucket, lead_score, email, last_activity_at, newsletter_subscribed, free_trial_started, business_requests, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                profile.lead_bucket.clone(),
                profile.lead_score,
                profile.email.clone(),
                profile.last_activity_at.map(CqlTimestamp),
                profile.newsletter_subscribed,
                profile.free_trial_started,
                profile.business_requests,
                CqlTimestamp(profile.updated_at),
            ),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let (Some(prev_bucket), Some(prev_score)) = (old_bucket, old_score) {
        if prev_bucket != profile.lead_bucket || prev_score != profile.lead_score {
            let _ = app_state
                .cassandra
                .execute_void(
                    "DELETE FROM lead_email_scores_by_bucket WHERE lead_bucket = ? AND lead_score = ? AND email = ?",
                    (prev_bucket, prev_score, profile.email.clone()),
                    Consistency::One,
                )
                .await;
        }
    }

    log_lead_email_event(
        app_state,
        profile.email.clone(),
        event_type,
        source,
        metadata,
        now,
    )
    .await?;

    Ok(profile)
}

async fn load_user_profile(
    app_state: &AppState,
    user_id: Uuid,
) -> Result<Option<LeadUserProfile>, StatusCode> {
    let rows: Vec<LeadUserProfileRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT user_id, email, tier, newsletter_subscribed, account_created_at, first_login_at, last_login_at, login_count, free_tier_enrolled, free_trial_started, free_trial_started_at, pricing_page_views, business_requests, bots_created, backtests_created, monte_carlo_runs, limit_orders_created, dca_strategies_created, copy_trading_configs_created, sniper_configs_created, trades_executed, api_actions_30d, last_activity_at, lead_score, lead_bucket, updated_at FROM lead_user_metrics WHERE user_id = ?",
            (user_id,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(rows.into_iter().next().map(|row| LeadUserProfile {
        user_id: row.user_id,
        email: row.email,
        tier: row.tier.unwrap_or_else(|| "free".to_string()),
        newsletter_subscribed: row.newsletter_subscribed.unwrap_or(false),
        account_created_at: row.account_created_at.map(|t| t.0),
        first_login_at: row.first_login_at.map(|t| t.0),
        last_login_at: row.last_login_at.map(|t| t.0),
        login_count: row.login_count.unwrap_or(0),
        free_tier_enrolled: row.free_tier_enrolled.unwrap_or(false),
        free_trial_started: row.free_trial_started.unwrap_or(false),
        free_trial_started_at: row.free_trial_started_at.map(|t| t.0),
        pricing_page_views: row.pricing_page_views.unwrap_or(0),
        business_requests: row.business_requests.unwrap_or(0),
        bots_created: row.bots_created.unwrap_or(0),
        backtests_created: row.backtests_created.unwrap_or(0),
        monte_carlo_runs: row.monte_carlo_runs.unwrap_or(0),
        limit_orders_created: row.limit_orders_created.unwrap_or(0),
        dca_strategies_created: row.dca_strategies_created.unwrap_or(0),
        copy_trading_configs_created: row.copy_trading_configs_created.unwrap_or(0),
        sniper_configs_created: row.sniper_configs_created.unwrap_or(0),
        trades_executed: row.trades_executed.unwrap_or(0),
        api_actions_30d: row.api_actions_30d.unwrap_or(0),
        last_activity_at: row.last_activity_at.map(|t| t.0),
        lead_score: row.lead_score.unwrap_or(0),
        lead_bucket: row.lead_bucket.unwrap_or_else(|| "cold".to_string()),
        updated_at: row
            .updated_at
            .map(|t| t.0)
            .unwrap_or_else(|| Utc::now().timestamp_millis()),
    }))
}

async fn load_email_profile(
    app_state: &AppState,
    email: String,
) -> Result<Option<LeadEmailProfile>, StatusCode> {
    let rows: Vec<LeadEmailMetricsRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT email, newsletter_subscribed, newsletter_subscribed_at, free_trial_started, free_trial_started_at, pricing_page_views, business_requests, last_activity_at, lead_score, lead_bucket, updated_at FROM lead_email_metrics WHERE email = ?",
            (email,),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(rows.into_iter().next().map(|row| LeadEmailProfile {
        email: row.email,
        newsletter_subscribed: row.newsletter_subscribed.unwrap_or(false),
        newsletter_subscribed_at: row.newsletter_subscribed_at.map(|t| t.0),
        free_trial_started: row.free_trial_started.unwrap_or(false),
        free_trial_started_at: row.free_trial_started_at.map(|t| t.0),
        pricing_page_views: row.pricing_page_views.unwrap_or(0),
        business_requests: row.business_requests.unwrap_or(0),
        last_activity_at: row.last_activity_at.map(|t| t.0),
        lead_score: row.lead_score.unwrap_or(0),
        lead_bucket: row.lead_bucket.unwrap_or_else(|| "cold".to_string()),
        updated_at: row
            .updated_at
            .map(|t| t.0)
            .unwrap_or_else(|| Utc::now().timestamp_millis()),
    }))
}

async fn sum_api_actions_last_30d(app_state: &AppState, user_id: Uuid) -> Result<i32, StatusCode> {
    let total = sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COALESCE(SUM(usage_count), 0)::BIGINT
        FROM user_usage
        WHERE user_id = $1
          AND usage_date >= (CURRENT_DATE - INTERVAL '29 days')::DATE
        "#,
    )
    .bind(user_id)
    .fetch_one(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok((total as i32).max(0))
}

async fn log_lead_user_event(
    app_state: &AppState,
    user_id: Uuid,
    event_type: &str,
    source: Option<String>,
    metadata: Option<Value>,
    now_ms: i64,
) -> Result<(), StatusCode> {
    let event_date = Utc::now().date_naive().format("%Y-%m-%d").to_string();
    let event_id = Uuid::new_v4();
    app_state
        .cassandra
        .execute_void(
            "INSERT INTO lead_events_by_user (user_id, event_date, event_id, event_type, source, metadata, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                user_id,
                event_date,
                event_id,
                event_type.to_string(),
                source.unwrap_or_else(|| "unknown".to_string()),
                metadata.and_then(|m| serde_json::to_string(&m).ok()),
                // Cassandra `timestamp` columns reject raw i64 in scylla 1.x —
                // wrap in CqlTimestamp (newtype around i64 millis).
                scylla::value::CqlTimestamp(now_ms),
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn log_lead_email_event(
    app_state: &AppState,
    email: String,
    event_type: &str,
    source: Option<String>,
    metadata: Option<Value>,
    now_ms: i64,
) -> Result<(), StatusCode> {
    let event_date = Utc::now().date_naive().format("%Y-%m-%d").to_string();
    let event_id = Uuid::new_v4();
    app_state
        .cassandra
        .execute_void(
            "INSERT INTO lead_events_by_email (email, event_date, event_id, event_type, source, metadata, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                email,
                event_date,
                event_id,
                event_type.to_string(),
                source.unwrap_or_else(|| "unknown".to_string()),
                metadata.and_then(|m| serde_json::to_string(&m).ok()),
                // Cassandra `timestamp` reject raw i64; wrap in CqlTimestamp.
                scylla::value::CqlTimestamp(now_ms),
            ),
            Consistency::One,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

fn compute_user_score(profile: &LeadUserProfile, is_free_tier: bool) -> i32 {
    if !is_free_tier {
        return 0;
    }

    let mut score = 0_i32;
    if profile.newsletter_subscribed {
        score += 10;
    }
    if profile.account_created_at.is_some() {
        score += 20;
    }
    if profile.free_tier_enrolled {
        score += 12;
    }
    if profile.free_trial_started {
        score += 18;
    }

    score += profile.login_count.min(20);
    score += (profile.pricing_page_views * 2).min(12);
    score += (profile.business_requests * 20).min(40);

    score += (profile.bots_created * 8).min(24);
    score += (profile.backtests_created * 6).min(24);
    score += (profile.monte_carlo_runs * 5).min(20);
    score += (profile.limit_orders_created * 4).min(16);
    score += (profile.dca_strategies_created * 4).min(16);
    score += (profile.copy_trading_configs_created * 5).min(15);
    score += (profile.sniper_configs_created * 5).min(15);
    score += (profile.trades_executed * 2).min(20);
    score += (profile.api_actions_30d / 15).min(20);

    if let Some(last) = profile.last_activity_at {
        let age_days = ((Utc::now().timestamp_millis() - last) / 86_400_000).max(0);
        if age_days <= 3 {
            score += 10;
        } else if age_days <= 7 {
            score += 7;
        } else if age_days <= 30 {
            score += 3;
        }
    }

    score.clamp(0, 100)
}

fn compute_email_score(profile: &LeadEmailProfile) -> i32 {
    let mut score = 0_i32;
    if profile.newsletter_subscribed {
        score += 18;
    }
    if profile.free_trial_started {
        score += 24;
    }

    score += (profile.pricing_page_views * 3).min(21);
    score += (profile.business_requests * 25).min(50);

    if let Some(last) = profile.last_activity_at {
        let age_days = ((Utc::now().timestamp_millis() - last) / 86_400_000).max(0);
        if age_days <= 3 {
            score += 10;
        } else if age_days <= 7 {
            score += 7;
        } else if age_days <= 30 {
            score += 3;
        }
    }

    score.clamp(0, 100)
}

fn to_bucket(score: i32, is_free_tier: bool) -> String {
    if !is_free_tier {
        return "customer".to_string();
    }

    match score {
        80..=100 => "very_hot".to_string(),
        60..=79 => "hot".to_string(),
        30..=59 => "warm".to_string(),
        _ => "cold".to_string(),
    }
}

fn normalize_email_opt(email: Option<String>) -> Option<String> {
    email.and_then(normalize_email_str)
}

fn normalize_email_str(raw: String) -> Option<String> {
    let normalized = raw.trim().to_lowercase();
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

fn normalize_event_name(event_type: &str) -> Option<&'static str> {
    match event_type.trim().to_lowercase().as_str() {
        "newsletter_subscribed" | "newsletter" => Some("newsletter_subscribed"),
        "account_created" | "user_registered" | "register" => Some("account_created"),
        "login" | "signed_in" => Some("login"),
        "free_tier_enrolled" | "free_tier_signup" => Some("free_tier_enrolled"),
        "free_trial_started" | "trial_started" => Some("free_trial_started"),
        "pricing_page_viewed" | "pricing_view" => Some("pricing_page_viewed"),
        "business_request_submitted" | "business_request" => Some("business_request_submitted"),
        "bot_created" => Some("bot_created"),
        "backtest_created" => Some("backtest_created"),
        "monte_carlo_created" => Some("monte_carlo_created"),
        "limit_order_created" => Some("limit_order_created"),
        "dca_created" => Some("dca_created"),
        "copy_trading_created" => Some("copy_trading_created"),
        "sniper_created" => Some("sniper_created"),
        "trade_executed" => Some("trade_executed"),
        "subscription_upgraded" | "paid_subscribed" => Some("subscription_upgraded"),
        "usage_snapshot" => Some("usage_snapshot"),
        "custom_engagement" => Some("custom_engagement"),
        _ => None,
    }
}

fn is_sales_operator(tier: &UserTier) -> bool {
    matches!(
        tier,
        UserTier::Advanced | UserTier::VIP | UserTier::Enterprise
    )
}

fn user_tier_to_label(tier: &UserTier) -> &'static str {
    match tier {
        UserTier::Free => "free",
        UserTier::Basic => "basic",
        UserTier::Pro => "pro",
        UserTier::Advanced => "advanced",
        UserTier::VIP => "vip",
        UserTier::Enterprise => "enterprise",
        UserTier::Fund => "fund",
    }
}

fn to_lead_score_response(profile: LeadUserProfile) -> LeadScoreResponse {
    let is_free_tier = profile.tier == "free";
    LeadScoreResponse {
        user_id: profile.user_id.to_string(),
        email: profile.email,
        tier: profile.tier,
        is_free_tier,
        lead_score: profile.lead_score,
        lead_bucket: profile.lead_bucket,
        last_activity_at: profile.last_activity_at,
        updated_at: profile.updated_at,
        counters: json!({
            "login_count": profile.login_count,
            "api_actions_30d": profile.api_actions_30d,
            "pricing_page_views": profile.pricing_page_views,
            "business_requests": profile.business_requests,
            "bots_created": profile.bots_created,
            "backtests_created": profile.backtests_created,
            "monte_carlo_runs": profile.monte_carlo_runs,
            "limit_orders_created": profile.limit_orders_created,
            "dca_strategies_created": profile.dca_strategies_created,
            "copy_trading_configs_created": profile.copy_trading_configs_created,
            "sniper_configs_created": profile.sniper_configs_created,
            "trades_executed": profile.trades_executed,
            "newsletter_subscribed": profile.newsletter_subscribed,
            "free_tier_enrolled": profile.free_tier_enrolled,
            "free_trial_started": profile.free_trial_started
        }),
    }
}
