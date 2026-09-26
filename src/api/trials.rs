//! Self-serve free trial.
//!
//! Both competitors offer a trial; we had the machinery (`tier_expires_at` plus
//! the `subscription_expiry` worker) but no self-serve entry point. This module
//! is that entry point.
//!
//! # How it works
//!
//! Starting a trial grants a paid tier with `tier_expires_at = now + N days`.
//! Nothing else is special: the existing `subscription_expiry` worker sweeps
//! expired rows and downgrades them to free, so there is no trial-specific
//! expiry code and no way for a trial to outlive its window.
//!
//! # One per account, ever
//!
//! `users.trial_used_at` is set the first time a trial starts and never
//! cleared. Because a trial ends by downgrading to free — the same state a
//! never-subscribed user is in — the dedupe key MUST be independent of the
//! current tier, or every expired trial could immediately start another. The
//! `WHERE trial_used_at IS NULL` guard on the grant makes the claim atomic, so
//! two concurrent requests cannot both win.
//!
//! # No billing side effects
//!
//! A trial does not attach a payment method or a subscription. It is a
//! time-boxed tier grant and nothing more. The user still pays per-trade volume
//! fees at the trial tier's rate (that is real usage, honestly billed), but is
//! never charged a subscription fee for the trial itself.

use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::Json,
};
use chrono::{DateTime, Duration, Utc};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::UserInfo;

/// Which tier a trial grants. Pro is the sweet spot — it unlocks the features
/// worth paying for (walk-forward depth, the strategies, the risk layer)
/// without giving away the top tier for a fortnight.
const TRIAL_TIER: i32 = 2; // Pro

/// Trial length. Long enough to run a full Idea→Backtest→Walk-forward→Paper
/// cycle and still watch the paper bot trade for a few days before deciding —
/// a week only covers the research half.
///
/// This number is quoted verbatim on the marketing pages (`home.*` /
/// `freebies.*` i18n keys, the trial e-mail sequence). Changing it here means
/// changing it there too, or the site starts promising a trial we don't grant.
const TRIAL_DAYS: i64 = 14;

#[derive(Debug, Deserialize, Default)]
pub struct StartTrialRequest {
    /// Reserved for future multi-tier trials. Ignored for now — every trial is
    /// `TRIAL_TIER` — but accepted so the client contract does not change when
    /// that lands.
    #[serde(default)]
    pub tier: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct TrialStatus {
    /// Whether this account can start a trial right now.
    pub eligible: bool,
    /// True once a trial has ever been started on this account.
    pub trial_used: bool,
    pub trial_used_at: Option<DateTime<Utc>>,
    /// The tier a trial would grant / did grant.
    pub trial_tier: i32,
    pub trial_tier_name: String,
    pub trial_days: i64,
    /// Set while a trial is currently active.
    pub active: bool,
    pub expires_at: Option<DateTime<Utc>>,
    /// Human-readable reason when `eligible` is false.
    pub reason: Option<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct TrialUserRow {
    tier: i32,
    tier_expires_at: Option<DateTime<Utc>>,
    trial_used_at: Option<DateTime<Utc>>,
    trial_tier: Option<i32>,
}

pub async fn get_trial_status(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<TrialStatus>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let row = load_trial_user(&app_state, user_id).await?;
    Ok(Json(build_status(&row)))
}

pub async fn start_trial(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    body: Option<Json<StartTrialRequest>>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let _ = body; // reserved; see StartTrialRequest::tier
    let user_id = Uuid::parse_str(&user.id).map_err(|_| {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid user" })),
        )
    })?;

    let row = load_trial_user(&app_state, user_id)
        .await
        .map_err(|status| (status, Json(json!({ "error": "lookup failed" }))))?;

    // Pre-flight checks with specific messages. The atomic guard below is the
    // real gate; these exist so the common cases return a useful reason rather
    // than a bare conflict.
    if row.trial_used_at.is_some() {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "success": false,
                "error": "trial_already_used",
                "message": "This account has already used its free trial.",
            })),
        ));
    }
    if row.tier > 0 {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "success": false,
                "error": "already_paid",
                "message": "You already have a paid plan — no trial needed.",
            })),
        ));
    }

    let expires_at = Utc::now() + Duration::days(TRIAL_DAYS);
    let (billing_model, payment_mode, default_payment_method, allowed, fee_bps, enterprise) =
        crate::api::users::billing_profile_for_tier(TRIAL_TIER);

    // Atomic claim: only upgrade a currently-free account that has NEVER used a
    // trial. The `trial_used_at IS NULL` predicate makes concurrent requests
    // race-safe — exactly one UPDATE can match. `payment_mode` is forced to
    // 'trial' so downstream billing never mistakes this for a paid conversion.
    let affected = sqlx::query(
        r#"
        UPDATE users
        SET tier = $2,
            tier_expires_at = $3,
            trial_used_at = NOW(),
            trial_tier = $2,
            billing_model = $4,
            payment_mode = 'trial',
            default_payment_method = $5,
            allowed_payment_methods = $6,
            performance_fee_bps = $7,
            enterprise_config = $8,
            updated_at = NOW()
        WHERE id = $1 AND tier = 0 AND trial_used_at IS NULL
        "#,
    )
    .bind(user_id)
    .bind(TRIAL_TIER)
    .bind(expires_at)
    .bind(billing_model)
    .bind(default_payment_method)
    .bind(&allowed)
    .bind(fee_bps)
    .bind(&enterprise)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|err| {
        tracing::error!(user = %user_id, error = %err, "start_trial: UPDATE failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "failed to start trial" })),
        )
    })?
    .rows_affected();

    let _ = payment_mode; // profile's default mode is overridden with 'trial'

    if affected == 0 {
        // Lost the race, or state changed between the pre-flight read and here.
        return Err((
            StatusCode::CONFLICT,
            Json(json!({
                "success": false,
                "error": "trial_unavailable",
                "message": "A trial could not be started for this account.",
            })),
        ));
    }

    // Bust the cached tier so the very next request sees the upgrade, matching
    // how the expiry worker invalidates on downgrade.
    if let Ok(mut conn) = app_state.auth_service.valkey.get_conn().await {
        let _: redis::RedisResult<()> = conn.del(format!("auth:user_tier:{user_id}")).await;
    }

    crate::api::users::record_subscription_event(
        &app_state.pg_pool,
        user_id,
        Some(0),
        TRIAL_TIER,
        "trial_started",
        Some(expires_at),
    )
    .await;

    crate::api::lead_scoring::track_user_event_best_effort(
        &app_state,
        user_id,
        None,
        Some(tier_name(TRIAL_TIER).to_lowercase()),
        "trial_started",
    )
    .await;

    tracing::info!(user = %user_id, tier = TRIAL_TIER, %expires_at, "self-serve trial started");

    Ok(Json(json!({
        "success": true,
        "trial_tier": TRIAL_TIER,
        "trial_tier_name": tier_name(TRIAL_TIER),
        "expires_at": expires_at,
        "message": format!(
            "Your {}-day {} trial is active. It downgrades to Starter automatically when it ends — no charge, no card required.",
            TRIAL_DAYS,
            tier_name(TRIAL_TIER)
        ),
    })))
}

async fn load_trial_user(app_state: &AppState, user_id: Uuid) -> Result<TrialUserRow, StatusCode> {
    sqlx::query_as::<_, TrialUserRow>(
        "SELECT tier, tier_expires_at, trial_used_at, trial_tier FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .ok_or(StatusCode::NOT_FOUND)
}

fn build_status(row: &TrialUserRow) -> TrialStatus {
    let trial_used = row.trial_used_at.is_some();
    // A trial is "active" when the account is on its trial tier with a future
    // expiry. We detect it by the trial marker plus a live expiry rather than
    // trusting the tier alone, so a user who upgraded to a real plan mid-trial
    // is not mislabelled.
    let active = trial_used
        && row.tier > 0
        && row.trial_tier == Some(row.tier)
        && row
            .tier_expires_at
            .map(|expiry| expiry > Utc::now())
            .unwrap_or(false);

    let (eligible, reason) = if trial_used {
        (
            false,
            Some("This account has already used its free trial.".to_string()),
        )
    } else if row.tier > 0 {
        (false, Some("You already have a paid plan.".to_string()))
    } else {
        (true, None)
    };

    TrialStatus {
        eligible,
        trial_used,
        trial_used_at: row.trial_used_at,
        trial_tier: TRIAL_TIER,
        trial_tier_name: tier_name(TRIAL_TIER).to_string(),
        trial_days: TRIAL_DAYS,
        active,
        expires_at: if active { row.tier_expires_at } else { None },
        reason,
    }
}

fn tier_name(tier: i32) -> &'static str {
    match tier {
        0 => "Starter",
        1 => "Basic",
        2 => "Pro",
        3 => "Advanced",
        4 => "VIP",
        5 => "Fund",
        6 => "Enterprise",
        _ => "Unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(
        tier: i32,
        tier_expires_at: Option<DateTime<Utc>>,
        trial_used_at: Option<DateTime<Utc>>,
        trial_tier: Option<i32>,
    ) -> TrialUserRow {
        TrialUserRow {
            tier,
            tier_expires_at,
            trial_used_at,
            trial_tier,
        }
    }

    #[test]
    fn fresh_free_account_is_eligible() {
        let status = build_status(&row(0, None, None, None));
        assert!(status.eligible);
        assert!(!status.trial_used);
        assert!(!status.active);
        assert!(status.reason.is_none());
    }

    #[test]
    fn account_that_used_a_trial_is_never_eligible_again_even_after_downgrade() {
        // The exploit this guards: trial ends → tier back to 0 → looks fresh.
        // trial_used_at, not tier, is the dedupe key.
        let used = Some(Utc::now() - Duration::days(30));
        let status = build_status(&row(0, None, used, Some(TRIAL_TIER)));
        assert!(!status.eligible);
        assert!(status.trial_used);
        assert!(!status.active, "an expired/downgraded trial is not active");
        assert!(status.reason.is_some());
    }

    #[test]
    fn paid_account_is_not_eligible() {
        let status = build_status(&row(3, None, None, None));
        assert!(!status.eligible);
        assert_eq!(
            status.reason.as_deref(),
            Some("You already have a paid plan.")
        );
    }

    #[test]
    fn active_trial_is_reported_active_with_expiry() {
        let expiry = Utc::now() + Duration::days(5);
        let status = build_status(&row(
            TRIAL_TIER,
            Some(expiry),
            Some(Utc::now()),
            Some(TRIAL_TIER),
        ));
        assert!(status.active);
        assert_eq!(status.expires_at, Some(expiry));
        assert!(
            !status.eligible,
            "cannot start a second trial while one runs"
        );
    }

    #[test]
    fn expired_trial_window_is_not_active() {
        let past = Utc::now() - Duration::hours(1);
        let status = build_status(&row(
            TRIAL_TIER,
            Some(past),
            Some(Utc::now()),
            Some(TRIAL_TIER),
        ));
        assert!(!status.active, "past expiry means the trial is over");
    }

    #[test]
    fn user_who_upgraded_to_a_different_tier_midtrial_is_not_labelled_active() {
        // Trialed Pro(2), then bought Advanced(3). trial_tier != current tier,
        // so this is a real plan, not a running trial.
        let expiry = Utc::now() + Duration::days(300);
        let status = build_status(&row(3, Some(expiry), Some(Utc::now()), Some(TRIAL_TIER)));
        assert!(!status.active);
    }

    #[test]
    fn trial_grants_pro() {
        assert_eq!(TRIAL_TIER, 2);
        assert_eq!(tier_name(TRIAL_TIER), "Pro");
    }
}
