//! Inbound trade webhooks — the TradingView / Pine Script alert receiver.
//!
//! This is the *inbound* counterpart to `api::webhooks` (which manages
//! **outbound** org event subscriptions). An external system — most commonly a
//! TradingView alert, but equally a Pine Script strategy, a spreadsheet or a
//! cron job — POSTs to a per-bot URL and the payload is turned into a trade.
//!
//! # The one rule
//!
//! A webhook fire is **not** an execution shortcut. It publishes exactly the
//! same `trade.execution_requested` event that the limit-order evaluator and the
//! DCA scheduler publish, so the request lands in `workers::trade_executor` and
//! flows through `trading::execute_market_order` like every other order. That
//! means the bot's `simulation_mode`, the pre-trade risk service, org
//! governance policy, position sizing, protective exits and trade recording all
//! still apply. There is no bypass lane, and there must never be one: this is
//! the only endpoint in the product that moves real money without a JWT.
//!
//! # Threat model
//!
//! The URL token is a bearer credential for live trading, so it is treated like
//! one:
//!
//! * **Stored hashed.** Only `sha256(token)` is persisted. A database leak
//!   yields no usable trigger URLs.
//! * **Blast radius is bounded at rest.** Each token carries `allowed_actions`
//!   and `max_quantity`, so a leaked token cannot invent a side or drain the
//!   account — the worst case is capped and auditable.
//! * **Replay-protected.** Every fire claims a nonce in Valkey; a captured
//!   request cannot be resent.
//! * **Rate-limited per token**, independently of any user-level quota, because
//!   an unauthenticated endpoint is a free amplification target otherwise.
//! * **Optionally HMAC-signed** for senders that can compute one. TradingView
//!   cannot (its alert bodies are static text), which is exactly why the
//!   in-body shared secret exists as a second factor for that case.
//!
//! Failures deliberately return an opaque 401 so the endpoint cannot be used to
//! enumerate valid tokens.

use axum::{
    Json as JsonBody,
    body::Bytes,
    extract::{Extension, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
};
use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use std::str::FromStr;
use uuid::Uuid;

use crate::api::AppState;
use crate::event_bus::EventBus;
use crate::security::auth::UserInfo;

/// Signature freshness window. A signed request whose `t=` is further away than
/// this from our clock is refused even if the HMAC verifies, so a captured
/// request stops being useful once the window passes.
const SIGNATURE_MAX_SKEW_SECONDS: i64 = 300;

/// How long a fired nonce is remembered. Longer than the signature window on
/// purpose: unsigned senders have no timestamp to bound them, so the nonce is
/// the only replay defence they get.
const NONCE_TTL_SECONDS: u64 = 86_400;

/// Default per-token ceiling. TradingView alerts fire on bar close, so anything
/// above single digits per minute is either a misconfigured alert or an attack;
/// either way we would rather drop it than forward it to the execution path.
const DEFAULT_RATE_LIMIT_PER_MINUTE: i32 = 12;

/// Actions a token may be permitted to perform.
const VALID_ACTIONS: [&str; 3] = ["buy", "sell", "close"];

#[derive(Debug, FromRow)]
struct WebhookTokenRow {
    token_id: Uuid,
    user_id: Uuid,
    bot_id: Uuid,
    name: String,
    token_prefix: String,
    signing_secret_encrypted: Option<String>,
    shared_secret_encrypted: Option<String>,
    require_signature: bool,
    allowed_actions: Vec<String>,
    max_quantity: Option<Decimal>,
    default_quantity: Option<Decimal>,
    rate_limit_per_minute: i32,
    is_active: bool,
    fire_count: i64,
    last_fired_at: Option<DateTime<Utc>>,
    last_error: Option<String>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct WebhookTokenView {
    pub token_id: Uuid,
    pub bot_id: Uuid,
    pub name: String,
    /// Display-only fragment (`eqwh_1a2b3c4d…`). The full token is returned
    /// exactly once, at creation, and is unrecoverable afterwards.
    pub token_prefix: String,
    pub require_signature: bool,
    pub has_shared_secret: bool,
    pub allowed_actions: Vec<String>,
    pub max_quantity: Option<Decimal>,
    pub default_quantity: Option<Decimal>,
    pub rate_limit_per_minute: i32,
    pub is_active: bool,
    pub fire_count: i64,
    pub last_fired_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
}

impl From<WebhookTokenRow> for WebhookTokenView {
    fn from(row: WebhookTokenRow) -> Self {
        Self {
            token_id: row.token_id,
            bot_id: row.bot_id,
            name: row.name,
            token_prefix: row.token_prefix,
            require_signature: row.require_signature,
            has_shared_secret: row.shared_secret_encrypted.is_some(),
            allowed_actions: row.allowed_actions,
            max_quantity: row.max_quantity,
            default_quantity: row.default_quantity,
            rate_limit_per_minute: row.rate_limit_per_minute,
            is_active: row.is_active,
            fire_count: row.fire_count,
            last_fired_at: row.last_fired_at,
            last_error: row.last_error,
            created_at: row.created_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateWebhookTokenRequest {
    pub bot_id: Uuid,
    pub name: Option<String>,
    /// Restrict what this URL may do. Defaults to buy + sell + close.
    pub allowed_actions: Option<Vec<String>>,
    /// Hard per-fire quantity ceiling. Strongly recommended — this is the
    /// blast radius of a leaked URL.
    pub max_quantity: Option<Decimal>,
    /// Used when the alert body carries no `quantity`. TradingView alert text
    /// is usually static, so most users set this instead of templating a size.
    pub default_quantity: Option<Decimal>,
    /// Demand an `X-EQ-Signature` HMAC. Do NOT enable for TradingView — it
    /// cannot compute one. Intended for programmatic senders.
    pub require_signature: Option<bool>,
    /// Optional second factor echoed in the alert body as `"secret"`. This is
    /// the TradingView-compatible way to get defence in depth, since the URL
    /// itself may be visible to anyone who can read the alert config.
    pub shared_secret: Option<String>,
    pub rate_limit_per_minute: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct CreateWebhookTokenResponse {
    pub token: WebhookTokenView,
    /// Full URL to paste into TradingView. Shown **once**.
    pub webhook_url: String,
    /// Plaintext token. Shown **once**.
    pub plaintext_token: String,
    /// Plaintext HMAC secret, when `require_signature` was requested. Once.
    pub signing_secret: Option<String>,
    pub message: String,
}

/// The alert body. Deliberately permissive about field naming because it is
/// hand-written by users inside a TradingView alert box, where a rejected
/// payload surfaces as a silent non-trade hours later. `action` is the only
/// required field.
#[derive(Debug, Deserialize)]
pub struct WebhookFirePayload {
    /// buy | sell | close (plus the aliases in `normalize_action`).
    pub action: String,
    /// Informational: which symbol the alert believes it fired for. When
    /// present it must match the bot's configured symbol, otherwise a
    /// mis-pointed alert would trade the wrong market.
    pub symbol: Option<String>,
    pub quantity: Option<String>,
    /// In-body shared secret, checked when the token has one configured.
    pub secret: Option<String>,
    /// Caller-supplied idempotency key. When absent we derive one from the
    /// body, so a duplicate delivery of an identical alert is still collapsed.
    #[serde(alias = "nonce")]
    pub id: Option<String>,
}

// ─────────────────────────── management API (authenticated) ───────────────────

pub async fn create_webhook_token(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateWebhookTokenRequest>,
) -> Result<Json<CreateWebhookTokenResponse>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    // Tier gate: inbound webhooks are a Pro+ feature. Checked first so a
    // free/basic user gets a clean upgrade prompt rather than a bot lookup.
    crate::security::feature_gate::require(
        &user.tier,
        crate::security::feature_gate::Feature::InboundWebhooks,
    )?;

    // Ownership check. Without this, any authenticated user could mint a
    // trigger URL for somebody else's bot.
    if !user_owns_bot(&app_state, user_id, request.bot_id).await {
        return Err(not_found("bot not found"));
    }

    let allowed_actions = normalize_allowed_actions(request.allowed_actions)
        .map_err(|reason| bad_request(&reason))?;

    if let Some(max_quantity) = request.max_quantity {
        if max_quantity <= Decimal::ZERO {
            return Err(bad_request("max_quantity must be greater than zero"));
        }
    }
    if let Some(default_quantity) = request.default_quantity {
        if default_quantity <= Decimal::ZERO {
            return Err(bad_request("default_quantity must be greater than zero"));
        }
        // A default above the ceiling would be silently clamped on every single
        // fire, which reads as "my size setting is ignored". Reject up front.
        if let Some(max_quantity) = request.max_quantity {
            if default_quantity > max_quantity {
                return Err(bad_request(
                    "default_quantity cannot exceed max_quantity",
                ));
            }
        }
    }

    let rate_limit = request
        .rate_limit_per_minute
        .unwrap_or(DEFAULT_RATE_LIMIT_PER_MINUTE)
        .clamp(1, 600);

    let plaintext_token = generate_token();
    let token_hash = hash_token(&plaintext_token);
    let token_prefix = plaintext_token.chars().take(13).collect::<String>();

    let require_signature = request.require_signature.unwrap_or(false);
    let (signing_secret, signing_secret_encrypted) = if require_signature {
        let secret = generate_signing_secret();
        let encrypted = encrypt_secret(&secret).map_err(|_| internal("failed to seal secret"))?;
        (Some(secret), Some(encrypted))
    } else {
        (None, None)
    };

    let shared_secret_encrypted = match request.shared_secret.as_deref() {
        Some(secret) if !secret.trim().is_empty() => Some(
            encrypt_secret(secret.trim()).map_err(|_| internal("failed to seal shared secret"))?,
        ),
        _ => None,
    };

    let name = request
        .name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("TradingView alert")
        .to_string();

    let row: WebhookTokenRow = sqlx::query_as(
        r#"
        INSERT INTO bot_webhook_tokens (
            user_id, bot_id, name, token_hash, token_prefix,
            signing_secret_encrypted, shared_secret_encrypted, require_signature,
            allowed_actions, max_quantity, default_quantity, rate_limit_per_minute
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        RETURNING token_id, user_id, bot_id, name, token_prefix,
                  signing_secret_encrypted, shared_secret_encrypted, require_signature,
                  allowed_actions, max_quantity, default_quantity, rate_limit_per_minute,
                  is_active, fire_count, last_fired_at, last_error, created_at
        "#,
    )
    .bind(user_id)
    .bind(request.bot_id)
    .bind(&name)
    .bind(&token_hash)
    .bind(&token_prefix)
    .bind(&signing_secret_encrypted)
    .bind(&shared_secret_encrypted)
    .bind(require_signature)
    .bind(&allowed_actions)
    .bind(request.max_quantity)
    .bind(request.default_quantity)
    .bind(rate_limit)
    .fetch_one(app_state.pg_writer())
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "failed to create webhook token");
        internal("failed to create webhook token")
    })?;

    let webhook_url = format!("{}/api/webhook/{}", public_base_url(), plaintext_token);

    Ok(Json(CreateWebhookTokenResponse {
        token: row.into(),
        webhook_url,
        plaintext_token,
        signing_secret,
        message: "Store this URL now — it is shown only once and cannot be recovered."
            .to_string(),
    }))
}

pub async fn list_webhook_tokens(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Value>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    let rows: Vec<WebhookTokenRow> = sqlx::query_as(
        r#"
        SELECT token_id, user_id, bot_id, name, token_prefix,
               signing_secret_encrypted, shared_secret_encrypted, require_signature,
               allowed_actions, max_quantity, default_quantity, rate_limit_per_minute,
               is_active, fire_count, last_fired_at, last_error, created_at
        FROM bot_webhook_tokens
        WHERE user_id = $1 AND revoked_at IS NULL
        ORDER BY created_at DESC
        "#,
    )
    .bind(user_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| internal("failed to list webhook tokens"))?;

    let tokens: Vec<WebhookTokenView> = rows.into_iter().map(WebhookTokenView::from).collect();
    Ok(Json(json!({ "success": true, "tokens": tokens })))
}

pub async fn revoke_webhook_token(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(token_id): Path<Uuid>,
) -> Result<Json<Value>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| bad_request("invalid user id"))?;

    let result = sqlx::query(
        r#"
        UPDATE bot_webhook_tokens
        SET is_active = FALSE, revoked_at = NOW(), updated_at = NOW()
        WHERE token_id = $1 AND user_id = $2 AND revoked_at IS NULL
        "#,
    )
    .bind(token_id)
    .bind(user_id)
    .execute(app_state.pg_writer())
    .await
    .map_err(|_| internal("failed to revoke webhook token"))?;

    if result.rows_affected() == 0 {
        return Err(not_found("webhook token not found"));
    }
    Ok(Json(json!({ "success": true, "revoked": token_id })))
}

// ────────────────────────────── the receiver (public) ─────────────────────────

/// `POST /api/webhook/{token}` — unauthenticated by JWT, authenticated by the
/// token itself.
///
/// Returns 202 rather than 200: the trade is *queued* onto the execution bus,
/// not filled inline. Reporting a fill here would be a lie, and TradingView
/// treats any 2xx as success anyway.
pub async fn receive_webhook(
    State(app_state): State<AppState>,
    Path(token): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match handle_fire(&app_state, &token, &headers, &body).await {
        Ok(response) => response,
        Err(FireError::Unauthorized) => {
            // Deliberately opaque and identical for "no such token", "revoked",
            // "bad signature" and "bad shared secret" — anything more specific
            // turns this into a token oracle.
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "success": false, "error": "unauthorized" })),
            )
                .into_response()
        }
        Err(FireError::RateLimited) => (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "success": false, "error": "rate_limited" })),
        )
            .into_response(),
        Err(FireError::Duplicate) => (
            StatusCode::OK,
            Json(json!({
                "success": true,
                "status": "duplicate_ignored",
                "message": "This alert was already processed.",
            })),
        )
            .into_response(),
        Err(FireError::Rejected(reason)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "rejected", "message": reason })),
        )
            .into_response(),
        Err(FireError::Unavailable(reason)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "success": false, "error": "unavailable", "message": reason })),
        )
            .into_response(),
    }
}

enum FireError {
    Unauthorized,
    RateLimited,
    Duplicate,
    Rejected(String),
    Unavailable(String),
}

async fn handle_fire(
    app_state: &AppState,
    token: &str,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<Response, FireError> {
    let token_hash = hash_token(token);
    let row: Option<WebhookTokenRow> = sqlx::query_as(
        r#"
        SELECT token_id, user_id, bot_id, name, token_prefix,
               signing_secret_encrypted, shared_secret_encrypted, require_signature,
               allowed_actions, max_quantity, default_quantity, rate_limit_per_minute,
               is_active, fire_count, last_fired_at, last_error, created_at
        FROM bot_webhook_tokens
        WHERE token_hash = $1 AND is_active = TRUE AND revoked_at IS NULL
        "#,
    )
    .bind(&token_hash)
    .fetch_optional(app_state.pg_reader())
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "webhook token lookup failed");
        FireError::Unavailable("token lookup failed".to_string())
    })?;

    let token_row = row.ok_or(FireError::Unauthorized)?;

    // Rate limit before any crypto or parsing: this is the cheap gate that
    // makes flooding the endpoint pointless.
    enforce_rate_limit(app_state, token_row.token_id, token_row.rate_limit_per_minute).await?;

    if token_row.require_signature {
        verify_request_signature(&token_row, headers, body)?;
    }

    let payload: WebhookFirePayload = serde_json::from_slice(body).map_err(|_| {
        FireError::Rejected(
            "Body must be JSON with at least an \"action\" field, e.g. {\"action\":\"buy\"}."
                .to_string(),
        )
    })?;

    // Shared secret is a second factor, so a failure is an auth failure and
    // gets the same opaque response as a bad token.
    if let Some(encrypted) = token_row.shared_secret_encrypted.as_deref() {
        let expected = decrypt_secret(encrypted).map_err(|_| FireError::Unauthorized)?;
        let provided = payload.secret.as_deref().unwrap_or("");
        if !constant_time_eq(expected.as_bytes(), provided.as_bytes()) {
            return Err(FireError::Unauthorized);
        }
    }

    let action = normalize_action(&payload.action)
        .ok_or_else(|| FireError::Rejected(format!("Unknown action '{}'.", payload.action)))?;

    if !token_row.allowed_actions.iter().any(|a| a == action) {
        return Err(FireError::Rejected(format!(
            "This webhook is not permitted to '{}'.",
            action
        )));
    }

    // Replay defence. Claimed *after* validation so a malformed or unauthorized
    // request cannot burn a legitimate nonce, but *before* publishing so a
    // genuine duplicate never reaches the execution path.
    let nonce = payload
        .id
        .as_deref()
        .map(|id| format!("id:{id}"))
        .unwrap_or_else(|| format!("body:{}", hash_token(&String::from_utf8_lossy(body))));
    claim_nonce(app_state, token_row.token_id, &nonce).await?;

    let bot = load_bot_for_webhook(app_state, token_row.user_id, token_row.bot_id)
        .await
        .ok_or_else(|| FireError::Rejected("The bot for this webhook no longer exists.".into()))?;

    // A symbol mismatch means the alert is pointed at the wrong bot. Trading
    // the bot's symbol anyway would execute a real order the user never asked
    // for, so this refuses rather than guesses.
    if let Some(alert_symbol) = payload.symbol.as_deref() {
        let alert_symbol = alert_symbol.trim();
        if !alert_symbol.is_empty() && !symbols_match(alert_symbol, &bot.symbol) {
            return Err(FireError::Rejected(format!(
                "Alert symbol '{}' does not match this bot's symbol '{}'.",
                alert_symbol, bot.symbol
            )));
        }
    }

    let (side, quantity) = resolve_side_and_quantity(app_state, &token_row, &payload, action)
        .await
        .map_err(FireError::Rejected)?;

    let event_bus = EventBus::from_env("epochalquant-bot.inbound-webhook").map_err(|err| {
        tracing::error!(error = %err, "webhook could not reach the execution bus");
        FireError::Unavailable("execution bus unavailable".to_string())
    })?;

    // Same event the limit-order evaluator and DCA scheduler publish. Every
    // downstream rail applies from here on.
    let payload_json = json!({
        "user_id": token_row.user_id,
        "bot_id": token_row.bot_id,
        "source_type": "webhook",
        "source_id": token_row.token_id,
        "symbol": bot.symbol,
        "side": side,
        "quantity": quantity.to_string(),
    });

    let event_id = Uuid::new_v4();
    event_bus
        .publish(
            "trade.execution_requested",
            event_id,
            Some(token_row.user_id),
            None,
            None,
            payload_json,
        )
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "failed to publish webhook execution request");
            FireError::Unavailable("could not queue the trade".to_string())
        })?;

    record_fire(app_state, token_row.token_id, None).await;

    tracing::info!(
        token_id = %token_row.token_id,
        bot_id = %token_row.bot_id,
        %side,
        %quantity,
        simulation = bot.simulation_mode,
        "inbound webhook queued a trade"
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "success": true,
            "status": "queued",
            "action": action,
            "side": side,
            "quantity": quantity.to_string(),
            "symbol": bot.symbol,
            "simulation_mode": bot.simulation_mode,
            "event_id": event_id,
        })),
    )
        .into_response())
}

struct WebhookBot {
    symbol: String,
    simulation_mode: bool,
}

#[derive(Debug, scylla::DeserializeRow)]
struct WebhookBotRow {
    symbol: String,
    simulation_mode: bool,
    is_active: bool,
}

async fn load_bot_for_webhook(
    app_state: &AppState,
    user_id: Uuid,
    bot_id: Uuid,
) -> Option<WebhookBot> {
    let rows: Vec<WebhookBotRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT symbol, simulation_mode, is_active FROM trading_bots WHERE user_id = ? AND bot_id = ?",
            (user_id, bot_id),
            scylla::statement::Consistency::One,
        )
        .await
        .ok()?;
    let row = rows.into_iter().next()?;
    if !row.is_active {
        return None;
    }
    Some(WebhookBot {
        symbol: row.symbol,
        simulation_mode: row.simulation_mode,
    })
}

async fn user_owns_bot(app_state: &AppState, user_id: Uuid, bot_id: Uuid) -> bool {
    load_bot_for_webhook(app_state, user_id, bot_id)
        .await
        .is_some()
}

/// Map an action to a concrete (side, quantity).
///
/// `close` is the interesting one: it resolves to the bot's *actual* recorded
/// net position rather than a configured size, so "close" genuinely means flat
/// instead of "sell some amount and hope". A close with nothing open is an
/// error, not a no-op sell — the latter is how a downtrending bot ends up
/// emitting an endless one-sided stream of market SELLs.
async fn resolve_side_and_quantity(
    app_state: &AppState,
    token_row: &WebhookTokenRow,
    payload: &WebhookFirePayload,
    action: &str,
) -> Result<(String, Decimal), String> {
    if action == "close" {
        let held = crate::trading::trade_recording::net_open_position_quantity(
            &app_state.cassandra,
            token_row.bot_id,
        )
        .await
        .map_err(|_| "Could not read the current position to close.".to_string())?;
        if held <= Decimal::ZERO {
            return Err("Nothing to close — this bot holds no open position.".to_string());
        }
        return Ok(("sell".to_string(), held));
    }

    let requested = match payload.quantity.as_deref().map(str::trim) {
        Some(raw) if !raw.is_empty() => Some(
            Decimal::from_str(raw)
                .map_err(|_| format!("Could not read quantity '{raw}' as a number."))?,
        ),
        _ => None,
    };

    let quantity = requested
        .or(token_row.default_quantity)
        .ok_or_else(|| {
            "No quantity in the alert and no default_quantity on this webhook.".to_string()
        })?;

    if quantity <= Decimal::ZERO {
        return Err("Quantity must be greater than zero.".to_string());
    }

    // Clamp rather than reject: an alert that asks for more than the ceiling is
    // usually a template mistake, and trading the capped size is both safe and
    // what the user configured the cap to mean.
    let quantity = match token_row.max_quantity {
        Some(max) if quantity > max => max,
        _ => quantity,
    };

    Ok((action.to_string(), quantity))
}

// ────────────────────────────────── guards ────────────────────────────────────

async fn enforce_rate_limit(
    app_state: &AppState,
    token_id: Uuid,
    per_minute: i32,
) -> Result<(), FireError> {
    let mut conn = match app_state.auth_service.valkey.get_conn().await {
        Ok(conn) => conn,
        Err(err) => {
            // Fail CLOSED. Every other rate limiter in the codebase fails open
            // to avoid halting legitimate trading during a cache blip, but this
            // one guards an unauthenticated live-money endpoint: an attacker who
            // can degrade Valkey must not thereby unlock unlimited fires.
            tracing::error!(error = %err, "webhook rate limiter unavailable — refusing fire");
            return Err(FireError::Unavailable("rate limiter unavailable".into()));
        }
    };

    let window = Utc::now().timestamp() / 60;
    let key = format!("webhook:rl:{token_id}:{window}");
    let count: i64 = conn
        .incr(&key, 1)
        .await
        .map_err(|_| FireError::Unavailable("rate limiter unavailable".into()))?;
    if count == 1 {
        let _: redis::RedisResult<()> = conn.expire(&key, 120).await;
    }
    if count > per_minute as i64 {
        tracing::warn!(%token_id, count, per_minute, "webhook token rate limited");
        return Err(FireError::RateLimited);
    }
    Ok(())
}

async fn claim_nonce(
    app_state: &AppState,
    token_id: Uuid,
    nonce: &str,
) -> Result<(), FireError> {
    let mut conn = app_state
        .auth_service
        .valkey
        .get_conn()
        .await
        .map_err(|_| FireError::Unavailable("replay guard unavailable".into()))?;

    let key = format!("webhook:nonce:{token_id}:{nonce}");
    // SET NX is the atomic claim; a false return means somebody already fired
    // with this nonce inside the TTL.
    let claimed: bool = redis::cmd("SET")
        .arg(&key)
        .arg("1")
        .arg("NX")
        .arg("EX")
        .arg(NONCE_TTL_SECONDS)
        .query_async::<Option<String>>(&mut *conn)
        .await
        .map(|reply| reply.is_some())
        .map_err(|_| FireError::Unavailable("replay guard unavailable".into()))?;

    if !claimed {
        return Err(FireError::Duplicate);
    }
    Ok(())
}

fn verify_request_signature(
    token_row: &WebhookTokenRow,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(), FireError> {
    let encrypted = token_row
        .signing_secret_encrypted
        .as_deref()
        .ok_or(FireError::Unauthorized)?;
    let secret = decrypt_secret(encrypted).map_err(|_| FireError::Unauthorized)?;

    let header = headers
        .get("X-EQ-Signature")
        .and_then(|value| value.to_str().ok())
        .ok_or(FireError::Unauthorized)?;

    let (timestamp, signature) = parse_signature_header(header).ok_or(FireError::Unauthorized)?;

    // Freshness first: a replayed-but-valid signature is still a replay.
    let skew = (Utc::now().timestamp() - timestamp).abs();
    if skew > SIGNATURE_MAX_SKEW_SECONDS {
        return Err(FireError::Unauthorized);
    }

    if !crate::webhooks::signing::verify_signature(&secret, timestamp, body, signature) {
        return Err(FireError::Unauthorized);
    }
    Ok(())
}

/// Parse `t=<unix>,v1=<hex>` — the same wire format our outbound dispatcher
/// emits, so a customer can reuse one verification helper in both directions.
fn parse_signature_header(header: &str) -> Option<(i64, &str)> {
    let mut timestamp = None;
    let mut signature = None;
    for part in header.split(',') {
        let (key, value) = part.trim().split_once('=')?;
        match key {
            "t" => timestamp = value.parse::<i64>().ok(),
            "v1" => signature = Some(value),
            _ => {}
        }
    }
    Some((timestamp?, signature?))
}

async fn record_fire(app_state: &AppState, token_id: Uuid, error: Option<&str>) {
    let _ = sqlx::query(
        r#"
        UPDATE bot_webhook_tokens
        SET fire_count = fire_count + 1,
            last_fired_at = NOW(),
            last_error = $2,
            updated_at = NOW()
        WHERE token_id = $1
        "#,
    )
    .bind(token_id)
    .bind(error)
    .execute(app_state.pg_writer())
    .await;
}

// ────────────────────────────────── helpers ───────────────────────────────────

fn normalize_allowed_actions(actions: Option<Vec<String>>) -> Result<Vec<String>, String> {
    let Some(actions) = actions else {
        return Ok(VALID_ACTIONS.iter().map(|a| a.to_string()).collect());
    };
    if actions.is_empty() {
        return Err("allowed_actions cannot be empty".to_string());
    }
    let mut normalized = Vec::new();
    for action in actions {
        let action = normalize_action(&action)
            .ok_or_else(|| format!("Unknown action '{action}'"))?
            .to_string();
        if !normalized.contains(&action) {
            normalized.push(action);
        }
    }
    Ok(normalized)
}

/// Accept the vocabularies people actually type into TradingView alerts.
/// `exit`/`flat` mean "close", not "sell", and conflating them would size the
/// order from a config value instead of the real position.
fn normalize_action(action: &str) -> Option<&'static str> {
    match action.trim().to_lowercase().as_str() {
        "buy" | "long" | "enter_long" => Some("buy"),
        "sell" | "short" | "enter_short" => Some("sell"),
        "close" | "exit" | "flat" | "close_all" => Some("close"),
        _ => None,
    }
}

/// Compare symbols ignoring case and the separators venues disagree about
/// (`BTC/USDT`, `BTC-USDT` and `BTCUSDT` are the same market).
fn symbols_match(a: &str, b: &str) -> bool {
    fn canonical(symbol: &str) -> String {
        symbol
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric())
            .flat_map(|ch| ch.to_lowercase())
            .collect()
    }
    canonical(a) == canonical(b)
}

fn generate_token() -> String {
    let bytes: [u8; 32] = rand::random();
    format!("eqwh_{}", hex::encode(bytes))
}

fn generate_signing_secret() -> String {
    let bytes: [u8; 32] = rand::random();
    format!("whsec_{}", hex::encode(bytes))
}

fn hash_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    hex::encode(hasher.finalize())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn master_key() -> String {
    std::env::var("MASTER_ENCRYPTION_KEY")
        .or_else(|_| std::env::var("ENCRYPTION_MASTER_KEY"))
        .unwrap_or_else(|_| "default_master_key_change_in_production".to_string())
}

fn encrypt_secret(plaintext: &str) -> anyhow::Result<String> {
    crate::security::crypto::encrypt_api_key(plaintext, &master_key())
}

fn decrypt_secret(encrypted: &str) -> anyhow::Result<String> {
    crate::security::crypto::decrypt_api_key(encrypted, &master_key())
}

fn public_base_url() -> String {
    std::env::var("PUBLIC_API_BASE_URL")
        .unwrap_or_else(|_| "https://api.epochalquant.com".to_string())
}

fn bad_request(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

fn not_found(message: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

fn internal(message: &str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_aliases_map_to_canonical_actions() {
        for alias in ["buy", "BUY", " long ", "enter_long"] {
            assert_eq!(normalize_action(alias), Some("buy"), "alias {alias}");
        }
        for alias in ["sell", "short", "enter_short"] {
            assert_eq!(normalize_action(alias), Some("sell"), "alias {alias}");
        }
        for alias in ["close", "exit", "flat", "close_all"] {
            assert_eq!(normalize_action(alias), Some("close"), "alias {alias}");
        }
        assert_eq!(normalize_action("yolo"), None);
    }

    #[test]
    fn exit_is_a_close_not_a_sell() {
        // These resolve differently downstream: "sell" uses a configured size,
        // "close" reads the real position. Collapsing them would silently size
        // exits from the wrong source.
        assert_eq!(normalize_action("exit"), Some("close"));
        assert_ne!(normalize_action("exit"), normalize_action("sell"));
    }

    #[test]
    fn allowed_actions_default_to_all_three() {
        let actions = normalize_allowed_actions(None).unwrap();
        assert_eq!(actions, vec!["buy", "sell", "close"]);
    }

    #[test]
    fn allowed_actions_dedupe_and_normalize() {
        let actions =
            normalize_allowed_actions(Some(vec!["long".into(), "BUY".into(), "exit".into()]))
                .unwrap();
        assert_eq!(actions, vec!["buy", "close"]);
    }

    #[test]
    fn allowed_actions_reject_unknown_and_empty() {
        assert!(normalize_allowed_actions(Some(vec![])).is_err());
        assert!(normalize_allowed_actions(Some(vec!["rugpull".into()])).is_err());
    }

    #[test]
    fn symbols_match_across_venue_separators() {
        assert!(symbols_match("BTC/USDT", "BTCUSDT"));
        assert!(symbols_match("btc-usdt", "BTCUSDT"));
        assert!(symbols_match("BTCUSDT", "BTCUSDT"));
        assert!(!symbols_match("ETHUSDT", "BTCUSDT"));
    }

    #[test]
    fn token_hash_is_stable_and_not_the_token() {
        let token = generate_token();
        assert!(token.starts_with("eqwh_"));
        let hash = hash_token(&token);
        assert_eq!(hash, hash_token(&token), "hashing must be deterministic");
        assert_ne!(hash, token, "the stored value must not be the token");
        assert_eq!(hash.len(), 64);
    }

    #[test]
    fn tokens_are_unique() {
        let a = generate_token();
        let b = generate_token();
        assert_ne!(a, b);
    }

    #[test]
    fn signature_header_parses_both_fields() {
        let (ts, sig) = parse_signature_header("t=1715700000,v1=deadbeef").unwrap();
        assert_eq!(ts, 1_715_700_000);
        assert_eq!(sig, "deadbeef");
    }

    #[test]
    fn signature_header_rejects_malformed_input() {
        assert!(parse_signature_header("v1=deadbeef").is_none());
        assert!(parse_signature_header("t=notanumber,v1=x").is_none());
        assert!(parse_signature_header("garbage").is_none());
    }

    #[test]
    fn signature_header_round_trips_with_the_outbound_signer() {
        // The inbound parser must accept exactly what our outbound dispatcher
        // emits, so customers can share one verification helper both ways.
        let secret = "whsec_shared";
        let body = br#"{"action":"buy"}"#;
        let ts = Utc::now().timestamp();
        let header = crate::webhooks::signing::signature_header(secret, ts, body);
        let (parsed_ts, parsed_sig) = parse_signature_header(&header).unwrap();
        assert_eq!(parsed_ts, ts);
        assert!(crate::webhooks::signing::verify_signature(
            secret, parsed_ts, body, parsed_sig
        ));
    }

    #[test]
    fn constant_time_eq_matches_semantics_of_plain_eq() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn payload_parses_minimal_tradingview_alert() {
        let payload: WebhookFirePayload = serde_json::from_str(r#"{"action":"buy"}"#).unwrap();
        assert_eq!(payload.action, "buy");
        assert!(payload.quantity.is_none());
        assert!(payload.symbol.is_none());
    }

    #[test]
    fn payload_accepts_nonce_alias_for_id() {
        let payload: WebhookFirePayload =
            serde_json::from_str(r#"{"action":"sell","nonce":"abc123"}"#).unwrap();
        assert_eq!(payload.id.as_deref(), Some("abc123"));
    }

    #[test]
    fn payload_requires_an_action() {
        assert!(serde_json::from_str::<WebhookFirePayload>(r#"{"quantity":"1"}"#).is_err());
    }
}
