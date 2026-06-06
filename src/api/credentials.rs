use axum::{
    Json as JsonBody,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::security::audit_retention::{self, RetentionConfigError, RetentionStatus};
use crate::security::auth::{OrgRole, UserInfo, require_org_role};
use crate::security::key_scope;
use crate::security::exchange_cap::{
    self, ExchangeCapError, ExchangeCapSource, ExchangeCapStatus,
};
use crate::security::vault::{VaultCredentials, VaultService};

fn exchange_cap_response(cap: u32, in_use: u32, source: ExchangeCapSource) -> Response {
    let body = json!({
        "error": "exchange_cap_exceeded",
        "message": "Connected-exchange cap reached for this scope. Revoke an unused credential or contact your account owner to raise the cap.",
        "cap": cap,
        "in_use": in_use,
        "source": source,
    });
    (StatusCode::CONFLICT, Json(body)).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CreateCredentialRequest {
    pub org_id: Option<Uuid>,
    pub broker: String,
    pub label: String,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct RotateCredentialRequest {
    pub org_id: Option<Uuid>,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CredentialResponse {
    pub credential_id: Uuid,
}

#[derive(Debug, Serialize)]
pub struct CredentialRow {
    pub credential_id: Uuid,
    pub broker: String,
    pub label: String,
    pub is_active: bool,
}

#[derive(Debug, Deserialize)]
pub struct CredentialQuery {
    pub org_id: Option<Uuid>,
}

pub async fn create_credential(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateCredentialRequest>,
) -> Result<Json<CredentialResponse>, Response> {
    // Sanitised entry log so we can see what reached the handler without
    // leaking the secret material itself.
    info!(
        user = %user.id,
        broker = %request.broker,
        label = %request.label,
        org_id = ?request.org_id,
        api_key_len = request.api_key.len(),
        secret_key_len = request.secret_key.len(),
        has_passphrase = request.passphrase.is_some(),
        "create_credential: request received"
    );

    let user_id = match Uuid::parse_str(&user.id) {
        Ok(id) => id,
        Err(err) => {
            warn!(user = %user.id, error = %err, "create_credential: invalid user UUID -> 400");
            return Err(StatusCode::BAD_REQUEST.into_response());
        }
    };

    if let Some(org_id) = request.org_id {
        if let Err(err) = require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Trader).await {
            warn!(
                user = %user_id,
                org = %org_id,
                error = %err,
                "create_credential: org role check failed -> 403"
            );
            return Err(StatusCode::FORBIDDEN.into_response());
        }
    }

    // Cap enforcement: block the create before we touch the vault if
    // the scope is already at its connected-exchange limit.
    let cap_check = if let Some(org_id) = request.org_id {
        exchange_cap::check_org_can_add(
            &app_state.pg_pool,
            org_id,
            user.tier.clone(),
            &request.broker,
        )
        .await
    } else {
        exchange_cap::check_user_can_add(
            &app_state.pg_pool,
            user_id,
            user.tier.clone(),
            &request.broker,
        )
        .await
    };
    if let Err(err) = cap_check {
        match err {
            ExchangeCapError::Exceeded { cap, in_use, cap_source } => {
                warn!(
                    user = %user_id,
                    org = ?request.org_id,
                    broker = %request.broker,
                    cap, in_use,
                    "create_credential: exchange cap exceeded -> 409"
                );
                return Err(exchange_cap_response(cap, in_use, cap_source));
            }
            ExchangeCapError::Db(err) => {
                error!(
                    user = %user_id,
                    error = ?err,
                    "create_credential: cap check DB error -> 500"
                );
                return Err(StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
    }

    // Reject keys that can withdraw funds. A trade-only key is the difference
    // between "bad trades" and "funds drained off the exchange" if the key (or
    // the platform master key) ever leaks. Verified against the exchange's
    // permission API; an inconclusive result (testnet key, unsupported
    // exchange, transient error) proceeds with a warning rather than blocking.
    match key_scope::withdrawal_scope(
        &request.broker,
        &request.api_key,
        &request.secret_key,
        request.passphrase.as_deref(),
    )
    .await
    {
        key_scope::WithdrawalScope::Enabled => {
            warn!(
                user = %user_id,
                broker = %request.broker,
                "create_credential: API key has withdrawal permission -> rejected (400)"
            );
            return Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "withdrawal_permission_enabled",
                    "message": "This API key can withdraw funds. For your security, \
                                create a trade-only key with withdrawals disabled and try again."
                })),
            )
                .into_response());
        }
        key_scope::WithdrawalScope::Disabled => {
            info!(
                user = %user_id,
                broker = %request.broker,
                "create_credential: API key verified trade-only"
            );
        }
        key_scope::WithdrawalScope::Unknown => {
            // Strict mode (WITHDRAWAL_SCOPE_STRICT=true) rejects any key whose
            // withdrawal scope we can't positively verify as disabled — for
            // operators who only want keys on exchanges we can introspect
            // (e.g. Binance). Default is permissive: proceed with a warning.
            let strict = std::env::var("WITHDRAWAL_SCOPE_STRICT")
                .map(|v| {
                    let v = v.trim();
                    v.eq_ignore_ascii_case("true") || v == "1"
                })
                .unwrap_or(false);
            if strict {
                warn!(
                    user = %user_id,
                    broker = %request.broker,
                    "create_credential: withdrawal scope unverifiable and strict mode on -> rejected (400)"
                );
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": "withdrawal_scope_unverifiable",
                        "message": "We could not verify this key is withdrawal-disabled, \
                                    and this platform only accepts keys verified as trade-only. \
                                    Use a supported exchange with withdrawals disabled."
                    })),
                )
                    .into_response());
            }
            warn!(
                user = %user_id,
                broker = %request.broker,
                "create_credential: could not verify withdrawal scope (testnet/unsupported/transient); proceeding"
            );
        }
    }

    let vault = VaultService::new();
    let credential_id = match vault
        .store_credentials(
            user_id,
            request.org_id,
            &request.broker,
            &request.label,
            VaultCredentials {
                api_key: request.api_key,
                secret_key: request.secret_key,
                passphrase: request.passphrase,
            },
            Some(user_id),
        )
        .await
    {
        Ok(id) => id,
        Err(err) => {
            // Full chain — anyhow's Debug walks the cause stack so
            // "Missing MASTER_ENCRYPTION_KEY" / DB / audit failures all surface.
            error!(
                user = %user_id,
                broker = %request.broker,
                error = ?err,
                "create_credential: vault.store_credentials failed -> 500"
            );
            return Err(StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
    };

    info!(
        user = %user_id,
        credential_id = %credential_id,
        broker = %request.broker,
        "create_credential: stored"
    );
    Ok(Json(CredentialResponse { credential_id }))
}

pub async fn list_credentials(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(query): Query<CredentialQuery>,
) -> Result<Json<Vec<CredentialRow>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = query.org_id;

    if let Some(org_id) = org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }

    let vault = VaultService::new();
    let rows = vault
        .list_credentials(user_id, org_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(
        rows.into_iter()
            .map(|(credential_id, broker, label, is_active)| CredentialRow {
                credential_id,
                broker,
                label,
                is_active,
            })
            .collect(),
    ))
}

pub async fn rotate_credential(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(credential_id): Path<Uuid>,
    JsonBody(request): JsonBody<RotateCredentialRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = request.org_id;
    if let Some(org_id) = org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }
    let vault = VaultService::new();
    vault
        .rotate_credentials(
            user_id,
            org_id,
            credential_id,
            VaultCredentials {
                api_key: request.api_key,
                secret_key: request.secret_key,
                passphrase: request.passphrase,
            },
            Some(user_id),
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(serde_json::json!({"success": true})))
}

#[derive(Debug, Serialize)]
pub struct CredentialRevealResponse {
    pub credential_id: Uuid,
    pub broker: String,
    pub label: String,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
    pub is_active: bool,
}

/// Returns the decrypted credential to its owner so the dashboard can
/// pre-populate the edit form. The vault layer records the access in the
/// audit trail; auth middleware ensures the caller owns the record.
pub async fn reveal_credential(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(credential_id): Path<Uuid>,
    Query(query): Query<CredentialQuery>,
) -> Result<Json<CredentialRevealResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = query.org_id;

    // Authorize the org path. Without this, the vault queries below filter
    // org-scoped credentials by org_id ALONE (user_id is ignored for the org
    // table), so any authenticated user could pass an arbitrary org_id and
    // read that org's DECRYPTED exchange secrets — a cross-tenant IDOR. The
    // sibling create/rotate/revoke routes already gate on require_org_role;
    // reveal returns plaintext secrets, so it requires Admin.
    if let Some(org_id) = org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
            .await
            .map_err(|err| {
                warn!(
                    user = %user_id,
                    org = %org_id,
                    error = %err,
                    "reveal_credential: org role check failed -> 403"
                );
                StatusCode::FORBIDDEN
            })?;
    }

    let vault = VaultService::new();

    // Pull metadata so we can return broker + label alongside the secrets,
    // letting the form populate everything at once.
    let rows = vault
        .list_credentials(user_id, org_id)
        .await
        .map_err(|err| {
            warn!(
                user = %user_id,
                error = ?err,
                "reveal_credential: list_credentials failed"
            );
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    let (broker, label, is_active) = rows
        .into_iter()
        .find(|(id, _, _, _)| *id == credential_id)
        .map(|(_, broker, label, is_active)| (broker, label, is_active))
        .ok_or(StatusCode::NOT_FOUND)?;

    let secrets = vault
        .load_credentials(user_id, org_id, credential_id, Some(user_id))
        .await
        .map_err(|err| {
            warn!(
                user = %user_id,
                credential_id = %credential_id,
                error = ?err,
                "reveal_credential: load_credentials failed"
            );
            // Inactive credentials surface as 403 here so the UI can show a
            // useful "rotate or recreate" hint instead of a generic 500.
            StatusCode::FORBIDDEN
        })?;

    info!(
        user = %user_id,
        credential_id = %credential_id,
        "reveal_credential: returned decrypted credential to owner"
    );

    Ok(Json(CredentialRevealResponse {
        credential_id,
        broker,
        label,
        api_key: secrets.api_key,
        secret_key: secrets.secret_key,
        passphrase: secrets.passphrase,
        is_active,
    }))
}

#[derive(Debug, Serialize)]
pub struct ExchangeCapStatusResponse {
    pub scope: &'static str,
    pub cap: u32,
    pub in_use: u32,
    pub source: ExchangeCapSource,
    pub active_brokers: Vec<String>,
}

impl From<(ExchangeCapStatus, &'static str)> for ExchangeCapStatusResponse {
    fn from((s, scope): (ExchangeCapStatus, &'static str)) -> Self {
        Self {
            scope,
            cap: s.cap,
            in_use: s.in_use,
            source: s.source,
            active_brokers: s.active_brokers,
        }
    }
}

/// Read the current exchange-cap status for an org. Viewer role is
/// enough — every org member should know how close they are to the
/// limit so they can plan around it.
pub async fn get_org_exchange_cap(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<ExchangeCapStatusResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let status = exchange_cap::status_for_org(&app_state.pg_pool, org_id, user.tier)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "get_org_exchange_cap: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json((status, "org").into()))
}

/// Read the cap status for the calling user's personal vault.
pub async fn get_user_exchange_cap(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<ExchangeCapStatusResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let status = exchange_cap::status_for_user(&app_state.pg_pool, user_id, user.tier)
        .await
        .map_err(|err| {
            warn!(user = %user_id, error = ?err, "get_user_exchange_cap: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json((status, "user").into()))
}

#[derive(Debug, Deserialize)]
pub struct SetOrgExchangeCapRequest {
    /// Set to `null` to clear the override and fall back to the tier
    /// default. Non-negative integer to enforce a hard cap.
    pub max_exchanges: Option<i32>,
}

/// Set the org-level exchange cap override. Gated by the internal
/// admin secret header — this is a billing-side concern and not
/// something org Admins should self-serve, since lowering the cap on
/// an org you don't own is a denial-of-service vector.
pub async fn set_org_exchange_cap(
    State(app_state): State<AppState>,
    Extension(admin): Extension<crate::security::auth::InternalAdminAccess>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<SetOrgExchangeCapRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }
    if let Some(v) = request.max_exchanges {
        if v < 0 {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let updated = exchange_cap::set_org_override(&app_state.pg_pool, org_id, request.max_exchanges)
        .await
        .map_err(|err| {
            error!(org = %org_id, error = ?err, "set_org_exchange_cap: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    if !updated {
        return Err(StatusCode::NOT_FOUND);
    }
    info!(
        org = %org_id,
        new_cap = ?request.max_exchanges,
        "set_org_exchange_cap: updated"
    );
    Ok(Json(json!({
        "org_id": org_id,
        "max_exchanges": request.max_exchanges,
        "updated": true,
    })))
}

// -- Audit retention -------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct SetRetentionRequest {
    /// Days to retain org-scoped audit data. NULL/None clears the
    /// policy (records are kept forever). Minimum 7 days when set.
    pub audit_retention_days: Option<i32>,
}

/// Org-scoped read of the current retention policy + how much data
/// each audit table currently holds for the org. Viewer role suffices.
pub async fn get_org_audit_retention(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<RetentionStatus>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let status = audit_retention::status_for_org(&app_state.pg_pool, org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "get_org_audit_retention: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(status))
}

/// Internal-admin: set or clear the retention policy. Same gating
/// rationale as the exchange-cap endpoint — this has compliance
/// implications and shouldn't be self-serve.
pub async fn set_org_audit_retention(
    State(app_state): State<AppState>,
    Extension(admin): Extension<crate::security::auth::InternalAdminAccess>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<SetRetentionRequest>,
) -> Result<Json<serde_json::Value>, Response> {
    if !admin.0 {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    let result =
        audit_retention::set_org_retention(&app_state.pg_pool, org_id, request.audit_retention_days)
            .await;
    match result {
        Ok(true) => {
            info!(
                org = %org_id,
                retention_days = ?request.audit_retention_days,
                "set_org_audit_retention: updated"
            );
            Ok(Json(json!({
                "org_id": org_id,
                "audit_retention_days": request.audit_retention_days,
                "updated": true,
            })))
        }
        Ok(false) => Err(StatusCode::NOT_FOUND.into_response()),
        Err(RetentionConfigError::BelowMinimum { min, got }) => {
            let body = json!({
                "error": "retention_below_minimum",
                "message": format!("audit_retention_days must be at least {min} days when set"),
                "min": min,
                "got": got,
            });
            Err((StatusCode::BAD_REQUEST, Json(body)).into_response())
        }
        Err(RetentionConfigError::Db(err)) => {
            error!(org = %org_id, error = ?err, "set_org_audit_retention: db error");
            Err(StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}

pub async fn revoke_credential(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(credential_id): Path<Uuid>,
    Query(query): Query<CredentialQuery>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = query.org_id;
    if let Some(org_id) = org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }
    let vault = VaultService::new();
    vault
        .revoke_credentials(user_id, org_id, credential_id, Some(user_id))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(serde_json::json!({"success": true})))
}
