use axum::{
    Json as JsonBody,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{OrgRole, UserInfo, require_org_role};
use crate::security::vault::{VaultCredentials, VaultService};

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
) -> Result<Json<CredentialResponse>, StatusCode> {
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
            return Err(StatusCode::BAD_REQUEST);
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
            return Err(StatusCode::FORBIDDEN);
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
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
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
    State(_app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(credential_id): Path<Uuid>,
    Query(query): Query<CredentialQuery>,
) -> Result<Json<CredentialRevealResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = query.org_id;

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
