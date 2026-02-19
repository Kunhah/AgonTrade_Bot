use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{require_org_role, OrgRole, UserInfo};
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
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    if let Some(org_id) = request.org_id {
        require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Trader)
            .await
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }
    let vault = VaultService::new();
    let credential_id = vault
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
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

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
