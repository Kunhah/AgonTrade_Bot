// API-key management endpoints.
//
// Org Admin issues a key. Plaintext is shown once at creation; only
// the prefix is visible afterward (so the admin UI can show "key
// abcdef… last used 2 minutes ago"). Revoke is a soft-delete that
// flips `revoked_at`; expired keys auto-fail at verify time.

use axum::{
    Json as JsonBody,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::api_keys::{ApiKeyRecord, ApiKeyService, NewApiKey, NewApiKeyResponse};
use crate::security::auth::{OrgRole, UserInfo, require_org_role};

fn user_id(user: &UserInfo) -> Result<Uuid, StatusCode> {
    Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)
}

/// Public view: omit the secret_hash so listing keys is safe.
#[derive(Debug, serde::Serialize)]
pub struct ApiKeyView {
    pub key_id: Uuid,
    pub org_id: Uuid,
    pub user_id: Uuid,
    pub prefix: String,
    pub label: Option<String>,
    pub scopes: Vec<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub last_used_at: Option<chrono::DateTime<chrono::Utc>>,
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    pub revoked_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl From<ApiKeyRecord> for ApiKeyView {
    fn from(r: ApiKeyRecord) -> Self {
        Self {
            key_id: r.key_id,
            org_id: r.org_id,
            user_id: r.user_id,
            prefix: r.prefix,
            label: r.label,
            scopes: r.scopes,
            created_at: r.created_at,
            last_used_at: r.last_used_at,
            expires_at: r.expires_at,
            revoked_at: r.revoked_at,
        }
    }
}

pub async fn create_api_key(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<NewApiKey>,
) -> Result<Json<NewApiKeyResponse>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let svc = ApiKeyService::new(app_state.pg_pool.clone());
    match svc.create(org_id, uid, request).await {
        Ok(resp) => {
            info!(org = %org_id, key = %resp.key_id, "create_api_key: issued");
            Ok(Json(resp))
        }
        Err(err) => {
            error!(org = %org_id, error = ?err, "create_api_key: db error");
            Err(StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}

pub async fn list_api_keys(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<Vec<ApiKeyView>>, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let svc = ApiKeyService::new(app_state.pg_pool.clone());
    let rows = svc.list(org_id).await.map_err(|err| {
        warn!(org = %org_id, error = ?err, "list_api_keys: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(rows.into_iter().map(ApiKeyView::from).collect()))
}

pub async fn revoke_api_key(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, key_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let svc = ApiKeyService::new(app_state.pg_pool.clone());
    let revoked = svc.revoke(org_id, key_id).await.map_err(|err| {
        warn!(error = ?err, "revoke_api_key: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    if !revoked {
        return Err(StatusCode::NOT_FOUND);
    }
    info!(org = %org_id, key = %key_id, "revoke_api_key: revoked");
    Ok(Json(json!({
        "key_id": key_id,
        "revoked": true,
    })))
}
