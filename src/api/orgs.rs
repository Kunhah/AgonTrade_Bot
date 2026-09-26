use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::FromRow;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{require_org_role, InternalAdminAccess, OrgRole, UserInfo, UserTier};
use crate::security::user_cap::{self, UserCapError, UserCapStatus};

#[derive(Debug, Deserialize)]
pub struct CreateOrgRequest {
    pub name: String,
}

#[derive(Debug, Serialize)]
pub struct OrgResponse {
    pub org_id: Uuid,
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct AddMemberRequest {
    pub user_id: Option<Uuid>,
    pub email: Option<String>,
    pub role: String,
}

#[derive(Debug, Deserialize)]
pub struct UpdateMemberRequest {
    pub role: String,
}

#[derive(Debug, Serialize, FromRow)]
pub struct OrgRow {
    pub org_id: Uuid,
    pub name: String,
}

#[derive(Debug, Serialize, FromRow)]
pub struct MembershipRow {
    pub org_id: Uuid,
    pub user_id: Uuid,
    pub role: String,
    pub status: Option<String>,
}

pub async fn create_org(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateOrgRequest>,
) -> Result<Json<OrgResponse>, StatusCode> {
    // Organizations (team workspaces) are a Fund/Enterprise plan feature. The
    // org sub-features each carry their own gate (role checks everywhere,
    // Enterprise effective-tier on SAML/branding/org-audit), but creation is
    // the front door — without this, any authenticated user could provision a
    // workspace and use the team feature set for free.
    if !matches!(user.tier, UserTier::Fund | UserTier::Enterprise) {
        return Err(StatusCode::FORBIDDEN);
    }
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = Uuid::new_v4();

    let mut tx = app_state
        .pg_pool
        .begin()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    sqlx::query(
        "INSERT INTO organizations (org_id, name, status, created_at, updated_at) VALUES ($1, $2, 'active', NOW(), NOW())",
    )
    .bind(org_id)
    .bind(request.name.as_str())
    .execute(&mut *tx)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    sqlx::query(
        "INSERT INTO org_memberships (org_id, user_id, role, status, created_at, updated_at) VALUES ($1, $2, 'admin', 'active', NOW(), NOW())",
    )
    .bind(org_id)
    .bind(user_id)
    .execute(&mut *tx)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    tx.commit()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(OrgResponse {
        org_id,
        name: request.name,
    }))
}

pub async fn list_orgs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<OrgRow>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let rows = sqlx::query_as::<_, OrgRow>(
        r#"
        SELECT o.org_id, o.name
        FROM organizations o
        INNER JOIN org_memberships m ON m.org_id = o.org_id
        WHERE m.user_id = $1
          AND COALESCE(m.status, 'active') <> 'suspended'
        ORDER BY o.created_at DESC
        "#,
    )
    .bind(user_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(rows))
}

pub async fn list_members(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<Vec<MembershipRow>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let rows = sqlx::query_as::<_, MembershipRow>(
        "SELECT org_id, user_id, role, status FROM org_memberships WHERE org_id = $1 ORDER BY created_at ASC",
    )
    .bind(org_id)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(rows))
}

pub async fn add_member(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<AddMemberRequest>,
) -> Result<Json<serde_json::Value>, Response> {
    let actor_id =
        Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, actor_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;

    let user_id = if let Some(user_id) = request.user_id {
        user_id
    } else if let Some(email) = request.email.as_ref() {
        let row: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM users WHERE email = $1")
            .bind(email)
            .fetch_optional(&app_state.pg_pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
        row.ok_or(StatusCode::NOT_FOUND.into_response())?.0
    } else {
        return Err(StatusCode::BAD_REQUEST.into_response());
    };

    // Cap check before we touch org_memberships. Re-adding an existing
    // active member is treated as a role change and skipped by the
    // helper, so a PATCH-style call against an at-cap org still works.
    match user_cap::check_can_add_user(&app_state.pg_pool, org_id, user_id).await {
        Ok(()) => {}
        Err(UserCapError::Exceeded { cap, in_use }) => {
            warn!(
                org = %org_id,
                user = %user_id,
                cap, in_use,
                "add_member: user cap exceeded -> 409"
            );
            return Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "user_cap_exceeded",
                    "message": "End-user / sub-account cap reached for this organization. Remove an inactive member or contact your account owner to raise the cap.",
                    "cap": cap,
                    "in_use": in_use,
                })),
            )
                .into_response());
        }
        Err(UserCapError::Db(err)) => {
            error!(org = %org_id, error = ?err, "add_member: cap check db error");
            return Err(StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
    }

    sqlx::query(
        r#"
        INSERT INTO org_memberships (org_id, user_id, role, status, created_at, updated_at)
        VALUES ($1, $2, $3, 'active', NOW(), NOW())
        ON CONFLICT (org_id, user_id)
        DO UPDATE SET role = EXCLUDED.role, status = EXCLUDED.status, updated_at = NOW()
        "#,
    )
    .bind(org_id)
    .bind(user_id)
    .bind(request.role.as_str())
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;

    Ok(Json(serde_json::json!({"success": true})))
}

#[derive(Debug, Deserialize)]
pub struct SetUserCapRequest {
    /// `null` clears the cap (no enforcement). `0+` sets a hard cap.
    pub max_users: Option<i32>,
}

pub async fn get_org_user_cap(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<UserCapStatus>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let status = user_cap::status_for_org(&app_state.pg_pool, org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "get_org_user_cap: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(status))
}

pub async fn set_org_user_cap(
    State(app_state): State<AppState>,
    Extension(admin): Extension<InternalAdminAccess>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<SetUserCapRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !admin.0 {
        return Err(StatusCode::FORBIDDEN);
    }
    if let Some(v) = request.max_users {
        if v < 0 {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let updated = user_cap::set_org_cap(&app_state.pg_pool, org_id, request.max_users)
        .await
        .map_err(|err| {
            error!(org = %org_id, error = ?err, "set_org_user_cap: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    if !updated {
        return Err(StatusCode::NOT_FOUND);
    }
    info!(
        org = %org_id,
        new_cap = ?request.max_users,
        "set_org_user_cap: updated"
    );
    Ok(Json(json!({
        "org_id": org_id,
        "max_users": request.max_users,
        "updated": true,
    })))
}

pub async fn update_member(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
    JsonBody(request): JsonBody<UpdateMemberRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let actor_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, actor_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let affected = sqlx::query(
        "UPDATE org_memberships SET role = $1, updated_at = NOW() WHERE org_id = $2 AND user_id = $3",
    )
    .bind(request.role.as_str())
    .bind(org_id)
    .bind(member_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .rows_affected();

    if affected == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(serde_json::json!({"success": true})))
}

pub async fn remove_member(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let actor_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, actor_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    sqlx::query("DELETE FROM org_memberships WHERE org_id = $1 AND user_id = $2")
        .bind(org_id)
        .bind(member_id)
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(serde_json::json!({"success": true})))
}
