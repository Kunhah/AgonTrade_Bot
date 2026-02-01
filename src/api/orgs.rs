use axum::{
    extract::{Extension, Path, State},
    http::StatusCode,
    response::Json,
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use chrono::Utc;
use scylla::statement::Consistency;
use scylla::DeserializeRow;

use crate::api::AppState;
use crate::security::auth::{UserInfo, OrgRole, require_org_role};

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

#[derive(Debug, Serialize, DeserializeRow)]
pub struct OrgRow {
    pub org_id: Uuid,
    pub name: String,
}

#[derive(Debug, Serialize, DeserializeRow)]
pub struct MembershipRow {
    pub org_id: Uuid,
    pub user_id: Uuid,
    pub role: String,
    pub status: Option<String>,
}

#[derive(Debug, DeserializeRow)]
struct UserByEmailRow {
    user_id: Uuid,
}

pub async fn create_org(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateOrgRequest>,
) -> Result<Json<OrgResponse>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let org_id = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();

    let insert_org = r#"
        INSERT INTO organizations (org_id, name, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(insert_org, (org_id, request.name.as_str(), "active", now, now), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let insert_member = r#"
        INSERT INTO org_memberships (org_id, user_id, role, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(
            insert_member,
            (org_id, user_id, "admin", "active", now, now),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let insert_member_by_user = r#"
        INSERT INTO org_memberships_by_user (user_id, org_id, role, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(
            insert_member_by_user,
            (user_id, org_id, "admin", "active", now, now),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(OrgResponse { org_id, name: request.name }))
}

pub async fn list_orgs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Json<Vec<OrgRow>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    let query = r#"
        SELECT org_id, role, status FROM org_memberships_by_user WHERE user_id = ?
    "#;

    #[derive(DeserializeRow)]
    struct MembershipByUserRow {
        org_id: Uuid,
        role: String,
        status: Option<String>,
    }

    let memberships: Vec<MembershipByUserRow> = app_state
        .cassandra
        .execute_typed(query, (user_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut orgs = Vec::new();
    for membership in memberships {
        if let Some(status) = membership.status.as_ref() {
            if status.eq_ignore_ascii_case("suspended") {
                continue;
            }
        }
        let org_query = "SELECT org_id, name FROM organizations WHERE org_id = ?";
        let rows: Vec<OrgRow> = app_state
            .cassandra
            .execute_typed(org_query, (membership.org_id,), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if let Some(row) = rows.into_iter().next() {
            orgs.push(row);
        }
    }

    Ok(Json(orgs))
}

pub async fn list_members(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<Vec<MembershipRow>>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.cassandra, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let query = "SELECT org_id, user_id, role, status FROM org_memberships WHERE org_id = ?";
    let rows: Vec<MembershipRow> = app_state
        .cassandra
        .execute_typed(query, (org_id,), Consistency::One)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(rows))
}

pub async fn add_member(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<AddMemberRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let actor_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.cassandra, org_id, actor_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let user_id = if let Some(user_id) = request.user_id {
        user_id
    } else if let Some(email) = request.email.as_ref() {
        let lookup = "SELECT user_id FROM users_by_email WHERE email = ?";
        let rows: Vec<UserByEmailRow> = app_state
            .cassandra
            .execute_typed(lookup, (email.as_str(),), Consistency::One)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        rows.into_iter().next().ok_or(StatusCode::NOT_FOUND)?.user_id
    } else {
        return Err(StatusCode::BAD_REQUEST);
    };

    let now = Utc::now().timestamp_millis();
    let insert_member = r#"
        INSERT INTO org_memberships (org_id, user_id, role, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(
            insert_member,
            (org_id, user_id, request.role.as_str(), "active", now, now),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let insert_member_by_user = r#"
        INSERT INTO org_memberships_by_user (user_id, org_id, role, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
    "#;

    app_state
        .cassandra
        .execute_void(
            insert_member_by_user,
            (user_id, org_id, request.role.as_str(), "active", now, now),
            Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(serde_json::json!({"success": true})))
}

pub async fn update_member(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
    JsonBody(request): JsonBody<UpdateMemberRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let actor_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.cassandra, org_id, actor_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let now = Utc::now().timestamp_millis();
    let query = r#"
        UPDATE org_memberships SET role = ?, updated_at = ?
        WHERE org_id = ? AND user_id = ?
    "#;

    app_state
        .cassandra
        .execute_void(query, (request.role.as_str(), now, org_id, member_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let query_by_user = r#"
        UPDATE org_memberships_by_user SET role = ?, updated_at = ?
        WHERE user_id = ? AND org_id = ?
    "#;

    app_state
        .cassandra
        .execute_void(query_by_user, (request.role.as_str(), now, member_id, org_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(serde_json::json!({"success": true})))
}

pub async fn remove_member(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let actor_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.cassandra, org_id, actor_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    let query = "DELETE FROM org_memberships WHERE org_id = ? AND user_id = ?";
    app_state
        .cassandra
        .execute_void(query, (org_id, member_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let query_by_user = "DELETE FROM org_memberships_by_user WHERE user_id = ? AND org_id = ?";
    app_state
        .cassandra
        .execute_void(query_by_user, (member_id, org_id), Consistency::Quorum)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(serde_json::json!({"success": true})))
}
