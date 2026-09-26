// Trading-desk CRUD + bot assignment.
//
// Risk limits for a desk are set via the existing
// POST /api/risk/limits with `scope_type: "desk"` and the desk_id as
// `scope_id` — no new endpoint needed for that. These endpoints
// manage the desk records themselves and the bot→desk attribution
// the risk service consults during pre-trade checks.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use serde::Deserialize;
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::desks::{Desk, DeskPatch, DeskService, NewDesk, ValidationError};
use crate::security::auth::{require_org_role, OrgRole, UserInfo};

#[derive(Debug, Deserialize, Default)]
pub struct ListDesksQuery {
    #[serde(default)]
    pub include_inactive: Option<bool>,
}

fn user_id(user: &UserInfo) -> Result<Uuid, StatusCode> {
    Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)
}

fn map_db_err(err: anyhow::Error) -> Response {
    if let Some(validation) = err.downcast_ref::<ValidationError>() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "desk_validation_failed",
                "message": validation.to_string(),
            })),
        )
            .into_response();
    }
    // Unique-violation (duplicate active desk name) surfaces as 409
    // so the UI can prompt the operator to pick a different name.
    if let Some(sqlx_err) = err.downcast_ref::<sqlx::Error>() {
        if let Some(db) = sqlx_err.as_database_error() {
            if db.code().as_deref() == Some("23505") {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "desk_name_taken",
                        "message": "Another active desk in this organization already has that name.",
                    })),
                )
                    .into_response();
            }
        }
    }
    error!(error = ?err, "desks API: db error -> 500");
    StatusCode::INTERNAL_SERVER_ERROR.into_response()
}

pub async fn create_desk(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<NewDesk>,
) -> Result<Json<Desk>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let service = DeskService::new(app_state.pg_pool.clone());
    match service.create(org_id, request, Some(uid)).await {
        Ok(desk) => {
            info!(org = %org_id, desk = %desk.desk_id, "create_desk: created");
            Ok(Json(desk))
        }
        Err(err) => Err(map_db_err(err)),
    }
}

pub async fn list_desks(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(query): Query<ListDesksQuery>,
) -> Result<Json<Vec<Desk>>, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = DeskService::new(app_state.pg_pool.clone());
    service
        .list(org_id, query.include_inactive.unwrap_or(false))
        .await
        .map(Json)
        .map_err(|err| {
            warn!(error = ?err, "list_desks: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })
}

pub async fn get_desk(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, desk_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Desk>, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = DeskService::new(app_state.pg_pool.clone());
    service
        .get(org_id, desk_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

pub async fn update_desk(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, desk_id)): Path<(Uuid, Uuid)>,
    JsonBody(patch): JsonBody<DeskPatch>,
) -> Result<Json<Desk>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let service = DeskService::new(app_state.pg_pool.clone());
    match service.update(org_id, desk_id, patch).await {
        Ok(Some(desk)) => Ok(Json(desk)),
        Ok(None) => Err(StatusCode::NOT_FOUND.into_response()),
        Err(err) => Err(map_db_err(err)),
    }
}

pub async fn delete_desk(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, desk_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = DeskService::new(app_state.pg_pool.clone());
    let deleted = service.delete(org_id, desk_id).await.map_err(|err| {
        warn!(error = ?err, "delete_desk: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

#[derive(Debug, Deserialize)]
pub struct AssignBotRequest {
    pub bot_id: Uuid,
}

pub async fn assign_bot_to_desk(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, desk_id)): Path<(Uuid, Uuid)>,
    JsonBody(request): JsonBody<AssignBotRequest>,
) -> Result<Json<serde_json::Value>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let service = DeskService::new(app_state.pg_pool.clone());
    match service
        .assign_bot(org_id, desk_id, request.bot_id, Some(uid))
        .await
    {
        Ok(assignment) => Ok(Json(json!({
            "bot_id": assignment.bot_id,
            "desk_id": assignment.desk_id,
            "org_id": assignment.org_id,
            "assigned_at": assignment.assigned_at,
        }))),
        Err(err) => {
            // Validation-shaped errors (desk missing / inactive) come back
            // as anyhow messages — surface as 409 so the client can
            // distinguish from a 500.
            warn!(error = ?err, "assign_bot_to_desk failed");
            Err((
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "desk_assignment_failed",
                    "message": err.to_string(),
                })),
            )
                .into_response())
        }
    }
}

pub async fn unassign_bot_from_desk(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, _desk_id, bot_id)): Path<(Uuid, Uuid, Uuid)>,
) -> Result<StatusCode, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = DeskService::new(app_state.pg_pool.clone());
    let removed = service.unassign_bot(org_id, bot_id).await.map_err(|err| {
        warn!(error = ?err, "unassign_bot_from_desk: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    if removed {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

pub async fn list_desk_bots(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, desk_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = DeskService::new(app_state.pg_pool.clone());
    let rows = service.list_bots(org_id, desk_id).await.map_err(|err| {
        warn!(error = ?err, "list_desk_bots: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(json!({ "bots": rows })))
}
