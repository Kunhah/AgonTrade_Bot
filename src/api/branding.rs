// Org branding API.
//
// Three endpoints:
//
//   GET  /api/public/branding/{org_id}    — unauthenticated; returns the
//        org's branding fields and nothing else. The frontend hits this
//        at boot for the active tenant so the dashboard renders with
//        the right colors and brand name *before* the user signs in.
//
//   GET  /api/orgs/{org_id}/branding      — authenticated, Viewer role;
//        same payload, but gated for completeness. Useful for admin
//        UIs that show the current state inside the authenticated app.
//
//   PUT  /api/orgs/{org_id}/branding      — authenticated, Admin role;
//        accepts a `BrandingPatch`. Fields absent in the JSON body are
//        left alone; fields set to `null` are cleared back to default;
//        fields with values are written. Returns the merged record.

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
use crate::branding::{Branding, BrandingPatch, BrandingService, ValidationError};
use crate::security::auth::{OrgRole, UserInfo, require_org_enterprise_tier, require_org_role};

pub async fn get_public_branding(
    State(app_state): State<AppState>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<Branding>, StatusCode> {
    let service = BrandingService::new(app_state.pg_pool.clone());
    let row = service.get(org_id).await.map_err(|err| {
        warn!(org = %org_id, error = ?err, "get_public_branding: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    row.map(Json).ok_or(StatusCode::NOT_FOUND)
}

pub async fn get_org_branding(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<Branding>, StatusCode> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = BrandingService::new(app_state.pg_pool.clone());
    let row = service.get(org_id).await.map_err(|err| {
        warn!(org = %org_id, error = ?err, "get_org_branding: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    row.map(Json).ok_or(StatusCode::NOT_FOUND)
}

pub async fn update_org_branding(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(patch): JsonBody<BrandingPatch>,
) -> Result<Json<Branding>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    // White-label branding is an Enterprise contract feature; writes gate on
    // the org's effective tier. Reads (org + public lookup) stay open so an
    // existing theme keeps rendering for tenants after a downgrade.
    require_org_enterprise_tier(&app_state.pg_pool, org_id)
        .await
        .map_err(|_| StatusCode::PAYMENT_REQUIRED.into_response())?;

    let service = BrandingService::new(app_state.pg_pool.clone());
    match service.update(org_id, patch).await {
        Ok(Some(merged)) => {
            info!(org = %org_id, "update_org_branding: applied");
            Ok(Json(merged))
        }
        Ok(None) => Err(StatusCode::NOT_FOUND.into_response()),
        Err(err) => {
            if let Some(validation) = err.downcast_ref::<ValidationError>() {
                let body = json!({
                    "error": "branding_validation_failed",
                    "message": validation.to_string(),
                });
                return Err((StatusCode::BAD_REQUEST, Json(body)).into_response());
            }
            error!(org = %org_id, error = ?err, "update_org_branding: db error");
            Err(StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}
