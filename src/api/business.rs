use axum::{extract::State, http::StatusCode, response::Json, Json as JsonBody};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::{lead_scoring, AppState};

#[derive(Debug, Deserialize)]
pub struct BusinessRequestPayload {
    pub org_name: String,
    pub contact_name: Option<String>,
    pub contact_email: String,
    pub contact_role: Option<String>,
    pub deployment: Option<String>,
    pub volume_estimate: Option<String>,
    pub notes: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct BusinessRequestResponse {
    pub success: bool,
    pub request_id: String,
}

pub async fn submit_business_request(
    State(app_state): State<AppState>,
    JsonBody(payload): JsonBody<BusinessRequestPayload>,
) -> Result<Json<BusinessRequestResponse>, StatusCode> {
    let org_name = payload.org_name.trim().to_string();
    let contact_email = payload.contact_email.trim().to_string();
    if org_name.is_empty() || contact_email.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !contact_email.contains('@') {
        return Err(StatusCode::BAD_REQUEST);
    }

    let request_id = Uuid::new_v4();
    let now = chrono::Utc::now().timestamp_millis();

    let insert_query = r#"
        INSERT INTO business_requests (
            request_id,
            org_name,
            contact_name,
            contact_email,
            contact_role,
            deployment,
            volume_estimate,
            notes,
            status,
            created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    let status = "new";
    app_state
        .cassandra
        .execute_void(
            insert_query,
            (
                request_id,
                org_name,
                normalize_optional(payload.contact_name),
                contact_email.clone(),
                normalize_optional(payload.contact_role),
                normalize_optional(payload.deployment),
                normalize_optional(payload.volume_estimate),
                normalize_optional(payload.notes),
                status,
                now,
            ),
            scylla::statement::Consistency::Quorum,
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    lead_scoring::track_email_event_best_effort(
        &app_state,
        contact_email.clone(),
        "business_request_submitted",
    )
    .await;

    Ok(Json(BusinessRequestResponse {
        success: true,
        request_id: request_id.to_string(),
    }))
}

fn normalize_optional(value: Option<String>) -> Option<String> {
    value.and_then(|v| {
        let trimmed = v.trim().to_string();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    })
}
