// Admin API for managing webhook subscriptions.
//
// All endpoints are org-scoped. RBAC:
//   read  endpoints require Viewer (or higher) in the org
//   write endpoints require Admin (or higher) in the org
//
// The plaintext signing secret is returned exactly twice in the
// lifecycle of a webhook: once on creation, once on rotation. After
// that it lives only as ciphertext in `org_webhooks.signing_secret_encrypted`.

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
use crate::webhooks::model::WebhookView;
use crate::webhooks::WebhookService;
use crate::workers::webhook_dispatcher::enqueue_test_ping;

const DELIVERY_LIST_DEFAULT_LIMIT: i64 = 50;
const DELIVERY_LIST_MAX_LIMIT: i64 = 500;

#[derive(Debug, Deserialize)]
pub struct CreateWebhookRequest {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub event_types: Vec<String>,
    #[serde(default)]
    pub max_attempts: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct CreateWebhookResponse {
    #[serde(flatten)]
    pub webhook: WebhookView,
    /// Plaintext signing secret. Surfaced exactly once at creation —
    /// store it on the subscriber side before dismissing this response.
    pub signing_secret: String,
}

#[derive(Debug, Deserialize, Default)]
pub struct UpdateWebhookRequest {
    pub name: Option<String>,
    pub url: Option<String>,
    pub event_types: Option<Vec<String>>,
    pub is_active: Option<bool>,
    pub max_attempts: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct RotateSecretResponse {
    pub webhook_id: Uuid,
    pub signing_secret: String,
}

#[derive(Debug, Serialize)]
pub struct TestPingResponse {
    pub webhook_id: Uuid,
    pub delivery_id: Option<Uuid>,
    pub already_enqueued: bool,
}

#[derive(Debug, Deserialize, Default)]
pub struct DeliveryListQuery {
    pub limit: Option<i64>,
}

fn user_id(user: &UserInfo) -> Result<Uuid, StatusCode> {
    Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)
}

fn webhook_service(state: &AppState) -> Result<WebhookService, StatusCode> {
    WebhookService::new(state.pg_pool.clone()).map_err(|err| {
        tracing::warn!("webhook service unavailable: {err:?}");
        StatusCode::SERVICE_UNAVAILABLE
    })
}

fn validate_url(url: &str) -> Result<(), StatusCode> {
    let lower = url.to_lowercase();
    if !(lower.starts_with("http://") || lower.starts_with("https://")) {
        return Err(StatusCode::BAD_REQUEST);
    }
    reqwest::Url::parse(url).map_err(|_| StatusCode::BAD_REQUEST)?;
    Ok(())
}

pub async fn create_webhook(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<CreateWebhookRequest>,
) -> Result<Json<CreateWebhookResponse>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;

    if request.name.trim().is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    validate_url(&request.url)?;
    let max_attempts = request.max_attempts.unwrap_or(7).clamp(1, 12);

    let service = webhook_service(&app_state)?;
    let (hook, secret) = service
        .create(
            org_id,
            request.name,
            request.url,
            request.event_types,
            max_attempts,
            Some(user_id),
        )
        .await
        .map_err(|err| {
            tracing::warn!("failed to create webhook: {err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(Json(CreateWebhookResponse {
        webhook: WebhookView::from(&hook),
        signing_secret: secret,
    }))
}

pub async fn list_webhooks(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<Vec<WebhookView>>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let hooks = service.list(org_id).await.map_err(|err| {
        tracing::warn!("failed to list webhooks: {err:?}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(hooks.iter().map(WebhookView::from).collect()))
}

pub async fn get_webhook(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, webhook_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<WebhookView>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let hook = service
        .get(org_id, webhook_id)
        .await
        .map_err(|err| {
            tracing::warn!("failed to fetch webhook: {err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(WebhookView::from(&hook)))
}

pub async fn update_webhook(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, webhook_id)): Path<(Uuid, Uuid)>,
    JsonBody(request): JsonBody<UpdateWebhookRequest>,
) -> Result<Json<WebhookView>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    if let Some(url) = request.url.as_deref() {
        validate_url(url)?;
    }
    if let Some(name) = request.name.as_deref() {
        if name.trim().is_empty() {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let max_attempts = request.max_attempts.map(|n| n.clamp(1, 12));

    let service = webhook_service(&app_state)?;
    let hook = service
        .update(
            org_id,
            webhook_id,
            request.name,
            request.url,
            request.event_types,
            request.is_active,
            max_attempts,
        )
        .await
        .map_err(|err| {
            tracing::warn!("failed to update webhook: {err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(WebhookView::from(&hook)))
}

pub async fn delete_webhook(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, webhook_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let deleted = service.delete(org_id, webhook_id).await.map_err(|err| {
        tracing::warn!("failed to delete webhook: {err:?}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

pub async fn rotate_webhook_secret(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, webhook_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<RotateSecretResponse>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let secret = service
        .rotate_secret(org_id, webhook_id)
        .await
        .map_err(|err| {
            tracing::warn!("failed to rotate webhook secret: {err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(RotateSecretResponse {
        webhook_id,
        signing_secret: secret,
    }))
}

pub async fn test_ping_webhook(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, webhook_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<TestPingResponse>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let hook = service
        .get(org_id, webhook_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let delivery_id = enqueue_test_ping(&service, &hook).await.map_err(|err| {
        tracing::warn!("failed to enqueue webhook test ping: {err:?}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(Json(TestPingResponse {
        webhook_id,
        already_enqueued: delivery_id.is_none(),
        delivery_id,
    }))
}

pub async fn list_deliveries(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, webhook_id)): Path<(Uuid, Uuid)>,
    Query(query): Query<DeliveryListQuery>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let limit = query
        .limit
        .unwrap_or(DELIVERY_LIST_DEFAULT_LIMIT)
        .clamp(1, DELIVERY_LIST_MAX_LIMIT);
    let rows = service
        .list_deliveries(org_id, webhook_id, limit)
        .await
        .map_err(|err| {
            tracing::warn!("failed to list webhook deliveries: {err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(serde_json::json!({ "deliveries": rows })))
}

#[derive(Debug, Serialize)]
pub struct RequeueResponse {
    pub delivery_id: Uuid,
    pub requeued: bool,
}

pub async fn requeue_delivery(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, delivery_id)): Path<(Uuid, Uuid)>,
) -> Result<Json<RequeueResponse>, StatusCode> {
    let user_id = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, user_id, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = webhook_service(&app_state)?;
    let requeued = service
        .requeue_delivery(org_id, delivery_id)
        .await
        .map_err(|err| {
            tracing::warn!("failed to requeue webhook delivery: {err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(RequeueResponse {
        delivery_id,
        requeued,
    }))
}
