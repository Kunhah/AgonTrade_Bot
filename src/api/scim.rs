//! SCIM 2.0 provisioning (Users) — the companion to SAML SSO.
//!
//! Lets an IdP (Okta, Azure AD, OneLogin…) drive org membership over the
//! standard SCIM protocol: create provisions a user + membership (same
//! find-or-create-by-email semantics as SAML JIT), deactivate suspends the
//! membership, delete removes it. The PLATFORM user account is never
//! deleted — SCIM manages the org relationship, not the person.
//!
//! Base URL: `/api/orgs/{org_id}/scim/v2/Users`. Authenticate with an org
//! API key (`eq_live_…`, created in the org panel) whose issuer is an org
//! admin — the standard bearer header IdPs support. Enterprise feature,
//! same effective-tier gate as SAML.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

use crate::api::AppState;
use crate::security::auth::{require_org_enterprise_tier, require_org_role, OrgRole, UserInfo};

const USER_SCHEMA: &str = "urn:ietf:params:scim:schemas:core:2.0:User";
const LIST_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:ListResponse";
const ERROR_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:Error";

fn scim_error(status: StatusCode, detail: &str) -> Response {
    (
        status,
        Json(json!({
            "schemas": [ERROR_SCHEMA],
            "status": status.as_u16().to_string(),
            "detail": detail,
        })),
    )
        .into_response()
}

fn scim_user(user_id: Uuid, email: &str, active: bool, role: &str) -> Value {
    json!({
        "schemas": [USER_SCHEMA],
        "id": user_id.to_string(),
        "userName": email,
        "active": active,
        "emails": [{ "value": email, "primary": true }],
        // Non-standard but harmless extension so IdP admins can see the
        // org role SCIM granted.
        "urn:epochalquant:params:scim:orgRole": role,
        "meta": { "resourceType": "User" },
    })
}

/// Admin + Enterprise gate shared by every SCIM handler.
async fn scim_gate(app_state: &AppState, org_id: Uuid, user: &UserInfo) -> Result<(), Response> {
    let caller = Uuid::parse_str(&user.id)
        .map_err(|_| scim_error(StatusCode::UNAUTHORIZED, "Invalid credentials."))?;
    require_org_role(&app_state.pg_pool, org_id, caller, OrgRole::Admin)
        .await
        .map_err(|_| {
            scim_error(
                StatusCode::FORBIDDEN,
                "The credential used must belong to an admin of this organization.",
            )
        })?;
    require_org_enterprise_tier(&app_state.pg_pool, org_id)
        .await
        .map_err(|_| {
            scim_error(
                StatusCode::PAYMENT_REQUIRED,
                "SCIM provisioning is an Enterprise plan feature.",
            )
        })?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct MemberRow {
    user_id: Uuid,
    email: Option<String>,
    role: String,
    status: Option<String>,
}

async fn member_row(
    pg: &PgPool,
    org_id: Uuid,
    user_id: Uuid,
) -> Result<Option<MemberRow>, sqlx::Error> {
    sqlx::query_as::<_, MemberRow>(
        r#"
        SELECT m.user_id, u.email, m.role, m.status
        FROM org_memberships m
        LEFT JOIN users u ON u.id = m.user_id
        WHERE m.org_id = $1 AND m.user_id = $2
        "#,
    )
    .bind(org_id)
    .bind(user_id)
    .fetch_optional(pg)
    .await
}

fn member_to_scim(m: &MemberRow) -> Value {
    scim_user(
        m.user_id,
        m.email.as_deref().unwrap_or(""),
        m.status.as_deref().unwrap_or("active") != "suspended",
        &m.role,
    )
}

// ─────────────────────────── GET /Users ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    /// SCIM filter; only `userName eq "<email>"` is supported (what IdPs
    /// send to check existence before provisioning).
    #[serde(default)]
    pub filter: Option<String>,
    #[serde(default, rename = "startIndex")]
    pub start_index: Option<i64>,
    #[serde(default)]
    pub count: Option<i64>,
}

/// Extract the email from a `userName eq "x"` filter, or None for
/// unsupported filters.
fn parse_username_filter(filter: &str) -> Option<String> {
    let lower = filter.to_ascii_lowercase();
    let idx = lower.find("username eq ")?;
    let rest = filter[idx + "username eq ".len()..].trim();
    let unquoted = rest.trim_matches('"');
    if unquoted.is_empty() {
        None
    } else {
        Some(unquoted.to_ascii_lowercase())
    }
}

pub async fn list_users(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(params): Query<ListQuery>,
) -> Result<Response, Response> {
    scim_gate(&app_state, org_id, &user).await?;

    let email_filter = match params
        .filter
        .as_deref()
        .map(str::trim)
        .filter(|f| !f.is_empty())
    {
        Some(filter) => match parse_username_filter(filter) {
            Some(email) => Some(email),
            None => {
                return Err(scim_error(
                    StatusCode::BAD_REQUEST,
                    "Only the filter form `userName eq \"value\"` is supported.",
                ));
            }
        },
        None => None,
    };

    let rows: Vec<MemberRow> = if let Some(email) = &email_filter {
        sqlx::query_as(
            r#"
            SELECT m.user_id, u.email, m.role, m.status
            FROM org_memberships m
            LEFT JOIN users u ON u.id = m.user_id
            WHERE m.org_id = $1 AND LOWER(u.email) = $2
            "#,
        )
        .bind(org_id)
        .bind(email)
        .fetch_all(app_state.pg_reader())
        .await
    } else {
        sqlx::query_as(
            r#"
            SELECT m.user_id, u.email, m.role, m.status
            FROM org_memberships m
            LEFT JOIN users u ON u.id = m.user_id
            WHERE m.org_id = $1
            ORDER BY m.created_at ASC
            "#,
        )
        .bind(org_id)
        .fetch_all(app_state.pg_reader())
        .await
    }
    .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;

    // SCIM pagination is 1-based.
    let total = rows.len() as i64;
    let start = params.start_index.unwrap_or(1).max(1);
    let count = params.count.unwrap_or(100).clamp(0, 500);
    let resources: Vec<Value> = rows
        .iter()
        .skip((start - 1) as usize)
        .take(count as usize)
        .map(member_to_scim)
        .collect();

    Ok(Json(json!({
        "schemas": [LIST_SCHEMA],
        "totalResults": total,
        "startIndex": start,
        "itemsPerPage": resources.len(),
        "Resources": resources,
    }))
    .into_response())
}

// ─────────────────────────── POST /Users ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct CreateUserRequest {
    #[serde(rename = "userName")]
    pub user_name: String,
    #[serde(default = "default_true")]
    pub active: bool,
}

fn default_true() -> bool {
    true
}

pub async fn create_user(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<CreateUserRequest>,
) -> Result<Response, Response> {
    scim_gate(&app_state, org_id, &user).await?;

    let email = request.user_name.trim().to_lowercase();
    if email.is_empty() || !email.contains('@') {
        return Err(scim_error(
            StatusCode::BAD_REQUEST,
            "userName must be the member's email address.",
        ));
    }

    // Same find-or-create-by-email semantics as SAML JIT provisioning
    // (api/saml.rs jit_provision_user): the IdP is authoritative for email
    // identity within an org, and the seat cap is enforced for NEW members.
    let existing: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM users WHERE LOWER(email) = $1 LIMIT 1")
            .bind(&email)
            .fetch_optional(&app_state.pg_pool)
            .await
            .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;

    let user_id = match existing {
        Some((id,)) => id,
        None => {
            let placeholder_secret = format!("scim-no-password-{}", Uuid::new_v4());
            let password_hash = crate::security::crypto::hash_password_secure(&placeholder_secret)
                .map_err(|_| {
                    scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Provisioning failed.")
                })?;
            let new_id = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO users (id, username, password_hash, email, tier) VALUES ($1, $2, $3, $4, 0) ON CONFLICT DO NOTHING",
            )
            .bind(new_id)
            .bind(&email)
            .bind(&password_hash)
            .bind(&email)
            .execute(&app_state.pg_pool)
            .await
            .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;
            let (id,): (Uuid,) =
                sqlx::query_as("SELECT id FROM users WHERE LOWER(email) = $1 LIMIT 1")
                    .bind(&email)
                    .fetch_one(&app_state.pg_pool)
                    .await
                    .map_err(|_| {
                        scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error.")
                    })?;
            id
        }
    };

    if let Ok(Some(existing_member)) = member_row(&app_state.pg_pool, org_id, user_id).await {
        // SCIM: creating an existing resource is a 409 with uniqueness cause.
        let _ = existing_member;
        return Err(scim_error(
            StatusCode::CONFLICT,
            "A member with this userName already exists in the organization.",
        ));
    }

    // Seat cap (NULL max_users = no cap), same rule as SAML JIT. Enforce the
    // cap and the INSERT atomically: without this, two concurrent POST /Users
    // both read `active < max_users` and both insert, over-provisioning past
    // the cap. Lock the organizations row (FOR UPDATE) so the count → insert is
    // serialized per org.
    let mut tx = app_state
        .pg_pool
        .begin()
        .await
        .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;
    let cap: Option<Option<i64>> =
        sqlx::query_scalar("SELECT max_users FROM organizations WHERE org_id = $1 FOR UPDATE")
            .bind(org_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;
    if let Some(Some(max_users)) = cap {
        let active: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM org_memberships WHERE org_id = $1 AND status = 'active'",
        )
        .bind(org_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;
        if active >= max_users {
            // `tx` drops here → the row lock is released via rollback.
            return Err(scim_error(
                StatusCode::CONFLICT,
                "The organization's seat cap has been reached.",
            ));
        }
    }

    let status = if request.active {
        "active"
    } else {
        "suspended"
    };
    sqlx::query(
        r#"
        INSERT INTO org_memberships (org_id, user_id, role, status, created_at, updated_at)
        VALUES ($1, $2, 'viewer', $3, NOW(), NOW())
        ON CONFLICT (org_id, user_id) DO UPDATE SET status = EXCLUDED.status, updated_at = NOW()
        "#,
    )
    .bind(org_id)
    .bind(user_id)
    .bind(status)
    .execute(&mut *tx)
    .await
    .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;
    tx.commit()
        .await
        .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;

    crate::observability::org_audit::record(
        &app_state.pg_pool,
        org_id,
        Uuid::parse_str(&user.id).ok(),
        "scim.user_provisioned",
        "org_membership",
        json!({ "user_id": user_id, "email": email, "active": request.active }),
    )
    .await
    .ok();

    Ok((
        StatusCode::CREATED,
        Json(scim_user(user_id, &email, request.active, "viewer")),
    )
        .into_response())
}

// ───────────────────── GET / PATCH / PUT / DELETE /Users/{id} ─────────────────────

pub async fn get_user(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
) -> Result<Response, Response> {
    scim_gate(&app_state, org_id, &user).await?;
    let member = member_row(&app_state.pg_pool, org_id, member_id)
        .await
        .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?
        .ok_or_else(|| scim_error(StatusCode::NOT_FOUND, "User not found."))?;
    Ok(Json(member_to_scim(&member)).into_response())
}

/// Pull the desired `active` value out of a SCIM PATCH (Okta/Azure both send
/// `Operations: [{op: replace, value: {active: false}}]` or a path form).
fn patch_active_value(body: &Value) -> Option<bool> {
    let operations = body.get("Operations")?.as_array()?;
    for op in operations {
        let kind = op.get("op").and_then(Value::as_str).unwrap_or("");
        if !kind.eq_ignore_ascii_case("replace") && !kind.eq_ignore_ascii_case("add") {
            continue;
        }
        // Azure sends booleans as capitalized strings ("True"/"False");
        // Rust's bool parser is lowercase-only, so normalize first.
        let parse_bool = |v: &Value| -> Option<bool> {
            match v {
                Value::Bool(b) => Some(*b),
                Value::String(s) => s.trim().to_ascii_lowercase().parse().ok(),
                _ => None,
            }
        };
        let path = op.get("path").and_then(Value::as_str).unwrap_or("");
        if path.eq_ignore_ascii_case("active") {
            if let Some(active) = op.get("value").and_then(|v| parse_bool(v)) {
                return Some(active);
            }
        }
        if let Some(active) = op
            .get("value")
            .and_then(|v| v.get("active"))
            .and_then(|v| parse_bool(v))
        {
            return Some(active);
        }
    }
    None
}

pub async fn patch_user(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
    JsonBody(body): JsonBody<Value>,
) -> Result<Response, Response> {
    scim_gate(&app_state, org_id, &user).await?;
    let member = member_row(&app_state.pg_pool, org_id, member_id)
        .await
        .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?
        .ok_or_else(|| scim_error(StatusCode::NOT_FOUND, "User not found."))?;

    // `active` is the only attribute SCIM manages here (role changes go
    // through org admins, email through the user). PUT bodies carry a top-
    // level `active`; PATCH bodies carry Operations.
    let desired_active = body
        .get("active")
        .and_then(Value::as_bool)
        .or_else(|| patch_active_value(&body));
    let Some(active) = desired_active else {
        return Ok(Json(member_to_scim(&member)).into_response());
    };

    let status = if active { "active" } else { "suspended" };
    sqlx::query(
        "UPDATE org_memberships SET status = $1, updated_at = NOW() WHERE org_id = $2 AND user_id = $3",
    )
    .bind(status)
    .bind(org_id)
    .bind(member_id)
    .execute(&app_state.pg_pool)
    .await
    .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;

    crate::observability::org_audit::record(
        &app_state.pg_pool,
        org_id,
        Uuid::parse_str(&user.id).ok(),
        if active {
            "scim.user_activated"
        } else {
            "scim.user_deactivated"
        },
        "org_membership",
        json!({ "user_id": member_id }),
    )
    .await
    .ok();

    let refreshed = member_row(&app_state.pg_pool, org_id, member_id)
        .await
        .ok()
        .flatten()
        .unwrap_or(member);
    Ok(Json(member_to_scim(&refreshed)).into_response())
}

pub async fn delete_user(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path((org_id, member_id)): Path<(Uuid, Uuid)>,
) -> Result<Response, Response> {
    scim_gate(&app_state, org_id, &user).await?;
    let deleted = sqlx::query("DELETE FROM org_memberships WHERE org_id = $1 AND user_id = $2")
        .bind(org_id)
        .bind(member_id)
        .execute(&app_state.pg_pool)
        .await
        .map_err(|_| scim_error(StatusCode::INTERNAL_SERVER_ERROR, "Database error."))?;
    if deleted.rows_affected() == 0 {
        return Err(scim_error(StatusCode::NOT_FOUND, "User not found."));
    }

    crate::observability::org_audit::record(
        &app_state.pg_pool,
        org_id,
        Uuid::parse_str(&user.id).ok(),
        "scim.user_deprovisioned",
        "org_membership",
        json!({ "user_id": member_id }),
    )
    .await
    .ok();

    Ok(StatusCode::NO_CONTENT.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn username_filter_parses_standard_form() {
        assert_eq!(
            parse_username_filter("userName eq \"Ana@Example.com\""),
            Some("ana@example.com".to_string())
        );
        assert_eq!(parse_username_filter("displayName eq \"x\""), None);
    }

    #[test]
    fn patch_active_handles_okta_and_azure_shapes() {
        // Okta: value object
        let okta = serde_json::json!({
            "Operations": [{ "op": "replace", "value": { "active": false } }]
        });
        assert_eq!(patch_active_value(&okta), Some(false));
        // Azure: path + string value
        let azure = serde_json::json!({
            "Operations": [{ "op": "Replace", "path": "active", "value": "True" }]
        });
        assert_eq!(patch_active_value(&azure), Some(true));
    }
}
