//! Trackable QR codes for admin marketing campaigns.
//!
//! Admins (via the Vault panel / internal-admin gateway) create a named QR code
//! that points at a `target_path` on the site. The generated QR encodes the
//! public tracking URL `{base}/r/{code}`. When scanned:
//!
//!   1. `GET /r/{code}` records a *scan* and 302-redirects to `target_path`.
//!   2. A `qr_ref={code}` cookie is set so a later registration is attributed
//!      as a *conversion* — regardless of which page the visitor lands on.
//!
//! Counters live denormalized on `qr_codes` for fast listing; `qr_code_events`
//! keeps the per-event audit trail. Conversion attribution is idempotent (one
//! conversion per user per code) via a partial unique index.

use axum::{
    extract::{Extension, Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tracing::warn;
use uuid::Uuid;

use crate::{
    api::AppState,
    security::auth::{require_internal_admin, InternalAdminAccess},
};

const QR_REF_COOKIE: &str = "qr_ref";
/// 30 days — how long a scan stays attributable to a later registration.
const QR_REF_COOKIE_MAX_AGE_SECS: i64 = 60 * 60 * 24 * 30;

#[derive(Debug, Deserialize)]
pub struct CreateQrCodeRequest {
    pub name: String,
    /// Where scanners are sent — a site-relative path (`/register`) or an
    /// absolute URL (`https://...`).
    pub target_path: String,
    /// Optional custom slug; auto-generated when omitted.
    pub code: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct QrCodeSummary {
    pub id: String,
    pub code: String,
    pub name: String,
    pub target_path: String,
    pub is_active: bool,
    pub scan_count: i64,
    pub conversion_count: i64,
    pub conversion_rate: f64,
    pub tracking_url: String,
    pub created_at_ms: i64,
}

struct QrCodeRow {
    id: Uuid,
    code: String,
    name: String,
    target_path: String,
    is_active: bool,
    scan_count: i64,
    conversion_count: i64,
    created_at_ms: i64,
}

fn row_to_summary(row: QrCodeRow, base_url: &str) -> QrCodeSummary {
    let conversion_rate = if row.scan_count > 0 {
        row.conversion_count as f64 / row.scan_count as f64
    } else {
        0.0
    };
    QrCodeSummary {
        tracking_url: tracking_url(base_url, &row.code),
        id: row.id.to_string(),
        code: row.code,
        name: row.name,
        target_path: row.target_path,
        is_active: row.is_active,
        scan_count: row.scan_count,
        conversion_count: row.conversion_count,
        conversion_rate,
        created_at_ms: row.created_at_ms,
    }
}

// --------------------------------------------------------------------------
// Admin endpoints (guarded by InternalAdminAccess, like users::admin_*)
// --------------------------------------------------------------------------

pub async fn admin_list_qr_codes(
    Extension(app_state): Extension<AppState>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    headers: HeaderMap,
) -> Result<Json<Vec<QrCodeSummary>>, StatusCode> {
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }
    let base_url = public_base_url(&headers);

    let rows = sqlx::query(
        r#"
        SELECT id, code, name, target_path, is_active, scan_count, conversion_count,
               (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at_ms
        FROM qr_codes
        ORDER BY created_at DESC
        LIMIT 500
        "#,
    )
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let summaries = rows
        .into_iter()
        .map(|r| {
            row_to_summary(
                QrCodeRow {
                    id: r.get("id"),
                    code: r.get("code"),
                    name: r.get("name"),
                    target_path: r.get("target_path"),
                    is_active: r.get("is_active"),
                    scan_count: r.get("scan_count"),
                    conversion_count: r.get("conversion_count"),
                    created_at_ms: r.get("created_at_ms"),
                },
                &base_url,
            )
        })
        .collect();

    Ok(Json(summaries))
}

pub async fn admin_create_qr_code(
    Extension(app_state): Extension<AppState>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    headers: HeaderMap,
    JsonBody(request): JsonBody<CreateQrCodeRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }

    let name = request.name.trim().to_string();
    if name.is_empty() || name.len() > 120 {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "Name is required (max 120 chars)."
        })));
    }

    let target_path = match normalize_target_path(&request.target_path) {
        Some(value) => value,
        None => {
            return Ok(Json(serde_json::json!({
                "success": false,
                "error": "Target must be a site path starting with '/' or an http(s) URL."
            })));
        }
    };

    let code = match request
        .code
        .as_deref()
        .map(str::trim)
        .filter(|c| !c.is_empty())
    {
        Some(custom) => {
            if !is_valid_code(custom) {
                return Ok(Json(serde_json::json!({
                    "success": false,
                    "error": "Code must be 3-40 chars: letters, digits, '-' or '_'."
                })));
            }
            custom.to_string()
        }
        None => generate_code(),
    };

    let base_url = public_base_url(&headers);

    let inserted = sqlx::query(
        r#"
        INSERT INTO qr_codes (code, name, target_path)
        VALUES ($1, $2, $3)
        ON CONFLICT (code) DO NOTHING
        RETURNING id, code, name, target_path, is_active, scan_count, conversion_count,
                  (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at_ms
        "#,
    )
    .bind(&code)
    .bind(&name)
    .bind(&target_path)
    .fetch_optional(app_state.pg_writer())
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let Some(r) = inserted else {
        return Ok(Json(serde_json::json!({
            "success": false,
            "error": "That code is already in use. Choose another."
        })));
    };

    let summary = row_to_summary(
        QrCodeRow {
            id: r.get("id"),
            code: r.get("code"),
            name: r.get("name"),
            target_path: r.get("target_path"),
            is_active: r.get("is_active"),
            scan_count: r.get("scan_count"),
            conversion_count: r.get("conversion_count"),
            created_at_ms: r.get("created_at_ms"),
        },
        &base_url,
    );

    Ok(Json(
        serde_json::json!({ "success": true, "qr_code": summary }),
    ))
}

pub async fn admin_delete_qr_code(
    Extension(app_state): Extension<AppState>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }
    let qr_id = Uuid::parse_str(id.trim()).map_err(|_| StatusCode::BAD_REQUEST)?;

    let result = sqlx::query("DELETE FROM qr_codes WHERE id = $1")
        .bind(qr_id)
        .execute(app_state.pg_writer())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if result.rows_affected() == 0 {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Json(serde_json::json!({ "success": true })))
}

/// Returns the QR image (SVG) encoding the public tracking URL for `code`.
pub async fn admin_get_qr_svg(
    Extension(app_state): Extension<AppState>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    headers: HeaderMap,
    Path(code): Path<String>,
) -> Result<Response, StatusCode> {
    if require_internal_admin(internal_admin).is_err() {
        return Err(StatusCode::FORBIDDEN);
    }
    let code = code.trim().to_string();
    if !is_valid_code(&code) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let exists: Option<(String,)> = sqlx::query_as("SELECT code FROM qr_codes WHERE code = $1")
        .bind(&code)
        .fetch_optional(app_state.pg_reader())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if exists.is_none() {
        return Err(StatusCode::NOT_FOUND);
    }

    let url = tracking_url(&public_base_url(&headers), &code);
    let svg = render_qr_svg(&url).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok((
        [
            (header::CONTENT_TYPE, "image/svg+xml; charset=utf-8"),
            (header::CACHE_CONTROL, "private, max-age=300"),
        ],
        svg,
    )
        .into_response())
}

// --------------------------------------------------------------------------
// Public redirect + scan tracking
// --------------------------------------------------------------------------

/// `GET /r/{code}` — record a scan, drop an attribution cookie, and 302 to the
/// campaign target. Unknown/inactive codes redirect home without tracking.
pub async fn redirect_and_track(
    State(state): State<AppState>,
    Path(code): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !is_valid_code(&code) {
        return redirect_response("/", None);
    }

    // Atomically bump the scan counter and fetch the destination. Only active
    // codes count — inactive/unknown fall through to a plain home redirect.
    let row = sqlx::query(
        r#"
        UPDATE qr_codes
        SET scan_count = scan_count + 1, updated_at = NOW()
        WHERE code = $1 AND is_active = TRUE
        RETURNING id, target_path
        "#,
    )
    .bind(&code)
    .fetch_optional(state.pg_writer())
    .await;

    let (qr_id, target_path) = match row {
        Ok(Some(r)) => (r.get::<Uuid, _>("id"), r.get::<String, _>("target_path")),
        Ok(None) => return redirect_response("/", None),
        Err(err) => {
            warn!("qr scan update failed for code {code}: {err}");
            return redirect_response("/", None);
        }
    };

    // Best-effort scan-event log; never block the redirect on it.
    let referrer = header_str(&headers, header::REFERER);
    let user_agent = header_str(&headers, header::USER_AGENT);
    if let Err(err) = sqlx::query(
        "INSERT INTO qr_code_events (qr_id, event_type, referrer, user_agent) VALUES ($1, 'scan', $2, $3)",
    )
    .bind(qr_id)
    .bind(referrer)
    .bind(user_agent)
    .execute(state.pg_writer())
    .await
    {
        warn!("qr scan event insert failed for code {code}: {err}");
    }

    let location = append_qr_param(&target_path, &code);
    redirect_response(&location, Some(&code))
}

/// Best-effort conversion attribution from the `qr_ref` cookie, called after a
/// successful registration. Idempotent per (code, user) via the partial unique
/// index; failures are swallowed so they never break registration.
pub async fn record_conversion_from_cookie(state: &AppState, headers: &HeaderMap, user_id: Uuid) {
    let Some(code) = cookie_value(headers, QR_REF_COOKIE) else {
        return;
    };
    if !is_valid_code(&code) {
        return;
    }

    let qr_id: Option<(Uuid,)> = match sqlx::query_as("SELECT id FROM qr_codes WHERE code = $1")
        .bind(&code)
        .fetch_optional(state.pg_writer())
        .await
    {
        Ok(value) => value,
        Err(err) => {
            warn!("qr conversion lookup failed for code {code}: {err}");
            return;
        }
    };
    let Some((qr_id,)) = qr_id else {
        return;
    };

    // The partial unique index makes this insert a no-op on a repeat conversion.
    let inserted = sqlx::query(
        "INSERT INTO qr_code_events (qr_id, event_type, user_id) VALUES ($1, 'conversion', $2) \
         ON CONFLICT (qr_id, user_id) WHERE event_type = 'conversion' DO NOTHING",
    )
    .bind(qr_id)
    .bind(user_id)
    .execute(state.pg_writer())
    .await;

    match inserted {
        Ok(result) if result.rows_affected() > 0 => {
            if let Err(err) = sqlx::query(
                "UPDATE qr_codes SET conversion_count = conversion_count + 1, updated_at = NOW() WHERE id = $1",
            )
            .bind(qr_id)
            .execute(state.pg_writer())
            .await
            {
                warn!("qr conversion counter bump failed for code {code}: {err}");
            }
        }
        Ok(_) => {} // already counted for this user
        Err(err) => warn!("qr conversion insert failed for code {code}: {err}"),
    }
}

// --------------------------------------------------------------------------
// Helpers
// --------------------------------------------------------------------------

fn is_valid_code(code: &str) -> bool {
    let len = code.len();
    (3..=40).contains(&len)
        && code
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn generate_code() -> String {
    // 10 hex chars from a v4 UUID — collision-improbable, and the UNIQUE
    // constraint plus ON CONFLICT guard catches the rare clash.
    Uuid::new_v4().simple().to_string()[..10].to_string()
}

/// Accepts a site-relative path (must start with `/`) or an absolute http(s)
/// URL. Returns the normalized value, or `None` if invalid.
fn normalize_target_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 512 {
        return None;
    }
    if trimmed.starts_with("https://") || trimmed.starts_with("http://") {
        return Some(trimmed.to_string());
    }
    if trimmed.starts_with('/') {
        return Some(trimmed.to_string());
    }
    None
}

fn tracking_url(base_url: &str, code: &str) -> String {
    format!("{}/r/{}", base_url.trim_end_matches('/'), code)
}

/// Public base URL for the tracking link. Prefers an explicit env var, then
/// falls back to the request `Host` header (assuming https).
fn public_base_url(headers: &HeaderMap) -> String {
    for key in ["PUBLIC_BASE_URL", "APP_BASE_URL", "FRONTEND_BASE_URL"] {
        if let Ok(value) = std::env::var(key) {
            let value = value.trim().trim_end_matches('/');
            if !value.is_empty() {
                return value.to_string();
            }
        }
    }
    if let Some(host) = header_str(headers, header::HOST) {
        if !host.is_empty() {
            let scheme = if host.starts_with("localhost") || host.starts_with("127.0.0.1") {
                "http"
            } else {
                "https"
            };
            return format!("{scheme}://{host}");
        }
    }
    "https://epochalquant.com".to_string()
}

fn append_qr_param(target: &str, code: &str) -> String {
    let sep = if target.contains('?') { '&' } else { '?' };
    format!("{target}{sep}qr={code}")
}

fn render_qr_svg(data: &str) -> Result<String, qrcode::types::QrError> {
    use qrcode::render::svg;
    use qrcode::QrCode;
    let code = QrCode::new(data.as_bytes())?;
    Ok(code
        .render::<svg::Color>()
        .min_dimensions(256, 256)
        .dark_color(svg::Color("#0b0e14"))
        .light_color(svg::Color("#ffffff"))
        .build())
}

fn redirect_response(location: &str, qr_ref: Option<&str>) -> Response {
    let mut headers = HeaderMap::new();
    if let Ok(value) = location.parse() {
        headers.insert(header::LOCATION, value);
    }
    if let Some(code) = qr_ref {
        let cookie = format!(
            "{QR_REF_COOKIE}={code}; Path=/; Max-Age={QR_REF_COOKIE_MAX_AGE_SECS}; SameSite=Lax"
        );
        if let Ok(value) = cookie.parse() {
            headers.insert(header::SET_COOKIE, value);
        }
    }
    (StatusCode::FOUND, headers).into_response()
}

fn header_str(headers: &HeaderMap, key: header::HeaderName) -> Option<String> {
    headers
        .get(key)
        .and_then(|value| value.to_str().ok())
        .map(|s| s.to_string())
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let part = part.trim();
        if let Some((k, v)) = part.split_once('=') {
            if k.trim() == name {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}
