// SAML IdP configuration + SP metadata endpoints.
//
// Phase 1 surface only: read/write the org's IdP config and serve the
// SP metadata XML that the customer hands to their security team. The
// /login and /acs endpoints land in Phase 2.

use axum::{
    Form,
    Json as JsonBody,
    extract::{Extension, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Json, Redirect, Response},
};
use serde::Deserialize;
use serde_json::json;
use sqlx::PgPool;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::AppState;
use crate::saml::handshake::{
    extract_profile, make_login_form, make_logout_form, verify_logout_response,
    verify_response, HandshakeError, ProfileError, SamlProfile,
};
use crate::saml::service::{IdpConfig, IdpConfigPatch, NewIdpConfig, SamlService};
use crate::saml::{metadata, ValidationError, DEFAULT_NAME_ID_FORMAT};
use crate::security::auth::{OrgRole, UserInfo, UserTier, generate_jwt_token, require_org_role};
use crate::security::crypto::hash_password_secure;

fn user_id(user: &UserInfo) -> Result<Uuid, StatusCode> {
    Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST)
}

/// Public view augmented with the runtime-computed SP entity / ACS URL
/// so admins can see exactly what to register on the IdP side without
/// having to assemble it from environment knowledge.
#[derive(Debug, serde::Serialize)]
pub struct IdpConfigView {
    #[serde(flatten)]
    config: IdpConfig,
    sp_entity_id: String,
    sp_acs_url: String,
}

impl From<IdpConfig> for IdpConfigView {
    fn from(config: IdpConfig) -> Self {
        let sp_entity_id = config.sp_entity_id();
        let sp_acs_url = config.sp_acs_url();
        Self {
            config,
            sp_entity_id,
            sp_acs_url,
        }
    }
}

fn validation_response(err: ValidationError) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "saml_validation_failed",
            "message": err.to_string(),
        })),
    )
        .into_response()
}

pub async fn get_org_saml(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<Json<IdpConfigView>, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = SamlService::new(app_state.pg_pool.clone());
    let config = service
        .get(org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "get_org_saml: db error");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(config.into()))
}

pub async fn upsert_org_saml(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(request): JsonBody<NewIdpConfig>,
) -> Result<Json<IdpConfigView>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let service = SamlService::new(app_state.pg_pool.clone());
    match service.upsert(org_id, request, Some(uid)).await {
        Ok(config) => {
            info!(org = %org_id, "upsert_org_saml: applied");
            Ok(Json(config.into()))
        }
        Err(err) => {
            if let Some(v) = err.downcast_ref::<ValidationError>() {
                return Err(validation_response(match v {
                    ValidationError::Length { field, got, max } => {
                        ValidationError::Length { field, got: *got, max: *max }
                    }
                    ValidationError::UrlScheme { field, value } => {
                        ValidationError::UrlScheme { field, value: value.clone() }
                    }
                    ValidationError::Certificate { reason } => {
                        ValidationError::Certificate { reason }
                    }
                }));
            }
            error!(org = %org_id, error = ?err, "upsert_org_saml: db error");
            Err(StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}

pub async fn patch_org_saml(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    JsonBody(patch): JsonBody<IdpConfigPatch>,
) -> Result<Json<IdpConfigView>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
    let service = SamlService::new(app_state.pg_pool.clone());
    match service.update(org_id, patch).await {
        Ok(Some(config)) => Ok(Json(config.into())),
        Ok(None) => Err(StatusCode::NOT_FOUND.into_response()),
        Err(err) => {
            if let Some(v) = err.downcast_ref::<ValidationError>() {
                return Err(validation_response(match v {
                    ValidationError::Length { field, got, max } => {
                        ValidationError::Length { field, got: *got, max: *max }
                    }
                    ValidationError::UrlScheme { field, value } => {
                        ValidationError::UrlScheme { field, value: value.clone() }
                    }
                    ValidationError::Certificate { reason } => {
                        ValidationError::Certificate { reason }
                    }
                }));
            }
            error!(org = %org_id, error = ?err, "patch_org_saml: db error");
            Err(StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
    }
}

pub async fn delete_org_saml(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let uid = user_id(&user)?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Admin)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let service = SamlService::new(app_state.pg_pool.clone());
    let deleted = service.delete(org_id).await.map_err(|err| {
        warn!(org = %org_id, error = ?err, "delete_org_saml: db error");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

/// SP metadata XML for the org. Public — customers hand this URL to
/// their IdP team without needing to authenticate. Returns the
/// runtime-computed metadata regardless of whether an IdP config has
/// been stored (the customer often previews metadata before completing
/// the integration on their side). Uses the stored name_id_format when
/// a config exists; the default otherwise.
pub async fn get_sp_metadata(
    State(app_state): State<AppState>,
    Path(org_id): Path<Uuid>,
) -> Result<Response, StatusCode> {
    let service = SamlService::new(app_state.pg_pool.clone());
    let name_id_format = match service.get(org_id).await {
        Ok(Some(config)) => config.name_id_format,
        Ok(None) => DEFAULT_NAME_ID_FORMAT.to_string(),
        Err(err) => {
            warn!(org = %org_id, error = ?err, "get_sp_metadata: db error");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };
    let xml = metadata::sp_metadata_xml(org_id, &name_id_format);
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        "application/samlmetadata+xml; charset=utf-8".parse().unwrap(),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        format!("inline; filename=\"epochalquant-sp-metadata-{org_id}.xml\"")
            .parse()
            .unwrap(),
    );
    Ok((StatusCode::OK, headers, xml).into_response())
}

// ============================================================================
// Phase 2: handshake endpoints (login → IdP → ACS → session)
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct LoginQuery {
    /// Where to send the user after the round-trip lands at ACS.
    /// Defaults to the dashboard. We constrain this server-side to
    /// same-origin paths to block open-redirect abuse.
    #[serde(default)]
    pub relay_state: Option<String>,
}

fn safe_relay_state(raw: Option<&str>) -> String {
    let candidate = raw.map(str::trim).unwrap_or("");
    // Allow only same-origin paths. Reject anything that looks like an
    // off-domain redirect (protocol-relative `//evil.com`, absolute
    // `http://...`, or any string not starting with `/`).
    if candidate.starts_with('/') && !candidate.starts_with("//") {
        candidate.to_string()
    } else {
        "/dashboard".to_string()
    }
}

fn handshake_error_response(err: HandshakeError) -> Response {
    let (status, code) = match &err {
        HandshakeError::NotConfigured => (StatusCode::NOT_FOUND, "saml_not_configured"),
        HandshakeError::NotEnabled => (StatusCode::FORBIDDEN, "saml_not_enabled"),
        HandshakeError::SloNotConfigured => {
            (StatusCode::CONFLICT, "saml_slo_not_configured")
        }
        HandshakeError::BuildServiceProvider(_)
        | HandshakeError::AuthnRequest(_)
        | HandshakeError::LogoutRequest(_)
        | HandshakeError::MissingField(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "saml_handshake_failed")
        }
        HandshakeError::VerifyResponse(_) => (StatusCode::UNAUTHORIZED, "saml_verify_failed"),
        HandshakeError::VerifyLogoutResponse(_) => {
            (StatusCode::UNAUTHORIZED, "saml_slo_verify_failed")
        }
        HandshakeError::LogoutNotSuccessful(_) => {
            (StatusCode::BAD_GATEWAY, "saml_slo_not_successful")
        }
    };
    (
        status,
        Json(json!({
            "error": code,
            "message": err.to_string(),
        })),
    )
        .into_response()
}

/// GET /api/orgs/{org_id}/sso/saml/login?relay_state=/dashboard
///
/// Returns the auto-submitting HTTP-POST form that the browser
/// immediately submits to the IdP. We use POST binding (not Redirect)
/// because AuthnRequests can be large enough to exceed URL limits on
/// some IdPs, and the POST flow gives us a clean spot for `RelayState`.
pub async fn saml_login(
    State(app_state): State<AppState>,
    Path(org_id): Path<Uuid>,
    Query(query): Query<LoginQuery>,
) -> Result<Html<String>, Response> {
    let service = SamlService::new(app_state.pg_pool.clone());
    let config = service
        .get(org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "saml_login: db error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })?
        .ok_or_else(|| handshake_error_response(HandshakeError::NotConfigured))?;

    let relay = safe_relay_state(query.relay_state.as_deref());
    let html = make_login_form(&config, &relay).map_err(handshake_error_response)?;
    Ok(Html(html))
}

#[derive(Debug, Deserialize)]
pub struct AcsForm {
    #[serde(rename = "SAMLResponse")]
    pub saml_response: String,
    #[serde(rename = "RelayState", default)]
    pub relay_state: Option<String>,
}

/// POST /api/orgs/{org_id}/sso/saml/acs
///
/// The IdP POSTs the (signed) SAMLResponse here. We verify, JIT-
/// provision the user if needed, mint a JWT, set it as an httpOnly
/// cookie, and 303-redirect to the RelayState (defaults to dashboard).
pub async fn saml_acs(
    State(app_state): State<AppState>,
    Path(org_id): Path<Uuid>,
    headers: HeaderMap,
    Form(form): Form<AcsForm>,
) -> Result<Response, Response> {
    let service = SamlService::new(app_state.pg_pool.clone());
    let config = service
        .get(org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "saml_acs: db error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })?
        .ok_or_else(|| handshake_error_response(HandshakeError::NotConfigured))?;

    let assertion = verify_response(&config, &form.saml_response)
        .map_err(handshake_error_response)?;
    let profile = extract_profile(&config, &assertion).map_err(|err| {
        info!(org = %org_id, error = ?err, "saml_acs: missing email in assertion");
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "saml_missing_email",
                "message": err.to_string(),
            })),
        )
            .into_response()
    })?;

    let (user_id, username) = jit_provision_user(&app_state.pg_pool, org_id, &profile)
        .await
        .map_err(|err| {
            error!(org = %org_id, error = ?err, "saml_acs: JIT provisioning failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": "saml_provision_failed",
                    "message": err.to_string(),
                })),
            )
                .into_response()
        })?;

    // SAML user's tier is org-scoped via org_memberships; the JWT only
    // needs an account tier for rate-limiting purposes. Free is the
    // safe default — org membership unlocks the Business surface.
    let auth_token = generate_jwt_token(user_id, &username, UserTier::Free).map_err(|err| {
        error!(error = ?err, "saml_acs: JWT generation failed");
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    })?;

    if let Err(err) = crate::api::auth::persist_refresh_token(
        &app_state,
        user_id,
        &auth_token.refresh_token,
        &headers,
    )
    .await
    {
        warn!(error = ?err, "saml_acs: refresh-token persist failed (non-fatal)");
    }

    let relay = safe_relay_state(form.relay_state.as_deref());

    // Mirror the cookie attributes the auth module uses for password
    // login. Marking access_token httponly keeps it out of JS; the
    // `access_token_public` cookie lets the SPA see whether the user
    // is logged in without exposing the token value itself.
    let access_cookie = format!(
        "access_token={}; Path=/; Max-Age={}; SameSite=Lax; Secure; HttpOnly",
        auth_token.access_token, auth_token.expires_in
    );
    let public_cookie = format!(
        "access_token_public=1; Path=/; Max-Age={}; SameSite=Lax; Secure",
        auth_token.expires_in
    );

    let mut response = Redirect::to(&relay).into_response();
    let headers = response.headers_mut();
    headers.append(header::SET_COOKIE, access_cookie.parse().unwrap());
    headers.append(header::SET_COOKIE, public_cookie.parse().unwrap());
    info!(
        org = %org_id,
        user = %user_id,
        relay = %relay,
        "saml_acs: session established"
    );
    Ok(response)
}

/// Find an existing user by email (case-insensitive) or create one.
/// Always ensures an active org_memberships row for the SAML org so
/// the user can access the dashboard immediately after the round-trip.
async fn jit_provision_user(
    pool: &PgPool,
    org_id: Uuid,
    profile: &SamlProfile,
) -> Result<(Uuid, String), anyhow::Error> {
    let email = profile.email.trim().to_lowercase();
    if email.is_empty() {
        return Err(anyhow::anyhow!("empty email"));
    }

    // Email match wins over username match — SAML IdPs are authoritative
    // for email identity within an org.
    let existing: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT id, username FROM users WHERE LOWER(email) = $1 LIMIT 1",
    )
    .bind(&email)
    .fetch_optional(pool)
    .await?;

    let (user_id, username) = if let Some(row) = existing {
        row
    } else {
        // Generate a non-empty password hash; the user can never use
        // it (the SAML IdP is the only credential path), but the
        // schema requires it NOT NULL.
        let placeholder_secret = format!(
            "saml-no-password-{}-{}",
            Uuid::new_v4(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        let password_hash = hash_password_secure(&placeholder_secret)
            .map_err(|e| anyhow::anyhow!("password hash failed: {e}"))?;
        let new_id = Uuid::new_v4();
        let username = email.clone();
        sqlx::query(
            r#"
            INSERT INTO users (id, username, password_hash, email, tier)
            VALUES ($1, $2, $3, $4, 0)
            "#,
        )
        .bind(new_id)
        .bind(&username)
        .bind(&password_hash)
        .bind(&email)
        .execute(pool)
        .await?;
        (new_id, username)
    };

    // Idempotent org-membership upsert — re-runs of SAML login keep
    // status=active and don't change the role of an existing member.
    sqlx::query(
        r#"
        INSERT INTO org_memberships (org_id, user_id, role, status, created_at, updated_at)
        VALUES ($1, $2, 'trader', 'active', NOW(), NOW())
        ON CONFLICT (org_id, user_id) DO UPDATE
            SET status = 'active', updated_at = NOW()
        "#,
    )
    .bind(org_id)
    .bind(user_id)
    .execute(pool)
    .await?;

    Ok((user_id, username))
}

// ============================================================================
// Phase 3: Single Logout (SLO)
// ============================================================================

/// GET /api/orgs/{org_id}/sso/saml/logout?relay_state=/
///
/// Authenticated. Returns the auto-submitting HTML form that POSTs a
/// `LogoutRequest` to the IdP's SLO endpoint. The user must have logged
/// in via SAML for this to make sense; we look their email up by the
/// session's user_id, since the IdP keys its session on NameID.
pub async fn saml_logout(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(org_id): Path<Uuid>,
    Query(query): Query<LoginQuery>,
) -> Result<Html<String>, Response> {
    let uid = user_id(&user).map_err(|s| s.into_response())?;
    require_org_role(&app_state.pg_pool, org_id, uid, OrgRole::Viewer)
        .await
        .map_err(|_| StatusCode::FORBIDDEN.into_response())?;

    let service = SamlService::new(app_state.pg_pool.clone());
    let config = service
        .get(org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "saml_logout: db error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })?
        .ok_or_else(|| handshake_error_response(HandshakeError::NotConfigured))?;

    let email: Option<(Option<String>,)> =
        sqlx::query_as("SELECT email FROM users WHERE id = $1")
            .bind(uid)
            .fetch_optional(&app_state.pg_pool)
            .await
            .map_err(|err| {
                error!(error = ?err, "saml_logout: user lookup failed");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            })?;

    let email = email
        .and_then(|(e,)| e)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "saml_logout_no_email",
                    "message": "User has no email on file — cannot build LogoutRequest",
                })),
            )
                .into_response()
        })?;

    // We don't persist SAML SessionIndex yet (it's optional for SLO),
    // so omit it — IdPs we tested accept LogoutRequests without it and
    // log out the user-agent's whole session.
    let relay = safe_relay_state(query.relay_state.as_deref());
    let html = make_logout_form(&config, &email, None, &relay)
        .map_err(handshake_error_response)?;
    info!(org = %org_id, user = %uid, "saml_logout: emitted LogoutRequest form");
    Ok(Html(html))
}

#[derive(Debug, Deserialize)]
pub struct SlsForm {
    /// IdPs sometimes return a `SAMLResponse` (we initiated SLO) and
    /// sometimes a `SAMLRequest` (IdP-initiated SLO targeting us). We
    /// handle the common case — Response — and reject Request with a
    /// 400 until we ship the IdP-initiated SLO flow.
    #[serde(default, rename = "SAMLResponse")]
    pub saml_response: Option<String>,
    #[serde(default, rename = "SAMLRequest")]
    pub saml_request: Option<String>,
    #[serde(rename = "RelayState", default)]
    pub relay_state: Option<String>,
}

/// POST /api/orgs/{org_id}/sso/saml/sls
///
/// The IdP POSTs the `LogoutResponse` here after honoring our
/// LogoutRequest. We verify the signature, clear the session cookies,
/// and redirect to `RelayState` (defaults to `/`).
pub async fn saml_sls(
    State(app_state): State<AppState>,
    Path(org_id): Path<Uuid>,
    Form(form): Form<SlsForm>,
) -> Result<Response, Response> {
    let service = SamlService::new(app_state.pg_pool.clone());
    let config = service
        .get(org_id)
        .await
        .map_err(|err| {
            warn!(org = %org_id, error = ?err, "saml_sls: db error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })?
        .ok_or_else(|| handshake_error_response(HandshakeError::NotConfigured))?;

    if form.saml_request.is_some() && form.saml_response.is_none() {
        // IdP-initiated SLO — would need us to build our own
        // LogoutResponse and either redirect or render a confirmation
        // page. Out of scope for this release; reject loud so the
        // operator notices.
        return Err((
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({
                "error": "saml_idp_initiated_slo_unsupported",
                "message": "IdP-initiated SLO is not yet supported. \
                            Trigger logout from the SP side.",
            })),
        )
            .into_response());
    }

    let saml_response = form.saml_response.ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "saml_sls_missing_response",
                "message": "POST body had neither SAMLResponse nor SAMLRequest",
            })),
        )
            .into_response()
    })?;

    verify_logout_response(&config, &saml_response).map_err(handshake_error_response)?;

    let relay = safe_relay_state(form.relay_state.as_deref());

    // Expire both auth cookies. Mirroring the password-flow's cookie
    // attributes is important — Set-Cookie with a different Path or
    // SameSite would create a new cookie instead of clearing the
    // existing one.
    let kill_access = "access_token=; Path=/; Max-Age=0; SameSite=Lax; Secure; HttpOnly";
    let kill_public = "access_token_public=; Path=/; Max-Age=0; SameSite=Lax; Secure";

    let mut response = Redirect::to(&relay).into_response();
    let headers = response.headers_mut();
    headers.append(header::SET_COOKIE, kill_access.parse().unwrap());
    headers.append(header::SET_COOKIE, kill_public.parse().unwrap());
    info!(org = %org_id, relay = %relay, "saml_sls: session cleared, redirecting");
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_relay_state_only_accepts_same_origin_paths() {
        assert_eq!(safe_relay_state(Some("/dashboard")), "/dashboard");
        assert_eq!(safe_relay_state(Some("/orgs/abc/desks")), "/orgs/abc/desks");
        // Defaults
        assert_eq!(safe_relay_state(None), "/dashboard");
        assert_eq!(safe_relay_state(Some("")), "/dashboard");
        // Open-redirect attempts are rewritten to default
        assert_eq!(safe_relay_state(Some("https://evil.com")), "/dashboard");
        assert_eq!(safe_relay_state(Some("//evil.com")), "/dashboard");
        assert_eq!(safe_relay_state(Some("http://example.com")), "/dashboard");
        assert_eq!(safe_relay_state(Some("dashboard")), "/dashboard");
        // Trims whitespace then re-checks
        assert_eq!(safe_relay_state(Some("  /admin")), "/admin");
    }
}
