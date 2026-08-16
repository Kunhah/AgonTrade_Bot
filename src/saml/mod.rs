// SAML 2.0 SSO integration.
//
// Phase 1 (this release):
//   - org_saml_idp_configs table + validation + service
//   - SP metadata XML generator (`metadata.rs`) — customers hand the
//     emitted XML to their IdP team to register EpochalQuant as a
//     Service Provider on their side
//   - Admin API to upsert / view / clear the per-org IdP config
//
// Phase 2 (next release):
//   - AuthnRequest generation (SP-initiated flow)
//   - ACS endpoint receiving SAMLResponse + signature verification
//     against the stored x509 cert
//   - Just-in-time user provisioning via the attribute_mapping
//
// Phase 3 (this release):
//   - Single Logout (SLO) flow — POST-binding LogoutRequest to the IdP,
//     LogoutResponse verification on our SLS endpoint
//
// Future:
//   - AuthnRequest signing + certificate rotation tooling
//   - Email-domain → org-id lookup for the unbranded login surface

pub mod handshake;
pub mod metadata;
pub mod service;
pub mod validation;

pub use handshake::{
    assertion_attributes, assertion_name_id, build_service_provider, extract_profile,
    make_login_form, make_logout_form, verify_logout_response, verify_response,
    HandshakeError, ProfileError, SamlProfile,
};
pub use service::{IdpConfig, IdpConfigPatch, SamlService};
pub use validation::ValidationError;

/// Default NameID format. The most portable choice across major IdPs
/// (Okta, Azure AD, Google Workspace, OneLogin).
pub const DEFAULT_NAME_ID_FORMAT: &str =
    "urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress";

/// Returns the configured SAML issuer base URL or a sensible fallback.
/// Used to derive sp_entity_id and sp_acs_url at runtime so a custom
/// domain swap doesn't require a DB migration.
pub fn issuer_base_url() -> String {
    std::env::var("SAML_ISSUER_BASE_URL")
        .ok()
        .map(|s| s.trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "https://api.epochalquant.com".to_string())
}

pub fn sp_entity_id_for(org_id: uuid::Uuid) -> String {
    format!("{}/orgs/{}", issuer_base_url(), org_id)
}

pub fn sp_acs_url_for(org_id: uuid::Uuid) -> String {
    format!(
        "{}/api/orgs/{}/sso/saml/acs",
        issuer_base_url(),
        org_id
    )
}

pub fn sp_sls_url_for(org_id: uuid::Uuid) -> String {
    format!(
        "{}/api/orgs/{}/sso/saml/sls",
        issuer_base_url(),
        org_id
    )
}
