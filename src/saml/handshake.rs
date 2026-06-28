// SAML handshake: AuthnRequest generation + SAMLResponse verification.
//
// We use `samael` for both the request side (AuthnRequest XML + HTTP-POST
// auto-submitting form) and, critically, the response side: XML
// signature verification against the per-org IdP certificate via
// libxmlsec1. Rolling our own XML signature verification is the classic
// SAML vulnerability vector (signature wrapping, canonicalization
// confusion, XSLT abuse), so we deliberately delegate to a well-tested
// library here.

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose;
use samael::crypto::{Crypto, CryptoProvider, ReduceMode, decode_x509_cert};
use samael::metadata::{
    EntityDescriptor, HTTP_POST_BINDING, IdpSsoDescriptor, KeyDescriptor, Endpoint,
};
use samael::key_info::{KeyInfo, X509Data};
use samael::service_provider::ServiceProvider;
use samael::schema::{Assertion, Issuer, LogoutRequest, LogoutResponse, NameID};
use samael::traits::ToXml;
use uuid::Uuid;

use crate::saml::service::IdpConfig;
use crate::saml::{sp_acs_url_for, sp_entity_id_for};

/// SAML 2.0 status URN that means "the IdP completed the logout".
pub const SAML_STATUS_SUCCESS: &str = "urn:oasis:names:tc:SAML:2.0:status:Success";

/// NameID format default — emailAddress. We don't try to round-trip the
/// exact format the IdP used at login (we'd have to persist it on the
/// session) because the OASIS Single Logout profile lets us re-derive
/// it from the user's email. IdPs we tested (Okta, Azure AD, Google,
/// OneLogin) all accept the emailAddress format on LogoutRequest.
pub const DEFAULT_LOGOUT_NAMEID_FORMAT: &str =
    "urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress";

#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    #[error("SAML config missing for org")]
    NotConfigured,
    #[error("SAML SSO not enabled for org")]
    NotEnabled,
    #[error("failed to build service provider: {0}")]
    BuildServiceProvider(String),
    #[error("failed to generate AuthnRequest: {0}")]
    AuthnRequest(String),
    #[error("SAMLResponse parse / signature verification failed: {0}")]
    VerifyResponse(String),
    #[error("SAML assertion is missing required field: {0}")]
    MissingField(&'static str),
    #[error("IdP did not advertise an SLO endpoint")]
    SloNotConfigured,
    #[error("failed to build LogoutRequest: {0}")]
    LogoutRequest(String),
    #[error("LogoutResponse parse / signature verification failed: {0}")]
    VerifyLogoutResponse(String),
    #[error("LogoutResponse Status was not Success: {0}")]
    LogoutNotSuccessful(String),
}

/// Strip the PEM envelope + whitespace, returning the inner base64 the
/// way samael's `KeyDescriptor.x509_data.certificates` wants it.
fn pem_to_b64_der(pem: &str) -> String {
    pem.lines()
        .filter(|line| {
            !line.starts_with("-----BEGIN") && !line.starts_with("-----END")
        })
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("")
}

/// Build a samael `ServiceProvider` from our stored per-org IdP
/// configuration. The IdP metadata is reconstructed from the
/// individual fields we store rather than caching a parsed
/// EntityDescriptor — this keeps our schema small and lets us tweak
/// the binding choice or SLO URL without re-storing the whole XML.
pub fn build_service_provider(
    config: &IdpConfig,
) -> Result<ServiceProvider, HandshakeError> {
    let signing_cert = pem_to_b64_der(&config.idp_x509_certificate);
    if signing_cert.is_empty() {
        return Err(HandshakeError::BuildServiceProvider(
            "no base64 body inside IdP certificate PEM".to_string(),
        ));
    }

    let mut single_logout_services = Vec::new();
    if let Some(slo) = &config.idp_slo_url {
        if !slo.trim().is_empty() {
            single_logout_services.push(Endpoint {
                binding: HTTP_POST_BINDING.to_string(),
                location: slo.clone(),
                response_location: None,
            });
        }
    }

    let idp_descriptor = IdpSsoDescriptor {
        id: None,
        valid_until: None,
        cache_duration: None,
        protocol_support_enumeration: Some(
            "urn:oasis:names:tc:SAML:2.0:protocol".to_string(),
        ),
        error_url: None,
        signature: None,
        key_descriptors: vec![KeyDescriptor {
            key_use: Some("signing".to_string()),
            key_info: KeyInfo {
                id: None,
                x509_data: Some(X509Data {
                    certificates: vec![signing_cert],
                }),
            },
            encryption_methods: None,
        }],
        organization: None,
        contact_people: Vec::new(),
        artifact_resolution_service: Vec::new(),
        single_logout_services,
        manage_name_id_services: Vec::new(),
        name_id_formats: vec![config.name_id_format.clone()],
        want_authn_requests_signed: None,
        single_sign_on_services: vec![Endpoint {
            binding: HTTP_POST_BINDING.to_string(),
            location: config.idp_sso_url.clone(),
            response_location: None,
        }],
        name_id_mapping_services: Vec::new(),
        assertion_id_request_services: Vec::new(),
        attribute_profiles: Vec::new(),
        attributes: Vec::new(),
    };

    let idp_metadata = EntityDescriptor {
        entity_id: Some(config.idp_entity_id.clone()),
        id: None,
        signature: None,
        valid_until: None,
        cache_duration: None,
        role_descriptors: None,
        idp_sso_descriptors: Some(vec![idp_descriptor]),
        sp_sso_descriptors: None,
        authn_authority_descriptors: None,
        attribute_authority_descriptors: None,
        pdp_descriptors: None,
        affiliation_descriptors: None,
        contact_person: None,
        organization: None,
    };

    let sp = ServiceProvider {
        entity_id: Some(sp_entity_id_for(config.org_id)),
        key: None,
        certificate: None,
        intermediates: None,
        metadata_url: None,
        acs_url: Some(sp_acs_url_for(config.org_id)),
        slo_url: None,
        idp_metadata,
        authn_name_id_format: Some(config.name_id_format.clone()),
        metadata_valid_duration: None,
        force_authn: false,
        // We accept IdP-initiated POSTs in addition to SP-initiated ones,
        // so we don't need to maintain a server-side cache of pending
        // request_ids in this release. Signature verification + the
        // IssueInstant freshness window are doing the security work.
        allow_idp_initiated: true,
        contact_person: None,
        max_issue_delay: chrono::Duration::seconds(120),
        max_clock_skew: chrono::Duration::seconds(180),
    };
    Ok(sp)
}

/// Build the HTML the browser auto-submits to the IdP's SSO URL.
/// The form carries the base64-encoded AuthnRequest as `SAMLRequest`
/// and our caller-provided `relay_state` (typically the post-login
/// dashboard path).
pub fn make_login_form(
    config: &IdpConfig,
    relay_state: &str,
) -> Result<String, HandshakeError> {
    if !config.is_enabled {
        return Err(HandshakeError::NotEnabled);
    }
    let sp = build_service_provider(config)?;
    let authn_request = sp
        .make_authentication_request(&config.idp_sso_url)
        .map_err(|e| HandshakeError::AuthnRequest(e.to_string()))?;
    let html = authn_request
        .post(relay_state)
        .map_err(|e| HandshakeError::AuthnRequest(e.to_string()))?
        .ok_or_else(|| {
            HandshakeError::AuthnRequest("AuthnRequest had no destination".to_string())
        })?;
    Ok(html)
}

/// Parse + signature-verify a SAMLResponse from the IdP. Returns the
/// validated assertion. The cryptographic verification happens inside
/// samael (against the cert we configured on the SP via
/// `idp_metadata`) — if it fails, we fail closed.
pub fn verify_response(
    config: &IdpConfig,
    saml_response_b64: &str,
) -> Result<Assertion, HandshakeError> {
    if !config.is_enabled {
        return Err(HandshakeError::NotEnabled);
    }
    let sp = build_service_provider(config)?;
    let assertion = sp
        .parse_base64_response(saml_response_b64, None)
        .map_err(|e| HandshakeError::VerifyResponse(e.to_string()))?;
    Ok(assertion)
}

/// Extract attribute values from the validated assertion, keyed by the
/// Attribute `Name` (and `FriendlyName` as a fallback alias). Multi-
/// valued attributes are joined as Vec<String> in insertion order.
pub fn assertion_attributes(assertion: &Assertion) -> HashMap<String, Vec<String>> {
    let mut out = HashMap::new();
    let Some(statements) = &assertion.attribute_statements else {
        return out;
    };
    for statement in statements {
        for attr in &statement.attributes {
            let values: Vec<String> = attr
                .values
                .iter()
                .filter_map(|v| v.value.clone())
                .collect();
            if values.is_empty() {
                continue;
            }
            if let Some(name) = &attr.name {
                out.entry(name.clone()).or_insert_with(Vec::new).extend(values.clone());
            }
            if let Some(friendly) = &attr.friendly_name {
                out.entry(friendly.clone()).or_insert_with(Vec::new).extend(values);
            }
        }
    }
    out
}

/// Pull the Subject NameID — typically the email address for the
/// `emailAddress` name_id_format we default to.
pub fn assertion_name_id(assertion: &Assertion) -> Option<String> {
    assertion
        .subject
        .as_ref()
        .and_then(|s| s.name_id.as_ref())
        .map(|n| n.value.clone())
}

/// Resolved profile after applying the org's `attribute_mapping`.
/// Field names match common SAML conventions; the mapping JSON tells
/// us which SAML Attribute Name to look up for each one.
#[derive(Debug, Clone, Default)]
pub struct SamlProfile {
    pub email: String,
    pub display_name: Option<String>,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub raw_attributes: HashMap<String, Vec<String>>,
}

#[derive(Debug, thiserror::Error)]
pub enum ProfileError {
    #[error("SAML assertion provided no resolvable email — set attribute_mapping.email or have the IdP send NameID with the emailAddress format")]
    MissingEmail,
    #[error("SAML assertion resolved to a value that is not an email address — map attribute_mapping.email to an email-valued attribute, or set the IdP NameID format to emailAddress")]
    InvalidEmail,
}

/// Cheap structural check that a resolved identity looks like an email.
/// We deliberately keep this loose (one `@`, a `.` in the domain, no
/// spaces) — the goal is to reject opaque/persistent NameIDs that would
/// otherwise become a user's primary key, not to fully RFC-validate.
fn looks_like_email(value: &str) -> bool {
    let mut parts = value.split('@');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(local), Some(domain), None) => {
            !local.is_empty()
                && domain.contains('.')
                && !domain.starts_with('.')
                && !domain.ends_with('.')
                && !value.chars().any(char::is_whitespace)
        }
        _ => false,
    }
}

/// Apply `attribute_mapping` to a validated assertion to produce a
/// `SamlProfile`. Falls back to the Subject NameID for email when the
/// mapping doesn't name an attribute or the named attribute is empty.
pub fn extract_profile(
    config: &IdpConfig,
    assertion: &Assertion,
) -> Result<SamlProfile, ProfileError> {
    let attrs = assertion_attributes(assertion);
    let mapping = &config.attribute_mapping.0;

    let lookup = |internal_field: &str| -> Option<String> {
        let saml_attr_name = mapping.get(internal_field).and_then(|v| v.as_str())?;
        attrs.get(saml_attr_name).and_then(|vals| vals.first().cloned())
    };

    let email = lookup("email")
        .or_else(|| assertion_name_id(assertion))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(ProfileError::MissingEmail)?;

    // Reject opaque/persistent NameIDs (and any non-email value) before
    // they become a freshly-provisioned user's primary key.
    if !looks_like_email(&email) {
        return Err(ProfileError::InvalidEmail);
    }

    Ok(SamlProfile {
        email,
        display_name: lookup("display_name").or_else(|| lookup("name")),
        first_name: lookup("first_name").or_else(|| lookup("given_name")),
        last_name: lookup("last_name").or_else(|| lookup("surname")),
        raw_attributes: attrs,
    })
}

/// Build the unsigned `<samlp:LogoutRequest>` XML the SP sends to the
/// IdP to start Single Logout. `name_id_value` is the user identifier
/// the IdP authenticated under (typically the email). `session_index`
/// is optional — when the IdP issued one inside `<AuthnStatement>` we
/// should echo it, but most flows accept the request without it.
///
/// The result is plain XML; pair with `make_logout_form` to get the
/// auto-submitting POST form.
pub fn build_logout_request_xml(
    config: &IdpConfig,
    name_id_value: &str,
    session_index: Option<&str>,
) -> Result<String, HandshakeError> {
    let slo_destination = config
        .idp_slo_url
        .clone()
        .filter(|s| !s.trim().is_empty())
        .ok_or(HandshakeError::SloNotConfigured)?;

    let request = LogoutRequest {
        id: Some(format!("_{}", Uuid::new_v4().simple())),
        version: Some("2.0".to_string()),
        issue_instant: Some(chrono::Utc::now()),
        destination: Some(slo_destination),
        issuer: Some(Issuer {
            value: Some(sp_entity_id_for(config.org_id)),
            ..Default::default()
        }),
        // We intentionally don't sign the LogoutRequest — same posture
        // as AuthnRequest in Phase 2. Signature would require an SP
        // private key we don't mint yet. SLO endpoints almost always
        // run over TLS, and the IdP re-authenticates the user-agent
        // via session cookies before honoring the request.
        signature: None,
        session_index: session_index.map(|s| s.to_string()),
        name_id: Some(NameID {
            format: Some(DEFAULT_LOGOUT_NAMEID_FORMAT.to_string()),
            value: name_id_value.to_string(),
        }),
    };

    request
        .to_string()
        .map_err(|e| HandshakeError::LogoutRequest(format!("{e:?}")))
}

/// Auto-submitting HTTP-POST form for the LogoutRequest. Mirrors the
/// shape `AuthnRequest::post` produces so the browser experience stays
/// identical (one POST, then the IdP either redirects back to our SLS
/// endpoint or shows its own logout confirmation page).
pub fn make_logout_form(
    config: &IdpConfig,
    name_id_value: &str,
    session_index: Option<&str>,
    relay_state: &str,
) -> Result<String, HandshakeError> {
    if !config.is_enabled {
        return Err(HandshakeError::NotEnabled);
    }
    let slo_url = config
        .idp_slo_url
        .clone()
        .filter(|s| !s.trim().is_empty())
        .ok_or(HandshakeError::SloNotConfigured)?;
    let xml = build_logout_request_xml(config, name_id_value, session_index)?;
    let encoded = general_purpose::STANDARD.encode(xml.as_bytes());
    // Same template AuthnRequest uses — `RelayState` is a free-form
    // string the IdP echoes back, which we use to know where to send
    // the user after the round-trip completes.
    let html = format!(
        r#"<!doctype html>
<html><body>
<form method="post" action="{action}" id="SAMLRequestForm">
    <input type="hidden" name="SAMLRequest" value="{encoded}" />
    <input type="hidden" name="RelayState" value="{relay}" />
    <input id="SAMLSubmitButton" type="submit" value="Submit" />
</form>
<script>
    document.getElementById('SAMLSubmitButton').style.visibility="hidden";
    document.getElementById('SAMLRequestForm').submit();
</script>
</body></html>"#,
        action = html_attr_escape(&slo_url),
        encoded = html_attr_escape(&encoded),
        relay = html_attr_escape(relay_state),
    );
    Ok(html)
}

/// Minimal HTML attribute escaper. The values we substitute are URLs we
/// generated and a base64 blob, so the input character set is already
/// safe — this is belt-and-braces against future callers passing user
/// content into `RelayState`.
fn html_attr_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// Verify a `<samlp:LogoutResponse>` returned from the IdP.
///
/// Steps:
///   1. base64-decode the form-encoded `SAMLResponse` value.
///   2. Run xmlsec signature verification against the configured IdP
///      cert. If the IdP didn't sign the LogoutResponse, we don't have
///      cryptographic proof and we fail closed — same security posture
///      as `verify_response` for the SAMLResponse on login.
///   3. Parse the (now-reduced) XML and confirm the Status value is
///      `urn:oasis:names:tc:SAML:2.0:status:Success`.
pub fn verify_logout_response(
    config: &IdpConfig,
    saml_response_b64: &str,
) -> Result<(), HandshakeError> {
    if !config.is_enabled {
        return Err(HandshakeError::NotEnabled);
    }

    let xml_bytes = general_purpose::STANDARD
        .decode(saml_response_b64.trim().as_bytes())
        .map_err(|e| {
            HandshakeError::VerifyLogoutResponse(format!("base64 decode: {e}"))
        })?;
    let raw_xml = std::str::from_utf8(&xml_bytes).map_err(|e| {
        HandshakeError::VerifyLogoutResponse(format!("utf-8 decode: {e}"))
    })?;

    let cert_b64 = pem_to_b64_der(&config.idp_x509_certificate);
    if cert_b64.is_empty() {
        return Err(HandshakeError::VerifyLogoutResponse(
            "no base64 body inside IdP certificate PEM".to_string(),
        ));
    }
    let cert = decode_x509_cert(&cert_b64).map_err(|e| {
        HandshakeError::VerifyLogoutResponse(format!("certificate decode: {e}"))
    })?;

    let reduced = Crypto::reduce_xml_to_signed(
        raw_xml,
        &[cert],
        ReduceMode::ValidateAndMarkNoAncestors,
    )
    .map_err(|e| HandshakeError::VerifyLogoutResponse(format!("signature: {e}")))?;

    let response: LogoutResponse = reduced.parse().map_err(|e| {
        HandshakeError::VerifyLogoutResponse(format!("parse LogoutResponse: {e:?}"))
    })?;

    let status_value = response
        .status
        .as_ref()
        .and_then(|s| s.status_code.value.as_deref())
        .unwrap_or("");
    if status_value != SAML_STATUS_SUCCESS {
        return Err(HandshakeError::LogoutNotSuccessful(status_value.to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::types::Json as SqlxJson;

    const FIXTURE_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
        MIIDazCCAlOgAwIBAgIUVzZkk/y4kPmExample0wDQYJKoZIhvcNAQELBQAw\n\
        RTELMAkGA1UEBhMCVVMxEzARBgNVBAgMClNvbWUtU3RhdGUxITAfBgNVBAoMGElu\n\
        -----END CERTIFICATE-----";

    fn fixture_config(enabled: bool, mapping: serde_json::Value) -> IdpConfig {
        IdpConfig {
            org_id: Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap(),
            is_enabled: enabled,
            idp_entity_id: "https://idp.example.com/saml".to_string(),
            idp_sso_url: "https://idp.example.com/sso".to_string(),
            idp_slo_url: None,
            idp_x509_certificate: FIXTURE_PEM.to_string(),
            name_id_format:
                "urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress".to_string(),
            attribute_mapping: SqlxJson(mapping),
            created_by: None,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn pem_to_b64_strips_envelope_and_whitespace() {
        let pem = "-----BEGIN CERTIFICATE-----\nAAAA\nBBBB\n  CCCC  \n-----END CERTIFICATE-----\n";
        assert_eq!(pem_to_b64_der(pem), "AAAABBBBCCCC");
    }

    #[test]
    fn pem_to_b64_empty_when_only_envelope() {
        let pem = "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----";
        assert_eq!(pem_to_b64_der(pem), "");
    }

    #[test]
    fn build_service_provider_returns_err_for_empty_cert() {
        let mut config = fixture_config(true, serde_json::json!({}));
        config.idp_x509_certificate =
            "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----".to_string();
        // ServiceProvider doesn't implement Debug so we can't use
        // unwrap_err here; match on the variant directly.
        match build_service_provider(&config) {
            Err(HandshakeError::BuildServiceProvider(_)) => (),
            Err(other) => panic!("expected BuildServiceProvider, got {other:?}"),
            Ok(_) => panic!("expected error, got Ok"),
        }
    }

    #[test]
    fn build_service_provider_populates_idp_metadata() {
        let config = fixture_config(true, serde_json::json!({}));
        let sp = match build_service_provider(&config) {
            Ok(sp) => sp,
            Err(e) => panic!("SP should build: {e:?}"),
        };
        assert_eq!(
            sp.idp_metadata.entity_id.as_deref(),
            Some("https://idp.example.com/saml")
        );
        let descriptors = sp.idp_metadata.idp_sso_descriptors.unwrap();
        assert_eq!(descriptors.len(), 1);
        let d = &descriptors[0];
        assert_eq!(d.single_sign_on_services.len(), 1);
        assert_eq!(d.single_sign_on_services[0].location, "https://idp.example.com/sso");
        assert_eq!(d.key_descriptors.len(), 1);
        assert!(d.key_descriptors[0].is_signing());
        assert_eq!(
            sp.acs_url.as_deref(),
            Some(sp_acs_url_for(config.org_id).as_str())
        );
        assert!(sp.allow_idp_initiated);
    }

    #[test]
    fn make_login_form_refuses_disabled_config() {
        let config = fixture_config(false, serde_json::json!({}));
        let err = make_login_form(&config, "/").unwrap_err();
        assert!(matches!(err, HandshakeError::NotEnabled));
    }

    #[test]
    fn assertion_attributes_handles_multi_value_and_friendly_alias() {
        use samael::attribute::{Attribute, AttributeValue};
        use samael::schema::AttributeStatement;
        let attribute_statement = AttributeStatement {
            attributes: vec![
                Attribute {
                    friendly_name: Some("Email".to_string()),
                    name: Some("urn:oid:0.9.2342.19200300.100.1.3".to_string()),
                    name_format: None,
                    values: vec![AttributeValue {
                        attribute_type: None,
                        value: Some("alice@example.com".to_string()),
                    }],
                },
                Attribute {
                    friendly_name: None,
                    name: Some("groups".to_string()),
                    name_format: None,
                    values: vec![
                        AttributeValue {
                            attribute_type: None,
                            value: Some("engineering".to_string()),
                        },
                        AttributeValue {
                            attribute_type: None,
                            value: Some("trading".to_string()),
                        },
                    ],
                },
            ],
        };
        let assertion = Assertion {
            id: "id".into(),
            issue_instant: chrono::Utc::now(),
            version: "2.0".into(),
            issuer: samael::schema::Issuer::default(),
            signature: None,
            subject: None,
            conditions: None,
            authn_statements: None,
            attribute_statements: Some(vec![attribute_statement]),
        };
        let attrs = assertion_attributes(&assertion);
        // Available by both the formal Name and the friendly alias
        assert_eq!(
            attrs.get("urn:oid:0.9.2342.19200300.100.1.3"),
            Some(&vec!["alice@example.com".to_string()])
        );
        assert_eq!(attrs.get("Email"), Some(&vec!["alice@example.com".to_string()]));
        // Multi-valued attribute keeps order
        assert_eq!(
            attrs.get("groups"),
            Some(&vec!["engineering".to_string(), "trading".to_string()])
        );
    }

    fn assertion_with_email(email: &str) -> Assertion {
        use samael::attribute::{Attribute, AttributeValue};
        use samael::schema::{AttributeStatement, Subject};
        Assertion {
            id: "id".into(),
            issue_instant: chrono::Utc::now(),
            version: "2.0".into(),
            issuer: samael::schema::Issuer::default(),
            signature: None,
            subject: Some(Subject {
                name_id: Some(samael::schema::SubjectNameID {
                    format: Some(
                        "urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress".into(),
                    ),
                    value: email.into(),
                }),
                subject_confirmations: None,
            }),
            conditions: None,
            authn_statements: None,
            attribute_statements: Some(vec![AttributeStatement {
                attributes: vec![
                    Attribute {
                        friendly_name: None,
                        name: Some("custom_email".to_string()),
                        name_format: None,
                        values: vec![AttributeValue {
                            attribute_type: None,
                            value: Some(format!("custom-{email}")),
                        }],
                    },
                    Attribute {
                        friendly_name: None,
                        name: Some("first".to_string()),
                        name_format: None,
                        values: vec![AttributeValue {
                            attribute_type: None,
                            value: Some("Alice".to_string()),
                        }],
                    },
                ],
            }]),
        }
    }

    #[test]
    fn extract_profile_prefers_mapped_attribute_over_name_id() {
        let config = fixture_config(
            true,
            serde_json::json!({"email": "custom_email", "first_name": "first"}),
        );
        let assertion = assertion_with_email("alice@example.com");
        let profile = extract_profile(&config, &assertion).expect("profile resolves");
        assert_eq!(profile.email, "custom-alice@example.com");
        assert_eq!(profile.first_name.as_deref(), Some("Alice"));
    }

    #[test]
    fn extract_profile_falls_back_to_name_id_when_no_mapping() {
        let config = fixture_config(true, serde_json::json!({}));
        let assertion = assertion_with_email("bob@example.com");
        let profile = extract_profile(&config, &assertion).expect("falls back to NameID");
        assert_eq!(profile.email, "bob@example.com");
    }

    #[test]
    fn extract_profile_errors_when_neither_mapping_nor_name_id() {
        let config = fixture_config(true, serde_json::json!({}));
        let mut assertion = assertion_with_email("");
        assertion.subject = None;
        let err = extract_profile(&config, &assertion).unwrap_err();
        assert!(matches!(err, ProfileError::MissingEmail));
    }

    #[test]
    fn extract_profile_rejects_opaque_non_email_name_id() {
        // A persistent/opaque NameID (no '@') must not become a user's
        // primary key — reject with InvalidEmail.
        let config = fixture_config(true, serde_json::json!({}));
        let assertion = assertion_with_email("0pAqUe-Persistent-Id-1234567890");
        let err = extract_profile(&config, &assertion).unwrap_err();
        assert!(matches!(err, ProfileError::InvalidEmail));
    }

    #[test]
    fn looks_like_email_accepts_real_addresses_and_rejects_junk() {
        assert!(looks_like_email("alice@example.com"));
        assert!(looks_like_email("a.b+tag@sub.example.co.uk"));
        // No domain dot
        assert!(!looks_like_email("alice@localhost"));
        // No '@'
        assert!(!looks_like_email("opaque-name-id"));
        // Empty local part / trailing dot / whitespace / double '@'
        assert!(!looks_like_email("@example.com"));
        assert!(!looks_like_email("alice@example."));
        assert!(!looks_like_email("alice @example.com"));
        assert!(!looks_like_email("a@b@example.com"));
    }

    fn enabled_with_slo(slo: Option<&str>) -> IdpConfig {
        let mut c = fixture_config(true, serde_json::json!({}));
        c.idp_slo_url = slo.map(|s| s.to_string());
        c
    }

    #[test]
    fn build_logout_request_xml_errors_when_no_slo_url() {
        let config = enabled_with_slo(None);
        match build_logout_request_xml(&config, "alice@example.com", None) {
            Err(HandshakeError::SloNotConfigured) => (),
            other => panic!("expected SloNotConfigured, got {other:?}"),
        }
    }

    #[test]
    fn build_logout_request_xml_errors_when_slo_url_blank() {
        let config = enabled_with_slo(Some("   "));
        match build_logout_request_xml(&config, "alice@example.com", None) {
            Err(HandshakeError::SloNotConfigured) => (),
            other => panic!("expected SloNotConfigured, got {other:?}"),
        }
    }

    #[test]
    fn build_logout_request_xml_produces_well_formed_xml() {
        let config = enabled_with_slo(Some("https://idp.example.com/slo"));
        let xml = build_logout_request_xml(
            &config,
            "alice@example.com",
            Some("session-42"),
        )
        .expect("xml should build");
        // Root element name + protocol namespace
        assert!(
            xml.contains("saml2p:LogoutRequest"),
            "missing LogoutRequest root: {xml}"
        );
        assert!(xml.contains("urn:oasis:names:tc:SAML:2.0:protocol"));
        // Required attributes
        assert!(xml.contains("Version=\"2.0\""));
        assert!(xml.contains(r#"Destination="https://idp.example.com/slo""#));
        // Subject identifier + session index pass through
        assert!(xml.contains("alice@example.com"));
        assert!(xml.contains("session-42"));
        // Issuer matches our derived SP entity ID
        assert!(xml.contains(&sp_entity_id_for(config.org_id)));
        // Samael serializes SessionIndex as a child <saml2p:SessionIndex>
        // element but its deserializer expects an `@SessionIndex`
        // attribute, so the round-trip is asymmetric. The wire format
        // (child element) is what most IdPs actually expect, so we
        // assert on the raw XML rather than a parsed round-trip.
        let parsed: LogoutRequest = xml.parse().expect("LogoutRequest should round-trip");
        assert_eq!(parsed.version.as_deref(), Some("2.0"));
        assert_eq!(parsed.destination.as_deref(), Some("https://idp.example.com/slo"));
        assert_eq!(
            parsed.name_id.as_ref().map(|n| n.value.as_str()),
            Some("alice@example.com")
        );
        assert!(
            xml.contains("<saml2p:SessionIndex>session-42</saml2p:SessionIndex>"),
            "SessionIndex element missing: {xml}"
        );
    }

    #[test]
    fn build_logout_request_xml_omits_session_index_when_none() {
        let config = enabled_with_slo(Some("https://idp.example.com/slo"));
        let xml =
            build_logout_request_xml(&config, "bob@example.com", None).expect("xml builds");
        assert!(!xml.contains("SessionIndex"), "session index leaked: {xml}");
    }

    #[test]
    fn make_logout_form_refuses_disabled_config() {
        let mut config = enabled_with_slo(Some("https://idp.example.com/slo"));
        config.is_enabled = false;
        let err = make_logout_form(&config, "alice@example.com", None, "/")
            .expect_err("should refuse disabled");
        assert!(matches!(err, HandshakeError::NotEnabled));
    }

    #[test]
    fn make_logout_form_emits_auto_submitting_post() {
        let config = enabled_with_slo(Some("https://idp.example.com/slo"));
        let html =
            make_logout_form(&config, "alice@example.com", None, "/dashboard")
                .expect("html builds");
        assert!(html.contains(r#"action="https://idp.example.com/slo""#));
        assert!(html.contains(r#"name="SAMLRequest""#));
        assert!(html.contains(r#"name="RelayState""#));
        assert!(html.contains(r#"value="/dashboard""#));
        // The auto-submitter
        assert!(html.contains("submit()"));
    }

    #[test]
    fn html_attr_escape_neutralizes_metacharacters() {
        assert_eq!(html_attr_escape("a&b"), "a&amp;b");
        assert_eq!(html_attr_escape("<>\"'"), "&lt;&gt;&quot;&#39;");
        assert_eq!(html_attr_escape("normal"), "normal");
    }

    #[test]
    fn verify_logout_response_refuses_disabled_config() {
        let mut config = enabled_with_slo(Some("https://idp.example.com/slo"));
        config.is_enabled = false;
        let err = verify_logout_response(&config, "Zm9v").expect_err("should refuse");
        assert!(matches!(err, HandshakeError::NotEnabled));
    }

    #[test]
    fn verify_logout_response_errors_on_invalid_base64() {
        let config = enabled_with_slo(Some("https://idp.example.com/slo"));
        let err = verify_logout_response(&config, "not!!base64").unwrap_err();
        assert!(matches!(err, HandshakeError::VerifyLogoutResponse(_)));
    }

    #[test]
    fn verify_logout_response_errors_on_empty_certificate() {
        let mut config = enabled_with_slo(Some("https://idp.example.com/slo"));
        config.idp_x509_certificate =
            "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----".to_string();
        // Valid base64 of a valid utf-8 string ("<x/>"), but verification
        // still fails because the cert is empty.
        let err = verify_logout_response(&config, "PHgvPg==").unwrap_err();
        assert!(matches!(err, HandshakeError::VerifyLogoutResponse(_)));
    }
}
