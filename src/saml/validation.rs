// SAML IdP configuration validation.
//
// The handshake step does cryptographic verification; this layer just
// catches misconfigurations before they reach the DB. We check format,
// not validity (cert parses as base64, URLs are https). Real cert
// chain validation happens at sign-verify time.

use base64::{Engine as _, engine::general_purpose};

pub const MAX_ENTITY_ID_LEN: usize = 1024;
pub const MAX_URL_LEN: usize = 2048;
pub const MAX_CERT_LEN: usize = 16_384;
pub const MAX_NAME_ID_FORMAT_LEN: usize = 256;

const CERT_BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const CERT_END: &str = "-----END CERTIFICATE-----";

#[derive(Debug, thiserror::Error)]
pub enum ValidationError {
    #[error("{field} must be 1..={max} characters (got {got})")]
    Length {
        field: &'static str,
        got: usize,
        max: usize,
    },
    #[error("{field} must be an https URL (got {value:?})")]
    UrlScheme { field: &'static str, value: String },
    #[error("idp_x509_certificate must be a PEM-encoded X.509 certificate ({reason})")]
    Certificate { reason: &'static str },
}

pub fn validate_entity_id(field: &'static str, value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_ENTITY_ID_LEN {
        return Err(ValidationError::Length {
            field,
            got: trimmed.len(),
            max: MAX_ENTITY_ID_LEN,
        });
    }
    Ok(())
}

pub fn validate_url(field: &'static str, value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_URL_LEN {
        return Err(ValidationError::Length {
            field,
            got: trimmed.len(),
            max: MAX_URL_LEN,
        });
    }
    if !trimmed.starts_with("https://") {
        return Err(ValidationError::UrlScheme {
            field,
            value: trimmed.to_string(),
        });
    }
    Ok(())
}

pub fn validate_optional_url(
    field: &'static str,
    value: Option<&str>,
) -> Result<(), ValidationError> {
    match value {
        None => Ok(()),
        Some(v) if v.trim().is_empty() => Ok(()),
        Some(v) => validate_url(field, v),
    }
}

/// Validate a PEM-encoded X.509 certificate. We don't do full ASN.1
/// parsing here — the handshake step uses a proper crypto library for
/// that. This just confirms the PEM envelope is present, the base64
/// body decodes, and the overall string is bounded.
pub fn validate_x509_pem(value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_CERT_LEN {
        return Err(ValidationError::Length {
            field: "idp_x509_certificate",
            got: trimmed.len(),
            max: MAX_CERT_LEN,
        });
    }
    let body = strip_pem_envelope(trimmed).ok_or(ValidationError::Certificate {
        reason: "missing BEGIN/END CERTIFICATE markers",
    })?;
    let cleaned: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    if cleaned.is_empty() {
        return Err(ValidationError::Certificate {
            reason: "empty between envelope markers",
        });
    }
    general_purpose::STANDARD
        .decode(&cleaned)
        .map_err(|_| ValidationError::Certificate {
            reason: "body is not valid base64",
        })?;
    Ok(())
}

pub fn validate_name_id_format(value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_NAME_ID_FORMAT_LEN {
        return Err(ValidationError::Length {
            field: "name_id_format",
            got: trimmed.len(),
            max: MAX_NAME_ID_FORMAT_LEN,
        });
    }
    Ok(())
}

fn strip_pem_envelope(input: &str) -> Option<&str> {
    let after_begin = input.find(CERT_BEGIN).map(|i| i + CERT_BEGIN.len())?;
    let before_end = input.rfind(CERT_END)?;
    if before_end <= after_begin {
        return None;
    }
    Some(&input[after_begin..before_end])
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
        MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvA==\n\
        -----END CERTIFICATE-----";

    #[test]
    fn entity_id_rejects_blank_and_too_long() {
        assert!(validate_entity_id("idp_entity_id", "").is_err());
        assert!(validate_entity_id("idp_entity_id", "   ").is_err());
        assert!(validate_entity_id("idp_entity_id", "ok").is_ok());
        let long = "a".repeat(MAX_ENTITY_ID_LEN + 1);
        assert!(validate_entity_id("idp_entity_id", &long).is_err());
    }

    #[test]
    fn url_requires_https() {
        assert!(validate_url("idp_sso_url", "https://idp.example.com/sso").is_ok());
        assert!(validate_url("idp_sso_url", "http://idp.example.com/sso").is_err());
        assert!(validate_url("idp_sso_url", "ftp://idp.example.com").is_err());
        assert!(validate_url("idp_sso_url", "").is_err());
    }

    #[test]
    fn optional_url_treats_none_and_blank_as_ok() {
        assert!(validate_optional_url("idp_slo_url", None).is_ok());
        assert!(validate_optional_url("idp_slo_url", Some("")).is_ok());
        assert!(validate_optional_url("idp_slo_url", Some("   ")).is_ok());
        assert!(validate_optional_url("idp_slo_url", Some("https://idp/slo")).is_ok());
        assert!(validate_optional_url("idp_slo_url", Some("http://idp/slo")).is_err());
    }

    #[test]
    fn x509_pem_accepts_valid_envelope() {
        assert!(validate_x509_pem(VALID_PEM).is_ok());
    }

    #[test]
    fn x509_pem_rejects_missing_markers() {
        let no_begin = "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvA==";
        assert!(validate_x509_pem(no_begin).is_err());
        let just_begin = "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvA==";
        assert!(validate_x509_pem(just_begin).is_err());
    }

    #[test]
    fn x509_pem_rejects_bad_base64() {
        let bad = "-----BEGIN CERTIFICATE-----\n!!!not base64!!!\n-----END CERTIFICATE-----";
        assert!(validate_x509_pem(bad).is_err());
    }

    #[test]
    fn x509_pem_rejects_empty_body() {
        let empty_body = "-----BEGIN CERTIFICATE-----\n\n-----END CERTIFICATE-----";
        assert!(validate_x509_pem(empty_body).is_err());
    }

    #[test]
    fn x509_pem_rejects_oversize() {
        let huge = format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----",
            "A".repeat(MAX_CERT_LEN)
        );
        assert!(validate_x509_pem(&huge).is_err());
    }

    #[test]
    fn name_id_format_rejects_blank_or_oversize() {
        assert!(validate_name_id_format("").is_err());
        assert!(validate_name_id_format("urn:oasis:...").is_ok());
        assert!(validate_name_id_format(&"a".repeat(MAX_NAME_ID_FORMAT_LEN + 1)).is_err());
    }
}
