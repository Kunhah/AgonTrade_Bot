// Input validation for branding fields.
//
// We validate up front so the API returns a clear 400 with the
// offending field name, rather than relying on the DB CHECK
// constraints (which surface as opaque 500s).

pub const MAX_BRAND_NAME_LEN: usize = 64;
pub const MAX_URL_LEN: usize = 512;
pub const ALLOWED_THEME_MODES: &[&str] = &["dark", "light", "auto"];

#[derive(Debug, thiserror::Error)]
pub enum ValidationError {
    #[error("brand_name must be 1..={max} non-blank characters (got {got})")]
    BrandName { got: usize, max: usize },
    #[error("{field} must be a #rrggbb hex color (got {value:?})")]
    HexColor { field: &'static str, value: String },
    #[error("{field} must be a non-empty https URL up to {max} chars (got {got})")]
    Url {
        field: &'static str,
        got: usize,
        max: usize,
    },
    #[error("{field} must use https:// (got {value:?})")]
    UrlScheme { field: &'static str, value: String },
    #[error("theme_mode must be one of {allowed:?} (got {value:?})")]
    ThemeMode {
        value: String,
        allowed: &'static [&'static str],
    },
}

pub fn validate_brand_name(value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || value.chars().count() > MAX_BRAND_NAME_LEN {
        return Err(ValidationError::BrandName {
            got: value.chars().count(),
            max: MAX_BRAND_NAME_LEN,
        });
    }
    Ok(())
}

pub fn validate_hex_color(field: &'static str, value: &str) -> Result<(), ValidationError> {
    if value.len() != 7 {
        return Err(ValidationError::HexColor {
            field,
            value: value.to_string(),
        });
    }
    let mut chars = value.chars();
    if chars.next() != Some('#') {
        return Err(ValidationError::HexColor {
            field,
            value: value.to_string(),
        });
    }
    for c in chars {
        if !c.is_ascii_hexdigit() {
            return Err(ValidationError::HexColor {
                field,
                value: value.to_string(),
            });
        }
    }
    Ok(())
}

pub fn validate_url(field: &'static str, value: &str) -> Result<(), ValidationError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_URL_LEN {
        return Err(ValidationError::Url {
            field,
            got: trimmed.len(),
            max: MAX_URL_LEN,
        });
    }
    // https only — http leaks brand assets over the wire on cleartext
    // CDNs and, worse, triggers mixed-content blocks in modern browsers.
    if !trimmed.starts_with("https://") {
        return Err(ValidationError::UrlScheme {
            field,
            value: trimmed.to_string(),
        });
    }
    Ok(())
}

pub fn validate_theme_mode(value: &str) -> Result<(), ValidationError> {
    if ALLOWED_THEME_MODES.contains(&value) {
        Ok(())
    } else {
        Err(ValidationError::ThemeMode {
            value: value.to_string(),
            allowed: ALLOWED_THEME_MODES,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn brand_name_accepts_normal_strings() {
        assert!(validate_brand_name("Acme Markets").is_ok());
        assert!(validate_brand_name("X").is_ok());
        assert!(validate_brand_name(&"a".repeat(MAX_BRAND_NAME_LEN)).is_ok());
    }

    #[test]
    fn brand_name_rejects_empty_or_too_long() {
        assert!(validate_brand_name("").is_err());
        assert!(validate_brand_name("   ").is_err());
        assert!(validate_brand_name(&"a".repeat(MAX_BRAND_NAME_LEN + 1)).is_err());
    }

    #[test]
    fn hex_color_accepts_lower_and_upper_case() {
        assert!(validate_hex_color("accent_color", "#3fcf9b").is_ok());
        assert!(validate_hex_color("accent_color", "#3FCF9B").is_ok());
        assert!(validate_hex_color("accent_color", "#000000").is_ok());
        assert!(validate_hex_color("accent_color", "#ffFFff").is_ok());
    }

    #[test]
    fn hex_color_rejects_wrong_length_or_bad_chars() {
        assert!(validate_hex_color("accent_color", "3fcf9b").is_err()); // no #
        assert!(validate_hex_color("accent_color", "#3fcf9").is_err()); // 5 hex
        assert!(validate_hex_color("accent_color", "#3fcf9bb").is_err()); // 7 hex
        assert!(validate_hex_color("accent_color", "#3fcf9g").is_err()); // non-hex
        assert!(validate_hex_color("accent_color", "").is_err());
        assert!(validate_hex_color("accent_color", "blue").is_err());
    }

    #[test]
    fn url_requires_https_and_bounded_length() {
        assert!(validate_url("logo_url", "https://cdn.example.com/logo.svg").is_ok());
        assert!(validate_url("logo_url", "http://example.com/logo.svg").is_err());
        assert!(validate_url("logo_url", "//example.com/logo.svg").is_err());
        assert!(validate_url("logo_url", "ftp://example.com/logo.svg").is_err());
        assert!(validate_url("logo_url", "").is_err());
        assert!(validate_url("logo_url", "   ").is_err());
        let long = format!("https://x/{}", "a".repeat(MAX_URL_LEN));
        assert!(validate_url("logo_url", &long).is_err());
    }

    #[test]
    fn theme_mode_accepts_known_values_only() {
        for ok in ALLOWED_THEME_MODES {
            assert!(validate_theme_mode(ok).is_ok());
        }
        assert!(validate_theme_mode("midnight").is_err());
        assert!(validate_theme_mode("").is_err());
        assert!(validate_theme_mode("Dark").is_err()); // case sensitive
    }
}
