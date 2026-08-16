//! Typed error hierarchy. Every non-2xx response from the API is
//! converted to an `Error` variant; callers match on the variant they
//! care about rather than parsing strings out of message bodies.

use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// HTTP 401.
    #[error("authentication failed: {message}")]
    Authentication {
        message: String,
        response_body: Option<Value>,
    },

    /// HTTP 403.
    #[error("permission denied: {message}")]
    Permission {
        message: String,
        response_body: Option<Value>,
    },

    /// HTTP 404.
    #[error("not found: {message}")]
    NotFound {
        message: String,
        response_body: Option<Value>,
    },

    /// HTTP 409. The server's `error` code is preserved so callers
    /// can switch on it (e.g. `exchange_cap_exceeded`).
    #[error("conflict ({code:?}): {message}")]
    Conflict {
        message: String,
        code: Option<String>,
        response_body: Option<Value>,
    },

    /// HTTP 429 — `retry_after_seconds` carries the `Retry-After`
    /// header value when present.
    #[error("rate limited: {message}")]
    RateLimit {
        message: String,
        retry_after_seconds: Option<u64>,
        response_body: Option<Value>,
    },

    /// Other 4xx responses.
    #[error("validation failed ({code:?}): {message}")]
    Validation {
        message: String,
        code: Option<String>,
        response_body: Option<Value>,
    },

    /// 5xx responses.
    #[error("server error: {message}")]
    Server {
        message: String,
        response_body: Option<Value>,
    },

    /// Transport-layer failures — connection refused, timeout, DNS,
    /// TLS handshake failure.
    #[error("network error: {message}")]
    Network {
        message: String,
        #[source]
        source: Option<reqwest::Error>,
    },

    /// JSON serialization of a request body or deserialization of a
    /// response body failed.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Caller passed an invalid configuration (e.g. empty api_key).
    #[error("configuration error: {0}")]
    Config(String),

    /// Constructed URL was malformed. Typically a programming error.
    #[error("invalid URL: {0}")]
    Url(#[from] url::ParseError),
}

impl Error {
    /// Build the right variant from an HTTP status + headers + raw body.
    pub(crate) fn from_response(
        status: u16,
        retry_after: Option<&str>,
        body_text: String,
    ) -> Self {
        let (message, code, response_body) = parse_error_body(&body_text, status);
        match status {
            401 => Error::Authentication {
                message,
                response_body,
            },
            403 => Error::Permission {
                message,
                response_body,
            },
            404 => Error::NotFound {
                message,
                response_body,
            },
            409 => Error::Conflict {
                message,
                code,
                response_body,
            },
            429 => Error::RateLimit {
                message,
                retry_after_seconds: retry_after.and_then(|s| s.parse::<u64>().ok()),
                response_body,
            },
            400..=499 => Error::Validation {
                message,
                code,
                response_body,
            },
            _ => Error::Server {
                message,
                response_body,
            },
        }
    }

    /// True when retrying the request might succeed. The client uses
    /// this to drive its retry loop.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Error::Server { .. } | Error::RateLimit { .. } | Error::Network { .. })
    }

    /// Returns the `Retry-After` value when the error carries one
    /// (`RateLimit { retry_after_seconds: Some(n) }`).
    pub fn retry_after_hint(&self) -> Option<u64> {
        if let Error::RateLimit {
            retry_after_seconds,
            ..
        } = self
        {
            *retry_after_seconds
        } else {
            None
        }
    }
}

fn parse_error_body(body_text: &str, status: u16) -> (String, Option<String>, Option<Value>) {
    if body_text.is_empty() {
        return (format!("HTTP {status}"), None, None);
    }
    match serde_json::from_str::<Value>(body_text) {
        Ok(parsed) => {
            let code = parsed
                .get("error")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let msg = parsed
                .get("message")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .or_else(|| code.clone())
                .unwrap_or_else(|| format!("HTTP {status}"));
            (msg, code, Some(parsed))
        }
        Err(_) => (body_text.to_string(), None, None),
    }
}

impl From<reqwest::Error> for Error {
    fn from(err: reqwest::Error) -> Self {
        Error::Network {
            message: err.to_string(),
            source: Some(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_409_with_structured_body() {
        let body = r#"{"error":"exchange_cap_exceeded","message":"at the cap","cap":5,"in_use":5}"#;
        let err = Error::from_response(409, None, body.to_string());
        match err {
            Error::Conflict {
                message,
                code,
                response_body,
            } => {
                assert_eq!(message, "at the cap");
                assert_eq!(code.as_deref(), Some("exchange_cap_exceeded"));
                assert!(response_body.is_some());
            }
            other => panic!("expected Conflict, got {other:?}"),
        }
    }

    #[test]
    fn parses_401_without_body() {
        let err = Error::from_response(401, None, "".to_string());
        match err {
            Error::Authentication { message, .. } => assert_eq!(message, "HTTP 401"),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn parses_429_with_retry_after() {
        let err = Error::from_response(429, Some("42"), "slow".to_string());
        match err {
            Error::RateLimit {
                retry_after_seconds: Some(42),
                ..
            } => (),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn parses_429_with_malformed_retry_after() {
        let err = Error::from_response(429, Some("not-a-number"), "slow".to_string());
        match err {
            Error::RateLimit {
                retry_after_seconds: None,
                ..
            } => (),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn maps_status_to_correct_variant() {
        for (status, expected_variant) in [
            (401, "Authentication"),
            (403, "Permission"),
            (404, "NotFound"),
            (409, "Conflict"),
            (429, "RateLimit"),
            (400, "Validation"),
            (422, "Validation"),
            (500, "Server"),
            (502, "Server"),
        ] {
            let err = Error::from_response(status, None, String::new());
            let actual_variant = match err {
                Error::Authentication { .. } => "Authentication",
                Error::Permission { .. } => "Permission",
                Error::NotFound { .. } => "NotFound",
                Error::Conflict { .. } => "Conflict",
                Error::RateLimit { .. } => "RateLimit",
                Error::Validation { .. } => "Validation",
                Error::Server { .. } => "Server",
                _ => "Other",
            };
            assert_eq!(
                actual_variant, expected_variant,
                "status {status} → wrong variant"
            );
        }
    }

    #[test]
    fn is_retryable_covers_server_ratelimit_and_network() {
        assert!(Error::Server {
            message: "x".into(),
            response_body: None,
        }
        .is_retryable());
        assert!(Error::RateLimit {
            message: "x".into(),
            retry_after_seconds: None,
            response_body: None,
        }
        .is_retryable());
        assert!(Error::Network {
            message: "x".into(),
            source: None,
        }
        .is_retryable());
        assert!(!Error::NotFound {
            message: "x".into(),
            response_body: None,
        }
        .is_retryable());
    }
}
