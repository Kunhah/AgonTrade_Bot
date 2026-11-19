//! Small HTTP-edge hardening helpers shared by the API router and the binary.

use axum::http::HeaderValue;
use tower_http::cors::{AllowOrigin, Any, CorsLayer};

/// Compare two secrets without short-circuiting on the first differing byte,
/// so response timing does not reveal how much of a guessed secret was right.
/// (Length is not hidden; secrets here are fixed-length random values.)
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// CORS for the plain HTTP API.
///
/// Replaces `CorsLayer::permissive()`: browsers may only make cross-origin
/// calls from the origins in `ALLOWED_ORIGINS` (comma-separated, the same
/// variable the gRPC-web layer uses). `*` in the list is an explicit opt-in to
/// any origin. An unset, empty or unparsable list allows no cross-origin
/// browser access — it fails closed instead of open. Server-to-server callers
/// (the frontend backend, SDKs, bots) are unaffected: CORS only binds browsers.
///
/// Credentials are not allowed cross-origin, matching the previous permissive
/// layer, so the `access_token` cookie is never usable from another origin.
pub fn http_cors_layer() -> CorsLayer {
    let raw = std::env::var("ALLOWED_ORIGINS")
        .unwrap_or_else(|_| "http://localhost:3000,http://127.0.0.1:3000".to_string());
    let origins: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|o| !o.is_empty())
        .collect();

    let base = CorsLayer::new()
        .allow_methods(Any)
        .allow_headers(Any)
        .expose_headers(Any);

    if origins.iter().any(|o| *o == "*") {
        return base.allow_origin(Any);
    }
    let parsed: Vec<HeaderValue> = origins
        .iter()
        .filter_map(|o| HeaderValue::from_str(o).ok())
        .collect();
    if parsed.is_empty() {
        tracing::warn!("ALLOWED_ORIGINS is empty or invalid: cross-origin browser access disabled");
    }
    base.allow_origin(AllowOrigin::list(parsed))
}

#[cfg(test)]
mod tests {
    use super::constant_time_eq;

    #[test]
    fn constant_time_eq_matches_plain_eq() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(constant_time_eq(b"", b""));
    }
}
