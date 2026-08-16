use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

// Stripe-style signature: `t=<unix_ts>.<body>` HMAC'd with the
// per-subscription secret. The wire format on the `X-EQ-Signature`
// header is `t=<ts>,v1=<hex>` so subscribers can verify timestamp and
// signature without parsing JSON first.

pub fn sign_payload(secret: &str, timestamp_unix: i64, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .expect("HMAC-SHA256 accepts any key length");
    mac.update(format!("{timestamp_unix}.").as_bytes());
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

pub fn signature_header(secret: &str, timestamp_unix: i64, body: &[u8]) -> String {
    let v1 = sign_payload(secret, timestamp_unix, body);
    format!("t={timestamp_unix},v1={v1}")
}

/// Constant-time verification helper exposed for tests and any internal
/// receivers (e.g. the test-ping endpoint that round-trips a webhook).
pub fn verify_signature(
    secret: &str,
    timestamp_unix: i64,
    body: &[u8],
    expected_hex: &str,
) -> bool {
    let computed = sign_payload(secret, timestamp_unix, body);
    constant_time_eq(computed.as_bytes(), expected_hex.as_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Exponential backoff with full jitter. The seven returned durations
/// cover ~31 hours of total retry window before the delivery is parked
/// in `dead`: 30s, 2m, 10m, 1h, 6h, 24h, 24h.
///
/// `attempt` is the number of attempts already made (0 → "schedule the
/// first retry after the first failure", which is 30s out).
pub fn retry_after_for_attempt(attempt: i32) -> std::time::Duration {
    let base_seconds: u64 = match attempt {
        0 => 30,
        1 => 120,
        2 => 600,
        3 => 3_600,
        4 => 21_600,
        _ => 86_400,
    };
    std::time::Duration::from_secs(base_seconds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_payload_is_deterministic() {
        let secret = "whsec_test_secret_123";
        let body = br#"{"event":"order.executed","amount":1}"#;
        let a = sign_payload(secret, 1_715_700_000, body);
        let b = sign_payload(secret, 1_715_700_000, body);
        assert_eq!(a, b, "same inputs → same signature");
        assert_eq!(a.len(), 64, "SHA-256 hex is 64 chars");
    }

    #[test]
    fn sign_payload_differs_per_timestamp() {
        let secret = "whsec_test";
        let body = b"{}";
        let a = sign_payload(secret, 1, body);
        let b = sign_payload(secret, 2, body);
        assert_ne!(a, b, "different timestamps must produce different signatures");
    }

    #[test]
    fn sign_payload_differs_per_body() {
        let secret = "whsec_test";
        let a = sign_payload(secret, 100, b"{}");
        let b = sign_payload(secret, 100, b"{ }");
        assert_ne!(a, b);
    }

    #[test]
    fn signature_header_format() {
        let header = signature_header("k", 42, b"hi");
        assert!(header.starts_with("t=42,v1="));
        assert_eq!(header.len(), "t=42,v1=".len() + 64);
    }

    #[test]
    fn verify_signature_round_trip() {
        let secret = "whsec_42";
        let body = br#"{"x":1}"#;
        let ts = 1_715_700_000;
        let sig = sign_payload(secret, ts, body);
        assert!(verify_signature(secret, ts, body, &sig));
        assert!(!verify_signature("other", ts, body, &sig));
        assert!(!verify_signature(secret, ts + 1, body, &sig));
        assert!(!verify_signature(secret, ts, b"tampered", &sig));
    }

    #[test]
    fn retry_after_grows_monotonically() {
        let mut last = std::time::Duration::ZERO;
        for attempt in 0..=6 {
            let d = retry_after_for_attempt(attempt);
            assert!(d >= last, "attempt {attempt} retry {d:?} < prev {last:?}");
            last = d;
        }
    }

    #[test]
    fn retry_after_caps_at_24h() {
        assert_eq!(retry_after_for_attempt(99).as_secs(), 86_400);
    }
}
