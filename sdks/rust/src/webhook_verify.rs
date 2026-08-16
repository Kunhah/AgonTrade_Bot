//! Receiver-side verifier for inbound webhook deliveries.
//!
//! The dispatcher signs every outbound delivery with HMAC-SHA256 over
//! `<X-EQ-Timestamp>.<raw body>` using the per-subscription signing
//! secret. Subscribers verify that signature plus a recency window to
//! mitigate replay.

use hmac::{Hmac, Mac};
use sha2::Sha256;

pub const DEFAULT_TOLERANCE_SECONDS: u64 = 300;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum VerifySignatureError {
    #[error("X-EQ-Signature header missing")]
    MissingSignature,
    #[error("X-EQ-Timestamp header missing")]
    MissingTimestamp,
    #[error("malformed signature header (expected `t=<unix>,v1=<hex>`)")]
    MalformedSignature,
    #[error("timestamp is not a valid unix-seconds integer")]
    InvalidTimestamp,
    #[error("timestamp outside tolerance window")]
    StaleTimestamp,
    #[error("signature does not match")]
    BadSignature,
}

/// Returns `Ok(())` iff the signature is valid and the timestamp is
/// within `tolerance_seconds` of `now_unix_seconds`. Use the typed
/// error to log which guard tripped.
pub fn verify_signature(
    signing_secret: &str,
    raw_body: &[u8],
    signature_header: Option<&str>,
    timestamp_header: Option<&str>,
    now_unix_seconds: u64,
    tolerance_seconds: u64,
) -> Result<(), VerifySignatureError> {
    let signature_header = signature_header.ok_or(VerifySignatureError::MissingSignature)?;
    let timestamp_header = timestamp_header.ok_or(VerifySignatureError::MissingTimestamp)?;

    let received_hex = parse_v1_hex(signature_header)
        .ok_or(VerifySignatureError::MalformedSignature)?;
    let received_bytes =
        hex::decode(received_hex).map_err(|_| VerifySignatureError::MalformedSignature)?;

    let ts: u64 = timestamp_header
        .parse()
        .map_err(|_| VerifySignatureError::InvalidTimestamp)?;
    let delta = now_unix_seconds.saturating_sub(ts).max(ts.saturating_sub(now_unix_seconds));
    if delta > tolerance_seconds {
        return Err(VerifySignatureError::StaleTimestamp);
    }

    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(signing_secret.as_bytes())
        .expect("HMAC-SHA256 accepts any key length");
    mac.update(format!("{ts}.").as_bytes());
    mac.update(raw_body);
    mac.verify_slice(&received_bytes)
        .map_err(|_| VerifySignatureError::BadSignature)?;
    Ok(())
}

fn parse_v1_hex(header: &str) -> Option<&str> {
    // Header shape: `t=<ts>,v1=<hex>` (the order is fixed by our
    // dispatcher, but we tolerate either ordering or extra v* fields
    // for forward compatibility).
    for part in header.split(',') {
        let part = part.trim();
        if let Some(rest) = part.strip_prefix("v1=") {
            return Some(rest);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sign(secret: &str, ts: u64, body: &[u8]) -> String {
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(format!("{ts}.").as_bytes());
        mac.update(body);
        hex::encode(mac.finalize().into_bytes())
    }

    const SECRET: &str = "whsec_test_secret";
    const BODY: &[u8] = b"{\"event\":\"order.executed\"}";
    const TS: u64 = 1_715_700_000;

    #[test]
    fn valid_signature_in_window_passes() {
        let sig = sign(SECRET, TS, BODY);
        let header = format!("t={TS},v1={sig}");
        assert_eq!(
            verify_signature(
                SECRET,
                BODY,
                Some(&header),
                Some(&TS.to_string()),
                TS + 30,
                DEFAULT_TOLERANCE_SECONDS,
            ),
            Ok(())
        );
    }

    #[test]
    fn tampered_body_rejected() {
        let sig = sign(SECRET, TS, BODY);
        let header = format!("t={TS},v1={sig}");
        let result = verify_signature(
            SECRET,
            b"tampered",
            Some(&header),
            Some(&TS.to_string()),
            TS + 30,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::BadSignature));
    }

    #[test]
    fn wrong_secret_rejected() {
        let sig = sign("other_secret", TS, BODY);
        let header = format!("t={TS},v1={sig}");
        let result = verify_signature(
            SECRET,
            BODY,
            Some(&header),
            Some(&TS.to_string()),
            TS + 30,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::BadSignature));
    }

    #[test]
    fn stale_timestamp_rejected() {
        let sig = sign(SECRET, TS, BODY);
        let header = format!("t={TS},v1={sig}");
        let result = verify_signature(
            SECRET,
            BODY,
            Some(&header),
            Some(&TS.to_string()),
            TS + 10_000,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::StaleTimestamp));
    }

    #[test]
    fn future_timestamp_outside_tolerance_rejected() {
        let sig = sign(SECRET, TS, BODY);
        let header = format!("t={TS},v1={sig}");
        let result = verify_signature(
            SECRET,
            BODY,
            Some(&header),
            Some(&TS.to_string()),
            TS - 10_000,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::StaleTimestamp));
    }

    #[test]
    fn missing_signature_header_rejected() {
        let result = verify_signature(
            SECRET,
            BODY,
            None,
            Some(&TS.to_string()),
            TS,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::MissingSignature));
    }

    #[test]
    fn missing_timestamp_header_rejected() {
        let result = verify_signature(
            SECRET,
            BODY,
            Some("t=1,v1=00"),
            None,
            TS,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::MissingTimestamp));
    }

    #[test]
    fn malformed_signature_header_rejected() {
        let result = verify_signature(
            SECRET,
            BODY,
            Some("nope"),
            Some(&TS.to_string()),
            TS,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::MalformedSignature));
    }

    #[test]
    fn non_integer_timestamp_rejected() {
        let result = verify_signature(
            SECRET,
            BODY,
            Some("t=now,v1=00"),
            Some("not-a-number"),
            TS,
            DEFAULT_TOLERANCE_SECONDS,
        );
        assert_eq!(result, Err(VerifySignatureError::InvalidTimestamp));
    }
}
