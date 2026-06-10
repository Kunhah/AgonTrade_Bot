//! Classification of broker order-placement errors so the execution path can
//! decide what's safe to do next.
//!
//! The critical money-safety distinction is NOT simply "transient vs fatal".
//! A *timeout* or 5xx after we've sent the request is **ambiguous**: the order
//! may already be live on the venue and only the acknowledgement was lost.
//! Blindly resubmitting in that case can double-fill real money. So we split
//! errors three ways:
//!
//! * [`OrderErrorClass::Permanent`] — a business rejection that won't change on
//!   an immediate retry (insufficient balance, min-notional, bad symbol, auth).
//!   Record the failure and stop.
//! * [`OrderErrorClass::RetryableSafe`] — the request provably never reached the
//!   matching engine (connection refused, DNS failure, TLS handshake). Safe to
//!   resubmit a bounded number of times.
//! * [`OrderErrorClass::Ambiguous`] — sent but no clear outcome (timeout, reset
//!   after send, 5xx). DO NOT resubmit; treat the outcome as unknown and let the
//!   reconciliation worker determine the truth from the venue.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderErrorClass {
    Permanent,
    RetryableSafe,
    Ambiguous,
}

impl OrderErrorClass {
    /// Only pre-send-safe failures may be auto-resubmitted.
    pub fn is_retryable(self) -> bool {
        matches!(self, OrderErrorClass::RetryableSafe)
    }
}

/// Business rejections — deterministic given the current account/market state.
const PERMANENT_MARKERS: &[&str] = &[
    "insufficient",
    "balance",
    "not enough",
    "min notional",
    "minnotional",
    "notional",
    "lot_size",
    "lot size",
    "min_qty",
    "minimum",
    "too small",
    "too large",
    "price_filter",
    "percent_price",
    "invalid symbol",
    "unknown symbol",
    "symbol not found",
    "market is closed",
    "trading is suspended",
    "trading suspended",
    "not allowed",
    "permission",
    "invalid api",
    "api-key",
    "api key",
    "apikey",
    "signature",
    "unauthorized",
    "forbidden",
    "leverage",
    "position side",
    "reduceonly",
    "reduce-only",
    "post only",
    "post-only",
    "would immediately",
];

/// Failures that prove the request never hit the matching engine — safe to
/// resubmit because no order could have been created.
const PRE_SEND_SAFE_MARKERS: &[&str] = &[
    "connection refused",
    "could not connect",
    "failed to connect",
    "connect error",
    "dns",
    "name resolution",
    "no route to host",
    "tls handshake",
    "handshake",
    "certificate",
];

/// Sent-but-unknown failures — outcome must be reconciled, never blindly retried.
const AMBIGUOUS_MARKERS: &[&str] = &[
    "timeout",
    "timed out",
    "deadline",
    "reset by peer",
    "connection reset",
    "broken pipe",
    "eof",
    "incomplete",
    "429",
    "rate limit",
    "too many requests",
    "500",
    "502",
    "503",
    "504",
    "internal server error",
    "service unavailable",
    "bad gateway",
    "gateway timeout",
    "overloaded",
    "system busy",
    "try again",
    "temporarily",
];

/// Classify a broker error message. Order of precedence matters: an explicit
/// business rejection (Permanent) wins over a transport hint, and a clearly
/// pre-send-safe failure wins over the Ambiguous bucket. Anything unrecognized
/// is treated as **Ambiguous** rather than retried — for real money it's safer
/// to verify an unknown outcome than to risk a duplicate order.
pub fn classify_broker_error(message: &str) -> OrderErrorClass {
    let m = message.to_ascii_lowercase();
    if PERMANENT_MARKERS.iter().any(|marker| m.contains(marker)) {
        return OrderErrorClass::Permanent;
    }
    if PRE_SEND_SAFE_MARKERS.iter().any(|marker| m.contains(marker)) {
        return OrderErrorClass::RetryableSafe;
    }
    if AMBIGUOUS_MARKERS.iter().any(|marker| m.contains(marker)) {
        return OrderErrorClass::Ambiguous;
    }
    OrderErrorClass::Ambiguous
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permanent_business_rejections() {
        for msg in [
            "Account has insufficient balance for requested action",
            "Filter failure: MIN_NOTIONAL",
            "Filter failure: LOT_SIZE",
            "Invalid symbol BTCFOO",
            "API-key format invalid",
            "Signature for this request is not valid",
        ] {
            assert_eq!(
                classify_broker_error(msg),
                OrderErrorClass::Permanent,
                "expected Permanent for: {msg}"
            );
        }
    }

    #[test]
    fn pre_send_failures_are_retryable() {
        for msg in [
            "error sending request: connection refused (os error 111)",
            "dns error: failed to lookup address information",
            "tls handshake eof",
        ] {
            assert_eq!(
                classify_broker_error(msg),
                OrderErrorClass::RetryableSafe,
                "expected RetryableSafe for: {msg}"
            );
        }
    }

    #[test]
    fn post_send_unknown_is_ambiguous_not_retried() {
        for msg in [
            "operation timed out",
            "503 Service Unavailable",
            "429 Too Many Requests",
            "connection reset by peer",
            "some brand new venue error nobody has seen",
        ] {
            let class = classify_broker_error(msg);
            assert_eq!(class, OrderErrorClass::Ambiguous, "expected Ambiguous for: {msg}");
            assert!(!class.is_retryable(), "ambiguous must never auto-retry: {msg}");
        }
    }

    #[test]
    fn permanent_beats_transport_hint() {
        // A venue that returns "insufficient balance" with a 503 wrapper must
        // still be treated as a permanent business rejection.
        assert_eq!(
            classify_broker_error("503: insufficient balance"),
            OrderErrorClass::Permanent
        );
    }
}
