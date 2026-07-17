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

/// Structured venue error codes that are unambiguously business rejections
/// (the order was refused by the matching engine — no fill possible). Matching
/// the code is far more reliable than a substring of the human message, which
/// is why these take precedence. Currently Binance spot/futures. Matched with
/// non-digit boundaries via [`contains_code`] so `-2010` can't hit a substring
/// of an unrelated number.
const PERMANENT_CODES: &[&str] = &[
    "-1013", // filter failure: LOT_SIZE / MIN_NOTIONAL / PRICE_FILTER / PERCENT_PRICE
    "-1021", // timestamp outside recvWindow (rejected, not executed)
    "-1022", // invalid signature
    "-1100", // illegal characters in a parameter
    "-1111", // precision over the max
    "-1121", // invalid symbol
    "-2010", // NEW_ORDER_REJECTED (insufficient balance, etc.)
    "-2014", // bad API-key format
    "-2015", // rejected API key / IP / permissions
    "-2019", // margin is insufficient
    "-4028", // invalid leverage
    "-4131", // PERCENT_PRICE (futures)
    "-4164", // order notional below the minimum (futures)
];

/// Business rejections — deterministic given the current account/market state.
/// Phrases are deliberately SPECIFIC: bare tokens like "balance", "notional",
/// "minimum" or "leverage" matched unrelated text (a 502 page mentioning a
/// "load balancer" contains "balance"), which wrongly classified an ambiguous
/// post-send failure as Permanent — suppressing the reconciliation that would
/// have recovered a genuinely-live order. Every marker is a full phrase that
/// only appears in a real business rejection.
const PERMANENT_MARKERS: &[&str] = &[
    "insufficient balance",
    "insufficient funds",
    "insufficient margin",
    "not enough balance",
    "not enough funds",
    "min notional",
    "minnotional",
    "min_notional",
    "notional value",
    "lot_size",
    "lot size",
    "min_qty",
    "below the minimum",
    "less than the minimum",
    "order size is too small",
    "quantity too small",
    "quantity too large",
    "price_filter",
    "percent_price",
    "invalid symbol",
    "unknown symbol",
    "symbol not found",
    "market is closed",
    "trading is suspended",
    "trading suspended",
    "not allowed",
    "invalid api",
    "api-key",
    "api key",
    "apikey",
    "invalid signature",
    "signature for this request",
    "unauthorized",
    "forbidden",
    "invalid leverage",
    "leverage is too",
    "maximum allowable leverage",
    "max leverage",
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
    // Structured code first — the most reliable signal — then specific phrases.
    if PERMANENT_CODES.iter().any(|code| contains_code(&m, code)) {
        return OrderErrorClass::Permanent;
    }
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

/// True if `haystack` contains `code` (e.g. `"-2010"`) NOT immediately followed
/// by another digit — so `-2010` matches `"error -2010:"` but not `"-20100"`.
/// The leading `-` already bounds the front. Keeps a numeric code from matching
/// the middle of a longer, unrelated number.
fn contains_code(haystack: &str, code: &str) -> bool {
    let mut from = 0;
    while let Some(pos) = haystack[from..].find(code) {
        let end = from + pos + code.len();
        match haystack.as_bytes().get(end) {
            Some(b) if b.is_ascii_digit() => from = end, // longer number — keep scanning
            _ => return true,
        }
    }
    false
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

    #[test]
    fn structured_codes_classify_permanent() {
        for msg in [
            "Binance Spot error -2010: Account has insufficient balance",
            "Binance Futures error -1013: Filter failure",
            "error -4028: invalid leverage",
            "-1121: Invalid symbol.",
        ] {
            assert_eq!(
                classify_broker_error(msg),
                OrderErrorClass::Permanent,
                "expected Permanent for coded: {msg}"
            );
        }
    }

    #[test]
    fn load_balancer_5xx_is_ambiguous_not_permanent() {
        // The bug L14 fixes: a transport 5xx whose body mentions a "load
        // balancer" (contains "balance") must NOT be read as a business
        // rejection — that would suppress reconciliation of a possibly-live order.
        assert_eq!(
            classify_broker_error("502 Bad Gateway: the load balancer could not reach upstream"),
            OrderErrorClass::Ambiguous
        );
        // A bare "notional" or "leverage" in unrelated prose no longer trips it.
        assert_eq!(
            classify_broker_error("503: gateway timeout while computing notional exposure snapshot"),
            OrderErrorClass::Ambiguous
        );
    }

    #[test]
    fn code_boundary_does_not_match_longer_number() {
        // "-20100" must not match the "-2010" code.
        assert!(!contains_code("err -20100 something", "-2010"));
        assert!(contains_code("err -2010: rejected", "-2010"));
        assert!(contains_code("trailing -2010", "-2010"));
    }
}
