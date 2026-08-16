"""Tests for the webhook signature verifier."""

from __future__ import annotations

import hashlib
import hmac

from epochalquant import verify_signature


SECRET = "whsec_test_secret"
BODY = b'{"event":"order.executed","amount":1}'
TS = 1_715_700_000


def sign(secret: str, ts: int, body: bytes) -> str:
    return hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode("utf-8") + body,
        hashlib.sha256,
    ).hexdigest()


def test_valid_signature_and_fresh_timestamp_passes() -> None:
    sig = sign(SECRET, TS, BODY)
    ok = verify_signature(
        SECRET,
        BODY,
        signature_header=f"t={TS},v1={sig}",
        timestamp_header=str(TS),
        now_seconds=TS + 30,
    )
    assert ok


def test_tampered_body_rejected() -> None:
    sig = sign(SECRET, TS, BODY)
    ok = verify_signature(
        SECRET,
        BODY + b"tampered",
        signature_header=f"t={TS},v1={sig}",
        timestamp_header=str(TS),
        now_seconds=TS + 30,
    )
    assert not ok


def test_wrong_secret_rejected() -> None:
    sig = sign("whsec_other", TS, BODY)
    ok = verify_signature(
        SECRET,
        BODY,
        signature_header=f"t={TS},v1={sig}",
        timestamp_header=str(TS),
        now_seconds=TS + 30,
    )
    assert not ok


def test_stale_timestamp_rejected() -> None:
    sig = sign(SECRET, TS, BODY)
    ok = verify_signature(
        SECRET,
        BODY,
        signature_header=f"t={TS},v1={sig}",
        timestamp_header=str(TS),
        now_seconds=TS + 10_000,  # 10000s > 300s tolerance
    )
    assert not ok


def test_future_timestamp_outside_tolerance_rejected() -> None:
    sig = sign(SECRET, TS, BODY)
    ok = verify_signature(
        SECRET,
        BODY,
        signature_header=f"t={TS},v1={sig}",
        timestamp_header=str(TS),
        now_seconds=TS - 10_000,
    )
    assert not ok


def test_missing_headers_rejected() -> None:
    sig = sign(SECRET, TS, BODY)
    assert not verify_signature(
        SECRET,
        BODY,
        signature_header=None,
        timestamp_header=str(TS),
    )
    assert not verify_signature(
        SECRET,
        BODY,
        signature_header=f"t={TS},v1={sig}",
        timestamp_header=None,
    )


def test_malformed_signature_header_rejected() -> None:
    assert not verify_signature(
        SECRET,
        BODY,
        signature_header="not-a-sig",
        timestamp_header=str(TS),
        now_seconds=TS,
    )


def test_non_integer_timestamp_rejected() -> None:
    sig = sign(SECRET, TS, BODY)
    assert not verify_signature(
        SECRET,
        BODY,
        signature_header=f"t={TS},v1={sig}",
        timestamp_header="not-a-number",
        now_seconds=TS,
    )
