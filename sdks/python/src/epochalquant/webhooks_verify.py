"""Helper to verify incoming webhook signatures.

The dispatcher signs every outbound delivery with HMAC-SHA256 over
`<X-EQ-Timestamp>.<raw body>` using the per-subscription signing
secret. Subscribers verify that signature plus a recency window to
mitigate replay.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import time
from typing import Optional

_SIG_RE = re.compile(r"v1=([0-9a-f]+)")
DEFAULT_TOLERANCE_SECONDS = 300


def verify_signature(
    signing_secret: str,
    raw_body: bytes,
    *,
    signature_header: Optional[str],
    timestamp_header: Optional[str],
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
    now_seconds: Optional[int] = None,
) -> bool:
    """Return True iff the signature is valid and the timestamp is
    fresh.

    Args:
        signing_secret: the value returned by `webhooks.create()` (or
            `rotate_secret`) — store in a secrets manager.
        raw_body: the exact bytes the dispatcher signed. Don't
            re-serialize the JSON before passing here.
        signature_header: value of the `X-EQ-Signature` header.
        timestamp_header: value of the `X-EQ-Timestamp` header.
        tolerance_seconds: how stale a timestamp can be. Defaults to
            five minutes.
        now_seconds: clock override for tests; production callers omit.
    """
    if not signature_header or not timestamp_header:
        return False
    match = _SIG_RE.search(signature_header)
    if not match:
        return False
    try:
        ts = int(timestamp_header)
    except ValueError:
        return False
    current = int(now_seconds if now_seconds is not None else time.time())
    if abs(current - ts) > tolerance_seconds:
        return False
    expected = hmac.new(
        signing_secret.encode("utf-8"),
        f"{ts}.".encode("utf-8") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, match.group(1))
