"""Typed exception hierarchy for the EpochalQuant SDK.

Every non-2xx response from the API surfaces as one of these. Callers
catch on the specific subclass they care about rather than parsing
strings out of message bodies.
"""

from __future__ import annotations

from typing import Any, Optional


class EpochalQuantError(Exception):
    """Base class. Always carries the HTTP status (when applicable) and
    the parsed response body so callers can introspect both."""

    def __init__(
        self,
        message: str,
        *,
        status: Optional[int] = None,
        code: Optional[str] = None,
        response_body: Any = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.response_body = response_body


class AuthenticationError(EpochalQuantError):
    """Raised on HTTP 401."""


class PermissionError(EpochalQuantError):  # noqa: A001 — shadows builtin intentionally
    """Raised on HTTP 403."""


class NotFoundError(EpochalQuantError):
    """Raised on HTTP 404."""


class ConflictError(EpochalQuantError):
    """Raised on HTTP 409. Server-side `error` code is preserved in `.code`."""


class ValidationError(EpochalQuantError):
    """Raised on other 4xx responses."""


class RateLimitError(EpochalQuantError):
    """Raised on HTTP 429. `retry_after_seconds` carries the Retry-After header."""

    def __init__(
        self,
        message: str,
        *,
        status: int,
        retry_after_seconds: Optional[int] = None,
        response_body: Any = None,
    ) -> None:
        super().__init__(
            message,
            status=status,
            code="rate_limited",
            response_body=response_body,
        )
        self.retry_after_seconds = retry_after_seconds


class ServerError(EpochalQuantError):
    """Raised on 5xx."""


class NetworkError(EpochalQuantError):
    """Raised on transport-layer failures (timeout, connection refused)."""

    def __init__(self, message: str, *, cause: Optional[BaseException] = None) -> None:
        super().__init__(message, code="network_error")
        if cause is not None:
            self.__cause__ = cause


def error_from_response(
    status: int,
    retry_after: Optional[str],
    body_text: str,
) -> EpochalQuantError:
    """Build the right error subclass from an HTTP response."""
    import json

    body: Any = body_text
    code: Optional[str] = None
    message: str = body_text or f"HTTP {status}"
    if body_text:
        try:
            parsed = json.loads(body_text)
            if isinstance(parsed, dict):
                body = parsed
                err_code = parsed.get("error")
                msg = parsed.get("message")
                if isinstance(err_code, str):
                    code = err_code
                if isinstance(msg, str):
                    message = msg
                elif isinstance(err_code, str):
                    message = err_code
        except (ValueError, TypeError):
            pass  # Non-JSON body; keep raw text as message.

    if status == 401:
        return AuthenticationError(message, status=status, code=code, response_body=body)
    if status == 403:
        return PermissionError(message, status=status, code=code, response_body=body)
    if status == 404:
        return NotFoundError(message, status=status, code=code, response_body=body)
    if status == 409:
        return ConflictError(message, status=status, code=code, response_body=body)
    if status == 429:
        retry_seconds: Optional[int] = None
        if retry_after is not None:
            try:
                retry_seconds = int(retry_after)
            except (ValueError, TypeError):
                pass
        return RateLimitError(
            message,
            status=status,
            retry_after_seconds=retry_seconds,
            response_body=body,
        )
    if 400 <= status < 500:
        return ValidationError(message, status=status, code=code, response_body=body)
    return ServerError(message, status=status, response_body=body)
