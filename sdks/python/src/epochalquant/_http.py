"""Low-level HTTP client used by every resource module.

Wraps `httpx.Client` with the auth header, retry semantics, and error
translation that all of our API calls need. Resource modules call
`HttpClient.request(...)` with a typed shape and never touch httpx
directly.
"""

from __future__ import annotations

import json as jsonlib
import random
import time
from typing import Any, Optional, Union

import httpx

from epochalquant.errors import (
    NetworkError,
    RateLimitError,
    ServerError,
    error_from_response,
)

DEFAULT_BASE_URL = "https://api.epochalquant.com"
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 2
SDK_USER_AGENT = "epochalquant-sdk-py/0.1.0"

QueryValue = Union[str, int, bool, None]


class HttpClient:
    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        transport: Optional[httpx.BaseTransport] = None,
    ) -> None:
        if not api_key:
            raise ValueError("api_key is required")
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds
        self._max_retries = max(0, max_retries)
        # `transport` lets tests inject `httpx.MockTransport` without
        # patching globals; production users never set this.
        self._client = httpx.Client(timeout=timeout_seconds, transport=transport)

    @property
    def base_url(self) -> str:
        return self._base_url

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "HttpClient":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        query: Optional[dict[str, QueryValue]] = None,
        headers: Optional[dict[str, str]] = None,
        timeout_seconds: Optional[float] = None,
    ) -> Any:
        url = self._build_url(path)
        params = self._serialize_query(query)
        merged_headers = self._build_headers(headers, body is not None)
        content: Optional[bytes] = None
        if body is not None:
            content = jsonlib.dumps(body).encode("utf-8")

        max_attempts = self._max_retries + 1
        timeout = timeout_seconds if timeout_seconds is not None else self._timeout_seconds
        for attempt in range(1, max_attempts + 1):
            try:
                response = self._client.request(
                    method,
                    url,
                    params=params,
                    headers=merged_headers,
                    content=content,
                    timeout=timeout,
                )
            except httpx.TimeoutException as e:
                if attempt < max_attempts:
                    time.sleep(_backoff_seconds(attempt))
                    continue
                raise NetworkError(
                    f"Request timed out after {timeout}s",
                    cause=e,
                ) from e
            except httpx.HTTPError as e:
                if attempt < max_attempts:
                    time.sleep(_backoff_seconds(attempt))
                    continue
                raise NetworkError(str(e), cause=e) from e

            if 200 <= response.status_code < 300:
                return _parse_json_or_empty(response)

            err = error_from_response(
                response.status_code,
                response.headers.get("retry-after"),
                response.text,
            )
            if attempt < max_attempts and isinstance(err, (ServerError, RateLimitError)):
                hint = err if isinstance(err, RateLimitError) else None
                time.sleep(_backoff_seconds(attempt, hint))
                continue
            raise err

        # Unreachable: the loop always either returns or raises. This
        # branch only exists for the type-checker when max_attempts=0.
        raise NetworkError("request loop exhausted")

    def _build_url(self, path: str) -> str:
        normalized = path if path.startswith("/") else f"/{path}"
        return f"{self._base_url}{normalized}"

    @staticmethod
    def _serialize_query(
        query: Optional[dict[str, QueryValue]],
    ) -> Optional[dict[str, str]]:
        if not query:
            return None
        out: dict[str, str] = {}
        for k, v in query.items():
            if v is None:
                continue
            if isinstance(v, bool):
                # httpx serializes True/False as "True"/"False"; we want
                # lowercase so the server's serde matches.
                out[k] = "true" if v else "false"
            else:
                out[k] = str(v)
        return out or None

    def _build_headers(
        self,
        extra: Optional[dict[str, str]],
        has_json_body: bool,
    ) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Accept": "application/json",
            "User-Agent": SDK_USER_AGENT,
        }
        if has_json_body:
            headers["Content-Type"] = "application/json"
        if extra:
            headers.update(extra)
        return headers


def _parse_json_or_empty(response: httpx.Response) -> Any:
    if response.status_code == 204:
        return None
    text = response.text
    if not text:
        return None
    try:
        return jsonlib.loads(text)
    except ValueError:
        # Non-JSON responses (metadata.xml, CSV reports). The caller
        # who wants raw bytes can pull from response directly; for the
        # standard JSON path we surface the string body so simple
        # callers still work.
        return text


def _backoff_seconds(attempt: int, err: Optional[RateLimitError] = None) -> float:
    """Exponential backoff with full jitter. `attempt` is 1-indexed."""
    if err is not None and err.retry_after_seconds is not None and err.retry_after_seconds > 0:
        return float(min(err.retry_after_seconds, 60))
    base = min(2 ** (attempt - 1) * 0.5, 8.0)
    return random.uniform(0.0, base)
