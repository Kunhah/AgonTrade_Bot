"""Tests for the base HTTP client. We inject an `httpx.MockTransport`
so no network is touched, and `time.sleep` is monkeypatched in retry
tests to keep wall-clock time bounded.
"""

from __future__ import annotations

import json
from typing import Any, Callable

import httpx
import pytest

from epochalquant import (
    AuthenticationError,
    ConflictError,
    EpochalQuantClient,
    NetworkError,
    NotFoundError,
    PermissionError,
    RateLimitError,
    ServerError,
    ValidationError,
)

API_KEY = f"eq_live_{'a' * 12}{'b' * 32}"
BASE_URL = "https://api.example.test"
ORG = "11111111-2222-3333-4444-555555555555"


def make_client(handler: Callable[[httpx.Request], httpx.Response], **kwargs: Any) -> EpochalQuantClient:
    transport = httpx.MockTransport(handler)
    return EpochalQuantClient(
        api_key=API_KEY,
        base_url=BASE_URL,
        max_retries=kwargs.get("max_retries", 0),
        transport=transport,
        timeout_seconds=kwargs.get("timeout_seconds", 30.0),
    )


def test_sets_auth_accept_user_agent_on_every_request() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["headers"] = dict(request.headers)
        return httpx.Response(200, json={"ok": True})

    eq = make_client(handler)
    eq.raw.request("GET", "/api/sla")
    assert captured["url"] == f"{BASE_URL}/api/sla"
    assert captured["headers"]["authorization"] == f"Bearer {API_KEY}"
    assert captured["headers"]["accept"] == "application/json"
    assert "epochalquant-sdk-py" in captured["headers"]["user-agent"]


def test_content_type_only_when_there_is_a_body() -> None:
    seen: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(dict(request.headers))
        return httpx.Response(200, json={})

    eq = make_client(handler)
    eq.raw.request("GET", "/api/sla")
    eq.raw.request("POST", "/api/orgs/abc/webhooks", body={"name": "x"})
    assert "content-type" not in seen[0]
    assert seen[1]["content-type"] == "application/json"


def test_serializes_query_and_drops_none() -> None:
    captured_url: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured_url["url"] = str(request.url)
        return httpx.Response(200, json=[])

    eq = make_client(handler)
    eq.raw.request(
        "GET",
        "/api/orgs/abc/desks",
        query={
            "include_inactive": True,
            "cursor": None,
            "limit": 50,
            "nope": None,
        },
    )
    assert captured_url["url"] == f"{BASE_URL}/api/orgs/abc/desks?include_inactive=true&limit=50"


def test_401_raises_authentication_error() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": "no_auth", "message": "nope"})

    eq = make_client(handler)
    with pytest.raises(AuthenticationError) as exc:
        eq.raw.request("GET", "/api/sla")
    assert exc.value.status == 401


def test_403_404_raise_specific_errors() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        status = 404 if "missing" in str(request.url) else 403
        return httpx.Response(status, json={"error": "x", "message": "x"})

    eq = make_client(handler)
    with pytest.raises(PermissionError):
        eq.raw.request("GET", "/api/orgs/abc/desks")
    with pytest.raises(NotFoundError):
        eq.raw.request("GET", "/missing")


def test_409_preserves_server_code() -> None:
    body = {
        "error": "exchange_cap_exceeded",
        "message": "at the cap",
        "cap": 5,
        "in_use": 5,
    }

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(409, json=body)

    eq = make_client(handler)
    with pytest.raises(ConflictError) as exc:
        eq.raw.request("POST", "/api/credentials", body={})
    assert exc.value.code == "exchange_cap_exceeded"
    assert exc.value.status == 409


def test_other_4xx_raises_validation_error() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400, json={"error": "saml_validation_failed", "message": "bad"}
        )

    eq = make_client(handler)
    with pytest.raises(ValidationError) as exc:
        eq.raw.request("PUT", "/api/orgs/x/sso/saml", body={})
    assert exc.value.code == "saml_validation_failed"


def test_5xx_retries_then_raises_server_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("epochalquant._http.time.sleep", lambda _seconds: None)
    calls = {"n": 0}

    def handler(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(500, text="boom")

    eq = make_client(handler, max_retries=2)
    with pytest.raises(ServerError):
        eq.raw.request("GET", "/api/sla")
    assert calls["n"] == 3


def test_429_recovers_on_later_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("epochalquant._http.time.sleep", lambda _seconds: None)
    calls = {"n": 0}

    def handler(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(429, text="slow", headers={"retry-after": "0"})
        return httpx.Response(200, json={"ok": True})

    eq = make_client(handler, max_retries=3)
    result = eq.raw.request("GET", "/api/sla")
    assert result == {"ok": True}
    assert calls["n"] == 3


def test_429_exhausts_to_rate_limit_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("epochalquant._http.time.sleep", lambda _seconds: None)

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(429, text="nope", headers={"retry-after": "0"})

    eq = make_client(handler, max_retries=1)
    with pytest.raises(RateLimitError) as exc:
        eq.raw.request("GET", "/api/sla")
    assert exc.value.retry_after_seconds == 0


def test_transport_exception_wrapped_in_network_error() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    eq = make_client(handler)
    with pytest.raises(NetworkError):
        eq.raw.request("GET", "/api/sla")


def test_204_returns_none() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(204)

    eq = make_client(handler)
    assert eq.raw.request("DELETE", "/api/orgs/x/desks/y") is None


def test_base_url_trailing_slash_normalized() -> None:
    captured: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        return httpx.Response(200, json={})

    eq = EpochalQuantClient(
        api_key=API_KEY,
        base_url=f"{BASE_URL}///",
        transport=httpx.MockTransport(handler),
        max_retries=0,
    )
    eq.raw.request("GET", "/api/sla")
    assert captured["url"] == f"{BASE_URL}/api/sla"


def test_construction_without_api_key_raises() -> None:
    with pytest.raises(ValueError, match="api_key is required"):
        EpochalQuantClient(api_key="")


def test_context_manager_closes_client() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ok": True})

    transport = httpx.MockTransport(handler)
    with EpochalQuantClient(
        api_key=API_KEY,
        base_url=BASE_URL,
        transport=transport,
        max_retries=0,
    ) as eq:
        assert eq.sla.get() == {"ok": True}
