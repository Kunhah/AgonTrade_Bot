"""Sanity coverage for the resource modules. Each test verifies one
resource's most distinctive method against a mocked transport."""

from __future__ import annotations

import json
from typing import Any, Callable

import httpx

from epochalquant import EpochalQuantClient

API_KEY = f"eq_live_{'a' * 12}{'b' * 32}"
BASE_URL = "https://api.example.test"
ORG = "11111111-2222-3333-4444-555555555555"


def spy_client(
    responder: Callable[[httpx.Request], httpx.Response],
) -> tuple[EpochalQuantClient, list[httpx.Request]]:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        # Force-read the request body so we can inspect it after.
        request.read()
        captured.append(request)
        return responder(request)

    eq = EpochalQuantClient(
        api_key=API_KEY,
        base_url=BASE_URL,
        transport=httpx.MockTransport(handler),
        max_retries=0,
    )
    return eq, captured


def test_webhooks_create_posts_to_correct_path() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(
            200, json={"webhook_id": "w1", "signing_secret": "whsec_x"}
        )
    )
    eq.webhooks.create(ORG, name="prod", url="https://hook.example/cb")
    assert calls[0].method == "POST"
    assert str(calls[0].url) == f"{BASE_URL}/api/orgs/{ORG}/webhooks"
    assert json.loads(calls[0].content.decode()) == {
        "name": "prod",
        "url": "https://hook.example/cb",
    }


def test_webhooks_list_deliveries_unwraps_envelope() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(
            200,
            json={"deliveries": [{"delivery_id": "d1"}]},
        )
    )
    rows = eq.webhooks.list_deliveries(ORG, "w1", limit=25)
    assert rows == [{"delivery_id": "d1"}]
    assert "limit=25" in str(calls[0].url)


def test_webhooks_rotate_secret_hits_correct_url() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(
            200, json={"webhook_id": "w1", "signing_secret": "new"}
        )
    )
    out = eq.webhooks.rotate_secret(ORG, "w1")
    assert out["signing_secret"] == "new"
    assert str(calls[0].url) == f"{BASE_URL}/api/orgs/{ORG}/webhooks/w1/rotate-secret"


def test_desks_assign_bot_posts_body() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(
            200,
            json={
                "bot_id": "b1",
                "desk_id": "d1",
                "org_id": ORG,
                "assigned_at": "2026-05-15T00:00:00Z",
            },
        )
    )
    eq.desks.assign_bot(ORG, "desk-1", "bot-1")
    assert calls[0].method == "POST"
    assert str(calls[0].url) == f"{BASE_URL}/api/orgs/{ORG}/desks/desk-1/bots"
    assert json.loads(calls[0].content.decode()) == {"bot_id": "bot-1"}


def test_desks_list_passes_include_inactive_only_when_true() -> None:
    eq, calls = spy_client(lambda _r: httpx.Response(200, json=[]))
    eq.desks.list(ORG)
    eq.desks.list(ORG, include_inactive=True)
    assert "include_inactive" not in str(calls[0].url)
    assert "include_inactive=true" in str(calls[1].url)


def test_limits_exchanges_returns_status_shape() -> None:
    payload = {
        "scope": "org",
        "cap": 10,
        "in_use": 2,
        "source": "tier",
        "active_brokers": ["Binance Spot", "Coinbase"],
    }
    eq, _ = spy_client(lambda _r: httpx.Response(200, json=payload))
    out = eq.limits.exchanges(ORG)
    assert out == payload


def test_limits_retention_parses_table_snapshot() -> None:
    payload = {
        "org_id": ORG,
        "retention_days": 90,
        "tables": [
            {"table": "org_audit_events", "oldest_at": None, "row_count": 42},
        ],
    }
    eq, _ = spy_client(lambda _r: httpx.Response(200, json=payload))
    out = eq.limits.retention(ORG)
    assert out["retention_days"] == 90
    assert out["tables"][0]["row_count"] == 42


def test_sla_get_returns_multi_window_report() -> None:
    payload = {
        "target": 0.9995,
        "current_status": "up",
        "last_heartbeat_at": "2026-05-15T12:00:00Z",
        "windows": [
            {
                "label": "1h",
                "window_minutes": 60,
                "up_minutes": 60,
                "uptime_ratio": 1.0,
                "meets_target": True,
            }
        ],
    }
    eq, calls = spy_client(lambda _r: httpx.Response(200, json=payload))
    out = eq.sla.get()
    assert out["current_status"] == "up"
    assert str(calls[0].url) == f"{BASE_URL}/api/sla"


def test_api_keys_create_returns_one_time_plaintext() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(
            200,
            json={
                "key_id": "k1",
                "prefix": "abc",
                "label": "ci-prod",
                "created_at": "2026-05-15T00:00:00Z",
                "expires_at": None,
                "api_key": f"eq_live_{'a' * 12}{'b' * 32}",
            },
        )
    )
    out = eq.api_keys.create(ORG, label="ci-prod")
    assert out["api_key"].startswith("eq_live_")
    assert json.loads(calls[0].content.decode()) == {"label": "ci-prod"}


def test_api_keys_revoke_uses_delete() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(200, json={"key_id": "k1", "revoked": True})
    )
    eq.api_keys.revoke(ORG, "k1")
    assert calls[0].method == "DELETE"
    assert str(calls[0].url) == f"{BASE_URL}/api/orgs/{ORG}/api-keys/k1"


def test_branding_get_public_hits_unauthenticated_path() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(200, json={"org_id": ORG, "brand_name": "Acme"})
    )
    eq.branding.get_public(ORG)
    assert str(calls[0].url) == f"{BASE_URL}/api/public/branding/{ORG}"


def test_branding_update_omits_unset_fields() -> None:
    eq, calls = spy_client(
        lambda _r: httpx.Response(200, json={"org_id": ORG, "brand_name": "Acme"})
    )
    eq.branding.update(ORG, brand_name="Acme", accent_color=None)
    body = json.loads(calls[0].content.decode())
    assert body == {"brand_name": "Acme", "accent_color": None}
    assert "logo_url" not in body  # left alone (sentinel `...`)


def test_saml_metadata_xml_returns_raw_string() -> None:
    xml = (
        '<?xml version="1.0"?>'
        '<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" />'
    )

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=xml,
            headers={"content-type": "application/samlmetadata+xml"},
        )

    eq, calls = spy_client(handler)
    out = eq.saml.metadata_xml(ORG)
    assert out == xml
    assert calls[0].headers["accept"] == "application/samlmetadata+xml"
