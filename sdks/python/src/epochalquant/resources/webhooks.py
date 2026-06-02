from __future__ import annotations

from typing import Any, Optional

from epochalquant._http import HttpClient
from epochalquant.types import (
    CreateWebhookResponse,
    Webhook,
    WebhookDelivery,
)


class WebhooksResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def create(
        self,
        org_id: str,
        *,
        name: str,
        url: str,
        event_types: Optional[list[str]] = None,
        max_attempts: Optional[int] = None,
    ) -> CreateWebhookResponse:
        """Create a webhook. The plaintext `signing_secret` is in the
        response **exactly once** — persist it before the function
        returns."""
        body: dict[str, Any] = {"name": name, "url": url}
        if event_types is not None:
            body["event_types"] = event_types
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        return self._http.request(
            "POST",
            f"/api/orgs/{org_id}/webhooks",
            body=body,
        )

    def list(self, org_id: str) -> list[Webhook]:
        return self._http.request("GET", f"/api/orgs/{org_id}/webhooks")

    def get(self, org_id: str, webhook_id: str) -> Webhook:
        return self._http.request(
            "GET",
            f"/api/orgs/{org_id}/webhooks/{webhook_id}",
        )

    def update(
        self,
        org_id: str,
        webhook_id: str,
        *,
        name: Optional[str] = None,
        url: Optional[str] = None,
        event_types: Optional[list[str]] = None,
        is_active: Optional[bool] = None,
        max_attempts: Optional[int] = None,
    ) -> Webhook:
        body: dict[str, Any] = {}
        if name is not None:
            body["name"] = name
        if url is not None:
            body["url"] = url
        if event_types is not None:
            body["event_types"] = event_types
        if is_active is not None:
            body["is_active"] = is_active
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        return self._http.request(
            "PATCH",
            f"/api/orgs/{org_id}/webhooks/{webhook_id}",
            body=body,
        )

    def delete(self, org_id: str, webhook_id: str) -> None:
        self._http.request(
            "DELETE",
            f"/api/orgs/{org_id}/webhooks/{webhook_id}",
        )

    def rotate_secret(self, org_id: str, webhook_id: str) -> dict[str, str]:
        """Rotate the signing secret. The new plaintext is in the response."""
        return self._http.request(
            "POST",
            f"/api/orgs/{org_id}/webhooks/{webhook_id}/rotate-secret",
        )

    def test(self, org_id: str, webhook_id: str) -> dict[str, Any]:
        """Fire a `webhook.test` ping through the normal delivery path."""
        return self._http.request(
            "POST",
            f"/api/orgs/{org_id}/webhooks/{webhook_id}/test",
        )

    def list_deliveries(
        self,
        org_id: str,
        webhook_id: str,
        *,
        limit: Optional[int] = None,
    ) -> list[WebhookDelivery]:
        response = self._http.request(
            "GET",
            f"/api/orgs/{org_id}/webhooks/{webhook_id}/deliveries",
            query={"limit": limit},
        )
        return response.get("deliveries", []) if isinstance(response, dict) else []

    def requeue_delivery(
        self,
        org_id: str,
        delivery_id: str,
    ) -> dict[str, Any]:
        return self._http.request(
            "POST",
            f"/api/orgs/{org_id}/webhooks/deliveries/{delivery_id}/retry",
        )
