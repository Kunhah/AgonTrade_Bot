from __future__ import annotations

from typing import Any, Optional

from epochalquant._http import HttpClient
from epochalquant.types import ApiKeyView, CreateApiKeyResponse


class ApiKeysResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def create(
        self,
        org_id: str,
        *,
        label: Optional[str] = None,
        expires_at: Optional[str] = None,
    ) -> CreateApiKeyResponse:
        """Issue a new API key. The plaintext `api_key` is in the
        response **exactly once** — store it before the call returns."""
        body: dict[str, Any] = {}
        if label is not None:
            body["label"] = label
        if expires_at is not None:
            body["expires_at"] = expires_at
        return self._http.request(
            "POST", f"/api/orgs/{org_id}/api-keys", body=body
        )

    def list(self, org_id: str) -> list[ApiKeyView]:
        return self._http.request("GET", f"/api/orgs/{org_id}/api-keys")

    def revoke(self, org_id: str, key_id: str) -> dict[str, Any]:
        return self._http.request(
            "DELETE", f"/api/orgs/{org_id}/api-keys/{key_id}"
        )
