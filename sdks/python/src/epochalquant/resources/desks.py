from __future__ import annotations

from typing import Any, Optional

from epochalquant._http import HttpClient
from epochalquant.types import BotDeskAssignment, Desk


class DesksResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def create(
        self,
        org_id: str,
        *,
        name: str,
        description: Optional[str] = None,
    ) -> Desk:
        body: dict[str, Any] = {"name": name}
        if description is not None:
            body["description"] = description
        return self._http.request("POST", f"/api/orgs/{org_id}/desks", body=body)

    def list(self, org_id: str, *, include_inactive: bool = False) -> list[Desk]:
        return self._http.request(
            "GET",
            f"/api/orgs/{org_id}/desks",
            query={"include_inactive": include_inactive} if include_inactive else None,
        )

    def get(self, org_id: str, desk_id: str) -> Desk:
        return self._http.request("GET", f"/api/orgs/{org_id}/desks/{desk_id}")

    def update(
        self,
        org_id: str,
        desk_id: str,
        *,
        name: Optional[str] = None,
        description: Optional[Optional[str]] = ...,  # type: ignore[assignment]
        is_active: Optional[bool] = None,
    ) -> Desk:
        """Partial update. Pass `description=None` to clear it; omit the
        argument to leave it unchanged."""
        body: dict[str, Any] = {}
        if name is not None:
            body["name"] = name
        if description is not ...:
            body["description"] = description
        if is_active is not None:
            body["is_active"] = is_active
        return self._http.request(
            "PATCH",
            f"/api/orgs/{org_id}/desks/{desk_id}",
            body=body,
        )

    def delete(self, org_id: str, desk_id: str) -> None:
        self._http.request("DELETE", f"/api/orgs/{org_id}/desks/{desk_id}")

    def assign_bot(
        self, org_id: str, desk_id: str, bot_id: str
    ) -> BotDeskAssignment:
        return self._http.request(
            "POST",
            f"/api/orgs/{org_id}/desks/{desk_id}/bots",
            body={"bot_id": bot_id},
        )

    def unassign_bot(self, org_id: str, desk_id: str, bot_id: str) -> None:
        self._http.request(
            "DELETE",
            f"/api/orgs/{org_id}/desks/{desk_id}/bots/{bot_id}",
        )

    def list_bots(self, org_id: str, desk_id: str) -> list[BotDeskAssignment]:
        response = self._http.request(
            "GET", f"/api/orgs/{org_id}/desks/{desk_id}/bots"
        )
        return response.get("bots", []) if isinstance(response, dict) else []
