from __future__ import annotations

from typing import Optional

from epochalquant._http import HttpClient
from epochalquant.types import AuditEvent


class AuditResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def list(
        self,
        *,
        org_id: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> list[AuditEvent]:
        return self._http.request(
            "GET",
            "/api/audit/events",
            query={"org_id": org_id, "limit": limit},
        )
