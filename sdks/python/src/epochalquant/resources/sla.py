from __future__ import annotations

from epochalquant._http import HttpClient
from epochalquant.types import SlaReport


class SlaResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def get(self) -> SlaReport:
        """Engine uptime over 1h / 24h / 7d / 30d / 90d windows + current liveness."""
        return self._http.request("GET", "/api/sla")
