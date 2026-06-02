from __future__ import annotations

from epochalquant._http import HttpClient
from epochalquant.types import ExchangeCapStatus, RetentionStatus, UserCapStatus


class LimitsResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def exchanges(self, org_id: str) -> ExchangeCapStatus:
        return self._http.request("GET", f"/api/orgs/{org_id}/limits/exchanges")

    def user_exchanges(self) -> ExchangeCapStatus:
        """Caller's personal-vault exchange cap (no org context)."""
        return self._http.request("GET", "/api/credentials/limits/exchanges")

    def retention(self, org_id: str) -> RetentionStatus:
        return self._http.request("GET", f"/api/orgs/{org_id}/limits/retention")

    def users(self, org_id: str) -> UserCapStatus:
        return self._http.request("GET", f"/api/orgs/{org_id}/limits/users")
