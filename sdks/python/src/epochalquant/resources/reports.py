from __future__ import annotations

from typing import Any, Optional

from epochalquant._http import HttpClient


class ReportsResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def trades_json(
        self,
        *,
        org_id: Optional[str] = None,
        from_ts: Optional[str] = None,
        to_ts: Optional[str] = None,
        symbol: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Any:
        """Trades report as structured JSON."""
        return self._http.request(
            "GET",
            "/api/reports/trades",
            query={
                "org_id": org_id,
                "from": from_ts,
                "to": to_ts,
                "symbol": symbol,
                "limit": limit,
            },
        )

    def trades_csv(
        self,
        *,
        org_id: Optional[str] = None,
        from_ts: Optional[str] = None,
        to_ts: Optional[str] = None,
        symbol: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> str:
        """Trades report as a CSV string."""
        result = self._http.request(
            "GET",
            "/api/reports/trades.csv",
            query={
                "org_id": org_id,
                "from": from_ts,
                "to": to_ts,
                "symbol": symbol,
                "limit": limit,
            },
            headers={"Accept": "text/csv"},
        )
        return result if isinstance(result, str) else str(result)
