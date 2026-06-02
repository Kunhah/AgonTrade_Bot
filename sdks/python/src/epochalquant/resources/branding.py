from __future__ import annotations

from typing import Any, Optional

from epochalquant._http import HttpClient
from epochalquant.types import Branding


class BrandingResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def get(self, org_id: str) -> Branding:
        """Authenticated read of the org's branding config."""
        return self._http.request("GET", f"/api/orgs/{org_id}/branding")

    def get_public(self, org_id: str) -> Branding:
        """Unauthenticated read — what the dashboard hits at boot to
        apply white-label theming before login."""
        return self._http.request("GET", f"/api/public/branding/{org_id}")

    def update(
        self,
        org_id: str,
        *,
        brand_name: Any = ...,  # ... sentinel = leave alone; None = clear
        accent_color: Any = ...,
        secondary_color: Any = ...,
        logo_url: Any = ...,
        favicon_url: Any = ...,
        theme_mode: Any = ...,
    ) -> Branding:
        body: dict[str, Optional[str]] = {}
        for key, value in (
            ("brand_name", brand_name),
            ("accent_color", accent_color),
            ("secondary_color", secondary_color),
            ("logo_url", logo_url),
            ("favicon_url", favicon_url),
            ("theme_mode", theme_mode),
        ):
            if value is not ...:
                body[key] = value
        return self._http.request("PUT", f"/api/orgs/{org_id}/branding", body=body)
