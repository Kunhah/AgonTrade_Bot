"""High-level SDK client. Composes the HTTP layer with every resource
module so callers get a Stripe-style nested API surface:

    eq = EpochalQuantClient(api_key=os.environ["EQ_API_KEY"])
    eq.webhooks.create(org_id, name="prod", url="https://...")
    eq.sla.get()
"""

from __future__ import annotations

from typing import Optional

import httpx

from epochalquant._http import (
    DEFAULT_BASE_URL,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    HttpClient,
)
from epochalquant.resources import (
    ApiKeysResource,
    AuditResource,
    BrandingResource,
    DesksResource,
    LimitsResource,
    ReportsResource,
    SamlResource,
    SlaResource,
    WebhooksResource,
)


class EpochalQuantClient:
    """The public entry point for the EpochalQuant Business SDK."""

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        transport: Optional[httpx.BaseTransport] = None,
    ) -> None:
        self._http = HttpClient(
            api_key=api_key,
            base_url=base_url,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
            transport=transport,
        )
        self.api_keys = ApiKeysResource(self._http)
        self.audit = AuditResource(self._http)
        self.branding = BrandingResource(self._http)
        self.desks = DesksResource(self._http)
        self.limits = LimitsResource(self._http)
        self.reports = ReportsResource(self._http)
        self.saml = SamlResource(self._http)
        self.sla = SlaResource(self._http)
        self.webhooks = WebhooksResource(self._http)

    @property
    def raw(self) -> HttpClient:
        """Lower-level HTTP client. Hit it directly for endpoints the
        SDK doesn't wrap yet."""
        return self._http

    def close(self) -> None:
        """Release the underlying HTTP connections. Called automatically
        when the client is used as a context manager."""
        self._http.close()

    def __enter__(self) -> "EpochalQuantClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
