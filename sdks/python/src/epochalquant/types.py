"""Response shapes returned by the EpochalQuant API.

These are `TypedDict`s so the SDK stays Pythonic (dict-like access)
while still giving type-checkers something to verify against. Keep in
sync with the Rust `Serialize` types on the server.
"""

from __future__ import annotations

from typing import Any, Literal, Optional, TypedDict


# -- Webhooks ----------------------------------------------------------------


class Webhook(TypedDict):
    webhook_id: str
    org_id: str
    name: str
    url: str
    event_types: list[str]
    is_active: bool
    max_attempts: int
    created_at: str
    updated_at: str
    last_success_at: Optional[str]
    last_failure_at: Optional[str]
    consecutive_failures: int


class CreateWebhookResponse(Webhook, total=False):
    signing_secret: str  # plaintext returned exactly once at creation


class WebhookDelivery(TypedDict):
    delivery_id: str
    webhook_id: str
    org_id: str
    event_id: str
    event_type: str
    payload: Any
    status: Literal["queued", "in_flight", "succeeded", "failed", "dead"]
    attempt_count: int
    next_attempt_at: str
    last_http_status: Optional[int]
    last_response_body: Optional[str]
    last_error: Optional[str]
    duration_ms: Optional[int]
    created_at: str
    updated_at: str
    completed_at: Optional[str]


# -- Desks -------------------------------------------------------------------


class Desk(TypedDict):
    desk_id: str
    org_id: str
    name: str
    description: Optional[str]
    is_active: bool
    created_by: Optional[str]
    created_at: str
    updated_at: str


class BotDeskAssignment(TypedDict):
    bot_id: str
    desk_id: str
    org_id: str
    assigned_by: Optional[str]
    assigned_at: str


# -- Limits ------------------------------------------------------------------


class ExchangeCapStatus(TypedDict):
    scope: Literal["user", "org"]
    cap: int
    in_use: int
    source: Literal["tier", "org_override"]
    active_brokers: list[str]


class UserCapStatus(TypedDict):
    org_id: str
    cap: Optional[int]
    in_use: int


class RetentionTableSnapshot(TypedDict):
    table: str
    oldest_at: Optional[str]
    row_count: int


class RetentionStatus(TypedDict):
    org_id: str
    retention_days: Optional[int]
    tables: list[RetentionTableSnapshot]


# -- Branding ----------------------------------------------------------------


class Branding(TypedDict):
    org_id: str
    brand_name: Optional[str]
    accent_color: Optional[str]
    secondary_color: Optional[str]
    logo_url: Optional[str]
    favicon_url: Optional[str]
    theme_mode: Optional[str]


# -- SAML --------------------------------------------------------------------


class SamlIdpConfig(TypedDict):
    org_id: str
    is_enabled: bool
    idp_entity_id: str
    idp_sso_url: str
    idp_slo_url: Optional[str]
    idp_x509_certificate: str
    name_id_format: str
    attribute_mapping: dict[str, Any]
    created_by: Optional[str]
    created_at: str
    updated_at: str
    sp_entity_id: str
    sp_acs_url: str


# -- SLA ---------------------------------------------------------------------


class WindowUptime(TypedDict):
    label: str
    window_minutes: int
    up_minutes: int
    uptime_ratio: float
    meets_target: bool


class SlaReport(TypedDict):
    target: float
    current_status: Literal["up", "degraded", "down"]
    last_heartbeat_at: Optional[str]
    windows: list[WindowUptime]


# -- API Keys ----------------------------------------------------------------


class ApiKeyView(TypedDict):
    key_id: str
    org_id: str
    user_id: str
    prefix: str
    label: Optional[str]
    scopes: list[str]
    created_at: str
    last_used_at: Optional[str]
    expires_at: Optional[str]
    revoked_at: Optional[str]


class CreateApiKeyResponse(TypedDict):
    key_id: str
    prefix: str
    label: Optional[str]
    created_at: str
    expires_at: Optional[str]
    api_key: str  # plaintext, surfaced exactly once at creation


# -- Audit -------------------------------------------------------------------


class AuditEvent(TypedDict):
    event_id: str
    user_id: str
    org_id: Optional[str]
    actor_id: Optional[str]
    action: str
    resource: str
    metadata: Any
    created_at: str
