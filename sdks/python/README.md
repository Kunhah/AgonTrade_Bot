# EpochalQuant Python SDK

Official Python client for the EpochalQuant Business API. Wraps the
REST surface used by white-label deployments — webhooks, desks, risk
limits, SLA, branding, SAML SSO config, audit log, reports, and API
keys — with typed `TypedDict` responses and a structured exception
hierarchy.

## Install

```bash
pip install epochalquant
```

Requires Python 3.10+. The only runtime dependency is `httpx>=0.27`.

## Quickstart

```python
import os
from epochalquant import EpochalQuantClient

eq = EpochalQuantClient(api_key=os.environ["EQ_API_KEY"])

org_id = "11111111-2222-3333-4444-555555555555"

# Engine SLA over the standard windows.
sla = eq.sla.get()
print(sla["current_status"], sla["windows"])

# Subscribe to outbound webhooks. The signing secret is returned
# exactly once at creation — store it in your secrets manager
# before the function returns.
hook = eq.webhooks.create(
    org_id,
    name="prod-orders",
    url="https://app.example.com/eq-hook",
    event_types=["order.executed", "order.failed"],
)
print("store this:", hook["signing_secret"])

# Current caps.
exchanges = eq.limits.exchanges(org_id)
retention = eq.limits.retention(org_id)
seats = eq.limits.users(org_id)
```

For dedicated / on-prem deployments, override the host:

```python
eq = EpochalQuantClient(
    api_key=os.environ["EQ_API_KEY"],
    base_url="https://api.acme.epochalquant.com",
)
```

## Auth — API keys

The SDK authenticates with long-lived API keys issued under an org.
Create one via the workspace REST API:

```http
POST /api/orgs/{org_id}/api-keys
Authorization: Bearer <session JWT from a user holding the Admin role in the org>

{
  "label": "ci-prod",
  "expires_at": "2027-01-01T00:00:00Z"
}
```

The response carries a plaintext `api_key` starting with `eq_live_`.
It's surfaced **exactly once** — store it immediately. The API only
retains the Argon2id hash.

## Resources

| Attribute        | Methods                                                                                  |
|------------------|------------------------------------------------------------------------------------------|
| `webhooks`       | `create`, `list`, `get`, `update`, `delete`, `rotate_secret`, `test`, `list_deliveries`, `requeue_delivery` |
| `desks`          | `create`, `list`, `get`, `update`, `delete`, `assign_bot`, `unassign_bot`, `list_bots`   |
| `limits`         | `exchanges`, `user_exchanges`, `retention`, `users`                                      |
| `branding`       | `get`, `get_public`, `update`                                                            |
| `saml`           | `get`, `upsert`, `patch`, `delete`, `metadata_xml`                                       |
| `sla`            | `get`                                                                                    |
| `reports`        | `trades_json`, `trades_csv`                                                              |
| `audit`          | `list`                                                                                   |
| `api_keys`       | `create`, `list`, `revoke`                                                               |

## Errors

Every non-2xx response is converted to a typed subclass of
`EpochalQuantError`:

```python
from epochalquant import (
    AuthenticationError,
    ConflictError,
    NotFoundError,
    RateLimitError,
    ValidationError,
)

try:
    eq.webhooks.create(org_id, name="x", url="not-a-url")
except ValidationError as e:
    print("API rejected:", e, e.code, e.response_body)
except AuthenticationError:
    pass  # rotate your API key
except RateLimitError as e:
    print("retry after", e.retry_after_seconds, "s")
```

`status`, `code`, and `response_body` are attributes on every
exception so structured-error responses (e.g. the `exchange_cap_exceeded`
409 body with `cap`/`in_use`) stay machine-readable.

## Retries

The client retries on 5xx and 429 with exponential backoff + full
jitter. Default is 2 retries (3 total attempts). `Retry-After` is
honored. Tune with:

```python
eq = EpochalQuantClient(api_key="...", max_retries=5, timeout_seconds=60)
```

## Verifying webhook signatures

```python
from epochalquant import verify_signature

def on_webhook(headers, raw_body: bytes) -> bool:
    return verify_signature(
        signing_secret=os.environ["EQ_WEBHOOK_SECRET"],
        raw_body=raw_body,
        signature_header=headers.get("x-eq-signature"),
        timestamp_header=headers.get("x-eq-timestamp"),
    )
```

The verifier checks an HMAC-SHA256 over `<X-EQ-Timestamp>.<raw body>`
**plus** a 5-minute freshness window to mitigate replay (configurable
via `tolerance_seconds`). It uses `hmac.compare_digest` for the
signature comparison.

## Lower-level access

The full HTTP client is exposed at `eq.raw` for endpoints the SDK
doesn't wrap yet:

```python
eq.raw.request(
    "POST",
    "/api/risk/limits",
    body={
        "org_id": org_id,
        "scope_type": "desk",
        "scope_id": desk_id,
        "max_leverage": 5,
    },
)
```

## Context manager

The client owns an `httpx.Client` connection pool. Close it cleanly
with a `with` block (or call `eq.close()` explicitly):

```python
with EpochalQuantClient(api_key=os.environ["EQ_API_KEY"]) as eq:
    eq.sla.get()
```

## License

Apache-2.0.
