# EpochalQuant TypeScript SDK

Official TypeScript client for the EpochalQuant Business API. Wraps the
REST surface used by white-label deployments — webhooks, desks, risk
limits, SLA, branding, SAML SSO config, audit log, and reports — with
typed responses and structured errors.

## Install

```bash
npm install @epochalquant/sdk
```

Requires Node 18+ (uses the global `fetch`).

## Quickstart

```ts
import { EpochalQuantClient } from "@epochalquant/sdk";

const eq = new EpochalQuantClient({
  apiKey: process.env.EQ_API_KEY!,
  // Optional. Defaults to the production endpoint; pass your own host
  // for dedicated or on-prem deployments.
  baseUrl: "https://api.epochalquant.com",
});

const orgId = "11111111-2222-3333-4444-555555555555";

// Check the engine SLA over the standard windows.
const sla = await eq.sla.get();
console.log(sla.current_status, sla.windows);

// Subscribe to outbound webhooks. The signing secret is returned
// exactly once at creation — store it on your side immediately.
const hook = await eq.webhooks.create(orgId, {
  name: "prod-orders",
  url: "https://app.example.com/eq-hook",
  event_types: ["order.executed", "order.failed"],
});
console.log("store this:", hook.signing_secret);

// Read the org's current caps (exchanges, retention, sub-account seats).
const exchangeCap = await eq.limits.exchanges(orgId);
const retention = await eq.limits.retention(orgId);
const seats = await eq.limits.users(orgId);
```

## Auth — API keys

The SDK authenticates with long-lived API keys issued under an org.
Create one via the API:

```http
POST /api/orgs/{org_id}/api-keys
Authorization: Bearer <session JWT from a user holding the Admin role in the org>
{
  "label": "ci-prod",
  "expires_at": "2027-01-01T00:00:00Z"
}
```

The response contains a plaintext `api_key` field that starts with
`eq_live_`. It's surfaced **exactly once** — store it in your secret
manager immediately. The API only retains an Argon2id hash.

## Resources

| Resource     | Methods                                                                            |
|--------------|------------------------------------------------------------------------------------|
| `webhooks`   | `create`, `list`, `get`, `update`, `delete`, `rotateSecret`, `test`, `listDeliveries`, `requeueDelivery` |
| `desks`      | `create`, `list`, `get`, `update`, `delete`, `assignBot`, `unassignBot`, `listBots`|
| `limits`     | `exchanges`, `userExchanges`, `retention`, `users`                                 |
| `branding`   | `get`, `getPublic`, `update`                                                       |
| `saml`       | `get`, `upsert`, `patch`, `delete`, `metadataXml`                                  |
| `sla`        | `get`                                                                              |
| `reports`    | `tradesJson`, `tradesCsv`                                                          |
| `audit`      | `list`                                                                             |
| `apiKeys`    | `create`, `list`, `revoke`                                                         |

## Errors

Every non-2xx response is converted to a typed subclass of
`EpochalQuantError`:

```ts
import {
  AuthenticationError,
  ConflictError,
  NotFoundError,
  PermissionError,
  RateLimitError,
  ValidationError,
} from "@epochalquant/sdk";

try {
  await eq.webhooks.create(orgId, { name: "x", url: "not-a-url" });
} catch (e) {
  if (e instanceof ValidationError) {
    console.error("API rejected the request:", e.message, e.code);
  } else if (e instanceof AuthenticationError) {
    // bad API key, rotate it
  } else if (e instanceof RateLimitError) {
    console.warn("retry after", e.retryAfterSeconds, "s");
  } else {
    throw e;
  }
}
```

The base class carries the HTTP status, the server's `error` code
(for 409/400 paths with structured bodies), and the raw response body
in `responseBody`.

## Retries

The client retries on `5xx` and `429` with exponential backoff + full
jitter. Default is 2 retries (3 total attempts). Tune with:

```ts
new EpochalQuantClient({ apiKey, maxRetries: 5 });
```

`Retry-After` headers on 429 responses are honored.

## Lower-level access

The full HTTP client is exposed at `eq.raw` for endpoints the SDK
doesn't wrap yet:

```ts
const r = await eq.raw.request<MyShape>({
  method: "POST",
  path: "/api/risk/limits",
  body: { org_id: orgId, scope_type: "desk", scope_id: deskId, max_leverage: 5 },
});
```

## Verifying webhook signatures

The dispatcher signs every outbound delivery with HMAC-SHA256 using
your subscription's signing secret. The headers on each POST:

| Header             | Value                                           |
|--------------------|-------------------------------------------------|
| `X-EQ-Event`       | `order.executed`, `order.failed`, etc.          |
| `X-EQ-Event-Id`    | UUID of the originating event                   |
| `X-EQ-Delivery-Id` | UUID of this specific delivery attempt          |
| `X-EQ-Timestamp`   | UNIX seconds                                    |
| `X-EQ-Signature`   | `t=<ts>,v1=<hex hmac-sha256>`                   |

The signed payload is `<X-EQ-Timestamp>.<raw body>`. Reject any
request whose timestamp is more than five minutes in the past to
mitigate replay.

A minimal verifier:

```ts
import crypto from "node:crypto";

function verifyWebhook(signingSecret: string, headers: Headers, rawBody: string) {
  const ts = headers.get("x-eq-timestamp");
  const sig = headers.get("x-eq-signature");
  if (!ts || !sig) return false;
  const match = sig.match(/v1=([0-9a-f]+)/);
  if (!match) return false;
  if (Math.abs(Date.now() / 1000 - Number(ts)) > 300) return false;
  const expected = crypto
    .createHmac("sha256", signingSecret)
    .update(`${ts}.${rawBody}`)
    .digest("hex");
  return crypto.timingSafeEqual(Buffer.from(match[1], "hex"), Buffer.from(expected, "hex"));
}
```

## License

Apache-2.0.
