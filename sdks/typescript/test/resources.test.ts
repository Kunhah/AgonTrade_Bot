// Sanity tests for the resource modules. We don't re-test the
// underlying client — that lives in client.test.ts. Here we verify
// that each resource method hits the right URL with the right
// method/body shape.

import { describe, expect, it, vi } from "vitest";
import { EpochalQuantClient } from "../src/index.js";

interface CapturedRequest {
  url: string;
  method: string;
  body?: string;
  headers: Headers;
}

function spyFetch(responder: () => Response): {
  fetch: typeof fetch;
  calls: CapturedRequest[];
} {
  const calls: CapturedRequest[] = [];
  const fetchImpl = vi.fn(async (input: Request | string | URL, init?: RequestInit) => {
    calls.push({
      url: typeof input === "string" ? input : input.toString(),
      method: init?.method ?? "GET",
      body: typeof init?.body === "string" ? init.body : undefined,
      headers: new Headers(init?.headers),
    });
    return responder();
  }) as unknown as typeof fetch;
  return { fetch: fetchImpl, calls };
}

const baseUrl = "https://api.example.test";
const apiKey = `eq_live_${"a".repeat(12)}${"b".repeat(32)}`;
const ORG = "11111111-2222-3333-4444-555555555555";

describe("WebhooksResource", () => {
  it("create POSTs to /api/orgs/{org}/webhooks with body", async () => {
    const { fetch: f, calls } = spyFetch(
      () => new Response('{"webhook_id":"w1","signing_secret":"whsec_x"}', { status: 200 }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    await eq.webhooks.create(ORG, { name: "prod", url: "https://hook.example/cb" });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.method).toBe("POST");
    expect(calls[0]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/webhooks`);
    expect(JSON.parse(calls[0]!.body!)).toEqual({
      name: "prod",
      url: "https://hook.example/cb",
    });
  });

  it("listDeliveries unwraps `{deliveries: [...]}` and forwards limit", async () => {
    const { fetch: f, calls } = spyFetch(
      () =>
        new Response(JSON.stringify({ deliveries: [{ delivery_id: "d1" }] }), {
          status: 200,
        }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const list = await eq.webhooks.listDeliveries(ORG, "w1", { limit: 25 });
    expect(list).toEqual([{ delivery_id: "d1" }]);
    expect(calls[0]!.url).toBe(
      `${baseUrl}/api/orgs/${ORG}/webhooks/w1/deliveries?limit=25`,
    );
  });

  it("rotateSecret hits the correct endpoint", async () => {
    const { fetch: f, calls } = spyFetch(
      () => new Response('{"webhook_id":"w1","signing_secret":"new"}', { status: 200 }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const res = await eq.webhooks.rotateSecret(ORG, "w1");
    expect(res.signing_secret).toBe("new");
    expect(calls[0]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/webhooks/w1/rotate-secret`);
  });
});

describe("DesksResource", () => {
  it("assignBot POSTs {bot_id}", async () => {
    const { fetch: f, calls } = spyFetch(
      () => new Response('{"bot_id":"b1","desk_id":"d1","org_id":"o","assigned_at":""}', { status: 200 }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    await eq.desks.assignBot(ORG, "desk-1", "bot-1");
    expect(calls[0]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/desks/desk-1/bots`);
    expect(JSON.parse(calls[0]!.body!)).toEqual({ bot_id: "bot-1" });
  });

  it("list passes include_inactive only when true", async () => {
    const { fetch: f, calls } = spyFetch(() => new Response("[]", { status: 200 }));
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    await eq.desks.list(ORG);
    await eq.desks.list(ORG, { includeInactive: true });
    expect(calls[0]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/desks`);
    expect(calls[1]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/desks?include_inactive=true`);
  });
});

describe("LimitsResource", () => {
  it("exchanges hits org limits", async () => {
    const { fetch: f, calls } = spyFetch(
      () =>
        new Response(
          JSON.stringify({
            scope: "org",
            cap: 10,
            in_use: 2,
            source: "tier",
            active_brokers: ["Binance Spot", "Coinbase"],
          }),
          { status: 200 },
        ),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const status = await eq.limits.exchanges(ORG);
    expect(status.in_use).toBe(2);
    expect(status.active_brokers).toContain("Coinbase");
    expect(calls[0]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/limits/exchanges`);
  });

  it("retention parses the table volume snapshot", async () => {
    const { fetch: f } = spyFetch(
      () =>
        new Response(
          JSON.stringify({
            org_id: ORG,
            retention_days: 90,
            tables: [{ table: "org_audit_events", oldest_at: null, row_count: 42 }],
          }),
          { status: 200 },
        ),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const status = await eq.limits.retention(ORG);
    expect(status.retention_days).toBe(90);
    expect(status.tables[0]?.row_count).toBe(42);
  });
});

describe("SlaResource", () => {
  it("get returns the multi-window report", async () => {
    const { fetch: f, calls } = spyFetch(
      () =>
        new Response(
          JSON.stringify({
            target: 0.9995,
            current_status: "up",
            last_heartbeat_at: "2026-05-15T12:00:00Z",
            windows: [
              {
                label: "1h",
                window_minutes: 60,
                up_minutes: 60,
                uptime_ratio: 1.0,
                meets_target: true,
              },
            ],
          }),
          { status: 200 },
        ),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const report = await eq.sla.get();
    expect(report.current_status).toBe("up");
    expect(report.windows).toHaveLength(1);
    expect(calls[0]!.url).toBe(`${baseUrl}/api/sla`);
  });
});

describe("ApiKeysResource", () => {
  it("create returns the one-time plaintext", async () => {
    const { fetch: f, calls } = spyFetch(
      () =>
        new Response(
          JSON.stringify({
            key_id: "k1",
            prefix: "abc",
            label: "ci-prod",
            created_at: "",
            expires_at: null,
            api_key: "eq_live_xxxxxxxxxxxxyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy",
          }),
          { status: 200 },
        ),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const created = await eq.apiKeys.create(ORG, { label: "ci-prod" });
    expect(created.api_key).toMatch(/^eq_live_/);
    expect(JSON.parse(calls[0]!.body!)).toEqual({ label: "ci-prod" });
  });

  it("revoke uses DELETE", async () => {
    const { fetch: f, calls } = spyFetch(
      () => new Response('{"key_id":"k1","revoked":true}', { status: 200 }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    await eq.apiKeys.revoke(ORG, "k1");
    expect(calls[0]!.method).toBe("DELETE");
    expect(calls[0]!.url).toBe(`${baseUrl}/api/orgs/${ORG}/api-keys/k1`);
  });
});

describe("BrandingResource", () => {
  it("getPublic doesn't require auth path", async () => {
    const { fetch: f, calls } = spyFetch(
      () => new Response('{"org_id":"o","brand_name":"Acme"}', { status: 200 }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    await eq.branding.getPublic(ORG);
    expect(calls[0]!.url).toBe(`${baseUrl}/api/public/branding/${ORG}`);
  });
});

describe("SamlResource", () => {
  it("metadataXml returns the raw XML string", async () => {
    const xml = `<?xml version="1.0"?><md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" />`;
    const { fetch: f, calls } = spyFetch(
      () =>
        new Response(xml, {
          status: 200,
          headers: { "content-type": "application/samlmetadata+xml" },
        }),
    );
    const eq = new EpochalQuantClient({ apiKey, baseUrl, fetch: f, maxRetries: 0 });
    const out = await eq.saml.metadataXml(ORG);
    expect(out).toBe(xml);
    expect(calls[0]!.headers.get("accept")).toBe("application/samlmetadata+xml");
  });
});
