// Tests for the base HTTP client. We inject a mock `fetch` to capture
// the outgoing request and craft synthetic responses, so no network
// is touched.

import { describe, expect, it, vi } from "vitest";
import { EpochalQuant } from "../src/client.js";
import {
  AuthenticationError,
  ConflictError,
  NetworkError,
  NotFoundError,
  PermissionError,
  RateLimitError,
  ServerError,
  ValidationError,
} from "../src/errors.js";

function mockFetch(handler: (input: string, init: RequestInit) => Response | Promise<Response>) {
  return vi.fn(async (input: Request | string | URL, init?: RequestInit) => {
    const url = typeof input === "string" ? input : input.toString();
    return await handler(url, init ?? {});
  }) as unknown as typeof fetch;
}

const baseUrl = "https://api.example.test";
const apiKey = `eq_live_${"a".repeat(12)}${"b".repeat(32)}`;

describe("EpochalQuant base client", () => {
  it("sets Authorization, Accept, User-Agent on every request", async () => {
    let captured: { url: string; headers: Headers } | undefined;
    const fetchImpl = mockFetch((url, init) => {
      captured = { url, headers: new Headers(init.headers) };
      return new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    });
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    await client.request({ method: "GET", path: "/api/sla" });
    expect(captured).toBeDefined();
    expect(captured!.url).toBe(`${baseUrl}/api/sla`);
    expect(captured!.headers.get("authorization")).toBe(`Bearer ${apiKey}`);
    expect(captured!.headers.get("accept")).toBe("application/json");
    expect(captured!.headers.get("user-agent")).toMatch(/epochalquant-sdk-ts/);
  });

  it("attaches JSON content-type only when there is a body", async () => {
    const seenHeaders: Headers[] = [];
    const fetchImpl = mockFetch((_url, init) => {
      seenHeaders.push(new Headers(init.headers));
      return new Response("{}", { status: 200 });
    });
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    await client.request({ method: "GET", path: "/api/sla" });
    await client.request({
      method: "POST",
      path: "/api/orgs/abc/webhooks",
      body: { name: "x" },
    });
    expect(seenHeaders[0]?.get("content-type")).toBeNull();
    expect(seenHeaders[1]?.get("content-type")).toBe("application/json");
  });

  it("serializes query params and drops undefined / null", async () => {
    let capturedUrl = "";
    const fetchImpl = mockFetch((url) => {
      capturedUrl = url;
      return new Response("[]", { status: 200 });
    });
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    await client.request({
      method: "GET",
      path: "/api/orgs/abc/desks",
      query: {
        include_inactive: true,
        cursor: undefined,
        limit: 50,
        nope: null,
      },
    });
    expect(capturedUrl).toBe(
      `${baseUrl}/api/orgs/abc/desks?include_inactive=true&limit=50`,
    );
  });

  it("maps 401 → AuthenticationError", async () => {
    const fetchImpl = mockFetch(() =>
      new Response(JSON.stringify({ error: "no_auth", message: "nope" }), { status: 401 }),
    );
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    await expect(
      client.request({ method: "GET", path: "/api/sla" }),
    ).rejects.toBeInstanceOf(AuthenticationError);
  });

  it("maps 403 → PermissionError, 404 → NotFoundError", async () => {
    const fetchImpl = mockFetch((url) => {
      const status = url.endsWith("/missing") ? 404 : 403;
      return new Response("{}", { status });
    });
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    await expect(
      client.request({ method: "GET", path: "/api/orgs/abc/desks" }),
    ).rejects.toBeInstanceOf(PermissionError);
    await expect(
      client.request({ method: "GET", path: "/missing" }),
    ).rejects.toBeInstanceOf(NotFoundError);
  });

  it("maps 409 to ConflictError with the structured code", async () => {
    const fetchImpl = mockFetch(() =>
      new Response(
        JSON.stringify({
          error: "exchange_cap_exceeded",
          message: "at the cap",
          cap: 5,
          in_use: 5,
        }),
        { status: 409 },
      ),
    );
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    try {
      await client.request({ method: "POST", path: "/api/credentials", body: {} });
      throw new Error("should have thrown");
    } catch (e) {
      expect(e).toBeInstanceOf(ConflictError);
      const err = e as ConflictError;
      expect(err.code).toBe("exchange_cap_exceeded");
      expect(err.status).toBe(409);
    }
  });

  it("maps 4xx with no special code to ValidationError", async () => {
    const fetchImpl = mockFetch(() =>
      new Response(JSON.stringify({ error: "saml_validation_failed", message: "bad" }), {
        status: 400,
      }),
    );
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    try {
      await client.request({ method: "PUT", path: "/api/orgs/x/sso/saml", body: {} });
      throw new Error("should have thrown");
    } catch (e) {
      expect(e).toBeInstanceOf(ValidationError);
      expect((e as ValidationError).code).toBe("saml_validation_failed");
    }
  });

  it("retries 5xx up to maxRetries then throws ServerError", async () => {
    let calls = 0;
    const fetchImpl = mockFetch(() => {
      calls++;
      return new Response("boom", { status: 500 });
    });
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 2 });
    await expect(
      client.request({ method: "GET", path: "/api/sla" }),
    ).rejects.toBeInstanceOf(ServerError);
    expect(calls).toBe(3); // initial + 2 retries
  });

  it("retries 429 then succeeds on a later attempt", async () => {
    let calls = 0;
    const fetchImpl = mockFetch(() => {
      calls++;
      if (calls < 3) {
        return new Response("slow down", {
          status: 429,
          // 0s so the test doesn't actually sleep
          headers: { "retry-after": "0" },
        });
      }
      return new Response('{"ok": true}', { status: 200 });
    });
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 3 });
    const result = await client.request<{ ok: boolean }>({
      method: "GET",
      path: "/api/sla",
    });
    expect(result.ok).toBe(true);
    expect(calls).toBe(3);
  });

  it("translates 429 to RateLimitError when retries are exhausted", async () => {
    const fetchImpl = mockFetch(
      () => new Response("nope", { status: 429, headers: { "retry-after": "0" } }),
    );
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 1 });
    try {
      await client.request({ method: "GET", path: "/api/sla" });
      throw new Error("should have thrown");
    } catch (e) {
      expect(e).toBeInstanceOf(RateLimitError);
      expect((e as RateLimitError).retryAfterSeconds).toBe(0);
    }
  });

  it("wraps fetch failures in NetworkError", async () => {
    const fetchImpl = vi.fn(async () => {
      throw new Error("ECONNREFUSED");
    }) as unknown as typeof fetch;
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    await expect(
      client.request({ method: "GET", path: "/api/sla" }),
    ).rejects.toBeInstanceOf(NetworkError);
  });

  it("returns undefined for 204 No Content responses", async () => {
    const fetchImpl = mockFetch(() => new Response(null, { status: 204 }));
    const client = new EpochalQuant({ apiKey, baseUrl, fetch: fetchImpl, maxRetries: 0 });
    const result = await client.request({
      method: "DELETE",
      path: "/api/orgs/x/desks/y",
    });
    expect(result).toBeUndefined();
  });

  it("normalizes baseUrl by stripping trailing slashes", async () => {
    let capturedUrl = "";
    const fetchImpl = mockFetch((url) => {
      capturedUrl = url;
      return new Response("{}", { status: 200 });
    });
    const client = new EpochalQuant({
      apiKey,
      baseUrl: "https://api.example.test///",
      fetch: fetchImpl,
      maxRetries: 0,
    });
    await client.request({ method: "GET", path: "/api/sla" });
    expect(capturedUrl).toBe("https://api.example.test/api/sla");
  });

  it("rejects construction without an apiKey", () => {
    expect(() => new EpochalQuant({ apiKey: "" })).toThrow(/apiKey is required/);
  });
});
