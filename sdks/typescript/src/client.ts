// The low-level HTTP client. Resource modules call `client.request`
// with a typed shape; this module owns auth headers, retries, timeout,
// and error translation.

import { errorFromResponse, NetworkError, RateLimitError, ServerError } from "./errors.js";

export interface EpochalQuantOptions {
  /**
   * Long-lived API key issued under your org. Start with `eq_live_`.
   * See `POST /api/orgs/{org_id}/api-keys` to create one.
   */
  apiKey: string;
  /**
   * Base URL of the EpochalQuant API. Default: production endpoint.
   * Customers on a dedicated cluster pass their own host here.
   */
  baseUrl?: string;
  /**
   * Per-request timeout in milliseconds. Default 30s.
   */
  timeoutMs?: number;
  /**
   * Number of retries on 5xx and 429 responses. Default 2 (so up to
   * 3 attempts total per call). Use `0` to disable retries.
   */
  maxRetries?: number;
  /**
   * Custom fetch implementation. Lets tests inject a mock.
   */
  fetch?: typeof fetch;
}

export type HttpMethod = "GET" | "POST" | "PUT" | "PATCH" | "DELETE";

export interface RequestOptions {
  method: HttpMethod;
  path: string;
  /** Already-serialized JSON body, or `undefined` for GET/DELETE. */
  body?: unknown;
  /** Querystring params. Values with `undefined` are skipped. */
  query?: Record<string, string | number | boolean | undefined | null>;
  /** Override per-request headers. */
  headers?: Record<string, string>;
  /** Override per-request timeout. */
  timeoutMs?: number;
}

const DEFAULT_BASE_URL = "https://api.epochalquant.com";
const DEFAULT_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_RETRIES = 2;
const SDK_USER_AGENT = "epochalquant-sdk-ts/0.1.0";

export class EpochalQuant {
  public readonly options: Required<Omit<EpochalQuantOptions, "apiKey" | "fetch">> & {
    apiKey: string;
    fetch: typeof fetch;
  };

  constructor(options: EpochalQuantOptions) {
    if (!options.apiKey) {
      throw new Error("apiKey is required");
    }
    const resolvedFetch =
      options.fetch ??
      (typeof globalThis.fetch === "function"
        ? globalThis.fetch.bind(globalThis)
        : undefined);
    if (!resolvedFetch) {
      throw new Error(
        "no global fetch found; pass `fetch` in options or run on Node 18+",
      );
    }
    this.options = {
      apiKey: options.apiKey,
      baseUrl: (options.baseUrl ?? DEFAULT_BASE_URL).replace(/\/+$/, ""),
      timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
      maxRetries: options.maxRetries ?? DEFAULT_MAX_RETRIES,
      fetch: resolvedFetch,
    };
  }

  /** Issues an HTTP request to the API and returns the parsed JSON body. */
  async request<T>(opts: RequestOptions): Promise<T> {
    const url = this.buildUrl(opts.path, opts.query);
    const headers = this.buildHeaders(opts.headers, opts.body !== undefined);
    const init: RequestInit = {
      method: opts.method,
      headers,
    };
    if (opts.body !== undefined) {
      init.body = JSON.stringify(opts.body);
    }

    const maxAttempts = this.options.maxRetries + 1;
    let lastError: unknown;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        const response = await this.executeOnce(url, init, opts.timeoutMs);
        if (response.ok) {
          return (await parseJsonOrEmpty(response)) as T;
        }
        // Build an error and decide whether to retry.
        const body = await response.text();
        const retryAfter = response.headers.get("retry-after");
        const err = errorFromResponse(response.status, retryAfter, body);
        if (
          attempt < maxAttempts &&
          (err instanceof ServerError || err instanceof RateLimitError)
        ) {
          await sleep(backoffMs(attempt, err));
          continue;
        }
        throw err;
      } catch (e) {
        if (e instanceof NetworkError && attempt < maxAttempts) {
          lastError = e;
          await sleep(backoffMs(attempt));
          continue;
        }
        throw e;
      }
    }
    // Loop above always either returns or throws; this branch is
    // unreachable in practice but satisfies the type checker for
    // pathological maxAttempts=0 inputs.
    throw lastError ?? new Error("request loop exhausted without result");
  }

  private buildUrl(path: string, query?: RequestOptions["query"]): string {
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;
    const url = new URL(`${this.options.baseUrl}${normalizedPath}`);
    if (query) {
      for (const [k, v] of Object.entries(query)) {
        if (v === undefined || v === null) continue;
        url.searchParams.append(k, String(v));
      }
    }
    return url.toString();
  }

  private buildHeaders(
    extra: Record<string, string> | undefined,
    hasJsonBody: boolean,
  ): Headers {
    const h = new Headers();
    h.set("Authorization", `Bearer ${this.options.apiKey}`);
    h.set("Accept", "application/json");
    h.set("User-Agent", SDK_USER_AGENT);
    if (hasJsonBody) {
      h.set("Content-Type", "application/json");
    }
    if (extra) {
      for (const [k, v] of Object.entries(extra)) {
        h.set(k, v);
      }
    }
    return h;
  }

  private async executeOnce(
    url: string,
    init: RequestInit,
    perRequestTimeout: number | undefined,
  ): Promise<Response> {
    const controller = new AbortController();
    const timeout = perRequestTimeout ?? this.options.timeoutMs;
    const timer = setTimeout(() => controller.abort(), timeout);
    try {
      return await this.options.fetch(url, { ...init, signal: controller.signal });
    } catch (e) {
      if (e instanceof Error && e.name === "AbortError") {
        throw new NetworkError({
          message: `Request timed out after ${timeout}ms`,
          cause: e,
        });
      }
      throw new NetworkError({
        message: e instanceof Error ? e.message : "network request failed",
        cause: e,
      });
    } finally {
      clearTimeout(timer);
    }
  }
}

async function parseJsonOrEmpty(response: Response): Promise<unknown> {
  // 204 No Content: don't try to parse JSON.
  if (response.status === 204) return undefined;
  const text = await response.text();
  if (!text) return undefined;
  try {
    return JSON.parse(text);
  } catch {
    // Some endpoints (metadata.xml, CSV reports) intentionally return
    // non-JSON. Resource methods that want the raw body can call
    // `request<string>` and bypass JSON parsing by checking the
    // content-type — for the typed JSON path we surface the raw string.
    return text;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Exponential backoff with full jitter. attempt is 1-indexed. */
function backoffMs(attempt: number, err?: RateLimitError): number {
  if (err && err.retryAfterSeconds && err.retryAfterSeconds > 0) {
    return Math.min(err.retryAfterSeconds * 1000, 60_000);
  }
  const base = Math.min(2 ** (attempt - 1) * 500, 8_000);
  return Math.floor(Math.random() * base);
}
