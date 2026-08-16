// Typed error hierarchy. Every non-2xx response from the API
// is converted to one of these — callers `catch` on the class
// they care about rather than parsing strings.

export class EpochalQuantError extends Error {
  public readonly status?: number;
  public readonly code?: string;
  public readonly responseBody?: unknown;

  constructor(opts: {
    message: string;
    status?: number;
    code?: string;
    responseBody?: unknown;
  }) {
    super(opts.message);
    this.name = "EpochalQuantError";
    this.status = opts.status;
    this.code = opts.code;
    this.responseBody = opts.responseBody;
  }
}

export class AuthenticationError extends EpochalQuantError {
  constructor(opts: { message: string; status: number; responseBody?: unknown }) {
    super({ ...opts, code: "authentication_failed" });
    this.name = "AuthenticationError";
  }
}

export class PermissionError extends EpochalQuantError {
  constructor(opts: { message: string; status: number; responseBody?: unknown }) {
    super({ ...opts, code: "permission_denied" });
    this.name = "PermissionError";
  }
}

export class NotFoundError extends EpochalQuantError {
  constructor(opts: { message: string; status: number; responseBody?: unknown }) {
    super({ ...opts, code: "not_found" });
    this.name = "NotFoundError";
  }
}

export class ConflictError extends EpochalQuantError {
  constructor(opts: {
    message: string;
    status: number;
    code?: string;
    responseBody?: unknown;
  }) {
    super({ ...opts, code: opts.code ?? "conflict" });
    this.name = "ConflictError";
  }
}

export class ValidationError extends EpochalQuantError {
  constructor(opts: {
    message: string;
    status: number;
    code?: string;
    responseBody?: unknown;
  }) {
    super({ ...opts, code: opts.code ?? "validation_failed" });
    this.name = "ValidationError";
  }
}

export class RateLimitError extends EpochalQuantError {
  public readonly retryAfterSeconds?: number;
  constructor(opts: {
    message: string;
    status: number;
    retryAfterSeconds?: number;
    responseBody?: unknown;
  }) {
    super({ ...opts, code: "rate_limited" });
    this.name = "RateLimitError";
    this.retryAfterSeconds = opts.retryAfterSeconds;
  }
}

export class ServerError extends EpochalQuantError {
  constructor(opts: { message: string; status: number; responseBody?: unknown }) {
    super({ ...opts, code: "server_error" });
    this.name = "ServerError";
  }
}

export class NetworkError extends EpochalQuantError {
  constructor(opts: { message: string; cause?: unknown }) {
    super({ ...opts, code: "network_error" });
    this.name = "NetworkError";
    if (opts.cause !== undefined) {
      (this as { cause?: unknown }).cause = opts.cause;
    }
  }
}

/**
 * Build the right error subclass from an HTTP response. Used by the
 * base client immediately after `fetch` returns a non-2xx status.
 */
export function errorFromResponse(
  status: number,
  retryAfter: string | null,
  bodyText: string,
): EpochalQuantError {
  let body: unknown = bodyText;
  let code: string | undefined;
  let message = bodyText || `HTTP ${status}`;
  if (bodyText) {
    try {
      const parsed = JSON.parse(bodyText) as Record<string, unknown>;
      body = parsed;
      const msg = parsed["message"];
      const err = parsed["error"];
      if (typeof err === "string") code = err;
      if (typeof msg === "string") message = msg;
      else if (typeof err === "string") message = err;
    } catch {
      // Not JSON — leave bodyText as the message.
    }
  }
  if (status === 401) {
    return new AuthenticationError({ message, status, responseBody: body });
  }
  if (status === 403) {
    return new PermissionError({ message, status, responseBody: body });
  }
  if (status === 404) {
    return new NotFoundError({ message, status, responseBody: body });
  }
  if (status === 409) {
    return new ConflictError({ message, status, code, responseBody: body });
  }
  if (status === 429) {
    return new RateLimitError({
      message,
      status,
      retryAfterSeconds: retryAfter ? Number(retryAfter) : undefined,
      responseBody: body,
    });
  }
  if (status >= 400 && status < 500) {
    return new ValidationError({ message, status, code, responseBody: body });
  }
  return new ServerError({ message, status, responseBody: body });
}
