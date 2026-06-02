// Public SDK entry point. Compose the base client with each resource
// module so callers see a Stripe-style nested API surface:
//
//   import { EpochalQuantClient } from "@epochalquant/sdk";
//   const eq = new EpochalQuantClient({ apiKey: process.env.EQ_API_KEY! });
//   await eq.webhooks.create(orgId, { name: "prod", url: "https://..." });
//   await eq.sla.get();

import { EpochalQuant, type EpochalQuantOptions } from "./client.js";
import { ApiKeysResource } from "./resources/apiKeys.js";
import { AuditResource } from "./resources/audit.js";
import { BrandingResource } from "./resources/branding.js";
import { DesksResource } from "./resources/desks.js";
import { LimitsResource } from "./resources/limits.js";
import { ReportsResource } from "./resources/reports.js";
import { SamlResource } from "./resources/saml.js";
import { SlaResource } from "./resources/sla.js";
import { WebhooksResource } from "./resources/webhooks.js";

export class EpochalQuantClient {
  /** Lower-level HTTP client. Resource modules read from this; you
   *  can hit it directly for endpoints the SDK doesn't yet wrap. */
  public readonly raw: EpochalQuant;

  public readonly apiKeys: ApiKeysResource;
  public readonly audit: AuditResource;
  public readonly branding: BrandingResource;
  public readonly desks: DesksResource;
  public readonly limits: LimitsResource;
  public readonly reports: ReportsResource;
  public readonly saml: SamlResource;
  public readonly sla: SlaResource;
  public readonly webhooks: WebhooksResource;

  constructor(options: EpochalQuantOptions) {
    this.raw = new EpochalQuant(options);
    this.apiKeys = new ApiKeysResource(this.raw);
    this.audit = new AuditResource(this.raw);
    this.branding = new BrandingResource(this.raw);
    this.desks = new DesksResource(this.raw);
    this.limits = new LimitsResource(this.raw);
    this.reports = new ReportsResource(this.raw);
    this.saml = new SamlResource(this.raw);
    this.sla = new SlaResource(this.raw);
    this.webhooks = new WebhooksResource(this.raw);
  }
}

export type { EpochalQuantOptions } from "./client.js";
export {
  AuthenticationError,
  ConflictError,
  EpochalQuantError,
  NetworkError,
  NotFoundError,
  PermissionError,
  RateLimitError,
  ServerError,
  ValidationError,
} from "./errors.js";
export * from "./types.js";
