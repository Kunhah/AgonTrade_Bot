import type { EpochalQuant } from "../client.js";
import type { Branding, BrandingPatch, Uuid } from "../types.js";

export class BrandingResource {
  constructor(private readonly client: EpochalQuant) {}

  /** Read the org's branding config (auth required). */
  get(orgId: Uuid): Promise<Branding> {
    return this.client.request<Branding>({
      method: "GET",
      path: `/api/orgs/${orgId}/branding`,
    });
  }

  /** Read public-facing branding without auth. The dashboard hits
   *  this at boot to apply white-label theming before login. */
  getPublic(orgId: Uuid): Promise<Branding> {
    return this.client.request<Branding>({
      method: "GET",
      path: `/api/public/branding/${orgId}`,
    });
  }

  /** Patch branding fields. JSON `null` clears a field;
   *  `undefined` leaves it alone. */
  update(orgId: Uuid, patch: BrandingPatch): Promise<Branding> {
    return this.client.request<Branding>({
      method: "PUT",
      path: `/api/orgs/${orgId}/branding`,
      body: patch,
    });
  }
}
