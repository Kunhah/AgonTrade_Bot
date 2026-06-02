import type { EpochalQuant } from "../client.js";
import type { SamlIdpConfig, SamlIdpConfigInput, Uuid } from "../types.js";

export class SamlResource {
  constructor(private readonly client: EpochalQuant) {}

  get(orgId: Uuid): Promise<SamlIdpConfig> {
    return this.client.request<SamlIdpConfig>({
      method: "GET",
      path: `/api/orgs/${orgId}/sso/saml`,
    });
  }

  /** Replace the IdP config. */
  upsert(orgId: Uuid, body: SamlIdpConfigInput): Promise<SamlIdpConfig> {
    return this.client.request<SamlIdpConfig>({
      method: "PUT",
      path: `/api/orgs/${orgId}/sso/saml`,
      body,
    });
  }

  /** Partial patch — fields absent are left alone; `null` clears
   *  the optional SLO URL. */
  patch(orgId: Uuid, body: Partial<SamlIdpConfigInput>): Promise<SamlIdpConfig> {
    return this.client.request<SamlIdpConfig>({
      method: "PATCH",
      path: `/api/orgs/${orgId}/sso/saml`,
      body,
    });
  }

  delete(orgId: Uuid): Promise<void> {
    return this.client.request<void>({
      method: "DELETE",
      path: `/api/orgs/${orgId}/sso/saml`,
    });
  }

  /** Service-provider metadata XML to hand to your IdP team. */
  async metadataXml(orgId: Uuid): Promise<string> {
    return this.client.request<string>({
      method: "GET",
      path: `/api/orgs/${orgId}/sso/saml/metadata.xml`,
      headers: { Accept: "application/samlmetadata+xml" },
    });
  }
}
