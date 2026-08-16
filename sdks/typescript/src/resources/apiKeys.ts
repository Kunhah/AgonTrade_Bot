import type { EpochalQuant } from "../client.js";
import type {
  ApiKeyView,
  CreateApiKeyRequest,
  CreateApiKeyResponse,
  Uuid,
} from "../types.js";

export class ApiKeysResource {
  constructor(private readonly client: EpochalQuant) {}

  /** Issue a new API key. Plaintext is in the response **once**. */
  create(orgId: Uuid, body: CreateApiKeyRequest = {}): Promise<CreateApiKeyResponse> {
    return this.client.request<CreateApiKeyResponse>({
      method: "POST",
      path: `/api/orgs/${orgId}/api-keys`,
      body,
    });
  }

  list(orgId: Uuid): Promise<ApiKeyView[]> {
    return this.client.request<ApiKeyView[]>({
      method: "GET",
      path: `/api/orgs/${orgId}/api-keys`,
    });
  }

  revoke(orgId: Uuid, keyId: Uuid): Promise<{ key_id: Uuid; revoked: boolean }> {
    return this.client.request({
      method: "DELETE",
      path: `/api/orgs/${orgId}/api-keys/${keyId}`,
    });
  }
}
