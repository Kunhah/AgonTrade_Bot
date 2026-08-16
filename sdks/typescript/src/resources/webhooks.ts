import type { EpochalQuant } from "../client.js";
import type {
  CreateWebhookRequest,
  CreateWebhookResponse,
  UpdateWebhookRequest,
  Uuid,
  Webhook,
  WebhookDelivery,
} from "../types.js";

export class WebhooksResource {
  constructor(private readonly client: EpochalQuant) {}

  /** Create a new webhook subscription. The plaintext signing
   *  secret is returned in the response **once** — store it on your
   *  side before discarding the response. */
  create(orgId: Uuid, body: CreateWebhookRequest): Promise<CreateWebhookResponse> {
    return this.client.request<CreateWebhookResponse>({
      method: "POST",
      path: `/api/orgs/${orgId}/webhooks`,
      body,
    });
  }

  list(orgId: Uuid): Promise<Webhook[]> {
    return this.client.request<Webhook[]>({
      method: "GET",
      path: `/api/orgs/${orgId}/webhooks`,
    });
  }

  get(orgId: Uuid, webhookId: Uuid): Promise<Webhook> {
    return this.client.request<Webhook>({
      method: "GET",
      path: `/api/orgs/${orgId}/webhooks/${webhookId}`,
    });
  }

  update(orgId: Uuid, webhookId: Uuid, body: UpdateWebhookRequest): Promise<Webhook> {
    return this.client.request<Webhook>({
      method: "PATCH",
      path: `/api/orgs/${orgId}/webhooks/${webhookId}`,
      body,
    });
  }

  delete(orgId: Uuid, webhookId: Uuid): Promise<void> {
    return this.client.request<void>({
      method: "DELETE",
      path: `/api/orgs/${orgId}/webhooks/${webhookId}`,
    });
  }

  /** Rotate the signing secret. The new plaintext is in the response. */
  rotateSecret(
    orgId: Uuid,
    webhookId: Uuid,
  ): Promise<{ webhook_id: Uuid; signing_secret: string }> {
    return this.client.request({
      method: "POST",
      path: `/api/orgs/${orgId}/webhooks/${webhookId}/rotate-secret`,
    });
  }

  /** Fire a `webhook.test` ping through the normal delivery path. */
  test(
    orgId: Uuid,
    webhookId: Uuid,
  ): Promise<{ webhook_id: Uuid; delivery_id: Uuid | null; already_enqueued: boolean }> {
    return this.client.request({
      method: "POST",
      path: `/api/orgs/${orgId}/webhooks/${webhookId}/test`,
    });
  }

  /** Recent delivery attempts for a webhook (capped server-side). */
  async listDeliveries(
    orgId: Uuid,
    webhookId: Uuid,
    opts: { limit?: number } = {},
  ): Promise<WebhookDelivery[]> {
    const response = await this.client.request<{ deliveries: WebhookDelivery[] }>({
      method: "GET",
      path: `/api/orgs/${orgId}/webhooks/${webhookId}/deliveries`,
      query: { limit: opts.limit },
    });
    return response.deliveries;
  }

  /** Re-queue a failed or dead delivery. */
  requeueDelivery(
    orgId: Uuid,
    deliveryId: Uuid,
  ): Promise<{ delivery_id: Uuid; requeued: boolean }> {
    return this.client.request({
      method: "POST",
      path: `/api/orgs/${orgId}/webhooks/deliveries/${deliveryId}/retry`,
    });
  }
}
