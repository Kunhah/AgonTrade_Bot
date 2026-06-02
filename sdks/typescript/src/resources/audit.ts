import type { EpochalQuant } from "../client.js";
import type { Uuid } from "../types.js";

export interface AuditEvent {
  event_id: Uuid;
  user_id: Uuid;
  org_id: Uuid | null;
  actor_id: Uuid | null;
  action: string;
  resource: string;
  metadata: unknown;
  created_at: string;
}

export class AuditResource {
  constructor(private readonly client: EpochalQuant) {}

  list(opts: { limit?: number; orgId?: Uuid } = {}): Promise<AuditEvent[]> {
    return this.client.request<AuditEvent[]>({
      method: "GET",
      path: `/api/audit/events`,
      query: { limit: opts.limit, org_id: opts.orgId },
    });
  }
}
