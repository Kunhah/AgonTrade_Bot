import type { EpochalQuant } from "../client.js";
import type { SlaReport } from "../types.js";

export class SlaResource {
  constructor(private readonly client: EpochalQuant) {}

  /** Engine uptime report over 1h / 24h / 7d / 30d / 90d windows
   *  plus a current-status liveness signal. */
  get(): Promise<SlaReport> {
    return this.client.request<SlaReport>({
      method: "GET",
      path: `/api/sla`,
    });
  }
}
