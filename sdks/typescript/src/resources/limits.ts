import type { EpochalQuant } from "../client.js";
import type {
  ExchangeCapStatus,
  RetentionStatus,
  UserCapStatus,
  Uuid,
} from "../types.js";

export class LimitsResource {
  constructor(private readonly client: EpochalQuant) {}

  /** Org's exchange-count cap status. */
  exchanges(orgId: Uuid): Promise<ExchangeCapStatus> {
    return this.client.request<ExchangeCapStatus>({
      method: "GET",
      path: `/api/orgs/${orgId}/limits/exchanges`,
    });
  }

  /** Caller's personal-vault exchange cap (no org). */
  userExchanges(): Promise<ExchangeCapStatus> {
    return this.client.request<ExchangeCapStatus>({
      method: "GET",
      path: `/api/credentials/limits/exchanges`,
    });
  }

  /** Audit-retention policy + per-table volume snapshot. */
  retention(orgId: Uuid): Promise<RetentionStatus> {
    return this.client.request<RetentionStatus>({
      method: "GET",
      path: `/api/orgs/${orgId}/limits/retention`,
    });
  }

  /** End-user / sub-account seat cap + current usage. */
  users(orgId: Uuid): Promise<UserCapStatus> {
    return this.client.request<UserCapStatus>({
      method: "GET",
      path: `/api/orgs/${orgId}/limits/users`,
    });
  }
}
