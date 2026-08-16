import type { EpochalQuant } from "../client.js";
import type { BotDeskAssignment, Desk, NewDesk, UpdateDesk, Uuid } from "../types.js";

export class DesksResource {
  constructor(private readonly client: EpochalQuant) {}

  create(orgId: Uuid, body: NewDesk): Promise<Desk> {
    return this.client.request<Desk>({
      method: "POST",
      path: `/api/orgs/${orgId}/desks`,
      body,
    });
  }

  list(orgId: Uuid, opts: { includeInactive?: boolean } = {}): Promise<Desk[]> {
    return this.client.request<Desk[]>({
      method: "GET",
      path: `/api/orgs/${orgId}/desks`,
      query: { include_inactive: opts.includeInactive },
    });
  }

  get(orgId: Uuid, deskId: Uuid): Promise<Desk> {
    return this.client.request<Desk>({
      method: "GET",
      path: `/api/orgs/${orgId}/desks/${deskId}`,
    });
  }

  update(orgId: Uuid, deskId: Uuid, body: UpdateDesk): Promise<Desk> {
    return this.client.request<Desk>({
      method: "PATCH",
      path: `/api/orgs/${orgId}/desks/${deskId}`,
      body,
    });
  }

  delete(orgId: Uuid, deskId: Uuid): Promise<void> {
    return this.client.request<void>({
      method: "DELETE",
      path: `/api/orgs/${orgId}/desks/${deskId}`,
    });
  }

  assignBot(orgId: Uuid, deskId: Uuid, botId: Uuid): Promise<BotDeskAssignment> {
    return this.client.request<BotDeskAssignment>({
      method: "POST",
      path: `/api/orgs/${orgId}/desks/${deskId}/bots`,
      body: { bot_id: botId },
    });
  }

  unassignBot(orgId: Uuid, deskId: Uuid, botId: Uuid): Promise<void> {
    return this.client.request<void>({
      method: "DELETE",
      path: `/api/orgs/${orgId}/desks/${deskId}/bots/${botId}`,
    });
  }

  async listBots(orgId: Uuid, deskId: Uuid): Promise<BotDeskAssignment[]> {
    const response = await this.client.request<{ bots: BotDeskAssignment[] }>({
      method: "GET",
      path: `/api/orgs/${orgId}/desks/${deskId}/bots`,
    });
    return response.bots;
  }
}
