import type { EpochalQuant } from "../client.js";

export interface TradeReportFilters {
  /** Org scope filter; omit for caller-scoped report. */
  orgId?: string;
  /** ISO 8601 cutoff. */
  fromTs?: string;
  /** ISO 8601 cutoff. */
  toTs?: string;
  symbol?: string;
  limit?: number;
}

export class ReportsResource {
  constructor(private readonly client: EpochalQuant) {}

  /** Trades as structured JSON. */
  tradesJson(filters: TradeReportFilters = {}): Promise<unknown> {
    return this.client.request({
      method: "GET",
      path: `/api/reports/trades`,
      query: filterToQuery(filters),
    });
  }

  /** Trades as a CSV string. */
  tradesCsv(filters: TradeReportFilters = {}): Promise<string> {
    return this.client.request<string>({
      method: "GET",
      path: `/api/reports/trades.csv`,
      query: filterToQuery(filters),
      headers: { Accept: "text/csv" },
    });
  }
}

function filterToQuery(
  filters: TradeReportFilters,
): Record<string, string | number | undefined> {
  return {
    org_id: filters.orgId,
    from: filters.fromTs,
    to: filters.toTs,
    symbol: filters.symbol,
    limit: filters.limit,
  };
}
