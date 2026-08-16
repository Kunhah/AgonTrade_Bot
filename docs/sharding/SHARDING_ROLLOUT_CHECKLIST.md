# Sharding Rollout Checklist

This checklist is for preparing and executing future sharding with minimal downtime.

## 1. Canonical Routing

- Use one canonical shard function: `shard_id = hash(user_id) % shard_count`.
- Keep routing versioned (`routing_version`) to support future rebalance.
- Never derive shard_id in SQL; always derive in backend code.

## 2. Data Model Prep (Now)

- Add `shard_id SMALLINT NOT NULL` to high-volume Postgres tables.
- Add `routing_version SMALLINT NOT NULL DEFAULT 1` where records can outlive a rebalance.
- Ensure all tenant-owned tables include `user_id` (or `org_id` for org-owned records).
- Add composite indexes with `shard_id` first on hot query paths.

Recommended first-wave Postgres shard columns:
- `auth_tokens`
- `user_api_keys`
- `api_product_usage`
- `business_requests`
- `limit_orders`
- `audit_events`
- `order_lifecycle_events`
- `credential_vault`
- `credential_access_log`
- `risk_limits`
- `risk_daily_metrics`

## 3. Query Discipline

- Every tenant-scoped query must include `user_id` (or `org_id`).
- For shard-aware tables, include `shard_id` in predicate for hot paths.
- Avoid cross-tenant scans in latency-sensitive endpoints.

## 4. Router Abstraction

- Route all DB access via tenant router abstraction.
- Keep defaults to single Postgres pool and single Cassandra cluster until sharding day.
- Add observability dimensions:
  - `routing_version`
  - `shard_id`
  - `database_domain` (`postgres_business`, `cassandra_events`)

## 5. Cassandra Strategy

- Keep per-tenant partition keys (`user_id` / `bot_id`) for locality.
- For multi-cluster sharding later, route cluster by same user hash.
- Keep table-level compaction tuned for append/time-series tables.

## 6. Online Reshard Plan (Future)

- Phase A: deploy router with `routing_version=1`, single shard.
- Phase B: introduce new shard set and dual-write by user hash (v1 + v2).
- Phase C: read-repair/read-fallback from old shards.
- Phase D: backfill lagging records, verify parity.
- Phase E: switch reads to v2 only.
- Phase F: retire v1 writes, then decommission old shards.

## 7. Safety Gates

- Metrics parity checks by shard and table (counts + checksums).
- Error budget gate for cutover.
- Rollback path to previous routing_version.
- Freeze DDL during active data movement window.
