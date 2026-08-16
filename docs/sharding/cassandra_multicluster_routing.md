# Cassandra Multi-Cluster Routing Notes

Current Cassandra tables are already partition-oriented. For future sharding:

## Routing

- Route cluster by deterministic key:
  - `cluster_id = hash(user_id) % cluster_count`
- Keep query partition keys unchanged inside each cluster.

## Recommended Domain Placement

- Cassandra:
  - `trading_history`
  - `technical_indicators`
  - lead event streams/tables
  - execution queues/signals
- Postgres:
  - auth/admin/business consistency domain
  - identity, tokens, API key metadata, business requests

## Operational Guidance

- Keep compaction strategy tuned per table shape.
- Keep RF and consistency aligned with failure goals.
- Avoid cross-cluster joins in request path.
- Use async enrichment for cross-domain reads.

## Reshard Workflow

- Add new cluster set.
- Dual-write by routing version.
- Read fallback old -> new during migration window.
- Validate parity and cut over per shard range.
