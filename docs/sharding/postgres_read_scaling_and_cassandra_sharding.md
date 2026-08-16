# Postgres Read Scaling And Cassandra Sharding

## Recommendation

Use the two data stores differently:

- Postgres: scale reads first with a primary plus read replicas.
- Cassandra: keep bot and time-series data user-partitioned and scale horizontally by adding nodes.

That matches the current split in this codebase:

- Postgres is the system of record for users, auth, billing, and entitlements.
- Cassandra is the system of record for trading bots and trading analytics.
- Valkey is an ephemeral cache and coordination layer.

## Why Postgres Should Not Be The First Sharding Target

Postgres currently stores `users` and related control-plane data. That data is relatively small and is usually harder to shard correctly because:

- authentication and billing flows want strong consistency;
- cross-user admin queries still happen;
- many joins and uniqueness rules become more complex after sharding.

For this workload, read replicas are the better first move:

- keep writes on the primary;
- send read-heavy auth/profile/admin reads to replicas where acceptable;
- keep login, signup, billing mutations, and entitlement changes on the primary;
- add explicit cache invalidation for short-lived Valkey entries after important user updates.

Only move to Postgres sharding if a single primary becomes a proven write bottleneck.

## Cassandra Direction

Cassandra is already the better place to scale horizontally:

- `trading_bots` is partitioned by `user_id`;
- time-series tables are partitioned by bot identifiers;
- the cluster can scale by adding nodes instead of splitting the application into separate database instances.

Operationally, the next improvements should be:

- prefer queries that include `user_id` and `bot_id`;
- avoid relying on secondary-index lookups by global `id` for hot paths;
- keep bot ownership and routing user-scoped in application code;
- treat Cassandra node expansion as the primary sharding path for bot workloads.

## Practical Next Steps

1. Keep Postgres unsharded for now and introduce read replicas for read-heavy endpoints.
2. Continue using Valkey for short-lived cache and bot coordination, not as durable storage.
3. Refactor hot Cassandra bot queries toward `(user_id, bot_id)` access patterns.
4. If global bot lookup by `id` must remain, maintain a small lookup table from `id -> user_id` to route the real query to the correct partition.

## Current App Wiring

The API can now be configured with:

- `POSTGRES_DATABASE_URL` or `DATABASE_URL` for the primary writer
- `POSTGRES_READ_REPLICA_URL` or `POSTGRES_REPLICA_DATABASE_URL` for the read replica
- `POSTGRES_STRICT_REPLICA_CONSISTENCY=true` to fail startup unless synchronous replica settings are present

If the replica URL is not set, the app falls back to the primary pool for reads.

## Replication Consistency Requirements

To keep replicas consistent with the primary, use PostgreSQL streaming replication over WAL and configure the primary with at least:

- `wal_level=replica`
- `max_wal_senders > 0`
- `max_replication_slots > 0`
- `wal_keep_size` sized for your outage/replay window
- `hot_standby=on`

If you want stronger read-after-write guarantees instead of eventual consistency, also configure synchronous replication on the primary:

- `synchronous_commit=remote_apply` or `on`
- `synchronous_standby_names='FIRST 1 (<replica_name>)'` or `ANY 1 (...)`

On replicas, use:

- `primary_conninfo=...`
- `primary_slot_name=...`
- `hot_standby=on`
- `hot_standby_feedback=on`

## App Guardrails

When a read replica is configured, the backend now validates at startup that:

- the primary is not itself a standby;
- the primary has WAL replication enabled;
- the configured replica is actually running in recovery mode.

If `POSTGRES_STRICT_REPLICA_CONSISTENCY=true`, startup also requires:

- `synchronous_commit` not set to `off` or `local`;
- `synchronous_standby_names` to be non-empty.

## Local Docker Topology

`EpochalQuant_Bot/docker-compose.yml` now includes:

- `postgres` as the primary on host port `5432`
- `postgres-replica` as a hot standby on host port `5433`

The replica bootstraps from the primary with `pg_basebackup`, uses a physical replication slot, and streams WAL continuously.

Relevant local env vars:

- `POSTGRES_REPLICATION_USER`
- `POSTGRES_REPLICATION_PASSWORD`
- `POSTGRES_REPLICATION_SLOT`
- `POSTGRES_READ_REPLICA_URL`
- `POSTGRES_STRICT_REPLICA_CONSISTENCY`

The app defaults `POSTGRES_READ_REPLICA_URL` to the local `postgres-replica` service in that compose file.

That local compose topology defaults to asynchronous streaming replication so bootstrap is reliable.
If you want strict synchronous behavior after the replica has been initialized, enable:

- `POSTGRES_STRICT_REPLICA_CONSISTENCY=true` in the app
- `synchronous_commit=remote_apply`
- `synchronous_standby_names='FIRST 1 (postgres-replica)'` on the primary
