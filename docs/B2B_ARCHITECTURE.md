# EpochalQuant B2B Architecture (Target State)

This document captures the proposed refactor from a single-user trading bot into a multi-tenant, API-first trading infrastructure platform without removing existing strategies.

## High-Level Architecture

```
                         +--------------------------+
                         |     Public API Layer     |
                         |  REST / gRPC / Webhooks  |
                         +------------+-------------+
                                      |
                                      v
+------------------+    +-------------+-------------+    +------------------+
| Strategy Runtime |    |   Orchestration Layer     |    |  Tenant Control  |
| (plugins/remote) |--->|  Routing + AuthZ + RBAC   |<---|  Org/Role Mgmt   |
+--------+---------+    +-------------+-------------+    +------------------+
         |                          |
         v                          v
+------------------+    +--------------------------+    +------------------+
|  Risk & Control  |--->|  Execution Engine Core   |--->|  Exchange Connect |
|  Pre-trade gates |    |  Idempotency, retries    |    |  Unified brokers  |
+--------+---------+    +-------------+------------+    +------------------+
         |                          |
         v                          v
+------------------+    +--------------------------+
| Observability    |<---|  Order Lifecycle Store   |
| Audit + Reports  |    |  Events + State Machine  |
+------------------+    +--------------------------+

Supporting services: Secrets Vault, Metrics/Tracing, Event Bus, Scheduler, Data Stores.
```

## Layer Goals

- Execution Layer: deterministic order lifecycle, retries, idempotency, no silent failures.
- Strategy Layer: plugins or remote signal providers with versioning, health, sandboxing.
- Risk Layer: system-enforced limits per tenant/account/strategy before execution.
- Security/Secrets: encrypted key vault, per-tenant isolation, key rotation, audit log.
- Observability/Compliance: immutable audit, reports, PnL, exportable history.
- Multi-tenant: orgs, roles, account isolation, strategy scope.

## Current Codebase Mapping

- Execution + brokers: `EpochalQuant_Bot/src/trading/execution.rs`, `EpochalQuant_Bot/src/brokers/*`
- Strategy engine: `EpochalQuant_Bot/src/trading/engine.rs`, `EpochalQuant_Bot/src/trading/strategies/*`
- Security: `EpochalQuant_Bot/src/security/*`
- APIs: `EpochalQuant_Bot/src/api/*`, `EpochalQuant_Bot/src/grpc/*`, `EpochalQuant_Bot/src/graphql/*`
- Observability: partial logs in `EpochalQuant_Bot/src/utils/*`, DB history in `EpochalQuant_Bot/src/models/*`
- Multi-tenant: not yet implemented

## Proposed Module Layout

```
EpochalQuant_Bot/src
  core/
    execution.rs
    risk.rs
    secrets.rs
    strategy.rs
    tenancy.rs
    observability.rs
  services/
    execution/        # concrete engine impl
    risk/             # limit evaluation + state
    strategy/         # plugins/containers/webhooks
    tenancy/          # org/account/roles
    secrets/          # encrypted vault adapter
    audit/            # immutable logs + reports
  api/
    v1/               # public multi-tenant endpoints
  brokers/            # exchange adapters (unchanged)
  trading/            # existing strategy logic (unchanged)
```

## Refactor Steps (Incremental)

1) Introduce core interfaces in `src/core` (Execution, Risk, Strategy, Tenancy, Secrets, Observability).
2) Add tenant identifiers to database schema (org_id/tenant_id, account_id, strategy_id).
3) Build an execution service that wraps broker adapters with idempotency + lifecycle tracking.
4) Move pre-trade checks to a central risk service (not inside strategies).
5) Add strategy runtime abstraction for plugin/remote strategies.
6) Add audit trail and reporting export surfaces.
7) Gradually route API endpoints through the new orchestration layer while keeping existing bot features.

## Key Security/Compliance Upgrades

- Replace direct decryption in execution path with a vault interface (no plaintext in strategies).
- Add audit logs for credentials access and order submission.
- Enforce RBAC for tenant/org/admin/trader/viewer.
- Immutable order lifecycle store + exportable reports.
