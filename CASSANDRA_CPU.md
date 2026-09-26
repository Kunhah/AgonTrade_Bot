# Cassandra CPU: the background scan loops

Cassandra was burning CPU on a deployment with essentially no user traffic. The
cause was not compaction and not the data volume — it was background workers
full-scanning tables on fixed timers, forever, whether or not anything was
configured for them to find.

## What `ALLOW FILTERING` costs

`SELECT ... WHERE is_active = true ALLOW FILTERING` is not an indexed lookup. It
reads every partition, deserializes every row, and filters on the coordinator.
Worse, it reads **tombstones** as well as live rows, so the cost grows with
historical churn rather than with the current data: a queue table that has
processed and deleted a million rows still makes every scan pay for them until
`gc_grace_seconds` expires and compaction removes them.

Four workers ran such scans on a flat timer:

| Worker | Scans/cycle | Old cadence | Scans/hour when idle |
|---|---|---|---|
| `token_launch_detector` | 2 (`sniper_configs`, `sniper_signals`) | 2 s | 3,600 |
| `wallet_monitor` | 2 (`copy_trading_configs`, `copy_trade_signals`) | 5 s | 1,440 |
| `dca_scheduler` | 1 (`dca_strategies`) | 10 s | 360 |
| `rebalance_scheduler` | 1 (`rebalance_plans`) | 30 s | 120 |

`trade_executor` adds a fifth (`trade_tasks`, every 500 ms) whenever the event
bus is unavailable and it falls back to DB polling.

## The fix: demand-driven cadence, not a slower timer

Simply lengthening the intervals would trade away latency the features need —
sniping is latency-sensitive by definition. Instead each worker answers a cheap
question first: *is anything configured that I exist to service?*

* **No** → `IdlePacer` (in `src/workers/mod.rs`) widens the interval
  exponentially toward a 300 s ceiling, jittered so co-started workers do not
  resynchronize into a periodic herd against a single-node Cassandra.
* **Yes** → the interval snaps straight back to the original base. A user with
  an active config sees exactly the cadence they saw before.

Two workers also gained a short-circuit: with no config rows, no signal can be
actionable, so the *second* scan is skipped entirely rather than run and
discarded. That halves the scan count on an idle deployment before backoff even
begins.

An errored query counts as "work may exist". A failing query must never be
mistaken for an idle system and get itself backed off.

## Tombstone retention

`optimize_table_options` now sets `gc_grace_seconds = 3600` on the tables these
workers scan. The default is ten days. This deployment runs a **single node at
RF=1**, where `gc_grace_seconds` protects against nothing — its purpose is to
stop a replica that missed a delete from resurrecting the row, and there is no
second replica. Ten days of retained tombstones was pure scan cost.

The append-heavy time-series tables (`trading_history`, `technical_indicators`,
and friends) were already on `TimeWindowCompactionStrategy` with a one-day
window; that was correct and is unchanged.

## What was ruled out

* **Unprepared statements.** `CassandraClient` already prepares and caches every
  statement, so there was no CQL re-parsing cost to recover.
* **Compaction.** The retained logs show a clean shutdown (exit 143) and one
  792 ms GC — no evidence of sustained compaction load. Topology, vnode count
  and the data volume were deliberately left alone.
* **The 2-second workers without `ALLOW FILTERING`** (`limit_order_evaluator`,
  `trigger_evaluator`, `webhook_dispatcher`, `audit_archiver`, `alerting`) query
  **Postgres**, not Cassandra, and are not part of this problem.

## JVM and healthcheck

In `docker-compose.dokploy.yml`: heap raised 512M → 1G with a 256M new size
(fewer, cheaper collections — the opposite of a resource cap, and still well
under the JVM's own default for an 8 GB host), `-XX:+PerfDisableSharedMem` to
stop mmap-ed `hsperfdata` safepoint stalls, and the `cqlsh` healthcheck moved
from every 20 s to every 60 s with `start_interval: 10s`. That probe forks a
Python interpreter and opens a fresh CQL connection; at 20 s it was the most
frequent recurring CPU cost on a 2-vCPU host, re-answering a question that stops
changing once the node is up.
