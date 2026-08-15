# Database Connection Budget Design

## Context

The 2026-08-16 Shopify load test showed near-linear scaling from one Worker to two:

- 1 Worker / 500 orders: 3.93 orders/s, 100% completion;
- 2 Workers / 500 orders: 7.62 orders/s, 100% completion;
- 2 Workers / 1000 orders: 7.87 orders/s, 100% completion;
- 4 Workers / 500 orders: 451 succeeded and 49 failed.

The four-Worker failure was `FATAL: sorry, too many clients already`. Each process currently
initializes pools for `ops`, `guardrail`, `auth`, and `logs`, even when its role does not use all
four. Pool sizes are left to `aiopg` defaults, so the deployment has no calculable connection
budget.

## Decision

Implement bounded application pools and role-scoped database initialization before introducing
PgBouncer or raising PostgreSQL `max_connections`.

This addresses the demonstrated source of connection amplification. Raising the server limit only
moves the failure threshold and increases PostgreSQL memory use. PgBouncer remains a later option
when deployment scale justifies another operational component.

## Connection Budget

Introduce explicit `pool_min_size` and `pool_max_size` fields on `DatabaseSettings`, populated from
`<PREFIX>_DATABASE_POOL_MIN_SIZE` and `<PREFIX>_DATABASE_POOL_MAX_SIZE`. Defaults are `1` and `4`.
Pass them to `peewee_async.PostgresqlDatabase` as aiopg
`pool_params={"minsize": ..., "maxsize": ...}`.

The synchronous connection currently opened by `_init_database()` is a bootstrap probe used to
verify or create the database. It must be closed immediately after that check; it is not part of the
steady-state async pool and must not consume an unbudgeted connection for the process lifetime.

Configuration validation must enforce:

- `0 <= pool_min_size <= pool_max_size`;
- `pool_max_size >= 1`;
- every process role declares the databases it initializes;
- the configured deployment budget does not exceed its declared limit.

The deployment budget is:

```text
reserved connections
+ sum(API database pool maxima × API process count)
+ sum(Worker database pool maxima × Worker process count)
<= PostgreSQL max_connections
```

Use a configurable `POSTGRES_RESERVED_CONNECTIONS` default of 10. Budget validation uses a
configured `POSTGRES_MAX_CONNECTIONS`; the runbook also provides SQL to compare it with
`SHOW max_connections`. Startup arithmetic must not depend on opening another database connection.

## Process Roles

`DatabaseManager.initialize(settings, databases=...)` accepts explicit database names and
initializes only those proxies and pools.

- API initializes `ops` and `guardrail` for the currently mounted routes.
- Worker initializes `ops` and `guardrail`.
- Migration initializes only its current migration targets (`ops`, then `guardrail`).
- Tests may request an explicit subset; the default remains all configured databases for backward
  compatibility until every caller is migrated.

Accessing an omitted database raises the existing clear
`Database '<name>' has not been initialised` error. No implicit lazy pool creation is allowed because
it would make the connection budget nondeterministic.

## Connection Exhaustion Semantics

Connection acquisition failures are infrastructure failures, not business-node failures. The first
implementation does not add a second retry system inside every DAO call. Instead:

- bounded pools provide backpressure inside each process;
- job leases preserve ownership while a task waits for a pooled connection;
- unexpected acquisition failures remain visible and are counted separately in logs/metrics.

If controlled tests still produce transient acquisition failures within the configured budget, a
narrow connection-acquisition retry receives a separate design. This avoids speculative retry
layers and retry amplification.

## Observability

At startup, log the process role, initialized database names, per-database min/max pool sizes, and
calculated process connection maximum. Never log credentials or DSNs.

Expose a read-only manager snapshot for tests and diagnostics containing initialized database names,
configured pool bounds, connected state, and used/free counts when the backend exposes them. The
load-test runbook records PostgreSQL connection count alongside throughput and latency.

## Verification

Implementation follows test-driven development and must prove:

1. settings parse and reject invalid pool bounds;
2. each role initializes only its declared databases;
3. pool parameters reach `peewee_async` using aiopg's exact `minsize`/`maxsize` names;
4. closing the manager closes every initialized async pool;
5. budget validation rejects an oversized process topology;
6. existing lease, idempotency, recovery, and shutdown tests remain green;
7. 4 Workers / 1000 unique orders / 10% duplicate delivery completes with no connection-exhaustion
   errors, no duplicate jobs, and 100% terminal completion;
8. 8 Workers is measured after the four-Worker gate passes. Failure at eight Workers is acceptable
   only when the configured budget rejects startup before accepting work; runtime exhaustion is not.

## Rollout and Rollback

Roll out with conservative pool maxima, first to two Workers and then four. Observe total PostgreSQL
connections, pool wait behavior, throughput, and P95 latency at each step. Rollback restores the
previous process count and configuration; no schema migration is required.

PgBouncer is reconsidered only if bounded, role-scoped pools still prevent the required Worker count
or connection churn becomes operationally significant. Timestamp normalization to `TIMESTAMPTZ +
UTC` remains a separate migration so connection changes and time semantics can be verified
independently.
