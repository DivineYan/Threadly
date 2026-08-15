# Job Lease Runbook

## Configuration

| Variable | Default | Purpose |
|---|---:|---|
| `SLOT_POOL_SIZE` | 8 | Concurrent Jobs per worker process |
| `CLAIM_BATCH_SIZE` | `SLOT_POOL_SIZE` | Maximum Jobs claimed per poll |
| `JOB_LEASE_SECONDS` | 60 | Duration of worker ownership |
| `HEARTBEAT_INTERVAL_SECONDS` | 20 | Lease renewal interval |
| `REAPER_POLL_INTERVAL_SECONDS` | 10 | Expired lease scan interval |
| `MAX_JOB_ATTEMPTS` | 3 | Claims allowed before terminal failure |
| `GRACEFUL_SHUTDOWN_SECONDS` | 30 | Drain window during shutdown |
| `OPS_DATABASE_POOL_MIN_SIZE` | 1 | Minimum idle connections per ops pool |
| `OPS_DATABASE_POOL_MAX_SIZE` | 4 | Maximum connections per ops pool |
| `GUARDRAIL_DATABASE_POOL_MIN_SIZE` | 1 | Minimum idle connections per guardrail pool |
| `GUARDRAIL_DATABASE_POOL_MAX_SIZE` | 4 | Maximum connections per guardrail pool |
| `POSTGRES_MAX_CONNECTIONS` | 100 | Declared server capacity; must match PostgreSQL |
| `POSTGRES_RESERVED_CONNECTIONS` | 10 | Connections reserved for administration/other services |
| `API_PROCESS_COUNT` | 1 | API replicas included in the startup budget |
| `WORKER_COUNT` | 1 | Worker replicas included in the startup budget |

`HEARTBEAT_INTERVAL_SECONDS` must be positive and shorter than `JOB_LEASE_SECONDS`.

## Deployment

1. Stop API and old workers so the migration has a short, write-free maintenance window. Mixed lease-aware and old workers are unsupported.
2. Apply migrations through `python -m src.database.migrate`.
3. Deploy one lease-aware worker and inspect claims, heartbeats, and reaper logs.
4. Increase worker replicas only after recovery behavior is visible.

Application rollback stops lease-aware workers and deploys the old version. The additive lease columns and indexes remain.

## Connection Budget

Before changing replica counts, verify PostgreSQL capacity and current usage:

```sql
SHOW max_connections;

SELECT datname, count(*)
FROM pg_stat_activity
GROUP BY datname
ORDER BY datname;
```

With the default `ops=4` and `guardrail=4` maxima, each API or Worker process can use at most eight
connections. The declared topology budget is:

```text
reserved + API_PROCESS_COUNT × 8 + WORKER_COUNT × 8
```

Examples with one API and ten reserved connections:

| Workers | Required connections |
|---:|---:|
| 2 | 34 |
| 4 | 50 |
| 8 | 82 |

Set `POSTGRES_MAX_CONNECTIONS` to the value returned by `SHOW max_connections`. If the calculated
budget is too large, API/Worker startup must fail before accepting work. Do not bypass the failure by
raising the declared value without changing PostgreSQL.

For rollback, restore the previous `WORKER_COUNT` and replica count together. Runtime
`too many clients already` is a failed release even if aggregate throughput increased.

## Recovery Queries

```sql
SELECT id, worker_id, attempt, lease_until
FROM job
WHERE status = 'running'
ORDER BY lease_until;
```

```sql
SELECT COUNT(*)
FROM job
WHERE status = 'running' AND lease_until < NOW();
```

Expired Jobs should be requeued within approximately `REAPER_POLL_INTERVAL_SECONDS`. A Job at `MAX_JOB_ATTEMPTS` becomes failed instead.

## Verification

```powershell
$env:ENV_FILE='E:\github\cogniflow\.env'
python scripts/bench_job_leases.py --jobs 1000 --workers 4 --batch-size 8
```

The command must report `duplicate_claims: 0`, `claimed == jobs`, and `recovered == jobs`.
