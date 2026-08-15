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

`HEARTBEAT_INTERVAL_SECONDS` must be positive and shorter than `JOB_LEASE_SECONDS`.

## Deployment

1. Stop API and old workers so the migration has a short, write-free maintenance window. Mixed lease-aware and old workers are unsupported.
2. Apply migrations through `python -m src.database.migrate`.
3. Deploy one lease-aware worker and inspect claims, heartbeats, and reaper logs.
4. Increase worker replicas only after recovery behavior is visible.

Application rollback stops lease-aware workers and deploys the old version. The additive lease columns and indexes remain.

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
