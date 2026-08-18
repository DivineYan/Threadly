# Kafka Order Ingestion Runbook

## Local Kafka

Start a single-node Kafka broker for local development:

```powershell
docker run --rm --name cogniflow-kafka -p 9092:9092 `
  -e KAFKA_CFG_NODE_ID=0 `
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker `
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 `
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 `
  -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 `
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER `
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT `
  -e ALLOW_PLAINTEXT_LISTENER=yes `
  bitnami/kafka:3.8
```

The worker creates its Kafka consumer group automatically. Create the topic before the worker starts:

```powershell
docker exec cogniflow-kafka kafka-topics.sh --bootstrap-server localhost:9092 `
  --create --if-not-exists --topic order.snapshot.v1 --partitions 3 --replication-factor 1
```

## Configuration and deployment

The worker needs the normal database variables in `.env`, plus:

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_ENABLED` | `false` | Starts the order-event consumer when `true`. |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka bootstrap endpoint. |
| `KAFKA_ORDER_TOPIC` | `order.snapshot.v1` | Order event topic. |
| `KAFKA_ORDER_GROUP_ID` | `cogniflow-order-ingestion-v1` | Consumer group ID. |
| `KAFKA_POLL_RECORDS` | `100` | Maximum records fetched per poll. |
| `KAFKA_QUEUE_CAPACITY` | `1000` | In-process bounded queue size. |
| `KAFKA_PROCESSOR_CONCURRENCY` | `4` | Concurrent processors across partitions. |
| `KAFKA_MICROBATCH_SIZE` | `250` | Maximum contiguous `ORDER_LINE` rows per database transaction. |
| `KAFKA_MICROBATCH_FLUSH_TIMEOUT_MS` | `100` | Maximum time to hold an incomplete line microbatch. |
| `KAFKA_PAUSE_HIGH_WATERMARK` | `800` | Queue size that pauses assigned partitions. |
| `KAFKA_RESUME_LOW_WATERMARK` | `400` | Queue size that resumes paused partitions. |
| `KAFKA_BATCH_DEADLINE_SECONDS` | `300` | Deadline assigned on `BATCH_STARTED`. |
| `KAFKA_OUTBOX_POLL_INTERVAL_SECONDS` | `1` | Poll period for `SNAPSHOT_READY` outbox rows. |
| `KAFKA_REAPER_POLL_INTERVAL_SECONDS` | `60` | Poll period for expiry of incomplete snapshots. |

Apply the additive database migration before running the worker:

```powershell
$env:ENV_FILE='E:\github\cogniflow\.env'
uv run python -m src.database.migrate
$env:KAFKA_ENABLED='true'
uv run python -m src.engine.worker
```

Structured logs include `Order snapshot state changed`, `Kafka order consumer lag`, and
`Kafka order event deduplicated`. Alert on non-zero expired/invalid counts and sustained consumer lag.

## Recovery

The consumer commits only successfully persisted offsets. Restarting the worker therefore replays any
uncommitted event; `ingestion_event.event_id` makes such delivery idempotent. The outbox dispatcher
creates the existing Job through its idempotency key, so an interrupted dispatch can safely resume.

Inspect incomplete or stuck data with:

```sql
SELECT id, platform, shop_id, batch_id, received_count, expected_count, deadline_at, status
FROM order_snapshot
WHERE status IN ('RECEIVING', 'INVALID', 'EXPIRED')
ORDER BY deadline_at;

SELECT id, aggregate_id, status, created_at, published_at
FROM outbox_event
WHERE aggregate_type = 'ORDER_SNAPSHOT' AND status <> 'PUBLISHED'
ORDER BY id;
```

Do not manually mark a `RECEIVING` snapshot ready. Correct the upstream producer and send a new batch.
The snapshot reaper changes only past-deadline `RECEIVING` rows to `EXPIRED`; terminal snapshots are
not modified. To recover a dispatcher outage, restart the worker after the database and Kafka are healthy.

## Reproducible 10k benchmark

Run the worker first. The producer sends exactly one `BATCH_STARTED`, 10,000 ordered `ORDER_LINE`
events, and one `BATCH_COMPLETED` event with a canonical checksum. A supplied run ID makes the event
stream deterministic; use a new run ID for every execution to avoid intentionally testing the inbox dedupe.

```powershell
$stamp = Get-Date -Format yyyyMMdd-HHmmss
$evidence = ".superpowers/evidence/kafka-order-ingestion/$stamp-10k.json"
uv run python scripts/bench_kafka_ingestion.py --run-id "10k-$stamp" --rows 10000 --output $evidence
```

The JSON report prints rows, elapsed seconds, rows/second, P50/P95/P99 READY latency, duplicate count,
and invalid count. This single-batch harness has one READY-latency sample, so its P50/P95/P99 are equal.
Do not record a result unless the local Kafka broker, worker, and PostgreSQL migration were actually running.

## Fault injection

The automated recovery suite covers the four transaction-boundary failures that must remain safe:

```powershell
uv run pytest tests/test_order_ingestion_consumer.py tests/test_order_ingestion_outbox.py -v
```

It verifies that a database failure before commit leaves the Kafka offset uncommitted, replay after a
database commit but before an offset commit is idempotent, replay after Job creation but before Outbox
completion converges to one Job, and a rebalance waits for slow in-flight processing before committing
and releasing the revoked partition.

For an end-to-end process kill against real Kafka and PostgreSQL:

1. Start the worker and launch the benchmark with a fresh `--run-id`.
2. Stop the worker during line production, then restart it with the same environment.
3. Verify the batch reaches `READY` or `TRIGGERED`, only one row exists per `ingestion_event.event_id`,
   and only one `SNAPSHOT_READY` outbox event exists for the snapshot.
4. To test expiry, publish `BATCH_STARTED` without its completion event, wait longer than
   `KAFKA_BATCH_DEADLINE_SECONDS + KAFKA_REAPER_POLL_INTERVAL_SECONDS`, then verify the row is `EXPIRED`.
