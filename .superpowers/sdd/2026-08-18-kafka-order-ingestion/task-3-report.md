# Task 3 report: idempotent order snapshot persistence

## Changed files

- `src/ingestion/service.py`: adds `ProcessResult`, transactional `process_event`, canonical persisted-line verification, and stale snapshot expiry.
- `src/engine/dao.py`: adds ingestion inbox, scoped snapshot locking, conflict-safe line insertion, validation transition, and expiry DAO operations.
- `tests/test_order_ingestion_service.py`: adds PostgreSQL integration coverage for event and line deduplication, unknown completion, READY validation, INVALID count/checksum cases, and RECEIVING-only expiry.

## Decisions

- Every event is handled inside one `aio_atomic()` transaction. The inbox insert is first and uses database uniqueness for both event IDs and Kafka positions; a conflict returns a duplicate result before any snapshot side effect.
- Snapshot identity remains `(platform, shop_id, batch_id)`. State-changing line and completion paths lock the manifest row with `FOR UPDATE`.
- Snapshot lines use both existing unique constraints through `ON CONFLICT DO NOTHING`; `received_count` increments only when PostgreSQL returns an inserted row.
- Completion moves `RECEIVING` to `VERIFYING`, reads the persisted JSONB rows ordered by `line_no`, reuses the canonical contract checksum, and writes `READY` only when start count, completion count, persisted count, received count, and checksum all agree. Otherwise it writes `INVALID`.
- A completion without a prior start creates a scoped manifest and immediately validates it to `INVALID`, preserving the invalid batch as durable state.
- Expiry updates only rows in `RECEIVING` whose deadline is before the supplied time. READY, INVALID, EXPIRED, and future RECEIVING rows are not changed.
- The service accepts plain metadata mappings and imports no Kafka client types. No active pointer, Outbox activation, consumer, Job queue, JobManager, lease, or existing reaper behavior was added or changed.

## Commands and results

| Command | Result |
| --- | --- |
| `python -m compileall -q src tests/test_order_ingestion_service.py` | PASS (exit 0). |
| Isolated Python 3.10 `pytest tests/test_order_ingestion_contracts.py -v` | PASS: 7 passed. |
| Isolated Python 3.10 `pytest tests/test_order_ingestion_service.py tests/test_idempotent_job_creation.py -v` without `ENV_FILE` | Collection/import verification passed; 10 integration cases skipped as designed because no database environment was selected. |
| Same targeted integration command with `ENV_FILE=E:\github\cogniflow\.env` | BLOCKED: PostgreSQL refused `localhost:5432`; focused rerun confirmed `peewee.OperationalError: connection refused` before test behavior executed. |
| `black --target-version py310 --check src/ingestion/service.py tests/test_order_ingestion_service.py` | PASS: both files unchanged. |
| `git diff --check` | PASS: no whitespace errors. |

## Self-review

- Inbox-first ordering and the surrounding transaction ensure a committed duplicate cannot reapply line/count/state changes.
- Manifest locking serializes line insertion, completion, and validation for one scoped batch.
- The checksum is calculated from database readback rather than the in-memory arrival payload.
- Row constraints remain the final authority for duplicate line numbers and order IDs.
- No Task 4 activation tables or Task 6 Kafka-client behavior are referenced.
- The only unresolved verification is execution against a running PostgreSQL database with migration v007 applied; the local environment exposes no PostgreSQL server.
