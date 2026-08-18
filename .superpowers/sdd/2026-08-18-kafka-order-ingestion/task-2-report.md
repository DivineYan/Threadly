# Task 2 report: Kafka configuration and storage schema

## Changed files

- `pyproject.toml` and `uv.lock`: add and lock `aiokafka>=0.11`.
- `src/config/settings.py` and `src/config/__init__.py`: add `KafkaSettings`, validate positive capacities and valid queue watermarks, and expose it as `Settings.kafka`.
- `src/database/models.py`: add `IngestionEvent`, `OrderSnapshot`, `OrderSnapshotLine`, `ActiveOrderSnapshot`, and `OutboxEvent`.
- `src/database/__init__.py`: export the ingestion storage models from the database package.
- `src/database/migrations/ops/v007_order_ingestion.py`: add PostgreSQL tables plus explicitly named constraints and indexes.
- `tests/test_order_ingestion_settings.py`: cover defaults and zero/negative capacity rejection.
- `tests/test_order_ingestion_schema.py`: cover snapshot-scope uniqueness, both snapshot-line unique keys, and the composite active-pointer key.

## Decisions

- Kafka starts disabled and defaults to the required `order.snapshot.v1` topic and `cogniflow-order-ingestion-v1` group. The bounded queue defaults to 1,000 entries, with pause/resume watermarks of 800/400 and four processors.
- The database is the durable inbox and staging source. `ingestion_event.event_id`, Kafka topic/partition/offset, the snapshot scope/batch, both line identities, the active scope, and outbox aggregate event are all unique at the database layer.
- Migration v007 uses direct PostgreSQL DDL to give every constraint and operational index a stable, explicit name. Kafka metadata columns `partition` and `offset` are quoted in SQL to avoid keyword ambiguity.
- No consumer, persistence service, ERP, DLQ, audit topic, job queue, lease, reaper, or `job_manager.py` behavior was changed.

## Commands and results

| Command | Result |
| --- | --- |
| `uv run pytest tests/test_order_ingestion_settings.py tests/test_order_ingestion_schema.py -v` before implementation | Expected RED: imports for `KafkaSettings` and ingestion models were missing. |
| `uv run pytest tests/test_order_ingestion_settings.py tests/test_order_ingestion_schema.py tests/test_engine_settings.py tests/test_database_pool_settings.py tests/test_database_roles.py -v` | PASS: 17 passed. |
| `uv run python -m compileall -q src` | PASS: exit 0. |
| `ENV_FILE=E:\github\cogniflow\.env; uv run python -c ...` | PASS: confirmed `Settings.kafka` exposes the required topic and group. |
| `ENV_FILE=E:\github\cogniflow\.env; uv run python -m src.database.migrate` | BLOCKED: PostgreSQL refused the configured `localhost:5432` connection; Docker is not installed in this environment. No migration was applied. |
| `git diff --check` | PASS: no whitespace errors. |

## Self-review

- The required topic and group names are exact.
- All five required models are declared on the ops proxy and exported.
- The two required line constraints and snapshot scope constraint are both represented in model metadata and named in migration SQL.
- The active pointer uses the `(platform, shop_id)` composite primary key.
- `uv.lock` is included so the dependency addition is reproducible.
- Remaining verification is limited to applying v007 against a running local PostgreSQL instance; no database server was available here.

## Review fix: Kafka auto commit

- Added `KafkaSettings.enable_auto_commit: bool = False`. `KafkaSettings.from_env()` deliberately does not read an environment override, so first-version consumers cannot default to automatic offset commits.
- Added a test that sets `KAFKA_ENABLE_AUTO_COMMIT=true` and still requires `KafkaSettings.from_env().enable_auto_commit is False`.
- `uv run pytest tests/test_order_ingestion_settings.py tests/test_order_ingestion_schema.py -v`: PASS, 7 passed.
