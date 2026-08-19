"""v007: Kafka order-snapshot inbox, staging, active pointer, and outbox."""

from __future__ import annotations


def migrate(migrator, database):  # noqa: ARG001
    database.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS ingestion_event (
            id SERIAL PRIMARY KEY,
            event_id VARCHAR(64) NOT NULL,
            topic VARCHAR(128) NOT NULL,
            "partition" INTEGER NOT NULL,
            "offset" BIGINT NOT NULL,
            processed_at TIMESTAMP NOT NULL DEFAULT NOW(),
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_ingestion_event_event_id UNIQUE (event_id),
            CONSTRAINT uq_ingestion_event_position UNIQUE (topic, "partition", "offset")
        );

        CREATE TABLE IF NOT EXISTS order_snapshot (
            id VARCHAR(64) PRIMARY KEY,
            platform VARCHAR(64) NOT NULL,
            shop_id VARCHAR(64) NOT NULL,
            batch_id VARCHAR(128) NOT NULL,
            expected_count INTEGER NOT NULL,
            received_count INTEGER NOT NULL DEFAULT 0,
            expected_checksum VARCHAR(64),
            actual_checksum VARCHAR(64),
            deadline_at TIMESTAMP NOT NULL,
            status VARCHAR(16) NOT NULL DEFAULT 'RECEIVING',
            triggered_job_id VARCHAR(64),
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_order_snapshot_scope_batch UNIQUE (platform, shop_id, batch_id)
        );

        CREATE TABLE IF NOT EXISTS order_snapshot_line (
            id SERIAL PRIMARY KEY,
            snapshot_id VARCHAR(64) NOT NULL,
            line_no INTEGER NOT NULL,
            order_id VARCHAR(128) NOT NULL,
            payload JSONB NOT NULL,
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_order_snapshot_line_number UNIQUE (snapshot_id, line_no),
            CONSTRAINT uq_order_snapshot_line_order UNIQUE (snapshot_id, order_id)
        );

        CREATE TABLE IF NOT EXISTS active_order_snapshot (
            platform VARCHAR(64) NOT NULL,
            shop_id VARCHAR(64) NOT NULL,
            snapshot_id VARCHAR(64) NOT NULL,
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
            CONSTRAINT pk_active_order_snapshot_scope PRIMARY KEY (platform, shop_id)
        );

        CREATE TABLE IF NOT EXISTS outbox_event (
            id SERIAL PRIMARY KEY,
            aggregate_type VARCHAR(64) NOT NULL,
            aggregate_id VARCHAR(64) NOT NULL,
            event_type VARCHAR(64) NOT NULL,
            payload JSONB NOT NULL,
            status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
            published_at TIMESTAMP,
            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_outbox_event_aggregate_type_id_type
                UNIQUE (aggregate_type, aggregate_id, event_type)
        );

        CREATE INDEX IF NOT EXISTS idx_ingestion_event_processed_at
            ON ingestion_event (processed_at);
        CREATE INDEX IF NOT EXISTS idx_order_snapshot_status_deadline
            ON order_snapshot (status, deadline_at);
        CREATE INDEX IF NOT EXISTS idx_order_snapshot_line_snapshot
            ON order_snapshot_line (snapshot_id);
        CREATE INDEX IF NOT EXISTS idx_active_order_snapshot_snapshot
            ON active_order_snapshot (snapshot_id);
        CREATE INDEX IF NOT EXISTS idx_outbox_event_pending
            ON outbox_event (created_at) WHERE status = 'PENDING';
        """
    )
