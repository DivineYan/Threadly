"""v006: add time-bounded worker ownership to the PostgreSQL job queue."""

from __future__ import annotations


def migrate(migrator, database):  # noqa: ARG001
    database.execute_sql(
        """
        SET LOCAL lock_timeout = '5s';
        ALTER TABLE job ADD COLUMN IF NOT EXISTS worker_id VARCHAR(64);
        ALTER TABLE job ADD COLUMN IF NOT EXISTS lease_until TIMESTAMP;
        ALTER TABLE job ADD COLUMN IF NOT EXISTS heartbeat_at TIMESTAMP;
        ALTER TABLE job ADD COLUMN IF NOT EXISTS available_at TIMESTAMP;
        ALTER TABLE job ADD COLUMN IF NOT EXISTS attempt INTEGER NOT NULL DEFAULT 0;

        ALTER TABLE job ALTER COLUMN available_at SET DEFAULT NOW();

        UPDATE job
        SET available_at = COALESCE(created_at, NOW())
        WHERE available_at IS NULL;

        ALTER TABLE job ALTER COLUMN available_at SET NOT NULL;

        UPDATE job AS j
        SET status = 'blocked', worker_id = NULL, lease_until = NULL,
            heartbeat_at = NULL, updated_at = NOW()
        WHERE j.status = 'running'
          AND EXISTS (
              SELECT 1 FROM node_instance AS n
              WHERE n.job_id = j.id AND n.status = 'blocked'
          );

        UPDATE node_instance
        SET status = 'pending', updated_at = NOW()
        WHERE status = 'running'
          AND job_id IN (SELECT id FROM job WHERE status = 'running');

        UPDATE job
        SET status = 'queued', available_at = COALESCE(available_at, created_at, NOW()),
            started_at = NULL, updated_at = NOW()
        WHERE status = 'running';

        CREATE INDEX IF NOT EXISTS idx_job_dispatch
            ON job (priority, created_at) WHERE status = 'queued';
        CREATE INDEX IF NOT EXISTS idx_job_expired_lease
            ON job (lease_until) WHERE status = 'running';
        CREATE INDEX IF NOT EXISTS idx_job_worker_running
            ON job (worker_id) WHERE status = 'running';
        """
    )
