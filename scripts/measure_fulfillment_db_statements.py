"""Measure SQL statements for one real mock fulfillment webhook.

The counter wraps the async database execution boundary.  Peewee query objects
ultimately call ``aio_execute_sql``, so each SQL statement is counted once.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

# Allow ``python scripts/measure_fulfillment_db_statements.py`` from the repository root.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import get_settings
from src.database import close_database, get_guardrail_database, get_ops_database, init_database
from src.database.models import Artefact, Job, NodeInstance, Span
from src.engine import dao
from src.engine.pipeline import PipelineContext, build_default_pipeline
from src.engine.template_cache import TemplateSnapshot
from src.engine.workflow_runner import WorkflowRunner
import src.fulfillment  # noqa: F401  Register the real fulfillment handlers.


def run_statement_measurement() -> dict[str, int | str]:
    """Run the one-order measurement in a selector loop required by aiopg on Windows."""
    loop = asyncio.SelectorEventLoop()
    try:
        asyncio.set_event_loop(loop)
        return loop.run_until_complete(_measure())
    finally:
        asyncio.set_event_loop(None)
        loop.close()


async def _measure() -> dict[str, int | str]:
    prefix = f"statement-measure-{uuid4().hex}"
    previous_mock = os.environ.get("LEAF_MOCK")
    os.environ["LEAF_MOCK"] = "true"
    get_settings.cache_clear()
    init_database(get_settings(), databases=("ops", "guardrail"))
    counters = {"ops": 0, "guardrail": 0}
    restores: list[Callable[[], None]] = []

    try:
        _clear_leaf_cache()
        restores.extend(_install_counter(get_ops_database(), counters, "ops"))
        restores.extend(_install_counter(get_guardrail_database(), counters, "guardrail"))

        context = PipelineContext(
            trigger_source="webhook",
            trigger_ref=prefix,
            idempotency_key=f"shopify_order:{prefix}",
            template_code="fulfillment_v1",
            input_payload={
                "event_id": prefix,
                "order_id": f"order-{prefix}",
                "country": "US",
                "amount": 1,
                "items": [{"sku": "statement-budget", "qty": 1}],
            },
        )
        await build_default_pipeline().run(context)
        if context.resolved_job is None:
            raise RuntimeError("webhook pipeline did not create a Job")

        claimed = await dao.claim_queued_jobs("statement-measure-worker", limit=1, lease_seconds=60)
        if len(claimed) != 1:
            raise RuntimeError(f"expected one claimed measurement Job, got {len(claimed)}")

        snapshot = (claimed[0].extra or {}).get("workflow_snapshot")
        if snapshot is None:
            raise RuntimeError("measurement Job has no workflow snapshot")
        template = TemplateSnapshot(
            code=snapshot["code"],
            version=snapshot["version"],
            business=snapshot["business"],
            nodes=snapshot["nodes"],
            edges=snapshot["edges"],
        )
        pending_before = set(asyncio.all_tasks())
        await WorkflowRunner(claimed[0], template, worker_id="statement-measure-worker").run()
        await _drain_new_background_tasks(pending_before)

        for restore in reversed(restores):
            restore()
        restores.clear()

        job = await Job.aio_get_or_none(Job.id == claimed[0].id)
        matching_jobs = await Job.select().where(
            Job.idempotency_key == context.idempotency_key
        ).aio_execute()
        return {
            "ops_statements": counters["ops"],
            "guardrail_statements": counters["guardrail"],
            "total_statements": counters["ops"] + counters["guardrail"],
            "job_status": job.status if job is not None else "missing",
            "duplicate_jobs": max(0, len(matching_jobs) - 1),
        }
    finally:
        for restore in reversed(restores):
            restore()
        await _cleanup(prefix)
        await close_database()
        get_settings.cache_clear()
        if previous_mock is None:
            os.environ.pop("LEAF_MOCK", None)
        else:
            os.environ["LEAF_MOCK"] = previous_mock


def _install_counter(
    database: Any, counters: dict[str, int], component: str
) -> list[Callable[[], None]]:
    original = database.aio_execute_sql

    async def counted_execute_sql(*args: Any, **kwargs: Any) -> Any:
        counters[component] += 1
        return await original(*args, **kwargs)

    database.aio_execute_sql = counted_execute_sql

    def restore() -> None:
        database.aio_execute_sql = original

    return [restore]


async def _drain_new_background_tasks(before: set[asyncio.Task[Any]]) -> None:
    """Wait for SpanRecorder close writes so their UPDATEs remain in the budget."""
    current = asyncio.current_task()
    while True:
        pending = [
            task
            for task in asyncio.all_tasks()
            if task is not current and task not in before and not task.done()
        ]
        if not pending:
            return
        await asyncio.gather(*pending)


def _clear_leaf_cache() -> None:
    from src.leaf.config_cache import leaf_config_cache

    for code in ("shopify_api", "inventory_api", "logistics_4px", "logistics_yunexpress"):
        leaf_config_cache._entries.pop(code, None)


async def _cleanup(prefix: str) -> None:
    jobs = await Job.select().where(
        Job.idempotency_key == f"shopify_order:{prefix}"
    ).aio_execute()
    if not jobs:
        return
    job_ids = [job.id for job in jobs]
    run_ids = [job.run_id for job in jobs]
    await Span.delete().where(Span.run_id.in_(run_ids)).aio_execute()
    await Artefact.delete().where(Artefact.job_id.in_(job_ids)).aio_execute()
    await NodeInstance.delete().where(NodeInstance.job_id.in_(job_ids)).aio_execute()
    await Job.delete().where(Job.id.in_(job_ids)).aio_execute()


if __name__ == "__main__":
    print(json.dumps(run_statement_measurement(), ensure_ascii=False, sort_keys=True))
