"""Direct PostgreSQL benchmark for atomic claims and expired-lease recovery."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Job
from src.engine import dao


async def benchmark(job_count: int, worker_count: int, batch_size: int) -> dict:
    init_database(get_settings())
    prefix = f"leasebench_{uuid4().hex[:12]}_"
    ids = [f"{prefix}{index}" for index in range(job_count)]
    rows = [
        {
            "id": job_id,
            "run_id": f"run_{job_id}",
            "business": "benchmark",
            "template_code": "benchmark",
            "template_version": 1,
            "status": "queued",
            "priority": index % 5,
            "trigger_source": "manual",
        }
        for index, job_id in enumerate(ids)
    ]
    claimed_by_worker: list[list[str]] = [[] for _ in range(worker_count)]
    try:
        await Job.insert_many(rows).aio_execute()
        started = time.perf_counter()

        async def claim_all(worker_index: int) -> None:
            idle_rounds = 0
            while True:
                claimed = await dao.claim_queued_jobs(
                    f"bench-worker-{worker_index}",
                    limit=batch_size,
                    lease_seconds=60,
                )
                if not claimed:
                    idle_rounds += 1
                    if idle_rounds >= 3:
                        return
                    await asyncio.sleep(0.01)
                    continue
                idle_rounds = 0
                claimed_by_worker[worker_index].extend(job.id for job in claimed)

        await asyncio.gather(*(claim_all(index) for index in range(worker_count)))
        claim_seconds = time.perf_counter() - started
        claimed_ids = [job_id for worker_ids in claimed_by_worker for job_id in worker_ids]
        duplicate_claims = len(claimed_ids) - len(set(claimed_ids))

        await Job.update(lease_until=datetime.now() - timedelta(seconds=1)).where(
            Job.id.in_(ids)
        ).aio_execute()
        recovered = 0
        recovery_started = time.perf_counter()
        while True:
            result = await dao.recover_expired_jobs(max_attempts=3, limit=100)
            recovered += result.requeued
            if result.requeued == 0 and result.failed == 0:
                break
        recovery_seconds = time.perf_counter() - recovery_started

        report = {
            "jobs": job_count,
            "workers": worker_count,
            "batch_size": batch_size,
            "claimed": len(claimed_ids),
            "duplicate_claims": duplicate_claims,
            "claim_seconds": round(claim_seconds, 4),
            "claim_jobs_per_second": round(job_count / claim_seconds, 2),
            "recovered": recovered,
            "recovery_seconds": round(recovery_seconds, 4),
        }
        assert len(claimed_ids) == job_count, report
        assert duplicate_claims == 0, report
        assert recovered == job_count, report
        return report
    finally:
        await Job.delete().where(Job.id.in_(ids)).aio_execute()
        await close_database()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--batch-size", type=int, default=8)
    args = parser.parse_args()
    if sys.platform == "win32":
        loop = asyncio.SelectorEventLoop()
        try:
            report = loop.run_until_complete(benchmark(args.jobs, args.workers, args.batch_size))
        finally:
            loop.close()
    else:
        report = asyncio.run(benchmark(args.jobs, args.workers, args.batch_size))
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
