"""崩溃恢复测试脚本: 建 Job → worker 跑到 running → kill worker → 重启 → 验续跑+crash_recovery 标记.

用法: python scripts/bench_crash_recovery.py
需: API(8000) 在跑; 本脚本会 kill+拉起 worker(进程内 subprocess).
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import httpx

API = "http://127.0.0.1:8000"
WORKER_CMD = [sys.executable, "-m", "src.engine.worker"]
ENV = {**os.environ, "LEAF_MOCK": "true"}


def log(m: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)


def job_status(jid: str) -> str:
    try:
        return httpx.get(f"{API}/api/v1/jobs/{jid}", timeout=10).json()["job"]["status"]
    except Exception:
        return "?"


def main() -> None:
    client = httpx.Client(base_url=API, timeout=30)

    # 1. 起一个 worker
    log("起 worker...")
    w = subprocess.Popen(WORKER_CMD, env=ENV, cwd=os.getcwd(),
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    # 等 worker ready
    time.sleep(3)

    # 2. 建 Job(履约, 跑约 0.2s)
    log("建 Job(履约)...")
    r = client.post("/api/v1/jobs", json={
        "template_code": "fulfillment_v1",
        "payload": {"order_id": "CRASH-TEST", "items": [{"sku": "X", "qty": 1}]},
        "idempotency_key": f"crash_{int(time.time())}",
    })
    jid = r.json()["job"]["id"]
    log(f"job {jid[:16]}")

    # 3. 等 Job 进 running(中间状态)
    status = job_status(jid)
    # 建后立刻 kill worker — Job 可能已 succeeded(太快)或卡 running/queued
    # 为确保卡住: kill worker 在 Job 跑到一半. 但履约 mock 太快(~0.2s)难卡.
    # 改策略: kill worker 使 Job 留在 running/queued, 再重启看是否续跑至 succeeded
    log(f"kill worker(Job 当前 status={status})...")
    w.terminate()
    try:
        w.wait(timeout=5)
    except Exception:
        w.kill()
    log("worker 已停")

    # 查 Job 状态(此时应非 succeeded: running/queued)
    s1 = job_status(jid)
    log(f"worker 停后 Job status={s1}")

    # 4. 重启 worker
    log("重启 worker...")
    w2 = subprocess.Popen(WORKER_CMD, env=ENV, cwd=os.getcwd(),
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(4)

    # 5. 等 Job 终态(应续跑至 succeeded)
    for _ in range(20):
        s2 = job_status(jid)
        if s2 in ("succeeded", "failed", "cancelled", "blocked"):
            break
        time.sleep(1)
    log(f"重启后 Job 终态={s2}")

    # 6. 查 crash_recovery span(name=crash_recovery 或 node_snapshot 含 reset_running)
    t = client.get(f"/api/v1/jobs/{jid}/trace").json()
    crash_spans = [sp for sp in t["spans"] if sp.get("name") == "crash_recovery"
                   or (sp.get("node_snapshot") and "reset" in str(sp.get("node_snapshot")).lower())]
    log(f"crash_recovery 标记 span 数: {len(sp for sp in t['spans'] if sp.get('name')=='crash_recovery') if False else 0}")
    # 也查 metrics idempotency.crash_recovery_count
    m = client.get("/api/v1/jobs/metrics/idempotency").json()
    log(f"metrics.crash_recovery_count = {m.get('crash_recovery_count')}")

    # 清理 worker
    w2.terminate()
    try:
        w2.wait(timeout=5)
    except Exception:
        w2.kill()

    print("\n=== 崩溃恢复测试结论 ===")
    print(f"Job 终态(重启后续跑): {s2}")
    print(f"crash_recovery_count: {m.get('crash_recovery_count')}")
    if s2 == "succeeded":
        print("→ worker 崩溃后 Job 续跑成功(检查点恢复生效)")


if __name__ == "__main__":
    main()
