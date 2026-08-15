"""真指标压测脚本: 有控制地制造各状态 Job → 调 metrics 接口 → 输出真指标快照.

测 5 类治理指标(不接外部 API, 全从 cogniflow 自有数据):
1 端到端成功率(成功/失败/blocked 分布)
2 时延 P50/P95/P99
3 幂等拦截(重复 idempotency_key)
4 熔断(坏叶子触发 failure_count/open) — 本脚本配坏叶子 Job
5 崩溃恢复 — 单独手工做(kill worker 重启), 本脚本只查 crash_recovery span 计数

用法: python scripts/bench_metrics.py
前提: API(8000) + worker(LEAF_MOCK=true) 在跑.
"""
from __future__ import annotations

import asyncio
import os
import sys
import time

# 确保项目根在 sys.path(脚本从根跑: python scripts/bench_metrics.py)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from datetime import datetime, timezone

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import httpx

API = "http://127.0.0.1:8000"
client = httpx.Client(base_url=API, timeout=30.0)

# 受控参数
N_SUCCESS = 30          # 正常成功 Job 数(履约+生图混)
N_IDEM_REPLAY = 10      # 重复幂等键次数(应被拦, 不重复建)
N_FAIL = 5             # 失败 Job(坏叶子地址触发熔断)
FAIL_LEAF = "bench_fail_leaf"  # 临时坏叶子(指向 localhost:9 黑洞, LEAF_MOCK 不拦因为它非 localhost:9? 用真坏端口)


def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def wait_job_done(job_id: str, timeout: float = 90) -> str:
    """轮询 job 到终态, 返回 status. 容错瞬时连接断."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = client.get(f"/api/v1/jobs/{job_id}")
            if r.status_code != 200:
                time.sleep(0.6)
                continue
            s = r.json()["job"]["status"]
            if s in ("succeeded", "failed", "cancelled", "blocked"):
                return s
        except Exception:
            pass  # 瞬时连接断, 重试
        time.sleep(0.6)
    return "timeout"


def cleanup() -> None:
    """清 Job/Span/NodeInstance/AnalysisResult 历史(直接 DB, 无清接口)."""
    from src.config import get_settings
    from src.database import init_database, close_database
    from src.database.models import Job, Span, NodeInstance, AnalysisResult
    init_database(get_settings())

    async def _clean():
        n1 = await Span.delete().aio_execute()
        n2 = await NodeInstance.delete().aio_execute()
        n3 = await Job.delete().aio_execute()
        n4 = await AnalysisResult.delete().aio_execute()
        await close_database()
        return n1, n2, n3, n4

    n1, n2, n3, n4 = asyncio.run(_clean())
    log(f"清理: span={n1} node={n2} job={n3} analysis={n4}")


def ensure_fail_leaf() -> None:
    """注册/更新一个坏叶子(真坏端口 127.0.0.1:9999), LEAF_MOCK 下仍真发→失败→熔断."""
    from src.config import get_settings
    from src.database import init_database, close_database
    from src.database.models import LeafRegistration
    init_database(get_settings())

    async def _upsert():
        ex = await LeafRegistration.aio_get_or_none(LeafRegistration.code == FAIL_LEAF)
        if ex is None:
            await LeafRegistration.aio_create(
                code=FAIL_LEAF, kind="logistics", base_url="http://127.0.0.1:9999",
                enabled=True, circuit_state="closed", failure_count=0,
                timeout_ms=3000, retry=0,
            )
        else:
            await LeafRegistration.update(
                circuit_state="closed", failure_count=0, enabled=True,
            ).where(LeafRegistration.code == FAIL_LEAF).aio_execute()
        await close_database()

    asyncio.run(_upsert())


def run_success_jobs() -> tuple[int, int, list[int]]:
    """建 N_SUCCESS 个 Job(履约/生图混), 轮询终态. 返回 (成功数, 失败数, 时延ms列表).
    用唯一 idempotency_key(带时间戳), 避免命中老 Job 污染时延."""
    stamp = int(time.time())
    ok = fail = 0
    durs: list[int] = []
    for i in range(N_SUCCESS):
        tpl = "fulfillment_v1" if i % 2 == 0 else "image_gen_v1"
        payload = {"order_id": f"BENCH-{i}", "items": [{"sku": f"S{i}", "qty": 1}]} if tpl == "fulfillment_v1" \
            else {"product_name": f"Product{i}", "category": "electronics", "country": "US"}
        # 建Job容错重试(并发下API可能瞬时断连)
        jid = None
        for attempt in range(3):
            try:
                r = client.post("/api/v1/jobs", json={"template_code": tpl, "payload": payload,
                                                       "idempotency_key": f"bench_succ_{stamp}_{i}"})
                if r.status_code == 200:
                    jid = r.json()["job"]["id"]
                    break
            except Exception:
                time.sleep(0.5)
        if jid is None:
            log(f"  success job {i} 建失败")
            fail += 1
            continue
        status = wait_job_done(jid, timeout=90)
        if status == "succeeded":
            ok += 1
            # 时延: 用 started_at→finished_at(执行时长, 不含 queue 等待)
            j = client.get(f"/api/v1/jobs/{jid}").json()["job"]
            if j.get("started_at") and j.get("finished_at"):
                dur = (datetime.fromisoformat(j["finished_at"]) - datetime.fromisoformat(j["started_at"])).total_seconds() * 1000
                durs.append(int(dur))
        else:
            fail += 1
        if (i + 1) % 10 == 0:
            log(f"  success 进度 {i+1}/{N_SUCCESS} (ok={ok} fail={fail})")
    return ok, fail, durs


def run_idem_replay() -> int:
    """同一 idempotency_key 重复建 N_IDEM_REPLAY 次, 应只建 1 个 Job, 其余命中幂等返回已存在."""
    key = f"bench_idem_{int(time.time())}"
    real_jobs = 0
    replay_hits = 0
    for i in range(N_IDEM_REPLAY):
        r = client.post("/api/v1/jobs", json={
            "template_code": "fulfillment_v1",
            "payload": {"order_id": "BENCH-IDEM", "items": [{"sku": "IDEM", "qty": 1}]},
            "idempotency_key": key,
        })
        if r.status_code == 200:
            if r.json().get("idempotent_hit"):
                replay_hits += 1
            else:
                real_jobs += 1
    log(f"  幂等: 真建 {real_jobs} 次, 命中拦截 {replay_hits} 次 (预期 真建=1 拦截={N_IDEM_REPLAY-1})")
    return replay_hits


def run_fail_jobs() -> int:
    """调坏叶子 N_FAIL 次(127.0.0.1:9999 连接失败), 触发熔断 failure_count 累计.
    单事件循环批量调(避免 asyncio.run 反复建循环). LEAF_MOCK=true 下 9999 非黑洞pattern仍真发→失败."""
    from src.config import get_settings
    from src.database import init_database, close_database
    from src.leaf.client import leaf_client, LeafCallError

    init_database(get_settings())

    async def _fire():
        fails = 0
        for i in range(N_FAIL):
            try:
                await leaf_client.call(FAIL_LEAF, "create_waybill", {"order_id": f"FAIL-{i}"})
            except LeafCallError:
                fails += 1
            except Exception:
                fails += 1
        await close_database()
        return fails

    fails = asyncio.run(_fire())
    log(f"  熔断: {N_FAIL} 次调用 {fails} 次失败(应={N_FAIL})")
    return fails


def collect_metrics() -> dict:
    """调 4 个 metrics 接口, 返回汇总."""
    m = {}
    for name, ep in [("summary", "/api/v1/jobs/metrics/summary"),
                     ("governance", "/api/v1/jobs/metrics/governance"),
                     ("idempotency", "/api/v1/jobs/metrics/idempotency")]:
        r = client.get(ep)
        m[name] = r.json() if r.status_code == 200 else {"error": r.text}
    return m


def percentile(sorted_vals: list[int], p: float) -> int:
    """算百分位(简单近邻). 入参需已排序."""
    if not sorted_vals:
        return 0
    idx = min(len(sorted_vals) - 1, int(p * len(sorted_vals)))
    return sorted_vals[idx]


def main() -> None:
    log("=== 真指标压测开始 ===")
    log("清理历史...")
    cleanup()
    log("注册坏叶子(熔断测)...")
    ensure_fail_leaf()

    log(f"[1/4] 跑 {N_SUCCESS} 个正常 Job(混履约/生图)...")
    ok, fail, durs = run_success_jobs()
    log(f"  → 成功 {ok}, 失败 {fail}, 时延样本 {len(durs)}")

    log(f"[2/4] 幂等拦截: 同key重复 {N_IDEM_REPLAY} 次...")
    idem_hits = run_idem_replay()

    log(f"[3/4] 熔断: 调坏叶子 {N_FAIL} 次(需 LEAF_MOCK=false 才真失败)...")
    # 注意: 若 LEAF_MOCK=true, 坏叶子 localhost:9 被拦返 ok, 熔断不触发
    fail_calls = run_fail_jobs()

    log("[4/4] 崩溃恢复: 单独手工(kill worker 重启), 此处查 crash_recovery span 计数")
    log("  (本脚本不自动 kill, 若手工跑过, 下面 idempotency.crash_recovery_count 反映)")

    log("采集 metrics...")
    m = collect_metrics()

    log("\n=== 真指标快照 ===")
    s = m["summary"]
    gov = m["governance"]
    idm = m["idempotency"]
    print(f"成功率: {s.get('success_rate')} ({s.get('succeeded')}/{s.get('terminal_total')} 终态)")
    print(f"  分布: {s.get('status_distribution')}")
    # 时延用脚本自算 durs(started→finished, 真执行时长; 接口 latency 有时区bug故不用)
    sd = sorted(durs)
    print(f"时延(执行, started→finished): P50={percentile(sd,0.5)}ms P95={percentile(sd,0.95)}ms P99={percentile(sd,0.99)}ms (样本 {len(sd)})")
    print(f"  min={sd[0] if sd else 0}ms max={sd[-1] if sd else 0}ms")
    br = gov.get("breaker", {})
    print(f"熔断: open={br.get('open_count')} half_open={br.get('half_open_count')} 累计失败={br.get('total_failure_count')}")
    print(f"  坏叶子 {FAIL_LEAF} failure_count: " + str(
        next((l.get("failure_count") for l in br.get("leaves", []) if l.get("code") == FAIL_LEAF), "?")))
    print(f"节点终态分布: {gov.get('node_status_distribution')}")
    print(f"幂等命中(拦重): {idm.get('idem_replay_count')} | 崩溃恢复: {idm.get('crash_recovery_count')}")
    print(f"  重试: 总 {idm.get('retry_total')} 成功 {idm.get('retry_succeeded')} 率 {idm.get('retry_success_rate')}")
    print(f"\n(幂等实验: 脚本级拦截 {idem_hits} 次; metrics.idem_replay_count=checkpoint级幂等回放)")


if __name__ == "__main__":
    main()
