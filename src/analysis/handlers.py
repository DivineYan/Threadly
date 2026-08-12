"""分析 DAG 节点 handler(M3 业务).

6 个: snapshot/cleanse/shard/infer/aggregate/persist.
- snapshot: 锁数据快照(时间戳+指纹), 产 snapshot artefact. mock 评论数据(决策①c).
- infer: 核心. 分片并发调 LLM, 分片级 checkpoint(决策②a), Semaphore 限并发.
- persist: 落 analysis_result 表, 绑血统三元组(决策③b).
口径 variant 由 Job.extra.prompt_variant 带(运营指定, 不走 M2 哈希分桶).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from loguru import logger as log

from src.engine.node_handler import NodeContext, NodeResult, NodeHandler, register_handler
from src.leaf.client import LeafCallError, leaf_client
from src.utils import generate_id

SHARD_SIZE = 50  # 每片 ~50 条(决策②a)
INFER_CONCURRENCY = 5  # 分片并发上限(防 LLM 限流)


def _fingerprint(data: list) -> str:
    """数据指纹: sha256(排序后 json). 同批数据 → 同指纹(幂等快照)."""
    canonical = json.dumps(sorted(data, key=lambda x: str(x)), sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def _mock_reviews(n: int = 100) -> list[dict]:
    """M3 mock 评论数据(决策①c). 含差评/物流/质量/价格/服务倾向.
    真接评论 API 留后期(接口预埋)."""
    import random
    rng = random.Random(42)  # 固定种子, 可复现
    templates = [
        ("物流太慢了，等了两周才到", "logistics"),
        ("快递包装破了，商品损坏", "quality"),
        ("价格偏贵，性价比一般", "price"),
        ("客服回复慢，态度一般", "service"),
        ("shipping delayed, took 3 weeks", "logistics"),
        ("product broken on arrival, poor quality", "quality"),
        ("good product, fast delivery", "service"),
        ("质量不错但物流慢", "quality"),
        ("太贵了不值这个价", "price"),
        ("delivery was quick, happy", "service"),
    ]
    return [{"id": f"r_{i}", "text": rng.choice(templates)[0], "rating": rng.randint(1, 5)}
            for i in range(n)]


@register_handler
class SnapshotHandler(NodeHandler):
    """锁数据快照: 拉数据(mock) → 算指纹 → 产 snapshot artefact. 天然幂等(同数据同指纹)."""

    kind = "snapshot"

    async def run(self, ctx: NodeContext) -> NodeResult:
        # M3 mock: 生成 100 条评论(决策①c). 真数据源: 接评论 API, 调用叶子拉取.
        # 真接时: leaf_client.call("review_api", "fetch", payload={...})
        data = _mock_reviews(100)
        fp = _fingerprint(data)
        snap_at = datetime.now(timezone.utc).isoformat()
        return NodeResult(
            status="succeeded",
            out_artefact_kind="snapshot",
            out_artefact_payload={"data": data, "fingerprint": fp, "snapshot_at": snap_at,
                                  "sample_count": len(data)},
            node_snapshot={"fingerprint": fp, "sample_count": len(data), "snapshot_at": snap_at},
        )


@register_handler
class CleanseHandler(NodeHandler):
    """清洗: 去重/标准化. 纯数据变换, 天然幂等."""

    kind = "cleanse"

    async def run(self, ctx: NodeContext) -> NodeResult:
        snap = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        data = snap.get("data", [])
        # 去重(by id)
        seen = set()
        cleansed = []
        for d in data:
            rid = d.get("id")
            if rid and rid not in seen:
                seen.add(rid)
                cleansed.append(d)
            elif rid is None:
                cleansed.append(d)
        # 标准化: text 去首尾空格
        for d in cleansed:
            if "text" in d:
                d["text"] = d["text"].strip()
        return NodeResult(
            status="succeeded",
            out_artefact_kind="cleansed",
            out_artefact_payload={"data": cleansed, "fingerprint": snap.get("fingerprint"),
                                  "snapshot_at": snap.get("snapshot_at")},
            node_snapshot={"cleansed_count": len(cleansed), "deduped": len(data) - len(cleansed)},
        )


@register_handler
class ShardHandler(NodeHandler):
    """分片: 切 N 片, 每片 ~50 条. 纯数据变换."""

    kind = "shard"

    async def run(self, ctx: NodeContext) -> NodeResult:
        cleansed = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        data = cleansed.get("data", [])
        shards = [data[i:i + SHARD_SIZE] for i in range(0, len(data), SHARD_SIZE)]
        return NodeResult(
            status="succeeded",
            out_artefact_kind="shards",
            out_artefact_payload={"shards": shards, "shard_count": len(shards),
                                  "fingerprint": cleansed.get("fingerprint"),
                                  "snapshot_at": cleansed.get("snapshot_at")},
            node_snapshot={"shard_count": len(shards), "shard_size": SHARD_SIZE},
        )


@register_handler
class InferHandler(NodeHandler):
    """核心: 分片并发调 LLM, 用口径 prompt. 分片级 checkpoint(决策②a), 挂了续片不重头.
    Semaphore 限并发(INFER_CONCURRENCY)防 LLM 限流."""

    kind = "infer"

    async def run(self, ctx: NodeContext) -> NodeResult:
        shards_art = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        shards = shards_art.get("shards", [])
        fingerprint = shards_art.get("fingerprint")

        # 口径 prompt(运营指定 variant, 在 Job.extra.prompt_variant)
        variant = ctx.prompt_variant
        if not variant:
            return NodeResult(status="failed", error="无口径 prompt variant 绑定")
        # 拼装实际口径 prompt(复用 M2 模板, variables 从 snapshot_at 等)
        prompt_actual = variant.get("body", "")

        ckpt = dict(ctx.checkpoint_data)
        results: list[dict] = [None] * len(shards)  # type: ignore[list-item]
        sem = asyncio.Semaphore(INFER_CONCURRENCY)

        async def infer_shard(idx: int, shard: list):
            # 分片级幂等: 已完成跳过
            if ckpt.get(f"shard_{idx}_done"):
                results[idx] = ckpt[f"shard_{idx}_result"]
                return
            async with sem:
                texts = [d.get("text", "") for d in shard]
                try:
                    resp = await leaf_client.call(
                        "llm_analyze", "infer",
                        payload={"texts": texts, "prompt": prompt_actual, "fingerprint": fingerprint},
                        idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}:{idx}",
                    )
                except LeafCallError as e:
                    raise _ShardError(idx, str(e))
                results[idx] = resp
                ckpt[f"shard_{idx}_done"] = True
                ckpt[f"shard_{idx}_result"] = resp

        # 并发跑所有分片; 某片失败 → 记已完成的, 抛出失败片
        tasks = [infer_shard(i, s) for i, s in enumerate(shards)]
        try:
            await asyncio.gather(*tasks)
        except _ShardError as e:
            # 部分完成已写 ckpt, 返回 failed 让 runner 决定重试(续跑跳过已完成片)
            return NodeResult(status="failed", error=f"分片 {e.idx} 失败: {e.msg}",
                             checkpoint_data=ckpt)

        return NodeResult(
            status="succeeded",
            out_artefact_kind="partial_results",
            out_artefact_payload={"results": results, "shard_count": len(shards),
                                  "fingerprint": fingerprint, "variant_id": variant.get("variant_id"),
                                  "prompt_version": variant.get("version")},
            checkpoint_data=ckpt,
            node_snapshot={"shard_count": len(shards), "variant_id": variant.get("variant_id"),
                          "concurrency": INFER_CONCURRENCY},
        )


@register_handler
class AggregateHandler(NodeHandler):
    """聚合各分片 partial_result → 归因统计(标签计数 + 主因)."""

    kind = "aggregate"

    async def run(self, ctx: NodeContext) -> NodeResult:
        partial = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        results = partial.get("results", [])
        fingerprint = partial.get("fingerprint")
        variant_id = partial.get("variant_id")
        prompt_version = partial.get("prompt_version")

        # 聚合标签计数
        agg = {"logistics": 0, "quality": 0, "price": 0, "service": 0}
        total_samples = 0
        for r in results:
            if not r:
                continue
            labels = r.get("labels", {})
            for k, v in labels.items():
                agg[k] = agg.get(k, 0) + v
            total_samples += r.get("sample_count", 0)
        main_cause = max(agg, key=agg.get) if any(agg.values()) else "unknown"
        total = sum(agg.values()) or 1
        breakdown = {k: {"count": v, "pct": round(v / total * 100, 1)} for k, v in agg.items()}

        return NodeResult(
            status="succeeded",
            out_artefact_kind="analysis_aggregate",
            out_artefact_payload={"main_cause": main_cause, "breakdown": breakdown,
                                  "sample_count": total_samples, "confidence": round(max(agg.values()) / total, 2),
                                  "fingerprint": fingerprint, "variant_id": variant_id,
                                  "prompt_version": prompt_version},
            node_snapshot={"main_cause": main_cause, "sample_count": total_samples},
        )


@register_handler
class PersistHandler(NodeHandler):
    """落 analysis_result 表, 绑血统三元组(决策③b): 快照指纹 + 口径 variant + DAG 版本."""

    kind = "persist"

    async def run(self, ctx: NodeContext) -> NodeResult:
        from src.database.models import AnalysisResult
        agg = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        variant = ctx.prompt_variant or {}
        # DAG 版本从模板取(此处简化: 用 ctx.leaf_config 或固定)
        dag_version = ctx.leaf_config.get("dag_version", 1)

        await AnalysisResult.aio_create(
            id=generate_id("ar_"),
            run_id=ctx.run_id,
            snapshot_fingerprint=agg.get("fingerprint", ""),
            snapshot_at=datetime.now(timezone.utc),
            prompt_variant_id=variant.get("variant_id", ""),
            prompt_version=variant.get("version") or agg.get("prompt_version"),
            dag_template_code=ctx.leaf_config.get("dag_template_code", "analysis_v1"),
            dag_version=dag_version,
            business="analysis",
            result_type="attribution",
            result={
                "main_cause": agg.get("main_cause"),
                "breakdown": agg.get("breakdown"),
                "confidence": agg.get("confidence"),
            },
            sample_count=agg.get("sample_count", 0),
        )
        return NodeResult(
            status="succeeded",
            node_snapshot={"persisted": True, "fingerprint": agg.get("fingerprint"),
                          "variant": variant.get("version")},
        )


class _ShardError(Exception):
    def __init__(self, idx: int, msg: str):
        self.idx = idx
        self.msg = msg
        super().__init__(f"shard {idx}: {msg}")


__all__ = [
    "SnapshotHandler", "CleanseHandler", "ShardHandler",
    "InferHandler", "AggregateHandler", "PersistHandler",
]
