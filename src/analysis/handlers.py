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
    return [{"id": f"r_{i}", "text": rng.choice(templates)[0], "rating": rng.randint(1, 5),
             "content_type": "review"}
            for i in range(n)]


@register_handler
class SnapshotHandler(NodeHandler):
    """锁数据快照: 拉评论数据 → 算指纹 → 产 snapshot artefact. 天然幂等(同数据同指纹).

    数据源(决策①c 扩展):
    - leaf_config.sources 声明了 adapter 叶子 → 调各源 fetch, 合并(各源 adapter 已落库 comments
      并补 content_type). 多源去重 by id(source:external_id 已在 adapter 保证唯一).
    - 无 sources → 退回 _mock_reviews(向后兼容, mock 补 content_type=review).
    """

    kind = "snapshot"

    async def run(self, ctx: NodeContext) -> NodeResult:
        """多源 fetch: 优先 Job input_payload.sources(运营多选的 leaf_code 列表),
        无则用模板 leaf_config.sources, 再无退回 mock(兼容).
        各源返 {items:[...]}(adapter 统一形) 或 {reviews:[...]}(评论兼容); 合并.
        某源失败/未接真 → 跳过该源, 不挂整 Job(该源0条)."""
        input_payload = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        dyn_sources = input_payload.get("sources")  # list[str] leaf_code
        if dyn_sources:
            sources = [{"leaf_ref": s, "action": "fetch"} for s in dyn_sources]
        else:
            sources = (ctx.leaf_config or {}).get("sources")
        query = input_payload.get("query", "")
        log.info("SnapshotHandler sources={} query={!r}", [s.get("leaf_ref") for s in (sources or [])], query[:40])

        data: list[dict] = []
        src_codes: list[str] = []
        for src in (sources or []):
            leaf_ref = src.get("leaf_ref")
            if not leaf_ref:
                continue
            try:
                resp = await leaf_client.call(
                    leaf_ref, src.get("action", "fetch"),
                    payload={"range": src.get("range")},
                    idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}:{leaf_ref}",
                )
            except LeafCallError as e:
                log.warning("源 {} 拉取失败, 跳过: {}", leaf_ref, e)
                continue
            items = (resp or {}).get("items") or (resp or {}).get("reviews") or []
            data.extend(items)
            src_codes.append(leaf_ref)

        if not data and not src_codes:
            # 全无源 → 退回 mock(兼容旧)
            data = _mock_reviews(100)
            src_codes = ["mock"]

        fp = _fingerprint(data)
        snap_at = datetime.now(timezone.utc).isoformat()
        return NodeResult(
            status="succeeded",
            out_artefact_kind="snapshot",
            out_artefact_payload={"data": data, "fingerprint": fp, "snapshot_at": snap_at,
                                  "sample_count": len(data), "sources": src_codes, "query": query},
            node_snapshot={"fingerprint": fp, "sample_count": len(data), "snapshot_at": snap_at,
                           "sources": src_codes},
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
                                  "snapshot_at": snap.get("snapshot_at"),
                                  "sources": snap.get("sources"), "query": snap.get("query")},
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
                                  "snapshot_at": cleansed.get("snapshot_at"),
                                  "sources": cleansed.get("sources"),
                                  "query": cleansed.get("query")},
            node_snapshot={"shard_count": len(shards), "shard_size": SHARD_SIZE},
        )


@register_handler
class InferHandler(NodeHandler):
    """A单轮: 收全量数据 + 运营query → 单次调 llm_analyze → LLM吃数据按query分析 → 返结果.
    幂等: checkpoint 存 done, 重跑跳过. 数据量大超LLM token 是后置问题(后续再分片)."""

    kind = "infer"

    async def run(self, ctx: NodeContext) -> NodeResult:
        shards_art = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        shards = shards_art.get("shards", [])
        fingerprint = shards_art.get("fingerprint")
        sources = shards_art.get("sources") or []
        query = shards_art.get("query", "")

        # 口径 prompt(可选, 给 LLM 额外指引); A单轮可纯靠 query
        variant = ctx.prompt_variant or {}
        caliber_body = variant.get("body", "")

        ckpt = dict(ctx.checkpoint_data)
        if ckpt.get("done"):
            result = ckpt["result"]
        else:
            # 合并全量数据(shards 各片合一)给 LLM 单轮吃
            all_items: list[dict] = []
            for shard in shards:
                all_items.extend(shard)
            try:
                resp = await leaf_client.call(
                    "llm_analyze", "infer",
                    payload={"items": all_items, "query": query, "caliber": caliber_body,
                             "fingerprint": fingerprint, "sources": sources},
                    idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}",
                )
            except LeafCallError as e:
                return NodeResult(status="failed", error=f"LLM 分析失败: {e}",
                                 checkpoint_data=ckpt)
            result = resp or {}
            ckpt["done"] = True
            ckpt["result"] = result

        return NodeResult(
            status="succeeded",
            out_artefact_kind="analysis_result",
            out_artefact_payload={"result": result, "query": query,
                                  "fingerprint": fingerprint, "sources": sources,
                                  "variant_id": variant.get("variant_id"),
                                  "prompt_version": variant.get("version"),
                                  "sample_count": sum(len(s) for s in shards)},
            checkpoint_data=ckpt,
            node_snapshot={"query": query[:60], "sample_count": sum(len(s) for s in shards),
                          "variant_id": variant.get("variant_id"), "concurrency": "single-turn"},
        )


@register_handler
class AggregateHandler(NodeHandler):
    """A单轮: infer 已出终结果 → 透传给 persist(不再分片聚合). 保留节点为 DAG 桥接."""

    kind = "aggregate"

    async def run(self, ctx: NodeContext) -> NodeResult:
        partial = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        result = partial.get("result", {})
        return NodeResult(
            status="succeeded",
            out_artefact_kind="analysis_aggregate",
            out_artefact_payload={"result": result, "query": partial.get("query"),
                                  "fingerprint": partial.get("fingerprint"),
                                  "sources": partial.get("sources") or [],
                                  "variant_id": partial.get("variant_id"),
                                  "prompt_version": partial.get("prompt_version"),
                                  "sample_count": partial.get("sample_count", 0)},
            node_snapshot={"sample_count": partial.get("sample_count", 0)},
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
        sources = agg.get("sources") or []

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
            result_type="ask",  # A单轮: 自然语言提问式分析(不再固定 attribution)
            result={
                "query": agg.get("query", ""),       # 运营自然语言需求
                "answer": agg.get("result", {}),     # LLM 分析结果(LLM决定结构)
                "sources": sources,                   # 数据源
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
