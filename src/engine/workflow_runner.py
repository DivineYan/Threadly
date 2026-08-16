"""WorkflowRunner: DAG 调度器(主轴二, 核心引擎).

设计(商量结论):
- 轮询驱动(③B): 节点跑完只改 status, 调度循环扫 pending 重捡; 失败重跑=改回 pending
- 乐观锁占节点(claim_node_instance): M1 单worker不触发, M2多worker防重复
- 幂等靠 handler(②): handler 查 checkpoint_data 决定是否重做副作用
- 循环重试(④A): 新建 NodeInstance(attempt++/iteration++), 旧的 failed 留历史
- 检查点恢复(②B): running 节点回退 pending, 调度器重捡(靠 handler 幂等)
- 人在环中 gate: handler 返回 blocked -> Job 标 blocked 等审批

run_job(job) 把一个 Job 从头跑到尾(或跑到 blocked/failed/cancelled).
内部: 初始化首个节点 → 循环扫 pending 节点 → 跑 → 按 edges 推进/循环/收尾.
"""

from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Callable, Optional

from loguru import logger as log

from src.engine import dao
from src.engine.node_handler import NodeContext, NodeResult, get_handler
from src.engine.span_recorder import SpanRecorder
from src.engine.job_lease import JobLeaseLost
from src.utils import generate_id


class WorkflowRunner:
    """单 Job 的 DAG 执行器. 一个 Job 一个实例."""

    def __init__(
        self,
        job: Any,
        template: Any,
        *,
        worker_id: Optional[str] = None,
        ownership_check: Optional[Callable[[], None]] = None,
    ):
        self.job = job
        self.template = template
        self.nodes_def: list[dict] = template.nodes  # [{node_id, kind, ...}]
        self.edges_def: list[dict] = template.edges  # [{from, to, type, condition?, max_iter?}]
        self._node_by_id: dict[str, dict] = {n["node_id"]: n for n in self.nodes_def}
        self.span_rec = SpanRecorder(job.run_id)
        self.root_span_id: Optional[str] = None
        self.worker_id = worker_id
        self._ownership_check = ownership_check or (lambda: None)
        self._runtime_nodes: dict[str, list[Any]] = {}
        self._runnable_queue: list[Any] = []
        self._creating_node_attempts: set[tuple[str, int]] = set()
        self._artefact_cache: dict[str, dict[str, Any]] = {}
        self._terminal_status: Optional[str] = None

    async def run(self) -> None:
        """跑完整条 Job. 成功 → succeeded; 失败 → failed; gate → blocked."""
        try:
            self._ownership_check()
        except JobLeaseLost:
            return
        if self.worker_id is None:
            recovered = await dao.reset_running_nodes(self.job.id)
            await self._load_runtime_state()
            await self._seed_start_nodes()
        else:
            committed_nodes: list[Any] = []
            seeded_nodes: list[Any] = []
            async with dao.owned_runtime_preparation(self.job.id, self.worker_id) as prepared:
                if prepared is None:
                    return
                recovered = prepared.recovered
                committed_nodes = list(prepared.nodes)
                seeded_nodes = await self._seed_start_nodes(
                    existing_node_ids={node.node_id for node in committed_nodes},
                    record=False,
                )
            self._replace_runtime_state(committed_nodes)
            for node in seeded_nodes:
                self._record_created_node(node)
        # 根 span
        self.root_span_id = await self.span_rec.open(
            name=f"job:{self.job.id}", kind="node",
            parent_span_id=None, node_instance_id=None,
        )
        if recovered:
            # 崩溃恢复埋点: recovered>0 ⇒ 上次运行中断, 本次从检查点补跑
            await dao.write_span(
                run_id=self.job.run_id, parent_span_id=None,
                name="crash_recovery", kind="node", status="ok",
                node_snapshot={"crash_recovered_nodes": recovered},
            )
        try:
            await self._drain_loop()
            # 判定终态: 没有失败且无 pending/blocked → succeeded
            await self._finalize()
        except _JobCancelled:
            await self._finish_job("cancelled")
            await self.span_rec.close(self.root_span_id, status="err", error="cancelled")
            return
        except JobLeaseLost:
            await self.span_rec.close(self.root_span_id, status="err", error="lease_lost")
            return
        except Exception as e:
            log.exception("Job {} 执行异常", self.job.id)
            await self._finish_job("failed", error=str(e))
            await self.span_rec.close(self.root_span_id, status="err", error=str(e))
            return
        await self.span_rec.close(self.root_span_id, status=self._terminal_span_status())

    # ---- 1. 初始化起始节点 ----

    async def _seed_start_nodes(
        self,
        *,
        existing_node_ids: Optional[set[str]] = None,
        record: bool = True,
    ) -> list[Any]:
        """为无入边的节点建 pending NodeInstance(若尚未存在)."""
        existing_node_ids = existing_node_ids if existing_node_ids is not None else set(self._runtime_nodes)
        # 入度=0 的节点 = 不是任何 edge 的 to
        has_incoming = {e["to"] for e in self.edges_def}
        start_nodes = [n for n in self.nodes_def if n["node_id"] not in has_incoming]
        created = []
        for nd in start_nodes:
            if nd["node_id"] in existing_node_ids:
                continue
            node = await dao.create_node_instance(
                job_id=self.job.id, node_id=nd["node_id"], kind=nd["kind"],
                in_artefact_refs=[self.job.input_artefact_ref] if self.job.input_artefact_ref else [],
                leaf_ref=nd.get("leaf_config", {}).get("leaf_ref"),
                leaf_action=nd.get("leaf_config", {}).get("action"),
                status="pending",
            )
            created.append(node)
            if record:
                self._record_created_node(node)
        return created

    async def _load_runtime_state(self) -> None:
        """Rebuild this owner's scheduling projection from committed NodeInstances."""
        nodes = await dao.get_nodes_for_job(self.job.id)
        self._replace_runtime_state(nodes)

    def _replace_runtime_state(self, nodes: list[Any] | tuple[Any, ...]) -> None:
        """Install a committed database snapshot as the local scheduling projection."""
        self._runtime_nodes = {}
        self._runnable_queue = []
        for node in sorted(nodes, key=lambda item: (item.created_at, item.attempt or 0)):
            self._runtime_nodes.setdefault(node.node_id, []).append(node)
            if node.status == "pending":
                self._runnable_queue.append(node)

    def _runnable_nodes(self) -> list[Any]:
        """Return the committed pending batch and leave new work for the next turn."""
        runnable = self._runnable_queue
        self._runnable_queue = []
        return [node for node in runnable if node.status == "pending"]

    def _record_created_node(self, node: Any) -> None:
        """Add a NodeInstance only after its insert has committed successfully."""
        entries = self._runtime_nodes.setdefault(node.node_id, [])
        if any(existing.id == node.id for existing in entries):
            return
        entries.append(node)
        entries.sort(key=lambda item: (item.created_at, item.attempt or 0))
        if node.status == "pending":
            self._runnable_queue.append(node)

    def _record_finished_node(self, node: Any, status: str, out_ref: Optional[str]) -> None:
        """Advance local state only after the corresponding node write succeeds."""
        node.status = status
        if out_ref is not None:
            node.out_artefact_ref = out_ref

    def _latest_node(self, node_id: str) -> Optional[Any]:
        entries = self._runtime_nodes.get(node_id, [])
        if not entries:
            return None
        return max(entries, key=lambda item: (item.attempt or 0, item.created_at))

    def _node_attempt_exists(self, node_id: str, attempt: int) -> bool:
        return any(node.attempt == attempt for node in self._runtime_nodes.get(node_id, []))

    async def _resolve_input_artefacts(self, refs: list[str]) -> list[dict[str, Any]]:
        """Reuse only committed refs from this runner; misses remain database-authoritative."""
        missing = list(dict.fromkeys(ref for ref in refs if ref not in self._artefact_cache))
        if missing:
            for artefact in await dao.resolve_artefacts(missing):
                self._artefact_cache[artefact["ref"]] = copy.deepcopy(artefact)
        return [copy.deepcopy(self._artefact_cache[ref]) for ref in refs if ref in self._artefact_cache]

    def _cache_committed_output(self, result: NodeResult, out_ref: Optional[str]) -> None:
        """Cache only an output that the preceding database write committed."""
        if out_ref is None or not result.out_artefact_kind:
            return
        self._artefact_cache[out_ref] = {
            "ref": out_ref,
            "kind": result.out_artefact_kind,
            "payload": copy.deepcopy(result.out_artefact_payload),
            "url": result.out_artefact_url,
        }

    # ---- 2. 主循环: 扫 pending 节点跑 ----

    async def _drain_loop(self) -> None:
        """Drain committed pending work without repeatedly reloading the Job graph."""
        while pending := self._runnable_nodes():
            self._ownership_check()
            await asyncio.gather(*[self._run_one(ni) for ni in pending])

    async def _run_one(self, ni) -> None:
        """执行单个 NodeInstance."""
        self._ownership_check()
        if self.worker_id is not None:
            claimed = await dao.claim_owned_node(self.job.id, self.worker_id, ni.id)
            if not claimed:
                raise JobLeaseLost(f"job {self.job.id} lease ownership lost")
        else:
            claimed = await dao.claim_node_instance(ni.id)
            if claimed == 0:
                return
            await dao.update_job_checkpoint(self.job.id, ni.id)
        ni.status = "running"
        nd = self._node_by_id.get(ni.node_id)
        if nd is None:
            if self.worker_id is None:
                await dao.finish_node_instance(
                    ni.id, "failed", error=f"模板无节点定义 {ni.node_id}"
                )
            else:
                async with dao.owned_job_transaction(self.job.id, self.worker_id) as owned:
                    if not owned:
                        raise JobLeaseLost(f"job {self.job.id} lease ownership lost")
                    await dao.finish_node_instance(
                        ni.id, "failed", error=f"模板无节点定义 {ni.node_id}"
                    )
            self._record_finished_node(ni, "failed", None)
            return

        # 组装 ctx
        in_refs = ni.in_artefact_refs or []
        in_artefacts = await self._resolve_input_artefacts(list(in_refs))
        checkpoint = ni.checkpoint_data or {}
        # M2: 从 Job.extra 取灰度路由绑定的 prompt_variant(中间件写入)
        job_extra = self.job.extra or {}
        prompt_variant = job_extra.get("prompt_variant") if isinstance(job_extra, dict) else None
        prompt_variant_shadow = job_extra.get("prompt_variant_shadow") if isinstance(job_extra, dict) else None
        ctx = NodeContext(
            job_id=self.job.id, run_id=self.job.run_id,
            node_instance=ni, node_id=ni.node_id, kind=ni.kind,
            attempt=ni.attempt, iteration=ni.iteration,
            in_artefacts=in_artefacts, leaf_config=nd.get("leaf_config", {}),
            checkpoint_data=checkpoint, prompt_variant=prompt_variant,
            prompt_variant_shadow=prompt_variant_shadow,
        )

        node_span = await self.span_rec.open(
            name=f"node:{ni.node_id}", kind="node",
            parent_span_id=self.root_span_id, node_instance_id=ni.id,
            iteration=ni.iteration,
        )
        t0 = datetime.now(timezone.utc)
        try:
            handler = get_handler(ni.kind)
            result: NodeResult = await handler.run(ctx)
        except asyncio.TimeoutError:
            result = NodeResult(status="failed", error="timeout")
        except Exception as e:
            log.exception("Node {} handler 异常", ni.node_id)
            result = NodeResult(status="failed", error=str(e))

        self._ownership_check()
        duration = int((datetime.now(timezone.utc) - t0).total_seconds() * 1000)
        await self.span_rec.close(
            node_span, result.status if result.status == "succeeded" else "err",
            node_snapshot=result.node_snapshot, iteration=ni.iteration,
            error=result.error, duration_ms=duration,
        )

        if self.worker_id is None:
            await self._apply_result(ni, nd, result)
            return
        if result.status == "succeeded":
            await self._apply_owned_success(ni, nd, result)
            return
        async with dao.owned_job_transaction(self.job.id, self.worker_id) as owned:
            if not owned:
                raise JobLeaseLost(f"job {self.job.id} lease ownership lost")
            await self._apply_result(ni, nd, result)

    async def _finish_job(self, status: str, error: Optional[str] = None) -> None:
        self._ownership_check()
        if self.worker_id is None:
            await dao.finish_job(self.job.id, status, error=error)
            self._terminal_status = status
            self.job.status = status
            return
        finished = await dao.finish_owned_job(self.job.id, self.worker_id, status, error=error)
        if not finished:
            raise JobLeaseLost(f"job {self.job.id} lease ownership lost")
        self._terminal_status = status
        self.job.status = status

    # ---- 3. 落结果 + 边推进 ----

    def _downstream_specs(self, ni: Any) -> list[dict[str, Any]]:
        """Describe potential success children; PostgreSQL verifies their parents atomically."""
        downstream: dict[str, dict[str, Any]] = {}
        for edge in self.edges_def:
            if edge["from"] != ni.node_id or edge["type"] != "seq":
                continue
            condition = edge.get("condition")
            if condition and not _eval_condition(condition, {"node_id": ni.node_id}):
                continue
            to_id = edge["to"]
            target = self._node_by_id[to_id]
            parents = [
                parent_edge["from"]
                for parent_edge in self.edges_def
                if parent_edge["to"] == to_id and parent_edge["type"] == "seq"
            ]
            downstream[to_id] = {
                "node_id": to_id,
                "kind": target["kind"],
                "leaf_ref": target.get("leaf_config", {}).get("leaf_ref"),
                "leaf_action": target.get("leaf_config", {}).get("action"),
                "parent_node_ids": parents,
            }
        return list(downstream.values())

    def _record_completion_children(self, completion: dao.FencedNodeCompletion) -> None:
        """Project only child rows that the completion statement committed."""
        for item in completion.created_nodes:
            self._record_created_node(SimpleNamespace(
                id=item["id"],
                job_id=self.job.id,
                node_id=item["node_id"],
                kind=item["kind"],
                status=item["status"],
                attempt=item["attempt"],
                iteration=item.get("iteration"),
                created_at=datetime.now(timezone.utc),
                in_artefact_refs=item.get("in_artefact_refs") or [],
                out_artefact_ref=None,
                checkpoint_data=None,
                leaf_ref=item.get("leaf_ref"),
                leaf_action=item.get("leaf_action"),
            ))

    async def _apply_owned_success(self, ni: Any, nd: dict[str, Any], result: NodeResult) -> None:
        """Persist an owned success and schedule its children in one fenced statement."""
        completion = await dao.complete_owned_node(
            self.job.id,
            self.worker_id,
            ni.id,
            status="succeeded",
            out_artefact_kind=result.out_artefact_kind,
            out_artefact_payload=result.out_artefact_payload,
            out_artefact_url=result.out_artefact_url,
            checkpoint_data=result.checkpoint_data or ni.checkpoint_data,
            downstream=self._downstream_specs(ni),
        )
        if completion is None:
            raise JobLeaseLost(f"job {self.job.id} lease ownership lost")
        self._record_finished_node(ni, "succeeded", completion.out_artefact_ref)
        self._cache_committed_output(result, completion.out_artefact_ref)
        self._record_completion_children(completion)

    async def _apply_result(self, ni, nd: dict, result: NodeResult) -> None:
        """根据 handler 结果落 NodeInstance 状态 + 决定下一步(推进/循环/gate)."""
        if result.status == "succeeded":
            out_ref = None
            if result.out_artefact_kind:
                out_ref = await dao.put_artefact(
                    job_id=self.job.id, node_instance_id=ni.id, node_id=ni.node_id,
                    kind=result.out_artefact_kind,
                    payload=result.out_artefact_payload, url=result.out_artefact_url,
                )
                ni.out_artefact_ref = out_ref
            await dao.finish_node_instance(
                ni.id, "succeeded", out_artefact_ref=out_ref,
                checkpoint_data=result.checkpoint_data or ni.checkpoint_data,
                duration_ms=None,
            )
            self._record_finished_node(ni, "succeeded", out_ref)
            self._cache_committed_output(result, out_ref)
            await self._schedule_downstream(ni, nd)

        elif result.status == "blocked":
            # 人在环中 gate
            await dao.finish_node_instance(
                ni.id, "blocked", checkpoint_data=result.checkpoint_data,
                error=result.gate_reason,
            )
            self._record_finished_node(ni, "blocked", None)
            await dao.set_job_blocked(self.job.id, result.gate_reason)
            self._terminal_status = "blocked"
            self.job.status = "blocked"

        elif result.status == "skipped":
            # 跳过(如影子节点无 shadow variant): 标 skipped 不算失败, 推进下游不影响 Job 终态
            await dao.finish_node_instance(
                ni.id, "skipped", checkpoint_data=result.checkpoint_data,
            )
            self._record_finished_node(ni, "skipped", None)
            await self._schedule_downstream(ni, nd)

        else:  # failed
            policy = nd.get("failure_policy", {})
            ptype = policy.get("type", "abort")
            await dao.finish_node_instance(
                ni.id, "failed", checkpoint_data=result.checkpoint_data, error=result.error,
            )
            self._record_finished_node(ni, "failed", None)
            if ptype == "retry" or ptype == "fallback":
                await self._maybe_retry(ni, nd, policy)
            elif ptype == "skip":
                await self._schedule_downstream(ni, nd)
            else:  # abort
                await self._finish_job("failed", error=result.error)

    async def _schedule_downstream(self, ni, nd: dict) -> None:
        """succeeded/skip 后, 按 edges 推进后续节点.
        seq: 父完成→建 pending 子节点(in_artefact_refs 收集各父 out_artefact_ref).
        条件: condition 满足才推.
        """
        for edge in self.edges_def:
            if edge["from"] != ni.node_id:
                continue
            if edge["type"] == "loop":
                continue  # loop 在 retry 里处理
            # 条件边
            cond = edge.get("condition")
            if cond and not _eval_condition(cond, {"node_id": ni.node_id}):
                continue
            to_id = edge["to"]
            # 收集所有指向 to 的父节点 out_artefact_ref(join 场景: 等所有父 succeeded)
            parent_edges = [e for e in self.edges_def if e["to"] == to_id and e["type"] in ("seq",)]
            parent_nis = [self._latest_node(parent_edge["from"]) for parent_edge in parent_edges]
            # join: every parent must have a latest committed successful attempt.
            if not parent_nis or any(parent is None or parent.status != "succeeded" for parent in parent_nis):
                continue
            target_attempt = 0
            target_key = (to_id, target_attempt)
            # 已存在或另一个并行父节点正在创建则不重复建。
            if self._node_attempt_exists(to_id, target_attempt) or target_key in self._creating_node_attempts:
                continue
            in_refs = [p.out_artefact_ref for p in parent_nis if p.out_artefact_ref]
            target_nd = self._node_by_id[to_id]
            self._creating_node_attempts.add(target_key)
            try:
                created = await dao.create_node_instance(
                    job_id=self.job.id, node_id=to_id, kind=target_nd["kind"],
                    in_artefact_refs=in_refs,
                    leaf_ref=target_nd.get("leaf_config", {}).get("leaf_ref"),
                    leaf_action=target_nd.get("leaf_config", {}).get("action"),
                    status="pending",
                )
            finally:
                self._creating_node_attempts.discard(target_key)
            self._record_created_node(created)

    async def _maybe_retry(self, ni, nd: dict, policy: dict) -> None:
        """循环重试(④A): 新建 NodeInstance, attempt++/iteration++.
        fallback: 切换 leaf_ref 到备用. 达上限→abort Job."""
        max_iter = policy.get("max_iter", nd.get("retry", 3))
        next_attempt = (ni.attempt or 0) + 1
        if next_attempt > max_iter:
            await self._finish_job("failed", error=f"{ni.node_id} 重试达上限 {max_iter}")
            return
        # fallback: 换 leaf
        leaf_ref = ni.leaf_ref
        leaf_action = ni.leaf_action
        if policy.get("type") == "fallback" and policy.get("to"):
            leaf_ref = policy["to"]
        created = await dao.create_node_instance(
            job_id=self.job.id, node_id=ni.node_id, kind=nd["kind"],
            attempt=next_attempt, iteration=next_attempt,
            parent_node_instance_id=ni.id,
            in_artefact_refs=ni.in_artefact_refs,
            leaf_ref=leaf_ref, leaf_action=leaf_action,
            status="pending",
        )
        self._record_created_node(created)

    # ---- 4. 终态判定 ----

    async def _finalize(self) -> None:
        if self._terminal_status in ("failed", "cancelled", "blocked"):
            return
        latest_nodes = [self._latest_node(node_id) for node_id in self._runtime_nodes]
        if any(node is not None and node.status == "blocked" for node in latest_nodes):
            return  # 等审批, 不标 succeeded
        if any(node is not None and node.status == "failed" for node in latest_nodes):
            await self._finish_job("failed", error="节点失败")
            return
        # 没有失败/blocked, 且所有该跑的都跑完 → succeeded
        await self._finish_job("succeeded")

    def _terminal_span_status(self) -> str:
        return "ok"  # failed 路径已单独 close; 走到这里多为 succeeded/blocked


class _JobCancelled(Exception):
    pass


# ---- 条件求值(M1 极简: 形如 "node_id == 'sync'" 不支持; 用 dict 匹配简化) ----

def _eval_condition(cond: str, ctx: dict[str, Any]) -> bool:
    """M1 条件求值占位:支持 '<key> == <value>' 简单形式. 复杂条件 M2 接 policy_service.get_nested_value."""
    import re
    m = re.match(r"\s*(\w+)\s*==\s*'([^']*)'\s*", cond)
    if m:
        return str(ctx.get(m.group(1))) == m.group(2)
    m2 = re.match(r"\s*(\w+)\s*==\s*([^\s]+)\s*", cond)
    if m2:
        return str(ctx.get(m2.group(1))) == m2.group(2)
    # 无法解析的默认放行(避免卡死; M2 改接 JSON 条件引擎)
    log.warning("无法解析条件 '{}', 默认放行", cond)
    return True


__all__ = ["WorkflowRunner"]
