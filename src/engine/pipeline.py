"""中间件管道(G1, 洋葱模型, §9.1).

作业创建请求穿过一串中间件, 可短路(InputGuard 拦截). 用顺序:
  Auth → RateLimit → IdempotencyCheck → InputGuard → TemplateResolve → EnqueueJob
作业完成后(异步): OutputGuard(留位M2) → Tagging(留位) → Audit(留位)
M1 中间件顺序写死组装; 接口预埋动态装配(M2).

幂等: IdempotencyCheck 命中已存在 Job → 不调 next → 直接返回已存在 Job.
模板解析: TemplateResolve 查 WorkflowTemplate + 绑定 template_version 到 ctx.
错: 抛 AbortPipeline(reason) 短路, 转 HTTP 409/400.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

from loguru import logger as log

from src.engine import dao
from src.utils import generate_id, generate_trace_id


class AbortPipeline(Exception):
    """短路: 命中拦截/冲突时抛, 带可返回给客户端的状态信息."""

    def __init__(self, reason: str, code: str = "aborted", status: int = 400) -> None:
        super().__init__(reason)
        self.reason = reason
        self.code = code
        self.status = status


@dataclass
class PipelineContext:
    """贯穿管道的上下文."""

    trigger_source: str  # manual/webhook/cron
    trigger_ref: Optional[str] = None
    idempotency_key: Optional[str] = None
    business: str = ""
    template_code: str = ""
    template_version: Optional[int] = None
    input_payload: dict[str, Any] = field(default_factory=dict)
    priority: int = 100
    job_id: str = ""  # 入队前生成, 供 prompt 路由分桶用
    prompt_code: Optional[str] = None  # 模板声明的 prompt code(灰度路由用)
    prompt_variant_id_explicit: Optional[str] = None  # M3: 运营显式指定 variant(不走分桶)
    prompt_variant: Optional[dict[str, Any]] = None  # 路由选中的 main variant
    prompt_variant_shadow: Optional[dict[str, Any]] = None  # D 影子 variant(若有)
    existing_job_id: Optional[str] = None  # 幂等命中时填
    resolved_job: Optional[Any] = None  # EnqueueJob 填


Middleware = Callable[[PipelineContext, Callable[[], Awaitable[None]]], Awaitable[None]]


class Pipeline:
    """洋葱管道: middlewares 依次包覆. 后进先执行前置."""

    def __init__(self, middlewares: list[Middleware]) -> None:
        self._middlewares = middlewares

    async def run(self, ctx: PipelineContext) -> None:
        await self._compose(0, ctx)()

    def _compose(self, index: int, ctx: PipelineContext) -> Callable[[], Awaitable[None]]:
        async def nxt() -> None:
            if index >= len(self._middlewares):
                return
            mw = self._middlewares[index]
            await mw(ctx, self._compose(index + 1, ctx))
        return nxt


# ==================== 内置中间件 ====================

async def mw_auth(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """鉴权占位: M1 走 DEV_AUTH_BYPASS; 真鉴权 M2 接 auth_service.
    放行所有请求, 仅留位(短路示例: 无效 token 抛 AbortPipeline)."""
    # M1: bypass
    await nxt()


async def mw_rate_limit(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """限流占位: M1 内存简版/留位; M2 接 RateLimitSettings + Redis."""
    await nxt()


async def mw_idempotency(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """幂等检查(§9.1): 同 idempotency_key 已有 Job → 短路返回已存在."""
    if ctx.idempotency_key:
        existing = await dao.find_job_by_idempotency_key(ctx.idempotency_key)
        if existing is not None:
            ctx.existing_job_id = existing.id
            ctx.resolved_job = existing
            log.info("幂等命中 key={}, 返回已存在 job={}", ctx.idempotency_key, existing.id)
            return  # 短路, 不 enqueue
    await nxt()


async def mw_input_guard(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """输入安全校验占位: 防注入/非法 payload. M2 接 Guardrail 规则."""
    # M1: 仅校验 template_code 非空
    if not ctx.template_code:
        raise AbortPipeline("template_code 必填", code="invalid_input", status=400)
    await nxt()


async def mw_template_resolve(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """加载模板 + 绑定版本快照 + 提取 prompt_code(M2 灰度用)."""
    tpl = await dao.get_active_template(ctx.template_code)
    if tpl is None:
        raise AbortPipeline(f"模板 {ctx.template_code} 不存在", code="template_not_found", status=404)
    ctx.template_version = tpl.version
    ctx.business = tpl.business
    # 从模板节点配置提取 prompt_code(任意节点 leaf_config.prompt_code 声明)
    for node in tpl.nodes or []:
        pc = (node.get("leaf_config") or {}).get("prompt_code")
        if pc:
            ctx.prompt_code = pc
            break
    # 预生成 job_id 供灰度分桶
    if not ctx.job_id:
        ctx.job_id = generate_id("job_")
    await nxt()


async def mw_prompt_resolve(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """灰度路由(决策②): 按 rollout_percent 哈希分桶选 variant, 绑定到 ctx.
    只有生图类模板(ctx.prompt_code 非空)才路由; 履约模板无 prompt_code 直放过."""
    if ctx.prompt_code:
        from src.engine.prompt_router import resolve_variant, get_shadow_variant
        # M3: 运营显式指定 variant 优先(不走哈希分桶, 用于口径对比)
        if ctx.prompt_variant_id_explicit:
            from src.services import prompt_service as ps
            v = await ps.get_variant(ctx.prompt_variant_id_explicit)
            if v:
                p = await ps.get_prompt(ctx.prompt_code)
                ctx.prompt_variant = {
                    "prompt_id": p.id if p else "", "prompt_code": ctx.prompt_code,
                    "variant_id": v.id, "version": v.version, "body": v.body,
                    "rollout_status": v.rollout_status,
                }
        else:
            ctx.prompt_variant = await resolve_variant(ctx.prompt_code, ctx.job_id)
        ctx.prompt_variant_shadow = await get_shadow_variant(ctx.prompt_code)
    await nxt()


async def mw_enqueue_job(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """建 Job 入队(写首条 input artefact + 建 Job, extra 带 prompt_variant)."""
    await nxt()
    if ctx.existing_job_id or ctx.resolved_job:
        return  # 幂等短路过的, 不重复建
    job_id = ctx.job_id or generate_id("job_")
    run_id = generate_trace_id()
    input_ref: Optional[str] = None
    if ctx.input_payload:
        input_ref = await dao.put_artefact(
            job_id=job_id, node_instance_id="", node_id="__input__",
            kind="input", payload=ctx.input_payload,
        )
    extra: Optional[dict[str, Any]] = None
    if ctx.prompt_variant:
        extra = {"prompt_variant": ctx.prompt_variant}
        if ctx.prompt_variant_shadow:
            extra["prompt_variant_shadow"] = ctx.prompt_variant_shadow
    job = await Job_create(
        id=job_id, run_id=run_id, business=ctx.business,
        template_code=ctx.template_code, template_version=ctx.template_version or 0,
        status="queued", priority=ctx.priority,
        trigger_source=ctx.trigger_source, trigger_ref=ctx.trigger_ref,
        idempotency_key=ctx.idempotency_key, input_artefact_ref=input_ref,
        extra=extra,
    )
    ctx.resolved_job = job


# Job.aio_create 包一层供测试替换
async def Job_create(**fields):
    from src.database.models import Job
    return await Job.aio_create(**fields)


def build_default_pipeline() -> Pipeline:
    """M1+M2 默认管道. mw_prompt_resolve 仅对有 prompt_code 的模板生效."""
    return Pipeline([
        mw_auth,
        mw_rate_limit,
        mw_idempotency,
        mw_input_guard,
        mw_template_resolve,
        mw_prompt_resolve,
        mw_enqueue_job,
    ])


__all__ = ["Pipeline", "PipelineContext", "AbortPipeline", "build_default_pipeline", "mw_idempotency"]
