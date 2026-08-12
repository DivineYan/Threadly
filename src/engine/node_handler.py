"""NodeHandler 基类 + NodeContext/NodeResult.

每个节点 kind 一个 handler 实现, 注册到 NodeHandlerRegistry.
统一接口: async def run(ctx) -> NodeResult.

职责分工(轮询驱动, m1-tech-design §3.3 + 商量结论):
- WorkflowRunner 负责: 占节点(乐观锁) / 收集 in_artefact_refs 塞 ctx / 检查点恢复 / 写 span
- NodeHandler 负责: 执行业务逻辑 / 幂等(查 checkpoint_data)/ 产出 out_artefact
- handler 不碰状态机, 不碰推进逻辑, 不碰抢占 — 纯业务.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Optional

from src.database.models import NodeInstance


@dataclass
class NodeContext:
    """传给 handler 的执行上下文(由 WorkflowRunner 组装)."""

    job_id: str
    run_id: str
    node_instance: NodeInstance
    node_id: str
    kind: str
    attempt: int
    iteration: Optional[int]
    in_artefacts: list[dict[str, Any]] = field(default_factory=list)
    leaf_config: dict[str, Any] = field(default_factory=dict)
    checkpoint_data: dict[str, Any] = field(default_factory=dict)
    prompt_variant: Optional[dict[str, Any]] = None  # M2 灰度路由选中的 variant(from Job.extra)
    prompt_variant_shadow: Optional[dict[str, Any]] = None  # D 影子 variant(若有)


@dataclass
class NodeResult:
    """handler 返回值."""

    status: str  # succeeded / failed / blocked
    out_artefact_kind: Optional[str] = None
    out_artefact_payload: Optional[dict[str, Any]] = None
    out_artefact_url: Optional[str] = None
    checkpoint_data: Optional[dict[str, Any]] = None
    node_snapshot: Optional[dict[str, Any]] = None  # 写入 span.node_snapshot
    error: Optional[str] = None
    # blocked 场景: gate 等待, 给审批用
    gate_reason: Optional[str] = None


class NodeHandler(ABC):
    """节点 handler 抽象基类."""

    kind: str = ""

    @abstractmethod
    async def run(self, ctx: NodeContext) -> NodeResult:
        """执行节点逻辑. 幂等: 先查 ctx.checkpoint_data, 有结果直接返回 succeeded."""
        raise NotImplementedError


# ---- 注册表 ----

_REGISTRY: dict[str, type[NodeHandler]] = {}


def register_handler(handler_cls: type[NodeHandler]) -> type[NodeHandler]:
    """装饰器: 注册 handler 类. @register_handler 作用于各 handler 实现."""
    if not handler_cls.kind:
        raise ValueError(f"{handler_cls.__name__} 缺少 kind 属性")
    _REGISTRY[handler_cls.kind] = handler_cls
    return handler_cls


def get_handler(kind: str) -> NodeHandler:
    cls = _REGISTRY.get(kind)
    if cls is None:
        raise KeyError(f"无已注册 handler for kind='{kind}'")
    return cls()


__all__ = [
    "NodeContext",
    "NodeResult",
    "NodeHandler",
    "register_handler",
    "get_handler",
]
