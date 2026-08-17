"""LeafClient: 调用外部叶子 API(httpx + 熔断 + 超时 + 重试 + 幂等键).

职责(§6.3):
- 查 LeafRegistration 配置(地址/密钥env/timeout/retry)
- 检查熔断器: allow() 拒绝则 fail-fast
- httpx 异步调用, 带超时/重试
- 成功/失败回写熔断器
- 支持幂等键(叶子侧防重复副作用,如物流下单)
密钥走环境变量(auth_config 存 env 名, 不存明文).
"""

from __future__ import annotations

import hashlib
import os
from typing import Any, Optional

import httpx
from loguru import logger as log

from src.config import get_settings
from src.database.models import LeafRegistration
from src.leaf.circuit_breaker import CircuitBreaker
from src.leaf.config_cache import LeafStaticConfig, leaf_config_cache
from src.leaf.rate_limiter import leaf_rate_limiter
from src.engine.redis_client import redis_cache


class LeafCallError(Exception):
    """叶子调用失败(含熔断 fail-fast / 超时 / 非2xx)."""


class _Breakers:
    """熔断器实例池(每个 leaf_code 一个). M1 单进程内存."""

    def __init__(self) -> None:
        self._map: dict[str, CircuitBreaker] = {}

    def get(self, leaf_code: str) -> CircuitBreaker:
        if leaf_code not in self._map:
            self._map[leaf_code] = CircuitBreaker(leaf_code, get_settings().engine)
        return self._map[leaf_code]


_breakers = _Breakers()


class LeafClient:
    """外部叶子调用客户端(单例)."""

    def __init__(self) -> None:
        self._http = httpx.AsyncClient(timeout=30.0)

    async def close(self) -> None:
        await self._http.aclose()

    async def call(
        self,
        leaf_code: str,
        action: str,
        payload: Optional[dict[str, Any]] = None,
        *,
        idempotency_key: Optional[str] = None,
        method: str = "POST",
    ) -> dict[str, Any]:
        """调叶子. 返回 JSON. 失败抛 LeafCallError(熔断/超时/非2xx/禁用)."""
        reg = await leaf_config_cache.get(leaf_code)
        if reg is None:
            raise LeafCallError(f"叶子 {leaf_code} 未注册")

        breaker = _breakers.get(leaf_code)
        if not await breaker.allow():
            raise LeafCallError(f"叶子 {leaf_code} 熔断中(fail-fast)")

        # M6: 全局并发限流(跨 Worker). limit=None 不限; Redis 挂降级放行.
        # 租约 TTL 略大于调用超时, 保证正常调用结束前不过期, 崩溃则 TTL 回收名额.
        timeout_ms = reg.timeout_ms or 30000
        lease_ttl = max(int(timeout_ms / 1000) + 10, 30)
        concurrency_limit = getattr(reg, "concurrency_limit", None)
        token = await leaf_rate_limiter.acquire(leaf_code, concurrency_limit, lease_ttl)

        try:
            # LEAF_MOCK: 不真发 HTTP, 按 action 返回 mock 数据. 仍记 success 保持熔断器正常.
            # 但已配真实 base_url(非 localhost 黑洞)的叶子不拦 → 让真 adapter(如 review 源)走真.
            is_blackhole = (reg.base_url or "").startswith("http://localhost:9")
            if os.getenv("LEAF_MOCK", "").lower() in ("1", "true", "yes") and is_blackhole:
                if await breaker.record_success():
                    await _persist_breaker(leaf_code, breaker)
                return _mock_response(leaf_code, action, payload, idempotency_key)

            url = f"{reg.base_url.rstrip('/')}/{action.lstrip('/')}"
            headers = _build_headers(reg, idempotency_key)
            timeout = timeout_ms / 1000.0
            retries = reg.retry or 0

            last_err: Optional[str] = None
            for attempt in range(retries + 1):
                try:
                    resp = await self._http.request(
                        method, url, json=payload, headers=headers, timeout=timeout,
                    )
                    if resp.is_success:
                        if await breaker.record_success():
                            await _persist_breaker(leaf_code, breaker)
                        return resp.json() if resp.content else {}
                    last_err = f"HTTP {resp.status_code}: {resp.text[:200]}"
                    # 5xx 才算熔断计数; 4xx(限流/参数错) 重试意义不同但仍计失败
                    if resp.status_code < 500 and resp.status_code != 429:
                        # 业务错误(4xx 非429), 不重试
                        await breaker.record_failure()
                        await _persist_breaker(leaf_code, breaker)
                        raise LeafCallError(last_err)
                except httpx.TimeoutException:
                    last_err = f"超时({timeout}s)"
                except httpx.HTTPError as e:
                    last_err = f"网络错误: {e}"
                # 可重试的失败: 计入熔断
                await breaker.record_failure()
                await _persist_breaker(leaf_code, breaker)
                if attempt < retries:
                    log.warning("叶子 {} 第{}次失败: {}, 重试", leaf_code, attempt + 1, last_err)

            raise LeafCallError(f"叶子 {leaf_code} 调用失败({retries + 1}次): {last_err}")
        finally:
            if token is not None:
                await leaf_rate_limiter.release(leaf_code, token)


def _mock_response(
    leaf_code: str,
    action: str,
    payload: Optional[dict[str, Any]],
    idem_key: Optional[str],
) -> dict[str, Any]:
    """LEAF_MOCK=true 时按 action 返回假数据, 供联调跑通成功路径.
    物流(*/create_waybill) → 运单号; 平台(update_tracking) → ok; get_order → 订单; lock → 库存锁;
    生图(generate/imagegen) → 假图 URL(同 idem_key 同图, 验幂等)."""
    if action == "generate" or leaf_code.startswith("imagegen"):
        # 用 hash 派生 seed + 真存占位图(M4: 前端能展示)
        from src.services.image_store import save_mock_image, image_url
        h = hashlib.sha256((idem_key or "0").encode()).hexdigest()
        seed = int(h[:6], 16) % 1000
        prompt_text = (payload or {}).get("prompt", "")
        filename = save_mock_image(prompt_text, h[:8])
        return {"image_url": image_url(filename), "seed": seed, "request_id": idem_key,
                "filename": filename}
    if action == "infer" or leaf_code.startswith("llm"):
        # A单轮 mock LLM: 收 items + query → 假装按 query 分析给结果(走通骨架, 真接换真LLM)
        items = (payload or {}).get("items") or (payload or {}).get("texts") or []
        query = (payload or {}).get("query", "")
        texts = [d.get("text", "") if isinstance(d, dict) else str(d) for d in items]
        # mock: 按关键词粗分类(真LLM会按query自由分析, 这里仅骨架)
        cats = {"logistics": 0, "quality": 0, "price": 0, "service": 0}
        for t in texts:
            tl = (t or "").lower()
            if any(k in tl for k in ["物流", "快递", "shipping", "delivery", "慢", "运"]):
                cats["logistics"] += 1
            elif any(k in tl for k in ["质量", "坏", "破", "quality", "broken", "defect"]):
                cats["quality"] += 1
            elif any(k in tl for k in ["贵", "价格", "price", "cost"]):
                cats["price"] += 1
            else:
                cats["service"] += 1
        main = max(cats, key=cats.get) if any(cats.values()) else "service"
        total = sum(cats.values()) or 1
        return {
            "summary": f"[mock LLM] 针对「{query[:40]}」分析 {len(texts)} 条数据, 主因倾向: {main}",
            "labels": cats, "main_cause": main,
            "breakdown": {k: {"count": v, "pct": round(v / total * 100, 1)} for k, v in cats.items()},
            "sample_count": len(texts),
            "mock": True,  # 标记: 真接 LLM 后此字段消失
        }
    if action == "create_waybill" or leaf_code.startswith("logistics"):
        # 运单号 = idem_key 末 8 位, 保证同节点同重试返回同一运单(幂等)
        wb = (idem_key or "mock")[-8:]
        return {"waybill_no": f"MOCK_WB_{wb}", "request_id": idem_key, "carrier": leaf_code}
    if action == "update_tracking":
        return {"ok": True, "tracked": True}
    if action == "get_order":
        return payload or {}
    if action == "lock":
        return {"lock_id": f"lk_{(idem_key or 'x')[-6:]}", "locked": True}
    return {"ok": True, "mock": True}


def _build_headers(reg: LeafStaticConfig, idem_key: Optional[str]) -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    auth = reg.auth_config or {}
    # 密钥走环境变量: auth_config 存 {api_key_env: "XXX"}
    key_env = auth.get("api_key_env")
    if key_env:
        val = os.getenv(key_env)
        if val:
            headers["Authorization"] = f"Bearer {val}"
    if idem_key:
        headers["X-Idempotency-Key"] = idem_key
    return headers


async def _persist_breaker(leaf_code: str, breaker: CircuitBreaker) -> None:
    """把熔断状态回写 DB(降级态观测 + 重启恢复).

    M6: 仅 Redis 降级时回写(此时内存镜像为准). Redis 正常时状态事实源在 Redis,
    DB 观测应另接 Redis 读; 此处不写, 避免内存镜像(closed/0)覆盖真实 open 状态.
    fire-and-forget, 失败仅 warn."""
    if redis_cache.enabled:
        return  # Redis 模式: 状态在 Redis, 不回写 DB(避免误导观测)
    try:
        snap = breaker.snapshot()
        opened = snap["opened_at"]
        await LeafRegistration.update(
            circuit_state=snap["state"],
            failure_count=snap["failure_count"],
            circuit_opened_at=opened,
        ).where(LeafRegistration.code == leaf_code).aio_execute()
    except Exception as e:
        log.warning("熔断状态回写 DB 失败 leaf={}: {}", leaf_code, e)


leaf_client = LeafClient()

__all__ = ["LeafClient", "LeafCallError", "leaf_client"]
