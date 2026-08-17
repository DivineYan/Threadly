# M6 技术设计:Redis 引入(跨机缓存失效 + 全局限流 + 跨 Worker 熔断)

| 项 | 内容 |
|---|---|
| 阶段 | M6(Redis 基础设施) |
| 依据 | 用户架构决策:PG 事实源 / Redis 共享缓存+版本号+失效通知 / Worker 本地 L1;MQ 暂不上;Job 租约留 PG |
| 范围 | ①template_cache / leaf config_cache 升级为多机 L1+L2+Pub/Sub 失效 ②全局 Leaf 限流(Redis Lua 租约令牌)③跨 Worker 熔断(Redis Lua 状态机) |
| 不做 | Job 租约/心跳/Reaper/Fencing 改 Redis(留 PG,与状态事务一致);MQ;Redis 哨兵/集群;按 Job 缓存路由结果 |
| 现状基准 | master @ 97eda4e |

---

## 0. 背景:Redis 解决什么、不解决什么

### 0.1 先把现状摆清(经 master 核实,纠正早期误判)

master 已有**完整 Job 崩溃恢复工程**,全部在 PostgreSQL 内、与 Job 状态同事务:

| 能力 | master 实现 | Redis 该不该碰 |
|---|---|---|
| Job 租约(claim 写 worker_id/heartbeat_at/lease_until) | `dao.claim_queued_jobs`(dao.py:120)单语句 `FOR UPDATE SKIP LOCKED` + 原子 UPDATE | ❌ 不碰。与 Job 状态同事务,留 PG |
| 心跳续租 | `JobLeaseGuard`(job_lease.py)+ `dao.renew_job_lease`(dao.py:163)四条件 UPDATE | ❌ 不碰 |
| 过期回收 | `JobReaper`(job_reaper.py)+ `dao.recover_expired_jobs` 单 CTE 回 queued/failed | ❌ 不碰 |
| Fencing(阻旧 Worker 写入) | `owned_job_transaction` / `complete_owned_node`(dao.py:49/516)`FOR UPDATE` + `lease_until>=clock_timestamp()` | ❌ 不碰 |
| 不可变模板快照 | Job.extra.workflow_snapshot(job_manager.py `_resolve_template`)+ `TemplateCache.get_legacy` | ✅ 缓存层可升级跨机 |
| Leaf 静态配置缓存 | `leaf/config_cache.py` 5 秒单进程 L1 | ✅ 可升级跨机 |
| **跨机缓存失效** | **无**(两个 L1 都是单进程,各自 5s TTL 自洽,不主动同步) | ✅ Redis 的本职 |
| **跨机熔断** | `CircuitBreaker` 内存态(circuit_breaker.py:32)| ✅ 故障放大,需 Redis |
| **跨机限流** | `mw_rate_limit` 仅占位(pipeline.py:89);`SlotPool` 单进程 Semaphore | ✅ 跨机失真,需 Redis |

**结论:Redis 不碰 Job 租约/心跳/Reaper/Fencing 这条线**。用户的判断("Job 租约继续放 PG,因与 Job 状态事务一致")经代码核实成立——`owned_job_transaction` 是 PG 事务,租约条件 `lease_until>=clock_timestamp()` 与 `UPDATE job SET status=...` 在同一原子语句/同一 `FOR UPDATE` 锁内,挪去 Redis 会破坏这套事务一致性,纯属倒退。

### 0.2 Redis 的真实职责(三件,且只这三件)

1. **跨机配置缓存失效**:把 `TemplateCache` / `LeafStaticConfig` 从"8 个 Worker 各自 5s TTL"升级为"L1 本地 + L2 Redis + Pub/Sub 主动失效 + TTL 兜底"。定位**不是更快,是多机共享与主动失效**。
2. **跨机限流**:Leaf 的全局并发额度(Shopee 全系统 ≤20 这类)用 Redis Lua 租约令牌,跨 Worker 原子卡。
3. **跨机熔断**:8 Worker 共享一份熔断状态,Lua 原子状态机 + 单探针。

### 0.3 为什么 MQ 暂不上(沿用用户决策,逐条成立)

1. 任务量由 PG `FOR UPDATE SKIP LOCKED` 原子领取稳定支撑(`claim_queued_jobs`);
2. Job/节点/产物/Fencing 需强事务一致性(单 ops 库,`owned_job_transaction` 依赖此);
3. 8 Worker 压测稳定,无证据队列是瓶颈;
4. MQ 引入投递/消费确认/DB 双写/重复处理四类问题,收益不在痛点;
5. Redis 对配置同步、限流、共享熔断收益更直接,改造范围更小。

---

## 1. 范围与边界

### 1.1 做

| # | 对象 | 策略 | 主键约束 |
|---|---|---|---|
| 1 | `TemplateCache` 升级 | L1(现状 5s)+ L2 Redis(`workflow:{code}:{version}` 不可变长 TTL)+ Pub/Sub 失效 active 指针 | 版本内容不可变→长 TTL 无需失效;只 active 切换/回滚需通知 |
| 2 | `leaf/config_cache` 升级 | L1 + L2(`leaf:static:{code}` 长 TTL)+ Pub/Sub 失效 | `enabled` **不放** L2,保留 `load_leaf_control` 实时查 PG 语义 |
| 3 | Prompt 候选配置缓存 | L2 `prompt:{code}:full/:canary/:shadow`,Worker 本地 `hash(job_id)%100<rollout` | 不缓存单 Job 路由结果(低复用) |
| 4 | 全局 Leaf 限流 | Redis Lua:并发信号量 + 带租约令牌 | 租约 TTL 兜底 Worker 崩溃名额回收 |
| 5 | 跨 Worker 熔断 | Redis Hash + Lua 状态机 + `probe_owner` 原子抢探针 | OPEN→HALF_OPEN 放限定探针;TTL 防脏 |

### 1.2 不做(留 PG 或后期)

- **Job 租约/心跳/Reaper/Fencing**:留 PG(§0.1),Redis 不接管。
- **MQ**:见 §0.3。
- **Redis 哨兵/集群**:本期单实例 + 降级。
- **按 Job 缓存路由结果**:低复用,排除。
- **enabled 放长 TTL 缓存**:破坏实时禁用安全语义。

### 1.3 完成标志

- Worker 启动连 Redis(不可用降级直查 PG,不阻塞);
- template/config cache 走 L1→L2→PG,发布后 Pub/Sub 即时清各 Worker L1(离线 Worker 靠 TTL);
- 8 Worker 并发打限流叶子,全局并发不超 limit,Redis 挂降级退本地 SlotPool;
- 一 Worker 熔断,其余 Worker 立即 fail-fast;
- `docker stop redis` → Worker 不报错,Job 继续跑,日志记降级。

---

## 2. 跨机配置缓存(§1 的 #1/#2/#3)

### 2.1 现状

`TemplateCache`(template_cache.py)与 `LeafStaticConfig`/`load_leaf_control`(leaf/config_cache.py)已是**单进程 5s L1**,带 inflight 去重、deepcopy 隔离。设计干净。唯一缺陷:**8 个 Worker 各一份 L1,不互通**——A Worker 上发布新模板,B Worker 最长 5s 后才回源看到,且无主动失效。

### 2.2 升级原则:在现有 L1 外面套 L2,不重写 L1

`TemplateCache` 的内部逻辑(deepcopy/inflight/TTL)保留。新增"L1 miss → 查 L2 → L2 miss → 查 PG(loader)→ 回填 L2+L1"层,加一个 Pub/Sub 订阅清 L1。

### 2.3 Redis key 规范

| key | 内容 | TTL | 失效触发 |
|---|---|---|---|
| `workflow:{code}:{version}` | 模板内容 JSON(不可变) | 24h | 无需(version 内容恒定) |
| `workflow:active:{code}` | active version 号 | 30s | Pub/Sub `cfg:workflow:{code}` |
| `leaf:static:{code}` | adapter 静态配置(不含 enabled) | 5min | Pub/Sub `cfg:leaf:{code}` |
| `prompt:{code}:full/:canary/:shadow` | variant 候选配置 | 60s | Pub/Sub `cfg:prompt:{code}` |

> 不可变内容(`workflow:{code}:{version}`)用长 TTL 且**不发失效**——这是 Job 绑 `workflow_snapshot` 的直接收益:执行中 Job 读自己快照,与 active 切换解耦。

### 2.4 读取流程

```python
async def get_template_cached(code, version):
    key = f"workflow:{code}:{version}"
    v = l1.get(key)               # TemplateCache 现状
    if v is not None: return v
    v = await redis.get_json(key) # L2
    if v is None:
        tpl = await dao.get_template_by_version(code, version)  # PG
        v = serialize(tpl)
        if v: await redis.set_json(key, v, ttl=24*3600)
    if v: l1.set(key, v, ttl=5)   # 回填 L1
    return v
```

Prompt 候选配置同型;Worker 取候选后**本地分桶**(prompt_router 现有 `hash(job_id)%100` 不变),不把路由结果进缓存。

### 2.5 发布失效

运营 API(pipeline/job_api/prompt_api/leaf registry API)写 PG 成功后:

```python
await redis.delete(f"workflow:active:{code}")        # 或对应 key
await redis.publish(f"cfg:workflow:{code}", new_ver)  # 广播
```

Worker 侧一个后台 task 订阅 `cfg:*`:
```python
async for chan, _ in redis.psubscribe("cfg:*"):
    # cfg:workflow:{code} → l1.invalidate(f"workflow:active:{code}")
    # cfg:leaf:{code}     → l1.invalidate(f"leaf:static:{code}")
    # cfg:prompt:{code}   → l1.invalidate_prefix(f"prompt:{code}:")
```

### 2.6 TTL 兜底与 Job 快照的关系

Pub/Sub 只对在线 Worker 即时生效。Worker A 离线期间发了失效通知,A 重连收不到旧通知——靠 L1 5s / L2 30~60s TTL 自然过期回源。

**安全网**:`_resolve_template` 优先读 `job.extra.workflow_snapshot`(job_manager.py 现状),只有快照缺失才走 cache 读 `get_legacy(code, version)`。即便 active 指针通知全丢,**执行中 Job 仍读自己入队时冻结的快照,不受影响**——与用户"通知短暂丢失不影响执行中 Job"完全一致。失效丢失只影响"下一次新建 Job 绑哪个版本",TTL 内自愈。

### 2.7 降级

Redis 挂:所有 L2 操作 `try/except → 视同 miss`,L1 仍挡一层,miss 直查 PG 不回填 L2。功能不丢,代价 PG 读增多 + 无主动失效(靠 L1 TTL)。`enabled` 检查本就查 PG(`load_leaf_control`),不受影响——禁用叶子始终即时。

---

## 3. 全局 Leaf 限流(§1 #4)

### 3.1 问题

`SlotPool`(slot_pool.py)`asyncio.Semaphore` 是**单进程**。8 Worker × 8 槽 = 64 并发,但叶子(Shopee/物流/LLM)的并发限额是**全系统**的。单进程信号量对跨机约束失真,会让 8 Worker 合起来超额打到叶子,触发平台限流/封禁/排队——**等叶子拒已经晚了且代价大**(白费往返、429 升级封 IP、软限流默默超时)。要在我们侧事前卡住。

> 限流的前提:叶子有**文档化并发限额**(挂在 `LeafRegistration.concurrency_limit`)。无限额的叶子不上并发限流,只靠熔断。

### 3.2 为什么朴素方案不行

- **INCR + if 判断**:读判之间有缝,8 Worker 同毫秒全过判断,超发。
- **纯计数 + TTL**:无法表达"调用结束归还",长调用占死额度到 TTL。
- **Worker 崩溃**:进程被杀,`finally` 不跑,名额永久占用→全系统假死。

### 3.3 设计:Lua 原子 + 带租约令牌

Lua 脚本把"检查额度+扣减+发租约"压成 Redis 单步原子(单线程串行,无窗口);租约 TTL 让名额**不靠 Worker 主动归还**也能回收。

```
concurrency:{leaf_code}      → 当前占用计数(带 TTL 兜底)
lease:{leaf_code}:{token_id} → 单令牌租约(SETEX, TTL=lease_ttl)
```

**acquire**(Lua):
```lua
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if cur >= tonumber(ARGV[1]) then return 0 end            -- 超额拒绝
redis.call('INCR', KEYS[1])
redis.call('SETEX', KEYS[2], ARGV[2], '1')               -- 发租约
redis.call('EXPIRE', KEYS[1], ARGV[2])                   -- 计数器双保险
return 1
```

**release**(Lua,`DEL lease 成功才 DECR`,防重复归还):
```lua
if redis.call('DEL', KEYS[2]) == 1 then
  redis.call('DECR', KEYS[1]); return 1
end
return 0   -- 租约已被 TTL 收走, 不重复减
```

### 3.4 与 Job 租约的区别(关键,别混)

- **Job 租约(PG)**:Worker 崩溃→Job 卡 running→Reaper 回收且回退节点 pending。**与 Job 状态同事务,留 PG。**
- **限流名额租约(Redis)**:Worker 崩溃→它占的限流名额靠 lease TTL 自动过期归还。**与 Job 状态无关,Redis 合适。**

两个"租约"同名不同物。前者已存在不动,后者是新引入。

### 3.5 落点

`LeafClient.call`(client.py)熔断检查之后、HTTP 之前:
```python
token = generate_id("lk_")
if not await rate_limiter.acquire(leaf_code, token, limit=reg.concurrency_limit, lease_ttl=...):
    raise LeafCallError(f"叶子 {leaf_code} 全局并发已满")
try:
    resp = await self._http.request(...)   # 原逻辑
finally:
    await rate_limiter.release(leaf_code, token)
```

`lease_ttl` 略大于叶子调用 `timeout_ms`(client.py 现状),保证正常调用结束前租约不过期。Redis 挂→降级跳过限流,退本地 SlotPool,记 warn。

### 3.6 Token Bucket(QPS,可选)

并发上限是"同时多少在飞",QPS 是"每秒多少次",正交维度。若叶子有 QPS 限额,另起 `ratelimit:{leaf_code}` 令牌桶 Lua(按 elapsed 补充 + 不足则拒)。M6 若叶子只限并发,只做并发那半,Token Bucket 留接口。

---

## 4. 跨 Worker 熔断(§1 #5)

### 4.1 问题

`CircuitBreaker`(circuit_breaker.py)进程内 `_state/_failure_count`(circuit_breaker.py:32)。8 Worker 各跑一份:叶子故障时每 Worker 各失败 5 次才各开熔断=打 40 次才全停,且停不同步(W1 停 W2 还在打)。`_persist_breaker` 回写 DB 仅观测/重启恢复用,**读取不共享实时状态**。需 8 Worker 共享一份状态。

### 4.2 为什么朴素方案不行

- **状态存 DB 每次读**:熔断是每叶子每次调用必判的热路径,加 DB 往返太贵。
- **Redis 读改写分离**:`读 state` 与 `INCR failure` 之间有缝,8 Worker 同时失败时"谁 trip 成 open"混乱,且可能都 trip。
- **half_open 各放探针**:8 Worker 同时看到 half_open、同时放 1 探针=8 探针打死正在恢复的叶子。

### 4.3 设计:Redis Hash + Lua 状态机

```
breaker:{leaf_code} → Hash {state, failure_count, opened_at, probe_owner}
整个 key 带 TTL 防脏
```

**allow**(Lua,open→half_open 自动转 + 原子抢探针):
- open 且未到冷却 → `open`(fail-fast);
- open 到冷却 → 转 half_open + 开探针名额;
- half_open 且 `probe_owner` 空 → 原子 HSET 自己→`probe_granted`(放行);否则 `open`;
- closed → 放行。

`HSET probe_owner` 原子:8 Worker 同时进 half_open,只有一个写成功拿到探针,其余 fail-fast。探针数量严格受限。

**record_success**(Lua):half_open 探针成功→closed 清零;closed 下成功→**不清** failure_count(断续失败永远凑不到阈值的经典陷阱)。

**record_failure**(Lua):closed `HINCRBY`+1,达阈值→trip open;half_open 探针失败→重 trip open。第一个让 `fc>=threshold` 的脚本 trip,后续脚本见 state 已 open 进不了 closed 分支——不会"8 个各 trip 一次"。

### 4.4 接口对齐现状

`CircuitBreaker` 三方法 `allow()/record_success()/record_failure()` 语义不变,**仅存储后端从进程变量换 Redis Lua**。调用方 `LeafClient.call`(client.py:71/94/101/109)零改。`_Breakers`(client.py:30)按 leaf_code 取实例逻辑不变。`_persist_breaker` 回写 DB 保留,角色降为"运营观测用",运行态事实源是 Redis。

### 4.5 降级

Redis 挂→Lua 调用抛 RedisError→`allow()` catch 后退化为进程内计数(回退 circuit_breaker.py 现状内存态)。功能不丢,退化为"8 独立熔断器,故障放大",Redis 恢复后新状态写回共享。

---

## 5. 配置新增(`src/config/settings.py`)

```python
@dataclass(frozen=True)
class RedisSettings:
    url: str = "redis://127.0.0.1:6379/0"
    enabled: bool = True              # False → 全程直查 PG(一键回退)
    socket_timeout_seconds: float = 1.0
    l1_ttl_seconds: int = 5           # 复用现有 TemplateCache/LeafStaticConfig 的 5s
    template_version_ttl_seconds: int = 86400
    active_pointer_ttl_seconds: int = 30
    prompt_variant_ttl_seconds: int = 60
    leaf_static_ttl_seconds: int = 300
    leaf_concurrency_lease_ttl_seconds: int = 60
    breaker_ttl_seconds: int = 600

    @classmethod
    def from_env(cls) -> "RedisSettings": ...

# Settings 增 redis: RedisSettings
```

依赖:`redis>=5.0`(async,`pyproject.toml` 新增)。`LeafRegistration` 加 `concurrency_limit: int | null` 字段(无常额度的叶子 null=不限流)。

---

## 6. 模块改动清单(基准 master)

| 文件 | 改动 | 范围 |
|---|---|---|
| `src/engine/cache.py`(**新增**) | Redis L2 封装 + Pub/Sub 订阅 + 降级 try/except | 跨机缓存 |
| `src/engine/template_cache.py` | L1 外套 L2:`get_active`/`get_legacy` miss 后查 L2→PG;收到 Pub/Sub 清 L1 | 跨机缓存 |
| `src/leaf/config_cache.py` | `LeafStaticConfig` 走 L2;`load_leaf_control` 不动(实时查 PG) | 跨机缓存 |
| `src/engine/prompt_router.py` | variant 候选走 `prompt:{code}:*` L2;本地分桶不变 | 跨机缓存 |
| `src/api/*` 配置写入端 | 写 PG 后发 `cfg:*` Pub/Sub 失效 | 跨机缓存 |
| `src/engine/worker.py` | 启动 cache(pub/sub 订阅 task);停止清理 | 跨机缓存 |
| `src/leaf/rate_limiter.py`(**新增**) | Lua acquire/release + 降级 | 限流 |
| `src/leaf/client.py` | `call` 头部 acquire/release;`concurrency_limit` 读取 | 限流 |
| `src/leaf/circuit_breaker.py` | 三方法转 Redis Lua;保留同名接口 | 熔断 |
| `src/leaf/client.py` `_Breakers` | 实例方法转 Redis(调用点零改) | 熔断 |
| `src/config/settings.py` | `RedisSettings` | 配置 |
| `src/database/models.py` + 迁移 | `LeafRegistration.concurrency_limit` | 配置 |
| `pyproject.toml` | `redis>=5.0` | 依赖 |

---

## 7. 风险与回退

| 风险 | 缓解 |
|---|---|
| 缓存与 PG 不一致(通知丢) | TTL 兜底 + Job 绑 `workflow_snapshot`(执行中不受影响) |
| Redis 挂致全回源 PG 压力升 | L1 仍挡一层;`REDIS_ENABLED=false` 一键回退现状 |
| Pub/Sub 订阅 task 挂 | 周期重连 + L1 TTL 自愈;监控订阅存活 |
| 限流 Lua 阻塞 Redis | 单实例下 Lua 短脚本原子,影响可控 |
| 熔断/限流 Redis 挂 | 降级退进程内(现状行为),功能不丢 |
| 误以为 Redis 接管 Job 租约 | §0.1/§3.4 明确:Job 租约留 PG,Redis 不碰 |

---

## 8. 验证计划

1. **缓存命中**:压测打 L1/L2/PG 命中比,L1 挡多数;
2. **主动失效**:改 prompt 比例 → 各 Worker ≤5s(L1 TTL)读到新值;
3. **快照隔离**:已 queued Job 重跑仍读旧快照(靠 `workflow_snapshot`,非 active);
4. **降级**:`docker stop redis` → Worker 不报错,Job 继续跑,记降级;
5. **限流**:8 Worker 并发打限流叶子,全局并发 ≤ limit;
6. **跨机熔断**:一 Worker 失败达阈值 → 其余 Worker 立即 fail-fast;
7. **回归**:现有 28 个测试全绿(尤其 `test_job_heartbeat`/`test_fenced_node_completion` —— 确认 Redis 改动未触碰到 Job 租约/Fencing)。

---

## 附录 A:与用户架构决策逐条映射

| 用户原文 | 本设计落点 |
|---|---|
| Redis 非更快,是配置共享+主动失效 | §0.2 定位;L1 已存在(template_cache/config_cache),速度非目标 |
| PG 配置事实源 | §0.1/§2.5 PG 为源,Redis 仅缓存 |
| L1→Redis→PG→回填 | §2.4 读取流程 |
| PG 提交→删 Redis→Pub/Sub→清本地 | §2.5 |
| TTL 兜底(Pub/Sub 不保证离线收到) | §2.6 + Job 绑 `workflow_snapshot` |
| 先不上 MQ 5 条 | §0.3 |
| Workflow 版本内容长 TTL,active 短 TTL | §2.3 key 表 |
| Prompt 缓存候选不缓存单 Job 路由 | §2.4 本地分桶 |
| Leaf 拆静态/动态,enabled 实时 | §2.3/§2.7 |
| 全局限流 Lua+带租约令牌 | §3 |
| 跨 Worker 熔断 Lua+单探针 | §4 |
| 单实例+降级直查 PG | §2.7/§3.5/§4.5 |
| Job 租约继续放 PG(与状态事务一致) | §0.1 核实 + §3.4 区分两租约 |
