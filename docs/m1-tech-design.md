# M1 技术设计:履约 MVP + 引擎骨架

| 项 | 内容 |
|---|---|
| 阶段 | M1(履约 MVP) |
| 依据 | PRD §7 M1 + §9 已定决策 |
| 范围 | 履约 DAG 跑通 + 通用引擎骨架(作业/工作流/触发/轨迹/artefact/熔断/管道/权限/配置热加载) |
| 数据层选型 | peewee-async(运行时 ORM,沿用 ir-ops)+ playhouse.migrate(版本化迁移)+ schema_version 表 |

---

## 1. M1 范围

### 1.1 做(对齐 PRD §7 M1)

- **业务一履约**(F1.1-F1.11):平台 webhook 接入(1 平台真实对接,Shopify 优先)→ 合规风控 → 拆单 → 物流(1 物流商真实对接)→ 回传 → 对账。
- **通用骨架**(F0):作业/工作流引擎(F0.1)、槽位单池起步(F0.2 占位分池接口)、触发器(F0.3 webhook + 调度接口占位)、轨迹(F0.4)、artefact(F0.5)、节点注册(F0.6)、ABAC 权限(F0.9,复用 ir-ops SysPolicy)、配置热加载(F0.10)。
- **叶子治理+熔断**:G2 基础版(物流商熔断)。
- **轨迹**:G3 基础版(span 树 + 重放)。
- **中间件管道**:G1 基础版(执行链)。

### 1.2 不做(留 M2/M3)

- 生图/分析业务(全留 M2/M3)。
- prompt 灰度(G4,M2)。
- 数据快照 lineage(G6,M3)。
- 打标规则引擎(G5 履约打标留到 M1 末或 M3,基础字段先留)。
- **APScheduler 真接入**:M1 用调度接口最小实现,不引 APScheduler(§9 决策 1)。
- 多 worker / 分布式锁:M1 单进程,M2 起按需。

### 1.3 M1 完成标志(对齐 PRD)

履约 DAG 跑通:webhook 幂等建单 → 合规风控 → 拆单 → 物流下单(含熔断)→ 回传 → 对账;崩了可从检查点续;叶子挂了熔断隔离不拖垮;全程 span 轨迹可查可重放。

---

## 2. 数据层设计(peewee-async + playhouse.migrate)

### 2.1 选型理由(决策)

- **运行时 ORM:peewee-async**(沿用 ir-ops)。理由:ir-ops 全栈异步 CRUD + 连接池基于它;模型风格可直接复用;`AioModel` + `DatabaseProxy` 多库代理已验证。
- **迁移:playhouse.migrate + 自维护 schema_version 表**。理由:peewee 生态无 alembic 级自动迁移;`playhouse.migrate` 是 peewee 原生、和模型同栈;通过版本表实现"已应用版本追踪",弥补其不带版本管理的短板。
- **不用 alembic**:它是 sqlalchemy 生态,与 peewee 模型不兼容,混用拧巴。
- **不用 ir-ops 的自动建表(create_tables safe=True)** 作为迁移手段:它无版本、无回滚、生产改表不安全,仅 M1 开发期可作"零迁移兜底",正式走迁移脚本。

### 2.2 数据库划分(沿用 ir-ops 多库 + 新增 ops 库)

| 库 | 存什么 | 来源 |
|---|---|---|
| `agent` → 改名 `ops` | 作业、工作流实例、节点、artefact、轨迹(span)、触发器 | 新(M1 核心) |
| `auth` | 用户、角色、权限策略(SysPolicy)、token | 沿用 ir-ops |
| `guardrail` | 合规规则、敏感词、节点配置(叶子注册) | 沿用 + 扩 |
| `logs` | 访问日志、操作审计 | 沿用 |

> ir-ops 原 `agent` 库的售后表(SessionState/WorkorderTaggingRule/PDFlowLog 等)**不直接搬**——M1 重新设计 ops 库表,但 `PDFlowLog` 字段结构作 span 表的设计参照。

### 2.3 M1 核心表(ops 库)

所有模型用 `peewee_async.AioModel` + `DatabaseProxy(ops_database_proxy)`。

**Job(作业)**:
```
Job:
  id (uuid, pk)
  run_id (varchar, unique)          # = id 或独立 trace_id,复用 ir-ops generate_trace_id
  business (varchar)                 # fulfillment / image / analysis (M1 只 fulfillment)
  template_code (varchar)            # 工作流模板编码
  status (varchar, index)            # queued/running/succeeded/failed/cancelled/timeout
  priority (int, default=100)
  trigger_source (varchar)           # manual/webhook/cron
  trigger_ref (varchar null)         # event_id(幂等键来源)
  idempotency_key (varchar, unique, null)  # webhook 幂等(F1.2)
  current_node_id (varchar null)     # 检查点:当前执行到的节点实例 id
  input_artefact_ref (varchar null)  # 初始输入 artefact 引用
  started_at, finished_at (ts null)
  error (text null)
  extra (json null)
  created_at, updated_at (ts)
```

**WorkflowTemplate(工作流模板,配置面)**:
```
WorkflowTemplate:
  code (varchar, pk)                 # 如 fulfillment_v1
  business (varchar)
  version (int)
  nodes (json)                       # 节点定义列表(见下)
  edges (json)                       # 边:顺序/并行/条件/循环
  is_active (bool)
  created_by, created_at, updated_at
```
节点定义(json 内):
```
{ node_id, kind, leaf_config, retry, timeout, failure_policy, gate? }
```

**NodeInstance(节点执行实例,运行时面)**:
```
NodeInstance:
  id (varchar, pk)
  job_id (varchar, index)
  node_id (varchar)                  # 模板内节点 id
  kind (varchar)                     # sync/compliance/split/logistics/echoback/reconcile
  status (varchar)                   # pending/running/succeeded/failed/skipped/blocked
  attempt (int)                      # 当前重试次数
  parent_node_id (varchar null)      # DAG 父节点(并行/join 用)
  in_artefact_refs (json null)       # 输入 artefact 引用
  out_artefact_ref (varchar null)    # 输出 artefact 引用
  leaf_ref (varchar null)            # 调用的叶子配置引用
  started_at, finished_at (ts null)
  error (text null)
  checkpoint_data (json null)        # 检查点恢复用的中间态
```

**Artefact(artefact store)**:
```
Artefact:
  ref (varchar, pk)                  # 如 art_<uuid>
  job_id (varchar, index)
  node_id (varchar)
  kind (varchar)                     # order_snapshot/image_url/analysis_result/...
  storage (varchar)                  # inline/db_url/blob_url
  payload (json null)                # 小体业内联
  url (varchar null)                 # 大体量外部引用(CDN/对象存储)
  created_at (ts)
```

**Span(轨迹,F1.9 / G3)**:
```
Span:
  id (varchar, pk)
  run_id (varchar, index)            # = Job.run_id
  parent_span_id (varchar null)      # 树形
  node_instance_id (varchar null)    # 关联节点
  kind (varchar)                     # middleware/leaf/guard/wait
  name (varchar)                     # input_guard / logistics_call / ...
  status (varchar)                   # ok/err/blocked/timeout
  started_at, finished_at (ts)
  duration_ms (int null)
  node_snapshot (json null)          # 关键状态快照(参照 PDFlowLog)
  iteration (int null)               # 循环轮次(参照 PDFlowLog.iteration)
  error (text null)
```

**Trigger(触发器,M1 webhook + 调度占位)**:
```
Trigger:
  id (varchar, pk)
  type (varchar)                     # webhook/cron/manual
  template_code (varchar)            # 绑定工作流模板
  config (json)                      # webhook: 路径/签名校验; cron: 表达式(占位)
  is_active (bool)
  created_at, updated_at
```

**SchemaVersion(迁移版本追踪,自维护)**:
```
SchemaVersion:
  version (int, pk)
  name (varchar)                     # 迁移描述
  applied_at (ts)
```

> Auth 库:`SysRole`/`SysPolicy`/`SysUserAttribute`/`AuthToken` 沿用 ir-ops,M1 起步可直接带 `DEV_AUTH_BYPASS` 跑通,权限 CRUD 后置。
> Guardrail 库 M1 复用 `ModelConfig`(叶子服务配置挂这)+ 新增 `LeafRegistration`(见 §6)。

### 2.4 迁移机制设计

**目录结构**:`src/database/migrations/ops/v001_initial.py`, `v002_add_index.py`, ... 每个文件定义:
```python
def migrate(migrator, db):
    migrator.create_table("job", fields=[...])
    migrator.add_index(...)
```
**执行器**:`src/database/migrate_runner.py`:
- 连接目标库 → 查 `SchemaVersion` 表当前 max(version)。
- 按版本号顺序运行未应用的 `vXXX_*.py`,每个成功后 insert `SchemaVersion`。
- 包在事务里(单库),失败回滚该版本。
- **playhouse migrate 是同步的**:用 `PooledPostgresqlDatabase` 的 `allow_sync()` 上下文运行迁移(开发/部署期,不在请求路径)。

**与 ir-ops 自动建表的关系**:M1 开发期保留 ir-ops 的 `_safe_create` 作为"零迁移兜底"(建新表快),但**表结构变更一律走迁移脚本**,不再靠 `create_tables(safe=True)` 蒙混。生产部署只跑 `migrate_runner`,不跑 `create_tables`。

### 2.5 配置热加载(F0.10)

- 配置类(WorkflowTemplate/Trigger/LeafRegistration)读走 `lru_cache` + TTL(30s)或手动 invalidate 接口。
- **一次作业内绑定配置快照**:Job 创建时把 `template_code` + 版本号写入 Job 记录,整个 run 用同一份模板,运营中途改模板不影响在途作业(§并发的配置一致性)。

---

## 3. 作业/工作流引擎

### 3.1 作业状态机(F0.1)

```
queued → running → (streaming, M2生图用) → succeeded
                 ↘ failed / cancelled / timeout
```
- 状态切换全部 DB 落盘(`Job.status` + `updated_at`)。
- 恢复语义:服务重启后扫描 `status=running` 但无心跳的 Job → 标 `failed`(需人工触发 resume)或自动从 `current_node_id` 续(M1 选"标 failed + 告警 + 手动 resume",自动续留 M2 更稳后再上)。

### 3.2 队列 + 槽位池(F0.1 / F0.2)

- **队列**:DB 状态表轮询(待 M2 多 worker 再上 MQ)。一个后台 asyncio 任务定期拉 `status=queued` 按 priority 排序。
- **槽位池**:全局 `asyncio.Semaphore(N)`,M1 单池;`F0.2` 分池接口预留(`SlotPool` 抽象,实现 `SinglePool` / `BusinessPool`),M2 切。
- 背压:槽满时 queued 堆积,告警阈值监控。

### 3.3 工作流 DAG 调度器(F0.1 主轴二)

- 加载 `WorkflowTemplate` → 解析 nodes/edges → 从 `Job.current_node_id` 或起始节点开始。
- **节点执行协议**:
  1. 创建 `NodeInstance(status=running)`,写 Span。
  2. 读 `in_artefact_refs` → 拿 artefact。
  3. 调用节点 handler(见 §4)→ 产 `out_artefact_ref`。
  4. 成功:NodeInstance `succeeded` + Span ok → 推进到 edges 定义的下一节点(可能并行/join)。
  5. 失败:按 `failure_policy`(retry/fallback/abort/skip)处理。
- **并行 join**:多个 NodeInstance 并行 `asyncio.gather`,join 节点等所有父节点 succeeded。
- **循环**:edges 支持条件回边(物流失败换承运商 → 回 logistics 节点,`attempt+1`,达上限 abort + 告警)。`Span.iteration` 记轮次。
- **检查点**:每 NodeInstance 完成即 `Job.current_node_id` 更新 + 持久化 + in/out artefact ref 落库。崩了从 `current_node_id` 续(节点 handler 要幂等,见 §4)。

### 3.4 取消与超时(F0.1)

- 取消:API 标 `Job.status=cancelled` → 运行中的 NodeInstance 检测到标志位 → 中止叶子调用 → 清理 → 保留已完成 NodeInstance/Artefact。
- 超时:节点级 `timeout`(`asyncio.wait_for`),触发走 failure_policy。

---

## 4. 履约 DAG 节点 handler(M1 业务实现)

每个节点 kind 一个 handler 类,统一接口:
```python
class NodeHandler:
    async def run(self, ctx: NodeContext) -> NodeResult: ...
    # NodeContext: job, node_instance, in_artefacts, leaf_config, attempt
    # NodeResult: status, out_artefact, checkpoint_data, error
```

M1 履约 handler:

| kind | 干什么 | 叶子 | 幂等要点 |
|---|---|---|---|
| `sync` | 拉平台订单详情,产出订单快照 artefact | 平台 API | 平台 orderId 去重 |
| `compliance` | ABAC 规则风控:目的国/类目/金额 → 补税/拦截/放行/进 gate | 内部(无叶子) | 纯函数,天然幂等 |
| `split` | 多仓查库存 + 拆单,产子单 artefact 列表 | 库存 API | 库存锁定幂等(锁 token) |
| `logistics` | 调物流商下单运单,产追踪号 artefact | 物流商 API | 关键:运单号幂等(同请求 ref 不重复下单) |
| `echoback` | 回传追踪号到平台 | 平台 API | 回传幂等(平台幂等键) |
| `reconcile` | 定时对账:订单 vs 物流/平台状态 | 平台/物流 API | 对账快照版本 |

- **循环**:logistics 失败 → failure_policy 切备用物流商(叶子里配置备用)`attempt+1`,回 logistics,上限 3 → abort 告警。
- **人在环中 gate(F1.8)**:compliance 命中"进 gate" → `NodeInstance.status=blocked` + `Job` 挂起 → 人工 approve API → 续跑;reject → 走 abort 分支。

### 4.1 叶子调用幂等总表(M1 履约核心,F1.2)

| 节点 | 幂等键 | 实现 |
|---|---|---|
| 整作业 | `idempotency_key = trigger_ref`(webhook event_id) | Job 表 unique 约束,重复建抛冲突直接跳过 |
| sync | 平台 orderId | NodeInstance.checkpoint_data 记已同步 |
| logistics | 请求 ref(订单+日期 hash) | 物流商 API 侧幂等 + 本地校验已出运单 |
| echoback | 平台幂等头 | 平台 API 支持 |

---

## 5. 触发器(M1:webhook + 调度占位)

### 5.1 webhook(F1.1 / F1.2)

- `/api/v1/trigger/webhook/{trigger_code}` → 查 `Trigger` 配置 → 校验签名(Shopify HMAC)→ 提取 payload → 建 Job。
- **幂等**:webhook 重推同 event_id → `Job.idempotency_key` 冲突 → 返回已存在 Job,不重复建(F1.2)。
- webhook event 类型 → `template_code` 映射(订单创建 → `fulfillment_v1`,退款 → `refund_v1` 占位)。

### 5.2 调度接口占位(§9 决策 1)

```python
class TriggerScheduler(ABC):
    async def register(self, trigger: Trigger) -> None: ...
    async def unregister(self, trigger_code: str) -> None: ...
    async def list_active(self) -> list[Trigger]: ...
```
- M1 实现:`DbPollScheduler`(最小轮询实现,满足分钟级对账)。接口语义向 APScheduler 对齐。
- M2/M3:换 `ApsSchedulerAdapter`,上层(Trigger 管理 API)无感。
- **M1 不引 APScheduler**:对账 cron 精度分钟级,轮询够用。

### 5.3 手动触发(F0.3)

运营 API:`POST /api/v1/jobs {template_code, payload}` → 直接建 Job 入队。

---

## 6. 叶子治理 + 熔断(G2 基础版)

### 6.1 叶子注册(F0.6)

Guardrail 库新增 `LeafRegistration`:
```
LeafRegistration:
  code (varchar, pk)                 # shopify_api / logistics_4px / ...
  kind (varchar)                     # platform/logistics/imagegen/llm
  base_url (varchar)
  auth_config (json)                 # 密钥/签名配置
  enabled (bool)
  circuit_state (varchar)            # closed/open/half_open
  circuit_opened_at (ts null)
  failure_count (int, default=0)
  timeout_ms (int)
  retry (int)
  meta (json)
```
> 复用 ir-ops `ModelConfig` 的"模型/服务配置"思路,扩出熔断状态字段。

### 6.2 熔断状态机(G2)

- 每次叶子调用失败(超时/5xx/连不上)→ `failure_count++`。
- `failure_count >= threshold(默认5)` → `circuit_state=open` + `circuit_opened_at=now` → 后续调用直接 fail-fast(不实际请求)→ 工作流 failure_policy 降级(换备用物流商 / 排队 / 告警)。
- 冷却 `cooldown_s(默认60)` 后 → `half_open` → 放 1 个试探请求:成功 → `closed` + failure_count=0;失败 → `open`。
- 单进程内存版即可(M1);多 worker 状态共享留 M2(放 DB 或 Redis)。
- **不在请求路径做状态机加锁**:M1 单进程无竞态;M2 多 worker 再处理。

### 6.3 叶子调用客户端

- `LeafClient.call(leaf_code, action, payload)`:查 LeafRegistration → 检查 circuit_state → httpx 异步调用 + timeout + retry → 记 Span(leaf call)→ 返回结果。
- httpx 客户端复用 ir-ops `pd_service` 的 `httpx.AsyncClient` 模式。

---

## 7. 执行轨迹(G3 基础版)

### 7.1 写入

- 作业根 Span 在 Job 创建时开,完成时关。
- 每中间件、每 NodeInstance、每叶子调用各开一个 Span(parent 链)。
- `Span` 表落库(非阻塞:写 span 用 `asyncio.create_task` 后台 fire-and-forget,失败仅 warn 不影响主流程 —— §"旁路解耦"数据层落地)。
- `node_snapshot` 存关键状态(用了哪个物流商、返回什么追踪号);`iteration` 存循环轮次。

### 7.2 查询与重放(F1.9 / §重放)

- `GET /api/v1/jobs/{job_id}/trace` → 按 `run_id` 拉 Span 树,按 `parent_span_id` 组装,返回前端渲染。
- **重放**:读 Job + NodeInstance + Span + Artefact → 重建执行路径视图,**不调叶子**(只展示历史发生了什么)。M1 重放只读模式;真"按历史重跑"留 M2。

---

## 8. artefact store(F0.5)

- 小体量(订单快照 JSON):`storage=inline`,`payload` 字段存。
- 大体量(将来图片/分析结果):`storage=blob_url`,`url` 指对象存储;M1 不接对象存储,只留接口。
- 读写:`ArtefactStore.get(ref)` / `put(job_id, node_id, kind, payload|url)`。
- 节点间交接只传 `ref`(持久化在 Artefact 表),崩溃不丢;重放可读。

---

## 9. 中间件管道(G1 基础版)

### 9.1 管道(作业创建请求链路)

```
Incoming(webhook/manual) 
  → Auth(复用 ir-ops verify_token / DEV_AUTH_BYPASS)
  → RateLimit(复用 RateLimitSettings)
  → IdempotencyCheck(查 idempotency_key,重复直接返回)
  → InputGuard(合规/输入校验)
  → TemplateResolve(查 WorkflowTemplate 配置快照)
  → EnqueueJob(建 Job 入队)
```
作业完成后(异步):`OutputGuard(留位,M2生图用) → Tagging(留位) → Audit(写访问日志+审计)`。

### 9.2 实现

- 统一接口 `async def handle(ctx, next)`,洋葱模型。
- 管道顺序 M1 写死在组装代码(动态装配留 M2);接口预留。
- 短路:`IdempotencyCheck` 命中已存在 → 不调 next → 直接返回。

---

## 10. 与 ir-ops 代码复用映射

| Cogniflow M1 组件 | 复用 ir-ops | 改造/新增 |
|---|---|---|
| 多库代理 + 连接池 | `database/__init__.py` DatabaseManager | 加 ops 库;迁移从 create_tables 改 migrate_runner |
| 配置体系 | `config/settings.py` | 加叶子/cron/槽位配置项 |
| JWT 鉴权 | `auth_service.py`, `auth_api.py` | 原样 + DEV_AUTH_BYPASS |
| ABAC 权限 | `SysPolicy`, `PolicyService`, `permission_api.py` | 原样(角色/策略 CRUD) |
| httpx 客户端 | `pd_service.py` 的 AsyncClient 模式 | 泛化成 LeafClient |
| trace_id 生成 | `utils.generate_trace_id` | 原样 |
| 日志 | Loguru | 原样 |
| 限流配置 | `RateLimitSettings` | 原样(实现 M1 简版) |
| Guardrail 库 | `guardrail_database_proxy`, `ModelConfig` | 加 LeafRegistration |
| 访问日志 | `LogsBaseModel`, `VisitLog` | 原样结构 |
| 迁移 | 无(ir-ops 用 create_tables) | **新增** playhouse.migrate + schema_version |

---

## 11. M1 目录结构(基于 ir-ops 骨架扩展)

```
cogniflow/
├── main.py                         # FastAPI 入口(lifespan 初始化 DB+引擎)
├── pyproject.toml                  # 依赖:+ httpx(已有)、apscheduler(M2)
├── .env.example                    # +OPS_DATABASE_*、SLOT_POOL_SIZE 等
├── src/
│   ├── config/settings.py          # 扩:ops 库、叶子、cron、槽位配置
│   ├── api/
│   │   ├── fulfillment_api.py      # 履约作业管理(建/查/取消/重试/trace)
│   │   ├── trigger_api.py          # webhook 入口 + cron 手动触发
│   │   ├── job_api.py              # 通用作业 API
│   │   ├── auth_api.py             # 沿用
│   │   └── permission_api.py       # 沿用
│   ├── engine/
│   │   ├── pipeline.py             # 中间件管道(G1)
│   │   ├── job_manager.py          # 作业状态机 + 队列 + 槽位(F0.1/F0.2)
│   │   ├── workflow_runner.py      # DAG 调度器(主轴二)
│   │   ├── node_handler.py         # NodeHandler 基类 + 注册
│   │   ├── artefact_store.py       # F0.5
│   │   ├── span_recorder.py        # G3 轨迹写入
│   │   └── scheduler/
│   │       ├── base.py             # TriggerScheduler 接口
│   │       └── db_poll.py          # M1 最小实现
│   ├── leaf/
│   │   ├── client.py               # LeafClient(httpx + 熔断)
│   │   ├── circuit_breaker.py      # 熔断状态机(G2)
│   │   └── registry.py             # LeafRegistration 读写
│   ├── fulfillment/                # 业务一(M1)
│   │   ├── handlers/               # sync/compliance/split/logistics/echoback/reconcile
│   │   ├── templates.py            # fulfillment_v1 模板定义
│   │   └── idempotency.py          # 幂等键逻辑
│   ├── database/
│   │   ├── __init__.py             # DatabaseManager(加 ops 库)
│   │   ├── models.py               # ops/auth/guardrail/logs 模型
│   │   ├── migrate_runner.py       # 迁移执行器 + schema_version
│   │   └── migrations/
│   │       └── ops/
│   │           ├── v001_initial.py # Job/NodeInstance/Artefact/Span/Trigger/SchemaVersion
│   │           └── ...
│   ├── services/
│   │   ├── auth_service.py         # 沿用
│   │   ├── policy_service.py       # 沿用(ABAC)
│   │   └── trigger_service.py      # 触发器管理
│   └── utils/
│       └── trace.py                # generate_trace_id(沿用)
└── docker/
    ├── Dockerfile
    └── docker-compose.yml          # + postgres
```

---

## 12. M1 验收测试场景

1. **正常履约**:webhook 推单 → 幂等建 Job → sync→compliance→split→logistics→echoback→succeeded,trace 树完整。
2. **webhook 重推**:同 event_id 再推 → 返回已存在 Job,不重复建单不重复下单。
3. **物流熔断**:物流商 API 连续 5xx → 熔断 → 切备用物流商(或排队告警)→ 不阻塞其他 Job。
4. **崩溃恢复**:logistics 节点后服务重启 → Job 标 failed + 告警 → 手动 resume → 从 echoback 续(不重下运单)。
5. **循环重试**:logistics 失败换承运商重试 3 次达上限 → abort + 告警 + Span.iteration=3。
6. **人在环中**:大额单 compliance 进 gate → Job blocked → approve → 续跑。
7. **轨迹重放**:查 Job trace → span 树可读重放,不调叶子。
8. **定时对账**:cron(轮询实现)到点 → reconcile Job → 异常告警。

---

## 13. M1 → M2/M3 预埋的扩展点

- `SlotPool` 抽象(M2 业务分池)。
- `TriggerScheduler` 接口(M2/M3 换 APScheduler)。
- `WorkflowTemplate` 已是配置驱动(M2 生图/M3 分析只加模板 + handler,引擎不动)。
- `LeafRegistration.kind` 已含 imagegen/llm(M2/M3 接叶子不动治理层)。
- `NodeHandler` 注册机制(M2/M3 加生图/分析 handler)。
- `OutputGuard`/`Tagging` 中间件留位(M2 生图合规、M3 分析归因)。
- Span 表 `iteration`/`node_snapshot` 复用(M2 生图审核循环、M3 分析分片)。
- artefact `kind` 已泛化(M2 image_url / M3 analysis_result)。
- 迁移脚本序列(vXXX)现成(M2/M3 表结构演进直接加脚本)。
