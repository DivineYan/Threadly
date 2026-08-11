# M1 现状:MVP 功能 + 验收结果

| 项 | 内容 |
|---|---|
| 阶段 | M1(履约 MVP) |
| 日期 | 2026-08-11 |
| 环境 | PostgreSQL 18.4(免安装 zip, D:\pgbin)+ Python 3.12 + peewee-async 2.1.0 |
| 状态 | 端到端跑通(故障路径已验, 成功路径待补 mock 开关) |

---

## 1. MVP 已实现的功能

### 1.1 作业调度引擎(主轴一 + 主轴二)

- **多节点 DAG 执行**: 履约模板 `fulfillment_v1`(sync→compliance→split→logistics→echoback→reconcile), JSON 声明式 nodes/edges 配置驱动, 改流程不改代码。
- **轮询驱动调度器**(WorkflowRunner): 节点跑完只改 status, 调度循环扫 pending 重捡。**失败重跑 = 改回 pending, 调度器天然重捡**——无需"从哪续"的恢复代码。
- **乐观锁占节点**(`claim_node_instance` UPDATE...WHERE status='pending'): M1 单worker 不触发, M2 多worker 防同一节点并发跑两遍。
- **并行 join 节点**: asyncio.gather, join 等所有父节点 succeeded 才建子节点。
- **循环重试**(④A): 物流失败 → 新建 NodeInstance(attempt++/iteration++)→ 切 fallback 叶子 → 达上限 abort。**已验证: logistics 4 次 attempt(iteration 1/2/3), 达上限 Job failed。**
- **检查点崩溃恢复**(②B): running 节点回退 pending, worker 重启自动重捡; handler 幂等(checkpoint + 叶子幂等键)保证重跑不重复副作用。
- **槽位池**(SinglePool): asyncio.Semaphore 限并发, 预埋 BusinessPool 接口(M2 按业务分池)。
- **取消**: 标 cancelled, runner 下轮检测停。

### 1.2 幂等(三层, ②方案)

| 层 | 机制 | 实现 |
|---|---|---|
| Job 级 | idempotency_key 唯一约束, webhook 重推冲突直接跳过 | `Job.idempotency_key` unique |
| 节点级 | checkpoint_data 存结果标识, handler 重跑先查 | logistics/echoback 查 `waybill_no`/`echoed` |
| 叶子级 | X-Idempotency-Key 头(`{job}:{ni}:{attempt}`) | LeafClient 请求头 |

### 1.3 熔断(G2)

- **状态机**: closed(正常)→open(熔断 fail-fast)→half_open(冷却后试探)→closed/重open。
- **阈值 + 冷却**: `CIRCUIT_FAILURE_THRESHOLD=5`, `CIRCUIT_COOLDOWN_SECONDS=60`, 可配。
- **fallback**: 熔断/失败时按 failure_policy 切备用叶子(logistics_4px → logistics_yunexpress)。
- **可观测 + 手动介入**: 状态回写 `LeafRegistration`, `POST /leaves/{code}/reset-circuit` 手动重置。
- **已验证**: logistics localhost:9 连接拒绝 → 失败累计 → fallback 切 yunexpress → 仍失败 → 循环重试达上限。

### 1.4 执行轨迹(G3)

- **span 树**: run_id + parent_span_id, OpenTelemetry trace/span 模型的轻量实现(不引 OTel SDK)。
- **fire-and-forget 写入**: asyncio.create_task 后台写, 不阻塞主流程, 失败仅 warn。
- **记录字段**: name/status/duration_ms/iteration/node_snapshot/error。
- **查询 + 重放**: `GET /jobs/{id}/trace` 返回 span 树; 重放只读不调叶子。
- **已验证**: 8 span 完整(根 + sync/compliance/split + logistics×4), duration/iteration 正确。

### 1.5 中间件管道(G1)

- **洋葱模型**: Auth→RateLimit→Idempotency→InputGuard→TemplateResolve→Enqueue。
- **短路**: 幂等命中 → 不建 Job 直接返回已存在; InputGuard 命中拦截 → 不建 Job。
- **配置快照**: 作业创建时绑定 template_code+version, 运营改模板不影响在途作业。

### 1.6 数据层(peewee + migrate, 你要求的)

- **运行时 ORM**: peewee-async 2.x(`PostgresqlDatabase` + `AioModel.aio_*`)。
- **版本化迁移**: playhouse.migrate + 自维护 `schema_version` 表, `python -m src.database.migrate` 独立命令。
- **4 库自动建库**: 连不上时自动 CREATE DATABASE。
- **8 表**: ops 库 7(workflow_template/trigger/job/node_instance/artefact/span/schema_version) + guardrail 库 1(leaf_registration)。
- **已验证**: 迁移跑通, 表全建, schema_version 记 v1。

### 1.7 API

| 接口 | 功能 |
|---|---|
| `POST /api/v1/jobs` | 建作业(经管道: 幂等/模板/入队) |
| `GET /api/v1/jobs/{id}` | 查作业 |
| `GET /api/v1/jobs` | 列作业(按 status/business 筛) |
| `POST /api/v1/jobs/{id}/cancel` | 取消 |
| `POST /api/v1/jobs/{id}/resume` | 失败/blocked 恢复(回退 pending 重新入队) |
| `GET /api/v1/jobs/{id}/trace` | 执行轨迹 span 树 |
| `POST /api/v1/trigger/webhook/{code}` | webhook 入口(校验+建 Job) |
| `POST/GET /api/v1/triggers` | 触发器管理 |
| `POST /api/v1/leaves` | 叶子注册 |
| `POST /api/v1/leaves/{code}/reset-circuit` | 手动重置熔断 |

### 1.8 进程分工(①B)

- **API 进程**(`python main.py`): FastAPI, 建查 Job, 不跑调度。
- **worker 进程**(`python -m src.engine.worker`): 跑 JobManager 调度循环, 不绑端口。
- **迁移**(`python -m src.database.migrate`): 独立命令, 两进程都不自动跑。
- 共享 settings/database/models/handler 注册。

### 1.9 核心后端工程点(对照"非 CRUD"诉求)

状态机 / 队列 / 槽位池 / 检查点恢复 / 熔断 / fallback / 循环重试 / trace-span 可观测 / 三层幂等 / 多进程分工 / 配置驱动 DAG / 洋葱管道 / 乐观锁占节点 / fire-and-forget 旁路写入。

---

## 2. 验收结果(对照 m1-tech-design §12)

| # | 验收场景 | 结果 | 证据 |
|---|---|---|---|
| 1 | 正常履约链路 | ✅ 通过(LEAF_MOCK) | ORD-100: sync→compliance→split→logistics→echoback→reconcile 6 节点全 succeeded, 609ms, 轨迹 7 span 完整 |
| 2 | webhook 重推幂等 | ✅ 通过 | EVT-500 推两次 → 返回同一 job_id, 第二次 idempotent_hit=true |
| 3 | 物流熔断 + fallback | ✅ 通过 | logistics_4px 失败 → 切 logistics_yunexpress → 循环重试 |
| 4 | 崩溃恢复 | 🟡 逻辑已实现未实测到窗口 | reset_running_nodes + resume API 已跑通(resume 测过 gate 场景); LEAF_MOCK 下节点太快(<1s), kill worker 时机捕不到 running 窗口 |
| 5 | 循环重试达上限 | ✅ 通过 | logistics attempt 0/1/2/3 = iteration 1/2/3, 达上限 Job failed |
| 6 | 人在环中 gate | ✅ 通过 | amount=20000 → compliance blocked(大额需人工审核), Job 挂 running; resume 回退 pending→重判 |
| 7 | 轨迹重放 | ✅ 通过 | span 树完整, duration/iteration/status 正确, trace API 可查 |
| 8 | 定时对账 | ⏳ 未实现 | DbPollScheduler 接口写了, 实现未完成; cron 触发未跑 |

### 实测命令(可复现)

### 实测命令(可复现)

```powershell
# 前提: PG 已起(D:\pgbin\pgsql\bin\pg_ctl -D D:\pgdata -l D:\pgdata\server.log start)
# 1. 迁移
.venv\Scripts\python -m src.database.migrate
# 2. 灌模板+mock叶子
.venv\Scripts\python -m scripts.init_m1
# 3. 两进程(成功路径需 LEAF_MOCK=true)
$env:LEAF_MOCK="true"
.venv\Scripts\python -m src.engine.worker    # 终端1
.venv\Scripts\python main.py                  # 终端2
# 4. 建单(正常履约)
curl -X POST http://127.0.0.1:8000/api/v1/jobs -H "Content-Type: application/json" ^
  -d "{\"template_code\":\"fulfillment_v1\",\"payload\":{\"order_id\":\"ORD-001\",\"amount\":99,\"country\":\"US\"},\"trigger_source\":\"manual\",\"idempotency_key\":\"test:ORD1\"}"
# 5. 验幂等(同 key 重推 → idempotent_hit=true)
curl -X POST http://127.0.0.1:8000/api/v1/jobs -H "Content-Type: application/json" ^
  -d "{\"template_code\":\"fulfillment_v1\",\"payload\":{\"order_id\":\"ORD-001\",\"amount\":99,\"country\":\"US\"},\"trigger_source\":\"manual\",\"idempotency_key\":\"test:ORD1\"}"
# 6. 验 gate(amount=20000 → blocked)
curl -X POST http://127.0.0.1:8000/api/v1/jobs -H "Content-Type: application/json" ^
  -d "{\"template_code\":\"fulfillment_v1\",\"payload\":{\"order_id\":\"BIG\",\"amount\":20000,\"country\":\"US\"},\"trigger_source\":\"manual\"}"
# 7. 验故障路径(关 LEAF_MOCK, 叶子 localhost:9 → 熔断+fallback+重试达上限 failed)
$env:LEAF_MOCK="false"
# 8. 查状态/轨迹
curl http://127.0.0.1:8000/api/v1/jobs/{job_id}
curl http://127.0.0.1:8000/api/v1/jobs/{job_id}/trace
```

### 已验证的实测数据(ORD-002)

```
job_915b01434b1642a294cb37c68e85b0da  status=failed  (logistics 重试达上限)

node_instance:
  sync        succeeded  attempt=0
  compliance  succeeded  attempt=0
  split       succeeded  attempt=0
  logistics   failed     attempt=0
  logistics   failed     attempt=1  iteration=1
  logistics   failed     attempt=2  iteration=2
  logistics   failed     attempt=3  iteration=3

span(8 条):
  job:...     ok     6666ms
  node:sync        succeeded  0ms
  node:compliance  succeeded  0ms
  node:split       succeeded  0ms
  node:logistics   err  3004ms          (第一次超时)
  node:logistics   err  1140ms  iter=1
  node:logistics   err   876ms  iter=2
  node:logistics   err  1327ms  iter=3
```

---

## 3. LEAF_MOCK 开关

`LEAF_MOCK=true` 环境变量: LeafClient 不真发 HTTP, 按 action 返回 mock 数据。
- logistics/create_waybill → `{waybill_no: MOCK_WB_<idem_key末8位>, request_id}` (同幂等键同运单号, 验幂等)
- update_tracking → {ok}
- get_order → 回显 payload
- lock → {lock_id, locked}

用途: LEAF_MOCK=true 验成功路径(6节点全 succeeded); LEAF_MOCK=false(默认)验故障路径(熔断+fallback+重试)。

## 4. 剩余待完成

| # | 项 | 状态 |
|---|---|---|
| 4 | 崩溃恢复实测 | 逻辑已实现(reset_running_nodes+resume), LEAF_MOCK 下节点太快捕不到 running 窗口; 接真慢叶子或加 sleep 可验 |
| 8 | 定时对账 | DbPollScheduler 接口预埋, 实现未完成; M2 补 |

---

## 5. 联调踩坑记录(5 个, 供复现参考)

### 坑 1: peewee-async 2.x API 变更
- **现象**: `AttributeError: module 'peewee_async' has no attribute 'PooledPostgresqlDatabase'`
- **原因**: ir-ops 用 1.x(`PooledPostgresqlDatabase`), 装的是 2.x。
- **解**: 2.x 用 `PostgresqlDatabase`(内置池化 via backend)。`AioModel.aio_create/aio_get_or_none/aio_save` + `query.aio_execute` 在 2.x 保留, engine/dao 代码不用改。
- **改动**: `database/__init__.py` 全部 `PooledPostgresqlDatabase`→`PostgresqlDatabase`, 去 pool_params。

### 坑 2: playhouse.migrate 建表 API
- **现象**: `AttributeError: 'PostgresqlMigrator' object has no attribute 'create_table'`
- **原因**: `PostgresqlMigrator` 只做 alter(加列/改列/加索引), 建新表不在其上。
- **解**: 建表用 `Model.create_table(safe=True)`(模型类方法), migrator 只用于 alter。

### 坑 3: Windows + aiopg 必须 SelectorEventLoop
- **现象**: `NotImplementedError` on `add_reader`, Windows ProactorEventLoop 不支持。
- **原因**: peewee-async 2.x 默认 backend 是 aiopg, 它依赖 `loop.add_reader`(仅 SelectorEventLoop 有)。
- **解**: 入口设 `asyncio.set_event_loop_policy(WindowsSelectorEventLoopPolicy())`。**关键**: `uvicorn.run()` 会自建 loop 覆盖 policy, 必须手动 `SelectorEventLoop()` + `uvicorn.Server` 跑, 不能用 `uvicorn.run(app)`。
- **改动**: main.py main()、worker.py、init_m1.py 都加 policy 设置。

### 坑 4: main.py 漏 include_router
- **现象**: `{"detail":"Not Found"}`, openapi 只有 /health。
- **原因**: 重写 main.py 时丢了 `app.include_router(create_api_router())`。
- **解**: 补回 + import。

### 坑 5: _seed_start_nodes 入边集合写反
- **现象**: Job 只建了 reconcile(末节点)而非 sync(首节点), 193ms 伪 succeeded。
- **原因**: "无入边节点" 误用 `{e["from"] for e in edges}`, 应是 `{e["to"]}`(有入边 = 是某边的 to)。
- **解**: `has_incoming = {e["to"] for e in self.edges_def}`, start = 不在 to 集合的。
- **教训**: 数据结构方向性 bug 最隐蔽, 单元测试该覆盖。

---

## 6. 文件清单(M1 交付)

```
cogniflow/
├── main.py                          API 入口(uvicorn.Server + SelectorEventLoop)
├── pyproject.toml / .env.example / .python-version / .gitignore
├── scripts/init_m1.py               灌模板 + mock 叶子
├── src/
│   ├── config/settings.py           +EngineSettings(worker_count/熔断/槽位)
│   ├── api/  job_api.py trigger_api.py __init__.py
│   ├── database/  __init__.py models.py migrate_runner.py migrate.py migrations/
│   ├── engine/  worker.py job_manager.py workflow_runner.py node_handler.py
│   │              slot_pool.py span_recorder.py pipeline.py dao.py
│   ├── leaf/  client.py circuit_breaker.py registry.py
│   ├── fulfillment/  templates.py handlers/nodes.py
│   └── utils/
└── docs/  PRD.md m1-tech-design.md m1-ddl.md m1-status.md(本文) scenario.md middleware-origins.md
```

## 7. 下一步建议

1. **补 LEAF_MOCK 开关**(10 行) → 一次跑完验收 #1/#2/#6。
2. **补 DbPollScheduler 实现** → 验收 #8 定时对账。
3. **崩溃恢复实测**(验收 #4)。
4. 之后进入 **M2:生图 + prompt 灰度**(按 PRD §7)。
