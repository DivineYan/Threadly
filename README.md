# Cogniflow

> 跨境电商运营编排后台(Commerce Ops Backend)—— 管配置、管编排、管监控,不亲自执行叶子任务。

## 这是什么

Cogniflow 是一个**运营后台(ops backend)**,与 `ir-ops`(管 PD agent 的售后运营后台)同构。它**不亲自跑业务**——不亲自调平台发货 API、不亲自生成像素、不亲自跑 LLM。叶子执行归外部服务,运营后台只做三件事:

1. **配置**:运营在后台定义流程模板、规则、prompt 版本、灰度策略。
2. **编排**:按模板发起作业/工作流,调度叶子节点,管状态与恢复。
3. **监控**:记录执行轨迹、对结果打标、告警、审计、成本治理。

## 与 ir-ops 的关系(同构,非照抄)

ir-ops 是「售后 PD agent 的运营后台」——它也不跑 PD agent,只管 PD agent 的策略/日志/权限。
Cogniflow 把这套同构搬到跨境电商:不管具体叶子(履约 API / 生图服务 / 分析 LLM)是谁,只管它的**配置面 + 编排面 + 监控面**。

- **保留**:FastAPI + peewee-async 多库、JWT、ABAC 权限(`SysPolicy`)、Skill/Prompt/Hook 配置模型、Guardrail、`PDFlowLog` 执行日志、`ModelConfig`、`CronCreate`。
- **改造**:售后字段 → 电商维度;把「只存配置」的表接上「发起+编排+监控」的执行面。
- **新增**:作业/工作流引擎、数据快照 lineage、prompt 灰度路由、生图/分析节点治理。

## 三条业务线(都归运营后台管,执行靠叶子)

| 业务 | 叶子是谁 | 运营后台管什么 | 是否用 AI |
|---|---|---|---|
| **订单履约编排** | 平台 API / 物流商 API | 流程 DAG / 合规风控(ABAC) / 触发器 / 幂等 / 熔断 / 轨迹 | 否(纯后端) |
| **商品图/营销图生成** | 外部生图 API(即梦/SDXL) | 生图 DAG / prompt 版本+灰度 / 画质合规审核 / 并发限流 / 熔断 | 是(生成) |
| **运营数据分析管线** | 外部 LLM API | 批量分析 DAG / 分片并发推断 / 数据快照+lineage / 口径 prompt 灰度对比 | 是(推断) |

三块共用同一套三主轴 + 治理,各带出不同后端深度:
- 履约 → 幂等 / 熔断 / 检查点恢复
- 生图 → 并发限流 / 审核闭环 / 熔断
- 分析 → 批量 / 快照 / lineage / 灰度对比

## 三个技术主轴

| 主轴 | 做什么 | 借鉴 |
|---|---|---|
| **长跑作业引擎** | 队列 / 槽位 / 状态机 / 检查点恢复 / 流式 / 取消 / 超时配额 | Temporal / Celery / Ray |
| **多节点工作流 DAG** | 节点编排 / artefact 交接 / 并行 join / 循环 / 人在环中 gate | Airflow DAG / Temporal workflow |
| **事件驱动触发** | 手动 / 定时(cron) / webhook 三类触发源 | 调度器 / 事件总线 / GitHub Actions `on:` |

## 核心理念

> 运营后台不碰叶子执行,干「配置 + 编排 + 监控」这三件事;AI 节点(生图/分析)的 prompt 版本与灰度,是横切治理能力。

## 文档导航

| 文档 | 内容 |
|---|---|
| [docs/scenario.md](docs/scenario.md) | 三条业务线的用户故事 + 运营后台职责边界。 |
| [docs/backend-tech.md](docs/backend-tech.md) | 三主轴 + 治理子能力(含 prompt 灰度横切)+ 数据快照 lineage。 |
| [docs/middleware-origins.md](docs/middleware-origins.md) | 借鉴的中间件技术:来源→原理→迁移→复用对照。 |
| [docs/kafka-order-ingestion-runbook.md](docs/kafka-order-ingestion-runbook.md) | Kafka 订单快照摄入的启动、恢复、压测与故障注入。 |

## 技术栈(沿用 ir-ops)

- FastAPI + Pydantic(异步 API + SSE/WebSocket 流式)
- peewee-async + PostgreSQL(多库代理,自动建库建表)
- Loguru(结构化日志)
- Python 3.12 + UV
- 外部叶子:平台 Open API、生图 API、LLM API(运营后台只编排不执行)
