# 后端技术点:三主轴 + 治理子能力

> Cogniflow 的深度不在「跑 AI」,而在把三条业务(履约/生图/分析)的叶子任务**编排成可恢复、可治理、可审计的运营流程**。
>
> AI 是叶子(生图 API / LLM API);后端深度全在编排、批量、lineage、灰度、熔断这些 ops 能力上。
>
> 本文分:三主轴(核心)+ 治理子能力(横切)+ 各业务带出的专项深度。

---

# 主轴一:长跑作业引擎

## 是什么

履约作业、批量生图、批量分析都是**长跑作业**(几秒到几十分钟)。运营后台给它一套生命周期:入队→状态机→恢复→取消→超时。三业务共用同一套引擎,节点是叶子调用(API/LLM),不是 AI 内核。

## 关键设计

- **作业状态机**:`queued → running → streaming/streaming_done → succeeded|failed|cancelled|timeout`。状态切换落库,可从任意中断点恢复语义。
- **任务队列 + 优先级**:交互/加急高优插队,批处理后排。第一版 DB 轮询状态表做轻量队列;预留 MQ 接口。
- **执行槽位池**:全局 N 槽,或**按业务分池**(履约/生图/分析各有上限)。`asyncio.Semaphore` 控并发。
- **检查点恢复**:作业记录上一次完成节点,崩了从断点续。分析场景尤其关键——LLM 推断贵,不从头重跑。
- **流式回传**:生图进度、分析增量结果 SSE/WebSocket 推前端。
- **取消**:TERM 叶子 → 清理 → 标 cancelled + 保留已完成产出。
- **超时配额**:单作业最大时长/最大调用次数/最大 token;到了硬中止。

## 借鉴

Temporal workflow/activity 生命周期 + Celery 队列/worker + Ray actor 生命周期(详 §7)。

## 对应 ir-ops

`PDFlowLog`(改造为作业/span 表)+ `generate_trace_id`。队列/槽位/状态机新增。

---

# 主轴二:多节点工作流 DAG

## 是什么

三个业务全是 DAG 形态:履约(同步→合规→拆单→物流→对账)、生图(信息→生成→审核→回传)、分析(快照→清洗→分片推断→聚合→落库)。运营在后台定义模板,运行时按模板编排叶子节点。

## 关键设计

- **节点 = 一个叶子调用 + 配置**(API 地址/参数模板/prompt variant/超时/重试策略)。
- **边 = artefact 交接**:节点间走**artefact store**(持久化:订单快照/图片/分析结果),可追溯可重放,崩了不丢。
- **结构**:顺序 / 并行 join / 条件分支 / 循环(履约换承运商、生图换 seed、分析重试分片)。
- **检查点**:每节点完成落盘;工作流从上一完成 checkpoint 续。
- **人在环中 gate**:履约大额审批、生图品牌图审核、分析异常结论复核 → 工作流暂停等人。
- **节点级失败策略**:retry(N) / fallback(备用叶子) / abort / skip。配置驱动。

## 借鉴

Airflow DAG + Temporal workflow(检查点/长跑/人在环中)+ 状态机引擎(详 §8)。

## 对应 ir-ops

`PDFlowLog`(补 DAG 字段)+ `Skill`/`Prompt`(节点配置)。工作流 DSL + 调度器新增。

---

# 主轴三:事件驱动触发

## 是什么

三类触发源统一成「触发器 → 创建作业 → 入主轴一队列」。

## 关键设计

- **手动**:运营在后台点发起。
- **定时 cron**:每日对账、每日全量分析、定时批量生图。复用 `CronCreate`(需持久化/外部化)。
- **webhook**:平台订单/退款/纠纷推送、git上新触发、CI 事件 → 校验签名 → 建作业。
- **触发器配置**:触发源 → 绑定 DAG 模板 + 参数模板(payload 字段填入)。
- **幂等去重**:平台至少一次重推,同 event_id 不重复建作业(电商刚需)。

## 借鉴

调度器(cron)+ 事件总线 + GitHub Actions `on:`(详 §9)。

## 对应 ir-ops

`CronCreate`(有,需持久化)。webhook 入口 + 触发器表新增。

---

# 治理子能力(横切三主轴,多业务共用)

## G1. 中间件管道(作业请求处理)

作业**创建请求**穿过洋葱管道:`Auth → RateLimit → ContextLoad → InputGuard → TemplateResolve → (入队) → (完成后)OutputGuard → Tagging → Audit`。可短路(命中拦截则不建作业)。管道顺序可配置热生效。

- 借鉴:Koa 洋葱 / Express pipeline(§1)。
- 对应 ir-ops:Auth/RateLimit/Guardrail 散件,串成链。

## G2. 叶子治理 + 熔断(subprocess/API/工具)

每个叶子(平台 API / 生图 API / LLM API)的治理边界:并发上限、超时、重试、熔断。某叶子连续失败 N 次 → 熔断 → 该叶子快速失败 → 工作流降级(换备用 / 排队 / 告警)。半开放一个试探请求恢复。

- 借鉴:服务发现 / Gateway / 断路器(§3)。
- 对应 ir-ops:**无**(新增主力)。`SkillVariant.tools` 复用为节点配置。

## G3. 执行轨迹(trace/span)

每作业一棵 span 树:根(作业)→ 中间件 → 节点 → 叶子调用 span。`run_id/span_id/parent_span_id/status/duration_ms`。后台渲染 span 树;支持重放(读 span 重建,不调叶子)。

- 借鉴:OpenTelemetry/Dapper(**轻量实现,不上 OTel 全家桶**,§4)。
- 对应 ir-ops:`PDFlowLog` 补 span 字段。

## G4. Prompt 灰度(横切,AI 节点共用,本项目核心)

**生图 和 分析 的 AI 节点共用同一套 prompt 版本 + 灰度治理。** 这是本项目把"版本治理"从边角料升格为核心的地方。

- **版本**:`Prompt`/`PromptVariant`/`current_variant_id`,variant 的 body 区分正向/负向(生图)或口径(分析)。
- **灰度维度**:复用 Prompt 表自带 `geo/country/product_type`,电商场景语义天然契合(按市场分流)。
- **流量比例**:按作业/商品 hash 做 5% v2 + 95% v1。
- **对照指标**:
  - 生图 → **发布后真实业务反馈**(赞/下单量/CTR/退货率)异步回流作灰度对比;**内部不打画质分**(市场说了算)。合规仍由发布前 Guardrail 闸门兜底。
  - 分析 → **同一数据快照用 v1/v2 跑,结论对比**(差评归因:物流 vs 质量)。这是灰度最硬核形态。
- **对照对象**:生图 variant A vs B → 各发一批到真实市场 → 看下单量差异;不是主观"看着好看"。
- **影子模式**:新 variant 后台跑记「会出什么」,不发布,离线对比。
- **回滚**:`current_variant_id` 切旧值,秒级。

- 借鉴:Feature Flag / Canary(§5)。
- 对应 ir-ops:`Prompt`/`PromptVariant` 原样 + 灰度路由层 + 打标表(G5)提供指标。

## G5. 结果打标 + ABAC 权限(决策引擎)

- **打标**:履约(风险/合规/加急)、分析(归因标签)走规则打标;**生图不做内部画质打标**(画质由发布后真实反馈说算)。改造 `WorkorderTaggingRule`,匹配逻辑原样,换电商维度。
- **权限**:`SysPolicy`(effect/conditions/priority)原样复用:谁能改 prompt、谁能上灰度、谁能起作业、能看哪些数据。
- 借鉴:DMN/OPA/ABAC(§6)。
- 对应 ir-ops:`WorkorderTaggingRule` 换维度;`SysPolicy`/`PolicyService` 原样(ir-ops 最通用的一块)。

## G6. 数据快照 + lineage(分析专项,纯后端深度)

分析作业专属:
- **数据快照**:每批分析锁定数据版本(时间戳 + 数据指纹),结果绑定快照。
- **lineage**:结果 = f(数据快照版本, prompt variant, DAG 版本)。三者都可变,必须绑定才能重放/对比/回填。
- **对比前提**:v1/v2 灰度对比要求**同一快照**,否则分不清差异来自 prompt 还是数据。
- **回填**:历史快照 + 新口径 prompt 重算,补历史结论。

借鉴:数据工程的 dataset versioning + lineage(DVC/dbt/MLflow 的数据血统,§10)。ir-ops 无,**新增纯后端深度**。

---

## 各业务带出的专项后端深度(一张表)

| 业务 | 主用主轴 | 专项后端深度 | 为什么不撞 AI 产品 |
|---|---|---|---|
| 履约 | DAG + 触发 | webhook 幂等 / API 熔断 / 检查点不重发不漏发 / 拆单并行 join | 全是后端,无 AI |
| 生图 | DAG + 作业 | 生图 API 熔断 / 并发限流 / 审核循环 / prompt 灰度数据驱动 | AI 是叶子(生图 API),深度在编排治理 |
| 分析 | DAG + 作业 + 快照 | 批量分片并发 / 断点续算 / 数据快照 lineage / 口径灰度对比 / lambda-kappa | AI 是叶子(LLM),深度在管线+lineage |

## 主轴与治理关系

```
触发源(手动/cron/webhook)                       ← 主轴三
        ↓ 创建作业
   队列 + 槽位池(可按业务分池)                    ← 主轴一(状态机/恢复/取消/超时)
        ↓ 调度
   工作流 DAG(叶子节点 = 平台API / 生图API / LLM)  ← 主轴二(artefact/join/循环/gate/检查点)
        ↓ 每节点经
   G1管道 → G2叶子治理+熔断 → G3轨迹
        ↓ AI 节点经
   G4 prompt 灰度(生图+分析共用)
        ↓ 分析节点经
   G6 数据快照 lineage
        ↓ 完成后
   G5 打标(喂灰度指标) + G5 权限(全程)
```

## 落地优先级

| 阶段 | 内容 | 完成标志 |
|---|---|---|
| 1 | 主轴一+二(单业务:履约)+ G1/G2/G3 | 履约 DAG 跑通,可恢复/熔断/轨迹,ops 定位成立 |
| 2 | 业务二生图 + G4 prompt 灰度 | AI 节点接入,灰度版本治理成立 |
| 3 | 业务三分析 + G6 数据快照 lineage | 批量+lineage+口径灰度对比成立,后端深度最厚 |

阶段 1 完成已是"电商履约 ops 后台"(类比 ir-ops);阶段 3 完成是带 AI 叶子编排 + 数据血统的完整运营平台。
