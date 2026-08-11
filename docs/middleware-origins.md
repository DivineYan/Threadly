# 借鉴的中间件技术:来源、原理、迁移形态

> 逐项说明 Cogniflow 借鉴了哪些成熟范式,每项:**原技术原理 → 迁移到本项目的形态 → 复用 ir-ops 哪些代码**。
>
> 借鉴不是照抄,是把后端/中间件领域的成熟范式降维到「电商运营编排后台」这个场景。AI(生图/分析)是叶子,借鉴的全是后端编排范式。

---

## 主轴级借鉴(核心)

### §7. 长跑作业编排(Temporal / Celery / Ray)

**来源**:Temporal workflow/activity + 恢复语义、Celery 任务队列+worker、Ray actor 生命周期。

**原理**:作业是状态机(queued/running/succeeded/failed),状态落库;队列+worker 槽位(slot 满则排队);长跑可检查点/恢复/取消/超时;失败有重试/降级。

**迁移(主轴一)**:
- 作业 = 履约单 / 批量生图 / 批量分析任务(几秒到几十分钟)。
- 三业务共用一套引擎,节点是叶子调用(API/LLM),不是 AI 内核。
- 状态机 + 队列 + `asyncio.Semaphore` 槽位 + 检查点断点续(分析场景 LLM 贵不重跑)+ 取消/超时。
- **比 Temporal 轻**:不引完整 engine,用 DB 状态表 + 信号量起步。

**复用 ir-ops**:`PDFlowLog`(改造为作业/span 表)、`generate_trace_id`。队列/槽位/状态机新增。

---

### §8. 工作流 DAG(Airflow / Temporal workflow / 状态机)

**来源**:Airflow DAG(节点+边+条件分支+重试)、Temporal workflow(检查点恢复+长跑+人在环中)、状态机引擎。

**原理**:任务拆节点,节点间靠数据(artefact)交接而非直接传内存;支持顺序/并行join/条件分支/循环;每节点落检查点,崩了从上 checkpoint 续;节点级失败策略。

**迁移(主轴二)**:
- 节点 = 叶子调用(平台API/生图API/LLM)+ 配置。
- 边 = artefact store(订单快照/图片/分析结果,持久化可追溯)。
- 循环:履约换承运商 / 生图换 seed / 分析重试分片。
- 检查点:每节点完成落盘。
- 人在环中:大额审批 / 品牌图审核 / 异常结论复核。

**复用 ir-ops**:`PDFlowLog`(补 DAG 字段)、`Skill`/`Prompt`(节点配置)。工作流 DSL + 调度器新增。

---

### §9. 调度器 + 事件触发(Cron / Webhook / GitHub Actions on:)

**来源**:unix cron、消息队列事件总线、GitHub Actions `on:`(push/schedule/webhook)。

**原理**:外部或定时事件 → 触发 → 创建作业 → 进队列。统一表达手动/定时/webhook。

**迁移(主轴三)**:
- 定时:复用 ir-ops `CronCreate`(需持久化/外部化)。
- webhook:平台订单/退款推送、上新触发、CI 事件 → 校验签名 → 建作业。
- 触发器表:触发源 → DAG 模板 + 参数模板(payload 填入)。
- 幂等去重:平台至少一次重推,同 event_id 不重复建(电商刚需)。

**复用 ir-ops**:`CronCreate`(有,需持久化)。webhook 入口 + 触发器表新增。

---

## 治理级借鉴(横切)

### §1. 责任链 / 中间件管道(Onion Model)

**来源**:Koa 洋葱、Express 中间件链、ASP.NET Core pipeline。

**原理**:请求穿一串处理单元,每单元前置/后置做事,不调 next 即短路。

**迁移(G1)**:
- 请求 = 作业创建请求。中间件 = Auth/RateLimit/InputGuard/TemplateResolve/(入队)/OutputGuard/Tagging/Audit。
- InputGuard(前置)与 OutputGuard(后置)是同一 Guardrail 两次洋葱穿越。
- 短路:命中拦截不建作业。管道顺序可配、热生效。

**复用 ir-ops**:Auth(`verify_token`)、限流(`RateLimitSettings`)、Guardrail 散件,串成链。

---

### §3. 服务发现 + API Gateway + 断路器

**来源**:Consul/Eureka(发现)、Kong/Spring Cloud Gateway(路由)、Hystrix/Resilience4j(熔断)。

**原理**:不硬编码下游,运行时查注册表;按规则路由;失败率超阈值熔断→快速失败→半开试探→恢复。

**迁移(G2 叶子治理)**:
- 「下游」= 叶子(平台API/生图API/LLM)+ 内部工具。
- 路由 = 触发器/规则 → DAG 模板 → 节点配置。
- 发现 = 叶子配置注册中心(地址/参数/状态)。
- 熔断 = 叶子连续失败 → 熔断 → 工作流降级(换备用/排队/告警)。半开试探恢复。
- 真实场景:物流商挂了熔断不拖垮其他;生图 API 限流熔断不烧钱;LLM 限流熔断保本。

**复用 ir-ops**:**无**(新增主力)。`SkillVariant.tools` 复用为节点配置。

---

### §4. 分布式追踪(OpenTelemetry / Dapper)

**来源**:Google Dapper、OpenTelemetry、Jaeger/Zipkin。Trace=Span 树。

**原理**:
```
trace=run_id  span:作业根
  span: input_guard / span: 履约DAG / span: 生图DAG / span: 分析DAG
    span: 节点 → span: 叶子调用(tool: 物流下单 / tool: 生图API / tool: LLM推断)
```
parent_span_id 串树;看树定位慢/错。

**迁移(G3)**:
- trace=run_id(作业);span=中间件/节点/叶子调用。
- `PDFlowLog` 补 `span_id/parent_span_id/status/duration_ms`。
- 后台渲染 span 树;重放(读 span 重建,不调叶子)。
- **不引完整 OTel SDK**:单服务+轻量 run_id+span 表足够,OTel collector 过设计。保留概念模型,轻量实现。

**复用 ir-ops**:`PDFlowLog`(近现成)、`generate_trace_id`。

---

### §5. 灰度发布 / 特性开关(Feature Flag / Canary)

**来源**:LaunchDarkly、Netflix 金丝雀、Feature Toggle。canary(小流量真跑)/shadow(影子跑不返回)。

**迁移(G4 Prompt 灰度,本项目核心横切)**:
- 「新版本」= Prompt variant(生图正向/负向、分析口径)。
- **生图和分析共用一套灰度**——这是把版本治理升格为横切核心的关键设计。
- 维度:`Prompt` 表自带 `geo/country/product_type`,电商按市场分流语义天然契合。
- 流量:作业/商品 hash 做 5% v2 + 95% v1。
- 对照指标:生图→**发布后真实业务反馈**(赞/下单量/CTR/退货率)异步回流,内部不打画质分(市场说了算),合规由发布前 Guardrail 兜底;分析→**同一数据快照 v1/v2 结论对比**(物流 vs 质量)。
- 影子模式:新 variant 后台跑记「会出什么」,不发布,离线对比。
- 回滚:`current_variant_id` 切旧值,秒级。

**复用 ir-ops**:`Prompt`/`PromptVariant`/`current_variant_id` 原样 + 灰度路由层 + 打标表(G5)提供指标。

---

### §6. 决策表 / 策略引擎(DMN / OPA / ABAC)

**来源**:DMN、AWS IAM Policy、OPA、ir-ops 自己的 ABAC(PolicyService)。

**原理**:if-else 结构化为「条件×优先级→输出」表,按优先级匹配命中行。可配置可审计可热改。

**迁移(G5 打标+权限)**:
- **打标**:改造 `WorkorderTaggingRule`,维度换电商(履约:目的国/类目/金额;生图:画质/合规/品牌;分析:归因)。匹配逻辑原样。
- **权限**:`SysPolicy`(effect=ALLOW/DENY + conditions + priority)本身通用策略引擎,原样复用:谁能改 prompt/上灰度/起作业/看数据。
- 引擎内核「优先级 + JSON 条件求值」,`get_nested_value` 已实现。

**复用 ir-ops**:`WorkorderTaggingRule` + `agent_api.py` Pydantic pattern;`SysPolicy`/`PolicyService`/`permission_api` 原样(ir-ops 最通用的一块)。

---

### §10. 数据版本化 + lineage(DVC / dbt / MLflow 数据血统)

**来源**:DVC(dataset versioning)、dbt(数据血统)、MLflow(实验血统)。

**原理**:数据/代码/参数都是版本化单元,结果绑定三者版本构成 lineage;可重放(同版本重算)、可回填(历史数据+新口径)、可对比(同数据不同口径)。

**迁移(G6 数据快照 lineage,分析专项)**:
- 每批分析锁定**数据快照**(时间戳+指纹),结果绑定「快照版本 + prompt variant + DAG 版本」三元组 = lineage。
- **对比前提**:v1/v2 灰度对比须同一快照,否则分不清差异来自 prompt 还是数据。
- 回填:历史快照 + 新口径 prompt 重算。
- 断点续算:分析分片完成即落盘,挂了续跑不重头(LLM 贵)。

**复用 ir-ops**:**无**(新增纯后端深度)。分析场景独有,是本项目最"数据工程"的一块。

---

## 借鉴总览

| 借鉴来源 | → Cogniflow 能力 | 定位 | ir-ops 复用度 |
|---|---|---|---|
| Temporal/Celery/Ray | 长跑作业引擎 | 主轴一 | 中(PDFlowLog 改造,队列/状态机新增) |
| Airflow/Temporal/状态机 | 工作流 DAG | 主轴二 | 中(PDFlowLog 补DAG,DSL新增) |
| Cron/Webhook/GitHub Actions on: | 事件驱动触发 | 主轴三 | 中高(CronCreate有,webhook新增) |
| Koa洋葱/Express pipeline | 中间件管道 | G1 治理 | 中(散件串链) |
| 服务发现/Gateway/断路器 | 叶子治理+熔断 | G2 治理 | 低(新增主力) |
| OpenTelemetry/Dapper | 执行轨迹 | G3 治理 | 高(PDFlowLog近现成) |
| Feature Flag/Canary | Prompt 灰度(生图+分析共用) | G4 治理核心 | 中(版本机制在) |
| DMN/OPA/ABAC | 打标+权限 | G5 治理 | 高(SysPolicy原样+标签换维度) |
| DVC/dbt/MLflow血统 | 数据快照lineage(分析专项) | G6 治理 | 无(新增纯后端深度) |

**一句话**:ir-ops 把治理类范式的「配置面」建好了但没「执行面」,更无「作业编排」层。Cogniflow 增量 = 给配置表接执行引擎(治理)+ 新建作业/DAG/触发三主轴(编排)+ 数据快照 lineage(分析专项)。AI(生图/分析)始终是叶子,深度全在后端编排——这是和任何 AI 产品的根本区别。
