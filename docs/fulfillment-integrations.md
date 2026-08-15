# 履约链路 · 外部 API 接入清单 & 落地顺序调研

> 目的:把「履约 DAG」(sync → compliance → split → logistics → echoback → reconcile)
> 上每一个要对接的外部服务, 拆成可执行清单; 并给出从 mock 过渡到真实接入的落地调研结论。
>
> 状态: 当前所有叶子均为 **mock**(LEAF_MOCK=1), 本文档为真实接入时对照用的 checklist。

---

## 一、全链路外部 API 接入清单

### A 类: 编排后端自带端点(无需接外部)

| 端点 | 方法 | 作用 | 备注 |
|---|---|---|---|
| `/api/v1/jobs` | POST | 创建履约 job(发起) | 传 `template_code=fulfillment_v1` + payload |
| `/api/v1/jobs/{id}` | GET | 查 job 终态 | |
| `/api/v1/jobs/{id}/trace` | GET | 看 6 节点 span 轨迹 | |
| `/api/v1/jobs/{id}/cancel` | POST | 终止运行中 job | |
| `/api/v1/jobs/{id}/resume` | POST | 失败/blocked 放行重跑 | 即「人审放行」按钮 |
| `/api/v1/jobs/metrics/summary` | GET | 端到端成功率(指标①) | |
| `/api/v1/jobs/metrics/latency` | GET | 时延 P50/P95/P99(指标②) | |
| `/api/v1/jobs/metrics/governance` | GET | 熔断/失败路径(指标③) | |
| `/api/v1/jobs/metrics/idempotency` | GET | 幂等/崩溃恢复(指标④) | |

这组是项目自有, 不接外部。

### B 类: 外部叶子服务(接真的要做的 4 个)

**① `shopify_api`** — ✅ 可接真
| 动作 | 现在(mock) | 真接要做 | 依赖 |
|---|---|---|---|
| `get_order` | 返回传入 payload | 调 Shopify Admin API 拉订单详情 | Shopify Access token + base_url |
| `update_tracking` | 返回 `{ok}` | `PUT /admin/api/…/orders/{oid}/fulfillments.json` 写 `tracking_number`/`tracking_company` | 同上 |
| 位置 | `templates.py:20/48`, `nodes.py:35/176` | 在 handler 或 services 替换 mock | — |

**② `inventory_api`** — 需自建(WMS/库存库)
| 动作 | 现在(mock) | 要接要做 | 依赖 |
|---|---|---|---|
| `lock` | 返回假 lock_id | **真扣库存表**: 带条件原子 UPDATE(`WHERE available>=n`), 返回真 lock_id; 库存不足返回失败 | **你自己的库存库 + lock 实现**(含并发原子、解锁) |
| 位置 | `client.py:160`, `nodes.py:95` | | 你自己定义接口契约 |

> inventory_api 不是标准公共服务 = 是**你自己的库存系统的 facade**。接口长什么样、返回什么, 由你定义。mock 的 `lock_id` 是空壳。

**③ `logistics_4px`** — 真接 4PX(万邦)物流
| 动作 | 现在(mock) | 要接要做 | 依赖 |
|---|---|---|---|
| `create_waybill` | mock 拼假号 `MOCK_AB_..` | 调 4PX 下单 API, 拿真 `waybill_no` | 4PX Open API 账号 + 下单参数 |
| 位置 | `create_waybill` mock | 换真实 base_url + auth | |

**④ `logistics_yunexpress`** — 备用承运商(fallback)
| 动作 | 现在 | 要接要做 | 依赖 |
|---|---|---|---|
| `create_waybill` | 同 4px mock | 调云途 API, 4PX 失败时切 | 云途账号 |

### C 类: 贯穿所有叶子的 3 个通用约定(接任何真叶子都要满足)

1. **幂等键去重**: `split/logistics/echoback` 调真叶子都带 `idempotency_key`。
   **真叶子收到同名 key 必须返回「已有结果」**, 否则重试会重复下单 / 重复锁。
   → 需逐一确认外部服务是否支持(见下节, 这是最大坑)。
2. **熔断**: 不用改, `leaf_client` 自动套用(失败降级/half-open)。
3. **返回 JSON 形状一致**: 真接后仍返回 `get_order→order`、`create_waybill→waybill_no`、`lock→lock_id`, 编排/对账才不崩。

---

## 二、落地顺序调研结论

> 顺序的硬约束 = **每个外部服务的「幂等/去重可行性」**。这是决定「能不能先接、多稳」的关键, 比功能简单优先更重要。

| 优先级 | 服务 | 对接难度 | 幂等可得性 | 为什么这个顺序 |
|---|---|---|---|---|
| 🥇 1 | **Shopify**(get_order / update_tracking) | 低(官方公开规范) | **高**: Admin API 提供 `idempotencyKey`(GraphQL) / 可查询线上是否已有该 order fulfillment | 标准、文档全, 最能先验证「真接链路要不要重设计」 |
| 🥈 2 | **inventory/库存(自建)** | 中(自己实现 lock) | **高(完全可控)**: 你自己写条件原子 UPDATE | 自己定契约, 唯一完全自己掌控幂等的叶子, 风险最低 |
| 🥉 3 | **logistics_4px** | 高(物流商开户+参数) | **需确认** | 若要真发运单 + 幂等去重, 依赖物流商支持; 先接前两个摸清模式再碰 |
| 🏅 4 | **logistics_yunexpress**(备用) | 高 | 需确认 | 是 fallback 对象, 4PX 通了之后才顺理成章 |

**核心排序逻辑**: ①先接**最容易且幂等最有保障**的(Shopify) → ②再接**自己完全可控**的(自建库存) → ③④ 最后碰**第三方物流商**的幂等(最难、最多不确定)。

### ⚠️ 需要提前确认的 3 件事(不管顺序如何, 先调研)

1. **Shopify 到底支不支持你想要的「同 key 去重」**: 确认是走 GraphQL `idempotencyKey` 还是查询已有 fulfillment 判定。
2. **4PX / 云途 是否有「按单据号防重复下单」**: 若无原生幂等, 你要怎么确保重复调用只下一单(如先按外部单号查询)。
3. **库存 lock 的并发/解锁语义**: 锁多久、何时释放、解锁是显式还是超时。

---

## 三、可执行 checklist(接真时逐项打勾)

- [ ] 确认 Shopify Access Token + 环境变量(密钥 env, 不放明文)
- [ ] `LeafRegistration` 里给 `shopify_api` 配真实 base_url / auth
- [ ] `get_order` handler 替换 mock → 真实拉订单
- [ ] `update_tracking` handler 替换 mock → 真实写 tracking
- [ ] 确认 Shopify 幂等方案(GraphQL key / 查询判重)
- [ ] 自建库存 lock: 实现条件原子 UPDATE + 返回 lock_id + 库存不足
- [ ] 定义 lock/unlock 的并发与释放语义
- [ ] 对接 4PX: base_url/auth/下单参数/解析 waybill_no
- [ ] 确认 4PX 防重复下单手段
- [ ] 对接云途(备用): 同上
- [ ] 每个叶子接入后跑通 mock→真, 验证返回 JSON 形状一致
- [ ] 端到端跑 V1 DAG, 看 metrics 端点的真实

---

*调研备注: 本次 Web 搜索对 3家 的幂等支持未能拿到完整官方文档结论, 尤其 4PX/云途 的防重复下单机制待官网验证。以上顺序基于「自己可控优先、幂等有保障优先」的架构原则推断, 落地前需针对①中 3 个前置问题逐项核实。*

---
---

# 生图链路 · 外部 API 接入清单 & 落地顺序

> 目的:把「生图 DAG」(extract_info → generate_image → compliance_review → publish,
> 含 shadow 影子旁路)从 mock 过渡到真实接入的外部依赖拆成可执行清单。
>
> 状态: 当前所有叶子均为 **mock**(LEAF_MOCK=1), 产品数据靠 Prompts 页 Try Gen 手填;
> 本文为真实接入时对照用的 checklist。

## 架构前提(已对齐)

两条业务线共用同一套 webhook + 幂等管道, 但外部源分工:

- **Shopify**(成品图/订单/上架): 履约 `sync`/`echoback` 与生图 `publish` 共用同一叶子 `shopify_api`。
- **自建库存系统**(白底原图/库存): 履约 `split`(lock) 与生图产品参考图取自同一系统(叶子 `inventory_api`)。

**关键决策**: Shopify 存店铺展示用成品图, 生图所需的干净产品白底图放库存系统(每 SKU 一张)。
因此生图的 `product_image_url` 来源 = 库存系统, 不是 Shopify。


## A 类: 编排后端自带端点(无需接外部)

| 端点 | 方法 | 作用 | 备注 |
|---|---|---|---|
| `/api/v1/trigger/webhook/{trigger_code}` | POST | **批量生图入口**: 上游(Shopify 中转)推一个商品 → 建 Job | trigger 指向 `image_gen_v1` |
| `/api/v1/triggers` | POST | 建生图 trigger 记录 | `template_code=image_gen_v1` |
| `/api/v1/jobs` | POST | 人工建 Job(Try Gen 用) | 带 `prompt_variant_id` 显式指定 variant |
| `/api/v1/prompts` | GET/POST | 维护生图 prompt(本页专管 `image_*`) | 灰度/canary/rollback |
| `/api/v1/upload/image` | POST | 人工试生图时上传图→base64 data_url | 批量任务不用(走 payload URL) |
| `/api/v1/jobs/{id}` 等 | GET | 查 Job/轨迹/取消/恢复 | 同履约 |

接收 + 幂等 + DAG 执行 + 灰度路由全部现成, 不接外部。


## B 类: 外部叶子服务(接真要做的)

**① `shopify_api`** — ✅ 复用履约既有叶子, 仅多一个动作
| 动作 | 现在(mock) | 真接要做 | 依赖 |
|---|---|---|---|
| `get_order`(履约) | 返回传入 payload | Shopify Admin API 拉订单 | 同履约 |
| `update_tracking`(履约) | 返回 `{ok}` | 写 fulfillment tracking | 同履约 |
| **`upload_media`(生图 publish)** | mock 返 ok | **把生成图上传回 Shopify 作为新 product image** | Shopify Admin API: `POST /admin/api/.../products/{pid}/images.json` |
| 位置 | `imagegen/templates.py:44`(publish 节点 leaf_ref), `imagegen/handlers.py:211` | — | — |

> publish 把生成图 URL 回传 Shopify, 让店铺前台能展示。Shopify 收 URL 并自行拉图,
> 故**生成图必须公网可达**(见 C 类约定 4)。

**② `inventory_api`** — 复用履约叶子, 新增取图动作
| 动作 | 现在(mock) | 真接要做 | 依赖 |
|---|---|---|---|
| `lock`(履约) | 假 lock_id | 真扣库存(并发原子 UPDATE) | 同履约 |
| **`fetch_product_image`(生图)** | 无 | **按 SKU 返回白底原图 URL**(库存系统每 SKU 存一张) | 你自建: 库存系统加此接口 |
| 位置 | 不在 cogniflow 默认模板里, 由推送方(解法 A)调用 | — | — |

> 取图有两种解法:
> - **A(推荐, 不动 cogniflow)**: Shopify→cogniflow 的中转推送逻辑收到事件后, 先去
>   库存系统按 SKU 拿白底图 URL, 拼进 payload 再推 cogniflow。Job 收到时已带 `product_image_url`。
> - **B(改 cogniflow)**: 生图 DAG 在 generate 前加节点调 `inventory_api/fetch_product_image`。
>   要改模板 + 加 handler。
> A 更省事, B 更内聚。默认走 A。

**③ `imagegen_real`(生图大模型)** — 需接(全新叶子)
| 动作 | 现在(mock) | 真接要做 | 依赖 |
|---|---|---|---|
| `generate` | mock 占位图 | 调真实生图 API: 收 `{prompt, seed, product_image_url?, style_image_url?}` → 返 `{image_url}` | 模型 API 地址 + key; 或自建 adapter |
| 位置 | 模板 `generate_image` 节点 leaf_ref 现为 `imagegen_mock`, 改指 `imagegen_real` | `imagegen/templates.py:29,52` | — |

> 模型 API 若请求/响应格式与引擎约定不符, 写薄 adapter 独立服务, leaf base_url 指 adapter。
> `product_image_url`/`style_image_url` 的值可是公网 URL(批量任务)也可是 base64 data_url(人工试生图),
> adapter 两种都要能处理(多数大模型两种都收)。


## C 类: 通用约定(接任何真叶子都要满足)

1. **幂等键去重**: webhook 幂等靠 `(trigger_code, event_id)`, 与履约同一机制; 叶子侧 `X-Idempotency-Key` 由 `leaf_client` 自动带。同商品事件重推不能重复生图/重复发图。
2. **熔断**: 不用改, `leaf_client` 自动套用。
3. **返回 JSON 形状一致**: `generate` 仍返 `image_url`; `upload_media` 仍按 publish handler 期望。
4. **图公网可达(生图特有)**: publish 回传 Shopify 的是「生成图 URL」, Shopify 会主动拉它。
   故生成图必须存到**公网可达**位置(OSS/Shopify CDN/图床), 不能只存 localhost。
   → 真接时 `generate` 叶子(模型/adapter)产出的图要么直接落公网存储, 要么 publish 前先上传到公网。


## 落地顺序(生图)

| 优先级 | 服务 | 为什么这个顺序 |
|---|---|---|
| 🥇 1 | **Shopify**(upload_media 发回图) | 复用既有叶子, 仅加动作; 先有发布落点才能验证闭环 |
| 🥈 2 | **inventory_api**(fetch_product_image) | 自建、可控; 白底图源就位后批量任务才有原料 |
| 🥉 3 | **上游推送逻辑**(Shopify webhook + 中转取图) | 依赖前两步; 推送方取图拼 payload, cogniflow 不动 |
| 🏅 4 | **imagegen_real 大模型** | 链路骨架通了再接真模型, 风险隔离 |

人工 Try Gen 路径(prompts 页手填+上传)始终可用作调试, 不依赖上述批量接入。


## 可执行 checklist(生图接真逐项打勾)

- [ ] Shopify: 确认能在目标 product 下创建 image(`POST .../products/{pid}/images.json`), 含 URL 拉取语义
- [ ] `LeafRegistration` 给 `shopify_api` 配真实 base_url / auth(复用履约已配的)
- [ ] `publish` handler 调的 `upload_media` 走真 Shopify 上传(关 LEAF_MOCK)
- [ ] 库存系统加 `fetch_product_image`(按 SKU 返白底原图 URL)接口
- [ ] 推送中转逻辑: Shopify 事件 → 取 SKU → 调库存系统取图 → 拼 payload 推 cogniflow webhook
- [ ] cogniflow 建生图 trigger: `POST /api/v1/triggers`(`template_code=image_gen_v1`)
- [ ] 生图大模型: 注册 `imagegen_real` 叶子(或写 adapter), 模板 leaf_ref 改指它
- [ ] 关 LEAF_MOCK(或仅生图叶子走真,其余 mock)
- [ ] 生成图存到公网可达位置(否则 publish 回 Shopify 拉不到)
- [ ] 端到端: Shopify 推 → cogniflow 生图 → 图发回 Shopify 展示, 看本页 Try Gen + Jobs trace 验证

---
---

# 分析链路 · 外部 API 接入清单 & 落地顺序

> 目的:把「分析 DAG」(snapshot → cleanse → shard → infer → aggregate → persist)
> 从 mock 过渡到真实接入的外部依赖拆成可执行清单。
>
> 状态: 当前评论数据 + 归因 LLM 均为 **mock**(LEAF_MOCK=1), 跑出的主因分布是
> 「100 条写死假评论 + 关键词匹配」产物, 仅验证链路骨架; 真实接入前不具业务意义。

## 架构前提

分析线与生图/履约共用同一套 webhook + 幂等管道, 但:
- **触发方式不同**: 不走 webhook 批量推, 调 `POST /api/v1/analysis/run` 主动发起,
  显式传 `prompt_variant_id`(指定口径, **不走灰度哈希分桶**——因分析价值在于
  「同批数据用指定口径重算做对比」, 必须显式指定)。
- **prompt 入口**: 在 Analysis 页「Attribution Calibers」管理(kind=`analysis_attribution`),
  与生图 prompt(kind=`image_*`)分页隔离, 复用同一套 promptsApi/底表。
- **两条相关但独立的数据流**:
  - **评论数据**(待分析的原料)→ 现全是 mock, 真接要接评论源。
  - **归因 LLM**(做分类的引擎)→ 现 mock 关键词匹配, 真接要接 LLM。


## A 类: 编排后端自带端点(无需接外部)

| 端点 | 方法 | 作用 | 备注 |
|---|---|---|---|
| `/api/v1/analysis/run` | POST | **发起分析**: 传 `prompt_variant_id`(指定口径)→ 建 Job | 显式口径, 不走分桶 |
| `/api/v1/analysis/results` | GET | 查历史结果 | 可按 snapshot/variant 过滤 |
| `/api/v1/analysis/compare` | GET | 同快照不同口径对比(决策④a) | 给前端口径对比图 |
| `/api/v1/analysis/snapshots` | GET | 查历史快照(回填用) | 从 Artefact kind=snapshot 取 |
| `/api/v1/analysis/backfill` | POST | **历史快照 + 新口径重算**(F3.8) | 取旧 snapshot → 用新 variant 重跑 |
| `/api/v1/prompts?kind=analysis_attribution` | GET | 口径 prompt 管理 | 复用 prompts 接口, 按 kind 过滤 |

> ⚠️ 前端目前只在 Analysis 页管理口径 + 看结果/对比; **「发起分析」按钮尚未接前端**,
> 现仅能 curl `/analysis/run`。补前端入口是待办(类似生图 Try Gen)。

DAG 执行(snapshot/cleanse/shard/infer/aggregate/persist)全在 cogniflow 内, 不接外部。
**唯一缺口**: snapshot 节点的 `_mock_reviews` 写死数据, 真接要替换(见 B类①)。


## B 类: 外部依赖(接真要做的)

**① 评论数据源** — 需接(现状全 mock)
| 环节 | 现在(mock) | 真接要做 | 依赖 |
|---|---|---|---|
| snapshot 取数 | `_mock_reviews(100)` 100 条写死假评论(种子42) | 调真实评论 API 拉评论(按时间/商品/区间) | **你的评论源**: Shopify Product Reviews / 自建评论库 / 第三方(Yotpo/Judge.me)|
| 位置 | `analysis/handlers.py` `SnapshotHandler.run` + `_mock_reviews` | 改为 `leaf_client.call("review_api","fetch",payload={...})` | 需注册 `review_api` 叶子 |

> 评论源是谁 = 你业务上评论存在哪。Shopify 店铺的 product review 是其一; 若自建评论库则接它。
> 接好后 snapshot 自动拉真评论, 不再 mock。接口契约(`fetch` 返回 `[{id,text,rating},...]`)你定义。

**② `llm_analyze`(归因 LLM 叶子)** — 需接(现状 mock)
| 动作 | 现在(mock) | 真接要做 | 依赖 |
|---|---|---|---|
| `infer` | mock 关键词匹配(物流/质量/价格/服务)归类 | 调真 LLM: 收 `{texts, prompt(口径), fingerprint}` → 返 `{labels, main_cause, sample_count}` | LLM API 地址+key; 或 adapter |
| 位置 | `analysis/handlers.py` `InferHandler`, 叶子 `llm_analyze`(base_url=`localhost:9`) | 给 `llm_analyze` 配真 base_url + auth, 或写 adapter | — |

> 真接后 infer 用口径 variant.body 作 prompt、真评论作输入, 调真 LLM 分类。
> 分片并发(INFER_CONCURRENCY=5)+ 分片级 checkpoint 已就绪, 防限流+断点续片不用改。
> 注意 LLM 输出格式要对齐引擎期望(`labels` 各类计数 + `main_cause`), 否则 aggregate 聚合错。


## C 类: 通用约定

1. **幂等**: 发起分析靠 `prompt_variant_id` 显式指定; snapshot 按数据指纹(`_fingerprint`)幂等
   ——同批评论同指纹, 不重复 snapshot。真接评论源后指纹仍按拉到的数据算, 机制不变。
2. **熔断**: `leaf_client` 自动套用(llm_analyze 失败降级)。
3. **返回 JSON 形状一致**: `infer` 必须返 `{labels, main_cause, sample_count}`,
   否则 `aggregate` 聚合 + `persist` 落库崩。
4. **快照 + 口径 + DAG 版本血统三元组**(决策③b): 每条 analysis_result 绑这三个,
   保证「同快照不同口径」可比、可回填。接真后仍须维持。


## 落地顺序(分析)

| 优先级 | 服务 | 为什么这个顺序 |
|---|---|---|
| 🥇 1 | **评论数据源(review_api)** | 没真评论, LLM 再真也只是给假数据分类; 先有真原料 |
| 🥈 2 | **llm_analyze 真模型** | 真原料就位, 接真 LLM 才出真实归因; 分片/checkpoint 已就绪 |
| 🥉 3 | **前端「发起分析」入口** | 后端 `/analysis/run` 已就绪, 补前端按钮(指定口径→发起→看结果对比) |
| 🏅 4 | **回填(backfill)实战** | 历史快照 + 新口径重算, 需前 3 步数据/模型/入口齐备才有意义 |

口径 prompt 管理(Analysis 页)已可用, 不在接真清单里——它本就是真的。


## 可执行 checklist(分析接真逐项打勾)

- [ ] 确定评论数据源(Shopify Reviews / 自建库 / 第三方), 定义 `fetch` 接口契约(返 `[{id,text,rating}]`)
- [ ] 注册 `review_api` 叶子(LeafRegistration: base_url/auth)
- [ ] `SnapshotHandler`: 用 `leaf_client.call("review_api","fetch")` 替换 `_mock_reviews`
- [ ] 给 `llm_analyze` 配真实 LLM base_url + auth(或写 adapter 对齐输出格式)
- [ ] 确认 LLM 返回含 `labels`/`main_cause`/`sample_count`, aggregate 能正确聚合
- [ ] 关 LEAF_MOCK(分析相关叶子走真)
- [ ] 前端补「发起分析」入口: Analysis 页加按钮 → `POST /analysis/run` 带口径 variant_id
- [ ] 跑一次真分析, 验证 Analysis 页 Results + Caliber Comparison 显示真实分布
- [ ] 验证 backfill: 取历史快照 + 新口径 variant 重算, 对比图正确