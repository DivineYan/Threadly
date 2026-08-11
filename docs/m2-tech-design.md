# M2 技术设计:生图全流程 + Prompt 灰度

| 项 | 内容 |
|---|---|
| 阶段 | M2(生图 + 灰度) |
| 依据 | PRD §4.2(F2.1-F2.10)+ §7 M2 + §9 决策 2(反馈回流 M2 占位) |
| 范围 | 生图 DAG(信息提取→生成→合规→发布)+ Prompt 版本管理 + 灰度路由(新旧更替)+ 反馈回流接口占位 |
| 复用 M1 | 引擎(作业/工作流/槽位/熔断/轨迹/管道/双进程)+ peewee migrate + LeafClient |

---

## 1. M2 范围与边界

### 1.1 做(对齐 PRD §4.2)

- **生图 DAG**:信息提取 → 生图(调叶子) → 合规审核 → 发布回传;不合规回生成循环(F2.1/F2.4)
- **Prompt 版本管理**:正向/负向 prompt 多版本,`current_variant_id` 标当前(F2.2)
- **灰度路由(新旧更替的核心)**:按市场(country/geo)分流 + 流量比例(v2 5%/v1 95%)(F2.3)
- **生图叶子治理**:熔断 + 限流(F2.9,复用 M1 LeafClient + 熔断器)
- **批量生图作业**:定时/人工批量触发,入队列(M1 队列直接用)(F2.10)
- **全量切换 + 秒级回滚**:改灰度配置/`current_variant_id`,热生效(F2.7)
- **影子模式**:新 variant 后台跑记「会出什么」,不发布,离线对比(F2.8)
- **反馈回流接口占位**:接口定义好可空跑,真实接平台 API 拉下单量推到 M2.5(F2.5)
- **灰度对照能力**:variant A vs B 的反馈差异对比框架(真实数据 M2.5)(F2.6)

### 1.2 不做(留 M2.5/M3)

- **真实反馈回流**:接平台 API 拉赞/下单/CTR/退货(M2.5,§9 决策 2)
- **真凭反馈决策全量**:M2 只做"具备对照能力",自动达标判定留 M2.5
- **生图叶子真接入**:M2 用 mock 生图(LEAF_MOCK_IMG=true 返回假图 URL),真接 SD/即梦 API 按需
- **集合规审核模型**:M2 用规则(敏感词/正则)做基础审核,调外部审核模型留 M3
- **多生图服务对比**:M2 单一生图叶子 + mock,多模型对比留后期

### 1.3 M2 完成标志

运营在后台:配一个 prompt v2 → 设 5% 流量 → 批量建生图 Job → 看 v1/v2 各跑了多少/合规拦截情况 → 调比例 → 回滚 v1。全程 LEAF_MOCK 可验,不依赖真生图/真反馈。

---

## 2. Prompt 版本管理(F2.2)

### 2.1 表设计(迁移 v002,ops 库)

> ⚠️ **【决策点 ①】Prompt 表放 ops 库还是复用 ir-ops 的 guardrail 库?**
> ir-ops 原 Prompt/PromptVariant 放 agent 库(本项目的 ops)。但生图 prompt 跟叶子服务配置更近。
> 我倾向 **ops 库**:prompt 是作业编排的一部分(节点配置引用它),跟 Job/NodeInstance 同库,join 方便。
> **你认可放 ops 库吗?**

**Prompt(主表)**:
```
id (varchar 64, pk)
code (varchar 100, unique)         # 业务标识, 如 product_image_main
name (varchar 200)
kind (varchar 32)                  # image_positive/image_negative/analysis_jiekou(M3)
current_variant_id (varchar 64, null)  # 当前生效 variant(全量场景)
geo (varchar 20, null)             # 适用市场, 灰度维度
country (varchar 20, null)
product_type (varchar 50, null)
is_active (bool, default true)
created_by, created_at, updated_at
```

**PromptVariant(变体)**:
```
id (varchar 64, pk)
prompt_id (varchar 64, index)      # FK Prompt.id
version (varchar 100)              # v1/v2/...
body (text)                        # prompt 内容(正向 or 负向, 由 prompt.kind 定)
description (text, null)           # 修改记录
create_time, update_time
# 灰度元数据(M2 新增, ir-ops 无)
rollout_percent (int, default 0)   # 流量比例 0-100, 0=不启用灰度(走 current_variant_id)
rollout_status (varchar 16, default 'draft')  # draft/canary/full/retired
metrics (jsonb, null)              # 反馈对照指标占位(M2.5 填): {orders, likes, ctr, returns}
```

索引:`idx_pv_prompt (prompt_id)`, `idx_pv_status (rollout_status)`。

### 2.2 灰度状态机(rollout_status)

```
draft → canary(小流量) → full(全量) → retired(下线)
                 ↘ rollback(回退到上个 full)
```
- `canary`:`rollout_percent` 生效(如 5),按比例分流。
- `full`:`rollout_percent=100`,等同全量,但保留能回滚。
- `retired`:不再被选中,留历史。
- 秒级回滚:canary → 改 `current_variant_id` 回旧 full variant + 置新 variant retired。

---

## 3. 灰度路由层(F2.3,新旧更替核心)

### 3.1 路由职责

生图 Job 创建时/生图节点执行前,**决定这个 Job 用哪个 prompt variant**:
1. 查该 prompt 的所有 `rollout_status=canary` variant
2. 按 Job 的市场(country/geo)匹配 + `rollout_percent` 流量比例
3. 不在灰度范围/未命中灰度 → 走 `current_variant_id`(旧版)
4. 命中灰度 → 走新 variant(v2)

### 3.2 流量分桶

按 `job_id` 哈希做稳定分桶(同一 Job 永远命中同一 variant,避免中途变):
```
bucket = hash(job_id) % 100
if bucket < rollout_percent: → v2(canary)
else: → v1(current_variant_id)
```
保证:5% 流量稳定走 v2,且重放/重跑同一 Job 不会变 variant。

### 3.3 路由放哪层

> ⚠️ **【决策点 ②】灰度路由在哪做?**
> 三个选项:
> - **A. 中间件管道**:加个 `mw_prompt_resolve` 中间件,Job 创建时就把选中的 variant_id 写进 Job.extra,生图节点直接读。
> - **B. 生图节点 handler 内部**:handler 执行时调路由器选 variant。
> - **C. 独立 PromptRouter 服务**:节点调它,返回 variant。
>
> 我倾向 **A**:Job 创建时就定 variant 并绑定(Job.extra.prompt_variant_id),**整个 Job 生命周期不变**(配置快照原则,跟 template_version 一样)。好处:轨迹里能看这个 Job 用的哪个 variant;重放一致;反馈对照时按 variant 分组清晰。
> **你认可 A 吗?**

### 3.4 影子模式(F2.8)

`rollout_status=shadow` 的 variant:路由时**额外**选它跑一遍,结果存 artefact 标记 `shadow=true`,**不发布**。只记"如果用了 v2 会出什么图",离线对比。M2 接口占位,可空跑。

---

## 4. 生图 DAG 模板(F2.1)

**image_gen_v1** 模板:
```
触发: 运营批量建单 / 定时上新 / 手动
  → extract_info(从商品数据提取类目/卖点/目标市场)  ← ABAC 决定走哪个 prompt
  → generate_image(调生图叶子, 用 Job 绑定的 prompt variant: 正向+负向 body)
       └ [shadow 旁路] 若 prompt 有 shadow variant, 并行跑一份不发布
  → compliance_review(合规审核: 敏感词/正则/裸露/Logo/侵权文字)
       └ 不合规 → 回 generate_image(换 seed/调参, 循环 max_iter) 
  → publish(回传平台/CDN, 存图 URL artefact)
  → [发布后异步] feedback_collect(占位: M2.5 接平台 API 拉下单量)
```

- **循环**:不合规回 generate,max_iter=3,达上限人工 gate(跟 M1 logistics 同模式)。
- **artefact 形态**:
> ⚠️ **【决策点 ③】生图产出的 artefact 怎么存?**
> 图是二进制,不能 inline JSONB。选项:
> - **A. 只存 URL**:生图叶子返回图 URL(它自己存对象存储),artefact `storage=blob_url`,`url=图地址`,`payload={variant_id, seed, prompt_hash}` 记元数据。
> - **B. 存图 base64**:artefact 存 base64,但 PG JSONB 几 MB 图会撑大库,不推荐。
>
> 我倾向 **A**:生图叶子负责存图返 URL,artefact 只存 URL+元数据。符合 M1 artefact 设计(blob_url 字段就是为这个留的)。
> **你认可 A 吗?**

---

## 5. 生图节点 handler

注册到 NodeHandlerRegistry(M1 机制),kind:
- `extract_info`:纯逻辑,从商品 artefact 提取信息,天然幂等
- `generate_image`:调生图叶子(LeafClient),带熔断;**幂等**:checkpoint 存图 URL,重跑不重复生成
- `compliance_review`:规则审核(Guardrail),不合规返回 blocked 触发循环
- `publish`:回传平台,幂等(checkpoint 存「已发布」)

### 5.1 generate_image handler 关键逻辑

```python
@register_handler
class GenerateImageHandler(NodeHandler):
    kind = "generate_image"
    async def run(self, ctx):
        # 幂等: 已生成过?
        if ctx.checkpoint_data.get("image_url"):
            return NodeResult(succeeded, out_artefact_kind="image", 
                            out_artefact_url=ctx.checkpoint_data["image_url"])
        # 读 Job 绑定的 prompt variant(中间件 A 方案写入)
        variant_id = ctx.extra.get("prompt_variant_id")  # 或从 job 读
        prompt = await get_variant(variant_id)
        positive = prompt.body if prompt.kind=="image_positive" else ...
        negative = await get_negative_variant(...)  # 配对的负向 prompt
        # 调生图叶子
        resp = await leaf_client.call("imagegen_sdxl", "generate", 
            payload={"positive": positive, "negative": negative, "seed": ...},
            idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}")
        image_url = resp["image_url"]
        return NodeResult(succeeded, out_artefact_kind="image", out_artefact_url=image_url,
                         checkpoint_data={"image_url": image_url, "variant_id": variant_id},
                         node_snapshot={"variant_id": variant_id, "seed": ...})
```

### 5.2 生图叶子 mock(LEAF_MOCK_IMG)

`LeafClient._mock_response` 加生图分支:
```python
if action == "generate" or leaf_code.startswith("imagegen"):
    return {"image_url": f"mock://image/{idem_key}", "seed": 42}
```
验编排用,真接 SD/即梦按需。

---

## 6. 合规审核节点(F2.4)

### 6.1 M2 用规则审核

复用 ir-ops 的 `SensitiveKeyword` + `SensitiveRegexRule`(guardrail 库已有表,M1 没用)。compliance_review handler:
- 取生图 artefact 的元数据(prompt 文本/图 URL)
- 跑敏感词匹配(正向/负向 prompt 里的违禁词)+ 正则(侵权文字模式)
- 命中 → 返回 blocked + reason,触发循环回 generate
- 全过 → succeeded,放行发布

> ⚠️ **【决策点 ④】合规审核检什么?**
> M2 规则能检 prompt 文本里的违禁词/侵权词。但**图本身的裸露/Logo** 是视觉检测,规则检不了,要调外部审核模型(如阿里云内容安全)。
> - **A. M2 只检 prompt 文本**(规则),视觉审核留 M3
> - **B. M2 就接外部审核 API**(调叶子)
>
> 我倾向 **A**:M2 把审核流程框架搭好(节点+循环+blocked),用规则检 prompt 文本够验编排;真视觉审核接外部 API 是加个叶子调用,留 M3 不影响编排设计。
> **你认可 A 吗?**

### 6.2 审核规则 CRUD

复用 ir-ops `guardrail_api` 的敏感词/正则 CRUD(代码可搬),运营在后台配规则。

---

## 7. 反馈回流接口占位(F2.5)

### 7.1 M2 只做接口框架

```
POST /api/v1/feedback
body: { variant_id, job_id, metrics: {orders, likes, ctr, returns} }
→ 写入 PromptVariant.metrics(jsonb)
```
M2 这个接口能收能存,但**没人调它**(真数据 M2.5 从平台 API 拉)。验"具备对照能力":手动 POST 假反馈 → 查 variant 对照。

### 7.2 灰度对照查询(F2.6)

```
GET /api/v1/prompts/{code}/variants/compare
→ 返回各 variant 的 metrics + 跑了多少 Job + 合规拦截率
```
M2 框架在,真实数据 M2.5。

---

## 8. API 设计

| 接口 | 功能 |
|---|---|
| `POST/GET/PUT /api/v1/prompts` | Prompt CRUD |
| `POST/GET /api/v1/prompts/{code}/variants` | Variant CRUD |
| `POST /api/v1/prompts/{code}/variants/{id}/rollout` | 改灰度状态(canary/full/retired)+ 比例 |
| `POST /api/v1/prompts/{code}/rollback` | 秒级回滚到上个 full variant |
| `GET /api/v1/prompts/{code}/variants/compare` | 灰度对照(各 variant metrics) |
| `POST /api/v1/jobs`(M1 复用) | 建生图 Job(template_code=image_gen_v1) |
| `POST /api/v1/feedback` | 反馈回流占位 |
| `POST/GET /api/v1/compliance/rules` | 合规规则 CRUD(复用 ir-ops) |

---

## 9. 数据层变更(迁移 v002)

| 表 | 变更 |
|---|---|
| `prompt` | 新建(ops 库) |
| `prompt_variant` | 新建(ops 库),含 rollout_* 灰度字段 |
| `Job.extra` | 复用(jsonb,存 prompt_variant_id) |
| `LeafRegistration` | 加一条 imagegen 类型(mock: imagegen_mock) |
| `WorkflowTemplate` | 加 image_gen_v1 模板(seed 脚本) |
| `SensitiveKeyword/RegexRule` | 沿用 ir-ops 表(guardrail 库),M1 没建,M2 建表 |

---

## 10. 复用 M1 清单

| M1 组件 | M2 怎么用 |
|---|---|
| 作业/工作流引擎 | 生图 DAG 直接用,加 handler + 模板 |
| 槽位池 | 生图作业入同一队列(M2.1 可按业务分池,先单池) |
| LeafClient + 熔断 | 生图叶子复用,加 mock 分支 |
| 轨迹(span) | 生图 Job 全程记 span,含 variant_id 在 node_snapshot |
| 中间件管道 | 加 mw_prompt_resolve(A 方案) |
| 幂等 | generate_image 享 checkpoint + 叶子幂等键 |
| 循环重试 | 不合规回 generate(max_iter) |
| 人在环中 gate | 不合规达上限转人工 |
| peewee migrate | v002 迁移加表 |
| API/worker 双进程 | 不变 |

---

## 11. 落地顺序

| 步 | 内容 | 验证 |
|---|---|---|
| 1 | v002 迁移:prompt/prompt_variant 表 + guardrail 敏感词表 | 建表成功 |
| 2 | Prompt API(CRUD + 灰度状态) | 配 v1/v2, 设 canary 5% |
| 3 | PromptRouter + mw_prompt_resolve(决策点②) | 建 Job 看绑定 variant 对不对 |
| 4 | 生图 handler(extract/generate/compliance/publish)+ mock | LEAF_MOCK_IMG 跑通生图 DAG |
| 5 | 灰度对照查询 + 反馈接口占位 | 手 POST 假反馈,查对照 |
| 6 | 影子模式(决策点④) | shadow variant 旁路跑,不发布 |
| 7 | 全量切换 + 秒级回滚 | canary→full, 翻车 rollback |

---

## 12. 待你拍板的决策点汇总

| # | 决策 | 我的倾向 |
|---|---|---|
| ① | Prompt 表放 ops 库还是 guardrail 库 | **ops 库**(跟 Job 同库,编排引用方便) |
| ② | 灰度路由在哪层 | **A 中间件**(Job 创建时绑定 variant,生命周期不变) |
| ③ | 生图 artefact 存法 | **A 只存 URL**(生图叶子存对象存储,artefact 存 URL+元数据) |
| ④ | M2 合规审核范围 | **A 只检 prompt 文本**(规则),视觉审核留 M3 |

这 4 个你拍板(可全用我建议,可改),定了我开写 M2 代码。
