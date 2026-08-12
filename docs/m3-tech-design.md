# M3 技术设计:运营数据分析管线 + 数据快照 lineage

| 项 | 内容 |
|---|---|
| 阶段 | M3(分析 + 血统) |
| 依据 | PRD §4.3(F3.1-F3.8)+ §7 M3 + §9 决策 3(快照 TTL 90 天+实验保护) |
| 范围 | 分析 DAG(快照→清洗→分片→并发推断→聚合→落库)+ 数据快照 lineage + 口径灰度对比 + DbPollScheduler(M1 预埋补实现) |
| 复用 M1/M2 | 引擎(作业/工作流/槽位/熔断/轨迹/管道)+ Prompt 灰度路由(M2)+ 双进程 + peewee migrate |

---

## 1. M3 范围与边界

### 1.1 做(对齐 PRD §4.3)

- **分析 DAG**:snapshot→cleanse→shard→infer(分片并发)→aggregate→persist→alert(F3.1)
- **数据快照**:每批锁定数据版本(时间戳+指纹),lineage 起点(F3.2)
- **lineage 血统**:结果 = f(数据快照版本, prompt 口径 variant, DAG 版本)三元组可追溯(F3.3)
- **口径 prompt 版本+灰度**:复用 M2 灰度路由,口径变体(F3.4)
- **同快照口径对比**:两个独立 Job 共享快照 ID,查表对比结论(F3.5,决策④a)
- **分片并发 + 断点续算**:分片级 checkpoint,LLM 贵不重头(F3.6,决策②a)
- **定时批 + 增量**:DbPollScheduler(M1 预埋补实现,决策⑤a)+ webhook 增量(F3.7)
- **回填**:历史快照 + 新口径 prompt 重算,补历史结论(F3.8)
- **数据快照留存**:TTL 90 天 + 实验引用快照受保护(§9 决策 3)

### 1.2 不做(留后期)

- **真数据源接入**:M3 用 mock 评论文本(决策①c),真接评论/客诉 API 留后期(接口预埋)
- **自动达标判定**:口径对比的"哪个口径更好"由运营看 dashboard 定,不自动切(M3 是辅助,人决策)
- **复杂聚合模型**:M3 聚合是简单分类计数(LLM 返回标签 → 统计),不上聚类算法
- **分布式分片**:M3 单 worker 分片并发(asyncio.gather),跨机分布式留后期

### 1.3 M3 完成标志

运营在后台:触发一次分析(定时/手动)→ mock 评论快照 → 分片并发跑 LLM 推断 → 聚合落库(绑血统)→ dashboard 查结论;起新口径 v2 → 跑同快照 → 对比 v1/v2 归因差异;历史快照回填新口径。

---

## 2. 分析 DAG 模板(analysis_v1)

**analysis_v1**:
```
触发(定时批 cron / webhook 增量 / 手动)
  → snapshot(锁数据快照: 时间戳+指纹, 产 snapshot artefact)
  → cleanse(清洗: 去重/标准化, 产 cleansed artefact)
  → shard(分片: 切 N 片, 每片 ~50 条, 产 shard 列表 artefact)
  → [并发] infer(分片并发调 LLM, 用口径 prompt variant, 每片产 partial_result)
       └ 分片失败 → checkpoint 该分片, 断点续算(不重头)
  → aggregate(聚合 N 片 partial_result → 归因统计, 产 analysis_result)
  → persist(落库 analysis_result 表, 绑血统三元组)
  → alert(异常结论告警, 占位)
```

**节点 kind**:
- `snapshot`:锁快照(时间戳+数据指纹),产 snapshot artefact。天然幂等(同批数据同快照)。
- `cleanse`:清洗(去重/标准化),纯数据变换,天然幂等。
- `shard`:分片(切 N 片),纯数据变换。
- `infer`:**核心**:分片并发调 LLM,用口径 prompt(模板拼装,复用 M2 模式)。**分片级幂等**:checkpoint 存已推断的分片结果,断点续算。
- `aggregate`:聚合各分片结论(标签计数/归因汇总)。
- `persist`:落 analysis_result 表(绑血统)。

### 2.1 分片并发的实现(决策②a)

infer 节点**不是跑一次**,而是该节点内 `asyncio.gather` 并发跑所有分片:
```
infer handler:
  shards = ctx.in_artefacts[0]["payload"]["shards"]  # N 片
  results = []
  for i, shard in enumerate(shards):
      # 分片级幂等: checkpoint 存已完成分片
      if ctx.checkpoint_data.get(f"shard_{i}_done"):
          results.append(ctx.checkpoint_data[f"shard_{i}_result"])
          continue
      resp = await leaf_client.call("llm_analyze", "infer",
          payload={"texts": shard, "prompt": prompt_actual},
          idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}:{i}")
      ctx.checkpoint_data[f"shard_{i}_done"] = True
      ctx.checkpoint_data[f"shard_{i}_result"] = resp
      results.append(resp)
  return NodeResult(succeeded, out_artefact_kind="partial_results", payload={"results": results})
```
- 分片并发用 `asyncio.gather`(受 LeafClient 熔断+限流保护)
- 分片级 checkpoint:每片完成即写 checkpoint_data,挂了续跑跳过已完成片
- M3 用 `asyncio.gather` 控并发上限(Semaphore,防 LLM 限流)

---

## 3. 数据快照 + lineage(决策③b,核心血统)

### 3.1 数据快照机制

**快照 = 分析对象(评论/客诉)的版本化冻结**:
- snapshot 节点:拉数据(mock 生成 N 条评论)→ 计算指纹(sha256 of 排序后数据)→ 产 `snapshot` artefact,payload 含 `{data, fingerprint, snapshot_at}`
- 同一批数据 → 同指纹 → 复用快照(幂等)
- M3 mock:mock 评论数据(50-200 条,含差评/物流投诉/质量投诉等标签倾向)

### 3.2 analysis_result 表(决策③b,专门表)

```
AnalysisResult:
  id (varchar 64, pk)
  run_id (varchar 64, index)              # Job.run_id
  snapshot_fingerprint (varchar 64, index)  # 数据快照指纹(lineage 1)
  snapshot_at (timestamp)                 # 快照时间
  prompt_variant_id (varchar 64, index)    # 口径 variant(lineage 2)
  prompt_version (varchar 100)            # 口径版本号
  dag_template_code (varchar 64)          # DAG 模板(lineage 3)
  dag_version (int)                       # DAG 版本
  business (varchar 32)                   # analysis
  result_type (varchar 32)                # attribution/trend/prediction
  result (jsonb)                          # 结论: {main_cause: "logistics", breakdown: {...}, confidence: 0.8}
  sample_count (int)                      # 样本数
  created_at (timestamp)
```
索引:`idx_ar_snapshot_prompt (snapshot_fingerprint, prompt_variant_id)` — 同快照不同口径对比查询主索引。

### 3.3 血统三元组

每个 AnalysisResult 行绑定:
1. `snapshot_fingerprint` — 哪批数据
2. `prompt_variant_id` + `prompt_version` — 哪版口径
3. `dag_template_code` + `dag_version` — 哪版流程

三者构成血统,可重放/回填/对比。

### 3.4 快照留存(§9 决策 3)

- 默认 TTL 90 天(覆盖一季度回填)
- 被"口径对比实验"引用过的快照 → 标 `protected`,不受 TTL 清理
- 清理任务:cron 定期删 90 天前且非 protected 的快照 artefact + 对应 AnalysisResult

---

## 4. 口径灰度对比(决策④a,核心硬核)

### 4.1 两个独立 Job 共享快照

**对比场景**:运营有口径 v1(差评归因旧版),想试 v2:
1. 触发分析 Job A(template=analysis_v1, prompt 口径 variant=v1)
2. 触发分析 Job B(template=analysis_v1, prompt 口径 variant=v2)
3. **关键**:Job A 和 Job B 的 snapshot 节点产同指纹快照(同批 mock 数据 → 同指纹)→ 两 Job 的 AnalysisResult 行 `snapshot_fingerprint` 相同
4. 查 `WHERE snapshot_fingerprint=X` → 拿到 v1/v2 两行结论 → 对比

### 4.2 对比 API

```
GET /api/v1/analysis/compare?snapshot={fingerprint}
→ 返回 [{variant: v1, result: {main_cause: logistics}}, {variant: v2, result: {main_cause: quality}}]
```
运营看差异:"v1 说差评主因是物流(62%), v2 说是质量(55%)" → 决定口径要不要切。

### 4.3 与 M2 灰度的关系

M2 生图灰度是"同一个 Job 流量分桶选 variant"。M3 口径对比是**两个 Job 各自绑指定 variant,共享快照**。不一样——因为对比要求"同数据不同口径",而 M2 是"不同数据(不同 Job)各走各 variant"。

所以 M3 的 prompt variant 绑定方式:
- Job 创建时运营**显式指定** variant_id(不像 M2 走哈希分桶)
- 或用 M2 的灰度路由(canary 部分走 v2),但对比要"全量 v1 vs 全量 v2"两 Job

**M3 简化**:运营在 API 指定 `prompt_variant_id`,不走路由(路由是 M2 生图那套同 prompt 自动分流;分析是要主动选口径对比)。

---

## 5. 回填(F3.8)

运营拿历史快照 + 新口径重算:
```
POST /api/v1/analysis/backfill
body: {snapshot_fingerprint: "abc", prompt_variant_id: "v2"}
→ 找历史 snapshot artefact(by fingerprint) → 建新 Job(用指定 variant + 该快照数据) → 跑分析 → 落新 AnalysisResult
```
前提:历史快照还在(未过 TTL 或 protected)。这是 lineage 的价值——历史可重算。

---

## 6. DbPollScheduler 实现(决策⑤a,补 M1 预埋)

### 6.1 接口(M1 m1-tech-design §5.2 预埋)

```python
class TriggerScheduler(ABC):
    async def register(self, trigger: Trigger) -> None: ...
    async def unregister(self, trigger_code: str) -> None: ...
    async def list_active(self) -> list[Trigger]: ...
```

### 6.2 DbPollScheduler(M3 最小实现)

```python
class DbPollScheduler(TriggerScheduler):
    """轮询 Trigger 表 type=cron 的行, 到点建 Job.
    精度: 轮询间隔(默认 60s), 满足分钟级(对账/每日分析).
    M2/M3 可换 ApsSchedulerAdapter, 上层无感."""
    async def start(self):
        while not self._stop.is_set():
            triggers = await Trigger.select().where(
                Trigger.type=="cron", Trigger.is_active==True
            ).aio_execute()
            for t in triggers:
                if self._should_fire(t):  # 算 cron 表达式下次触发
                    await self._create_job(t)  # 建 Analysis Job
            await asyncio.sleep(self.poll_interval)
```

- cron 表达式解析:用 `croniter` 库(轻量,纯 Python)
- 幂等:同 trigger 同时刻只建一个 Job(check last_fired_at)
- worker 进程起 scheduler(跟 JobManager 并行跑)

### 6.3 worker 集成

worker.py 起 JobManager + DbPollScheduler 两个循环。

---

## 7. 数据层变更(迁移 v003)

| 表 | 变更 |
|---|---|
| `analysis_result` | 新建(ops 库) — 血统三元组 + 结论 |
| `snapshot_artefact` | 复用 Artefact(kind="snapshot", payload 含 fingerprint+data) — 不新建表 |
| `Job.extra` | 复用(存 prompt_variant_id + snapshot_fingerprint) |
| `LeafRegistration` | 加 `llm_analyze` 类型(mock) |
| `WorkflowTemplate` | 加 analysis_v1 模板 |
| `Prompt` | analysis 口径 prompt(如 review_attribution)+ variant |

---

## 8. API 设计

| 接口 | 功能 |
|---|---|
| `POST /api/v1/analysis/run` | 手动触发分析(指定 prompt_variant_id + 数据范围) |
| `GET /api/v1/analysis/results` | 查分析结论(按 snapshot/variant/business 筛) |
| `GET /api/v1/analysis/compare?snapshot={fp}` | 同快照不同口径对比 |
| `POST /api/v1/analysis/backfill` | 历史快照 + 新口径回填 |
| `GET /api/v1/analysis/snapshots` | 查历史快照(回填用) |
| `POST /api/v1/triggers`(M1) | 配 cron 触发器(type=cron, template=analysis_v1) |

---

## 9. 复用 M1/M2 清单

| M1/M2 组件 | M3 怎么用 |
|---|---|
| 作业/工作流引擎 | 分析 DAG 直接用,加 handler + 模板 |
| 槽位池 | 分析 Job 入同一队列(或 M3 起按业务分池) |
| LeafClient + 熔断 | LLM 叶子复用,加 mock 分支(返回假归因) |
| 轨迹(span) | 分析 Job 全程记 span,含 variant/snapshot 在 node_snapshot |
| 中间件管道 | 复用(M3 prompt_variant 运营指定,不走路由分桶) |
| 幂等 | infer 分片级 checkpoint + LLM 幂等键 |
| peewee migrate | v003 迁移加 analysis_result |
| API/worker 双进程 | worker 加 DbPollScheduler |
| M2 Prompt 灰度 | 口径 variant 版本管理复用,对比是两 Job 共享快照 |

---

## 10. 落地顺序

| 步 | 内容 | 验证 |
|---|---|---|
| 1 | v003 迁移:analysis_result 表 | 建表 |
| 2 | analysis handler(snapshot/cleanse/shard/infer/aggregate/persist)+ mock LLM | LEAF_MOCK 跑通分析 DAG |
| 3 | analysis_v1 模板 + seed + mock 评论数据 | 单 Job 分析跑通,结论落库绑血统 |
| 4 | 口径对比 API + 两 Job 共享快照对比 | v1 vs v2 归因差异可查 |
| 5 | 回填 API | 历史快照 + 新口径重算 |
| 6 | DbPollScheduler 实现 + cron 触发 | 定时批自动跑分析 |
| 7 | 快照 TTL 清理(90 天 + protected) | 占位/留后期实跑 |

---

## 11. M3“最厚”在哪(对照后端工程深度)

| 能力 | M1/M2 有无 | M3 实现 |
|---|---|---|
| 批量分片并发 | 无 | infer 节点 gather N 片, Semaphore 限并发 |
| 断点续算(分片级) | 节点级有 | 分片级 checkpoint,挂了续片不重头 |
| 数据快照版本化 | 无 | snapshot 指纹锁定,同数据同快照 |
| lineage 血统三元组 | 无 | analysis_result 绑 [快照+口径+DAG] |
| 同数据不同口径对比 | 无(生图是不同 Job 各走 variant) | 两 Job 共享快照,查表对比 |
| 回填(历史重算) | 无 | 历史快照 + 新口径重算 |
| 定时批调度 | M1 预埋未实现 | DbPollScheduler 补实现 |

这 7 项是 M1/M2 都没碰过的**数据工程 + 批处理**深度,纯后端老本行,不撞任何 AI 产品(LLM 是叶子)。
