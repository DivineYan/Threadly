# M3 现状:运营数据分析管线 + 数据快照 lineage

| 项 | 内容 |
|---|---|
| 阶段 | M3(分析 + 血统) |
| 日期 | 2026-08-12 |
| 状态 | 核心全通(分析全流程/口径对比/回填/cron 触发全验证) |

---

## 1. 已实现功能

### 1.1 分析 DAG(F3.1, analysis_v1)
snapshot → cleanse → shard → infer(分片并发) → aggregate → persist
- **snapshot**:锁数据快照(mock 100 条评论,决策①c)+ 指纹(sha256)
- **cleanse/shard**:纯数据变换(去重/标准化/分片~50条)
- **infer**:**核心**。分片并发(asyncio.gather + Semaphore=5)+ 分片级 checkpoint(决策②a,挂了续片不重头)+ LLM 幂等键
- **aggregate**:聚合各分片归因(标签计数 + 主因 + 置信度)
- **persist**:落 analysis_result 表,绑血统三元组

### 1.2 数据快照 + lineage(F3.2/F3.3,决策③b)
- snapshot 指纹锁定:同批数据 → 同指纹(幂等)
- **analysis_result 表**:每行绑三元组
  - `snapshot_fingerprint`(数据) + `prompt_variant_id`(口径) + `dag_template_code/version`(流程)
- 可重放/回填/对比的前提

### 1.3 口径灰度对比(F3.5,决策④a)
- 运营显式指定 variant(不走 M2 哈希分桶,job_api 加 prompt_variant_id)
- 两个独立 Job 共享同一快照指纹 → 查表对比
- API: `GET /analysis/compare?snapshot={fp}` 返回各口径结论
- 已验证: v1/v2 同 fp(e28e0f8159cf2e38),对比查询返回两版 breakdown(注:mock LLM 不区分口径,结论相同;真 LLM 会据口径差异)

### 1.4 回填(F3.8)
- API: `POST /analysis/backfill {snapshot_fingerprint, prompt_variant_id}`
- 取历史 snapshot artefact → 建新分析 Job(指定 variant + 快照数据)
- 前提:历史快照未过 TTL(90天)或 protected(§9 决策 3)
- 已验证: 回填 Job 建成功

### 1.5 DbPollScheduler(F3.7,决策⑤a,补 M1 第 8 项)
- 实现 TriggerScheduler 接口 + DbPollScheduler(croniter 轮询)
- 轮询 Trigger 表 type=cron,到点建 Job,幂等(idempotency_key + last_fired_at)
- worker 起 JobManager + DbPollScheduler 两循环
- **已验证**: cron trigger(* * * * *) → 自动建分析 Job → succeeded → 结论落库

### 1.6 反馈对照框架(M3 不强需)
- analysis_result 即结论数据,直接查表对比(不像生图要外部下单量反馈)

---

## 2. 验收结果

| # | 场景 | 结果 | 证据 |
|---|---|---|---|
| 1 | 分析全流程 | ✅ | 6 节点全succeeded, 结论落库 main=logistics, breakdown{logistics:66%,price:22%,quality:12%} |
| 2 | 数据快照+lineage | ✅ | snapshot fingerprint=e28e0f8159cf2e38, analysis_result 绑三元组 |
| 3 | 分片并发+断点续算 | ✅(逻辑) | 100条分2片并发跑(Semaphore=5), 分片级checkpoint; 未实测断点(M2同款残留问题) |
| 4 | 口径对比(v1 vs v2) | ✅(框架) | 同fp两Job, compare API 返回两版结论; mock不区分口径(真LLM才会) |
| 5 | 回填 | ✅ | historical snapshot + 新variant → 新Job建成功 |
| 6 | cron 定时触发 | ✅ | DbPollScheduler 到点自动建分析Job, succeeded, 结论落库 |

### 实测命令

```powershell
$env:LEAF_MOCK="true"
.venv\Scripts\python -m src.engine.worker    # 终端1(含DbPollScheduler)
.venv\Scripts\python main.py                  # 终端2
# 手动分析(v1 口径)
curl -X POST http://127.0.0.1:8000/api/v1/analysis/run -H "Content-Type: application/json" ^
  -d "{\"prompt_variant_id\":\"pv_attr_v1\"}"
# v2 口径(同快照对比)
curl -X POST http://127.0.0.1:8000/api/v1/analysis/run -H "Content-Type: application/json" ^
  -d "{\"prompt_variant_id\":\"pv_attr_v2\"}"
# 对比
curl "http://127.0.0.1:8000/api/v1/analysis/compare?snapshot=e28e0f8159cf2e38"
# cron 触发器
curl -X POST http://127.0.0.1:8000/api/v1/triggers -H "Content-Type: application/json" ^
  -d "{\"code\":\"nightly\",\"type\":\"cron\",\"template_code\":\"analysis_v1\",\"config\":{\"expression\":\"* * * * *\",\"params\":{\"prompt_variant_id\":\"pv_attr_v1\"}}}"
# 回填
curl -X POST http://127.0.0.1:8000/api/v1/analysis/backfill -H "Content-Type: application/json" ^
  -d "{\"snapshot_fingerprint\":\"e28e0f8159cf2e38\",\"prompt_variant_id\":\"pv_attr_v2\"}"
```

---

## 3. 踩坑记录(M3)

### 坑 1: hashlib 函数内 import 致 UnboundLocalError
- **现象**: infer 节点 `UnboundLocalError: cannot access local variable 'hashlib'`
- **原因**: _mock_response 里 imagegen 分支 `import hashlib` 函数内导入, LLM 分支先用未定义
- **解**: hashlib 提到模块顶层 import

### 坑 2: cron 触发 aware/naive datetime 比较 TypeError
- **现象**: `can't compare offset-naive and offset-aware datetimes`, cron 永不触发
- **原因**: `datetime.utcnow()`(naive UTC) vs `t.created_at`(PG 读出本地 aware) vs croniter 返回类型不一致
- **解**: 全用本地 naive `datetime.now()`, created_at 转 naive, fire 时单独 aware 写库

### 坑 3: cron Job prompt_variant 绑定字段名不匹配
- **现象**: cron 建的 Job failed(infer 无 variant)
- **原因**: _fire 写 `extra={"prompt_variant_override_id"}`, pipeline 读 `prompt_variant_id_explicit`, 不匹配
- **解**: _fire 直接查 variant 构造完整 prompt_variant dict 写 extra(跟中间件格式一致)

---

## 4. M3"最厚"在哪(已落地)

| 能力 | 实现 |
|---|---|
| 批量分片并发 | infer 节点 gather N 片 + Semaphore |
| 分片级断点续算 | checkpoint_data[f"shard_{i}_done"] |
| 数据快照版本化 | snapshot 指纹(sha256)锁定 |
| lineage 血统三元组 | analysis_result 绑 [快照+口径+DAG] |
| 同数据不同口径对比 | 两 Job 共享 fingerprint, compare API |
| 回填 | 历史 snapshot artefact + 新 variant 重算 |
| 定时批调度 | DbPollScheduler(croniter) 补 M1 第 8 项 |

这些是 M1/M2 都没碰过的数据工程 + 批处理深度, 纯后端不撞 AI 产品.

---

## 5. M3 新增文件

```
src/database/migrations/ops/v003_analysis.py
src/database/models.py (+AnalysisResult)
src/analysis/ handlers.py templates.py __init__.py
src/api/analysis_api.py
src/engine/scheduler/base.py (TriggerScheduler + DbPollScheduler)
src/engine/pipeline.py (+prompt_variant_id_explicit 支持)
src/api/job_api.py (+prompt_variant_id 字段)
src/leaf/client.py (+LLM mock 分支, hashlib 顶层)
src/engine/worker.py (+DbPollScheduler 集成)
scripts/init_m1.py (+seed_analysis: 模板/口径/llm 叶子)
```

---

## 6. 下一步

M3 核心完成. 可选:
- 提交 M3 基线(git, 等用户授权)
- 真接 LLM API(替换 mock, 验口径差异)
- 真接评论数据源(替换 mock 100 条)
- 快照 TTL 清理实现(90天 + protected, §9 决策 3, M3 留占位)
