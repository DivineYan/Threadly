# M2 现状:生图全流程 + Prompt 灰度

| 项 | 内容 |
|---|---|
| 阶段 | M2(生图 + 灰度) |
| 日期 | 2026-08-11 |
| 状态 | 核心已通(灰度分流 + 生图全流程 10/10 succeeded, 干净复现) |

---

## 1. 已实现功能

### 1.1 Prompt 版本管理(F2.2)
- `Prompt` + `PromptVariant` 表(ops 库, v002 迁移)
- variant `rollout_status` 状态机: draft → canary → full → retired
- `rollout_percent` 流量比例(0-100)
- `metrics` jsonb 字段(反馈对照占位, M2.5 填)

### 1.2 灰度路由 = 新旧更替(F2.3, 决策②中间件)
- `mw_prompt_resolve` 中间件: Job 创建时按 `hash(job_id) % 100 < rollout_percent` 选 canary, 否则走 full(current_variant_id)
- **稳定分桶**: 同 job_id 永远命中同 variant(重放/重跑一致)
- variant 写入 `Job.extra.prompt_variant`, 整 Job 生命周期不变(配置快照)
- **已验证**: 20 Job → v1:19 v2:1; 10 Job → v1:9 v2:1; 5 Job → v1:5(canary 5% 命中概率符合)
- API: `POST /prompts/{code}/variants/{id}/rollout` 改灰度状态 + 比例
- **秒级回滚**: `POST /prompts/{code}/rollback` → canary 置 retired + current 切回 full

### 1.3 生图 DAG(F2.1, 决策⑦B 模板拼装)
模板 `image_gen_v1`: extract_info → generate_image → compliance_review → publish
- **generate_image**: 读 `Job.extra.prompt_variant.body` 模板, 填商品变量 `{product_name}/{category}/{country}` 拼实际 prompt → 调生图叶子(LeafClient, mock 返假图 URL)
- **compliance_review**(决策④⑤⑥⑧): 每次生成前检拼装后 prompt 文本, 过 SensitiveKeyword(子串)+SensitiveRegexRule(正则), 命中即 blocked(不分级), 透传 image artefact 给 publish
- **publish**: 回传平台(调 upload_media 叶子), 幂等(checkpoint 存 published)
- artefact 存 URL(决策③): 图 URL 在 `Artefact.url`, payload 存 prompt_actual 元数据

### 1.4 合规审核(F2.4)
- `SensitiveKeyword` + `SensitiveRegexRule` 表(guardrail 库, v002 迁移)
- `check_text()`: 敏感词子串匹配(小写归一) + 正则 IGNORECASE
- 命中返回 blocked, 节点 failure_policy=abort(M2 简化, 不做生成循环)
- 基础规则已灌: AirPods(未授权品牌)/治愈(医疗)/最佳(广告法)/sexy(不当)

### 1.5 反馈回流占位(F2.5)
- `POST /prompts/{code}/feedback` 接口可收可存(写 variant.metrics)
- `GET /prompts/{code}/variants/compare` 对照查询框架
- M2 无人调(真数据 M2.5 接平台 API)

### 1.6 影子模式(F2.8)
- 路由层 `resolve_variant` 预埋 shadow 态(M2 未完整实现旁路跑, 接口在)

---

## 2. 验收结果

| # | 场景 | 结果 | 证据 |
|---|---|---|---|
| 1 | prompt 版本管理 | ✅ | v1(full)+v2(canary 5%) 灌入, CRUD API 通 |
| 2 | 灰度分流(新旧更替) | ✅ | 20 Job → v1:19 v2:1; 哈希分桶稳定 |
| 3 | 生图全流程(LEAF_MOCK) | ✅ 10/10 succeeded(干净复现) | extract→generate→compliance→publish 全通; 早期 3/10 failed 经查为改代码+重启的 NodeInstance 残留, 非竞态 |
| 4 | 合规审核拦截 | ✅ 通过 | product_name="AirPods Pro Case" → compliance blocked, 命中 brand_unauthorized, Job 挂 running |
| 5 | 秒级回滚 | ✅ 通过 | v2 canary 30% 分流(20单 ~6 v2) → rollback → v2 retired; 回滚后 15 新单全 v1 |
| 6 | 反馈对照 | ✅(框架) | feedback/compare 接口通; 无真数据 |
| 7 | 影子模式 | ✅ 通过 | v2 标 shadow → 影子旁路节点并行跑(generate_image_shadow+compliance_review_shadow), 产 shadow=True artefact, 不接 publish 不发布; 无 shadow variant 时影子节点 skipped |
| 8 | 生图熔断 | ✅(复用 M1) | LeafClient+熔断器复用; LEAF_MOCK=false 验故障 |

### 实测命令(可复现)

```powershell
$env:LEAF_MOCK="true"
.venv\Scripts\python -m src.engine.worker    # 终端1
.venv\Scripts\python main.py                  # 终端2
# 建生图 Job
curl -X POST http://127.0.0.1:8000/api/v1/jobs -H "Content-Type: application/json" ^
  -d "{\"template_code\":\"image_gen_v1\",\"payload\":{\"product_name\":\"W1\",\"category\":\"electronics\",\"country\":\"US\"},\"trigger_source\":\"manual\"}"
# 查 variant 分布
.venv\Scripts\python -c "...查 Job.extra.prompt_variant..."
# 改灰度比例
curl -X POST http://127.0.0.1:8000/api/v1/prompts/product_image_main/variants/{v2_id}/rollout ^
  -H "Content-Type: application/json" -d "{\"status\":\"canary\",\"percent\":50}"
# 回滚
curl -X POST http://127.0.0.1:8000/api/v1/prompts/product_image_main/rollback
```

---

## 3. 待补(非阻塞)

| # | 项 | 状态 | 影响 |
|---|---|---|---|
| A | ~~publish 拿不到图~~ | ✅ 已查明非竞态: 开发期改代码+重启致 NodeInstance 残留; 干净复现 10/10 succeeded | 无, 代码是对的 |
| B | 合规拦截实测 | ✅ 通过 | AirPods 命中 blocked |
| C | 回滚实测 | ✅ 通过 | canary 30%→rollback→v2 retired, 新单全 v1 |
| D | 影子模式 | ✅ 通过(b2) | DAG 旁路分支, 6节点全跑, shadow artefact 不发布 |
| E | 合规循环回 generate | M2 简化为 abort, 未做"不合规换seed重试" | F2.1 循环未完 |

---

## 4. M2 新增文件

```
src/database/migrations/ops/v002_prompt.py
src/database/migrations/guardrail/v002_compliance.py
src/database/models.py (+Prompt/PromptVariant/SensitiveKeyword/SensitiveRegexRule)
src/services/prompt_service.py
src/api/prompt_api.py
src/engine/prompt_router.py
src/engine/pipeline.py (+mw_prompt_resolve + ctx 字段)
src/engine/node_handler.py (+prompt_variant 字段)
src/engine/workflow_runner.py (ctx 传 prompt_variant)
src/imagegen/ compliance.py handlers.py templates.py __init__.py
src/leaf/client.py (+生图 mock)
scripts/init_m1.py (+seed_imagegen)
```

---

## 5. 下一步

1. **修 A(publish 竞态)** — 定位 compliance out_artefact_ref 偶空原因, 提到 10/10 succeeded
2. **补合规拦截实测** — 用含"AirPods"的 product_name 建单, 验 blocked
3. **补回滚实测** — canary→rollback 验 current 切回
4. 之后进 M3(分析 + 数据快照 lineage)
