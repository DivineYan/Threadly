# M1 DDL:表定义与迁移脚本

> 本文是 [`m1-tech-design.md`](m1-tech-design.md) §2.3 的精确 DDL 补全。
>
> 数据层:peewee-async(运行时模型) + playhouse.migrate(版本化迁移) + schema_version 表(M1 第一个迁移脚本 v001)。
>
> 字段类型沿用 ir-ops 风格(CharField/TextField/JSONField/BinaryJSONField/IntegerField/SmallIntegerField/BooleanField/DateTimeField/UUIDField)。

---

## 1. 库与代理映射

| 库 | DatabaseProxy | M1 表 | 沿用 ir-ops |
|---|---|---|---|
| ops(新增) | `ops_database_proxy` | job, node_instance, artefact, span, workflow_template, trigger, schema_version | 无(全新) |
| auth(沿用) | `auth_database_proxy` | sys_role, sys_policy, sys_user_attribute, auth_token(沿用) | 是 |
| guardrail(沿用+扩) | `guardrail_database_proxy` | model_config(沿用), leaf_registration(新), sensitive_keyword/regex_rule(沿用,M1 不强用) | 部分沿用 |
| logs(沿用) | `logs_database_proxy` | visit_log, sys_audit_log(沿用) | 是 |

M1 核心是 **ops 库 7 张表**(下方 §2)+ **guardrail 库 leaf_registration**(§3)。

---

## 2. ops 库:7 张核心表

### 2.1 Base 模型(M1 文件 `src/database/models.py`)

```python
class OpsBaseModel(AioModel):
    """ops 库基础模型:自带时间戳。"""
    created_at = DateTimeField(default=datetime.now(timezone.utc))
    updated_at = DateTimeField(default=datetime.now(timezone.utc))

    def save(self, *args, **kwargs):
        self.updated_at = datetime.now(timezone.utc)
        return super().save(*args, **kwargs)

    class Meta:
        database = ops_database_proxy
```

> 风格完全照搬 ir-ops `GuardrailBaseModel` / `AuthBaseModel`。`ops_database_proxy` 在 `database/__init__.py` 的 `DatabaseManager.initialize()` 里绑定。

### 2.2 workflow_template(工作流模板,配置面)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| code | varchar(64) | PK | 模板编码,如 `fulfillment_v1` |
| business | varchar(32) | not null | fulfillment/image/analysis |
| version | integer | not null | 版本号,同 code 多版 |
| nodes | jsonb | not null | 节点定义数组(见下) |
| edges | jsonb | not null | 边定义(顺序/并行/条件/循环) |
| is_active | boolean | default true | 启用 |
| created_by | varchar(100) | not null | 运营账号 |
| created_at | timestamp | not null | |
| updated_at | timestamp | not null | |

**索引**:`idx_wf_business_active (business, is_active)`

**nodes JSON 结构**(列内):
```json
[
  {
    "node_id": "sync",
    "kind": "sync",
    "leaf_config": {"leaf_ref": "shopify_api", "action": "get_order"},
    "retry": 0,
    "timeout_ms": 30000,
    "failure_policy": {"type": "abort"},
    "gate": null
  },
  {
    "node_id": "logistics",
    "kind": "logistics",
    "leaf_config": {"leaf_ref": "logistics_4px"},
    "retry": 3,
    "timeout_ms": 30000,
    "failure_policy": {"type": "fallback", "to": "logistics_yunexpress"},
    "gate": null
  }
]
```

**edges JSON 结构**(列内):
```json
[
  {"from": "sync", "to": "compliance", "type": "seq"},
  {"from": "compliance", "to": "logistics", "type": "seq", "condition": "compliance.result == 'pass'"},
  {"from": "compliance", "to": "__gate__", "type": "seq", "condition": "compliance.result == 'gate'"},
  {"from": "logistics", "to": "logistics", "type": "loop", "condition": "logistics.status == 'failed'", "max_iter": 3},
  {"from": "logistics", "to": "echoback", "type": "seq", "condition": "logistics.status == 'succeeded'"}
]
```

**模型代码**:
```python
class WorkflowTemplate(OpsBaseModel):
    code = CharField(max_length=64, primary_key=True)
    business = CharField(max_length=32)
    version = IntegerField()
    nodes = BinaryJSONField()
    edges = BinaryJSONField()
    is_active = BooleanField(default=True)
    created_by = CharField(max_length=100)

    class Meta:
        table_name = "workflow_template"
        indexes = ((("business", "is_active"), False),)
```

---

### 2.3 trigger(触发器,配置面)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| id | varchar(64) | PK | |
| code | varchar(64) | unique not null | 触发器编码,webhook 路径用 |
| type | varchar(16) | not null | webhook/cron/manual |
| template_code | varchar(64) | not null, FK→workflow_template.code | 触发后建哪个模板的 Job |
| config | jsonb | not null | type 相关配置(见下) |
| is_active | boolean | default true | |
| created_at | timestamp | | |
| updated_at | timestamp | | |

**索引**:`idx_trigger_type_active (type, is_active)`

**config JSON 按 type 不同**(列内):
```json
// type=webhook
{"path": "/webhook/shopify_order", "signature": {"algo": "hmac_sha256", "secret_env": "SHOPIFY_SECRET"}, "event_map": {"order_created": "fulfillment_v1"}}

// type=cron
{"expression": "*/15 * * * *", "params": {"mode": "reconcile"}}

// type=manual
{"allowed_roles": ["ops_admin"]}
```

**模型代码**:
```python
class Trigger(OpsBaseModel):
    id = CharField(max_length=64, primary_key=True)
    code = CharField(max_length=64, unique=True)
    type = CharField(max_length=16)
    template_code = CharField(max_length=64)
    config = BinaryJSONField()
    is_active = BooleanField(default=True)

    class Meta:
        table_name = "trigger"
        indexes = ((("type", "is_active"), False),)
```

> FK 不在 peewee 里强制(`ForeignKeyField` 会引复杂关系),用 `template_code` 字符串引用 + 应用层校验。ir-ops 也是这风格。

---

### 2.4 job(作业,运行时面)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| id | varchar(64) | PK | uuid |
| run_id | varchar(64) | unique not null | trace_id,Span 表对齐 |
| business | varchar(32) | not null | fulfillment/image/analysis |
| template_code | varchar(64) | not null | 配置快照锚点 |
| template_version | integer | not null | 创建时绑定的模板版本 |
| status | varchar(16) | not null, index | queued/running/succeeded/failed/cancelled/timeout |
| priority | smallint | default 100 | 队列排序 |
| trigger_source | varchar(16) | not null | manual/webhook/cron |
| trigger_ref | varchar(128) | null | 事件 id |
| idempotency_key | varchar(128) | unique null | **F1.2 幂等键,webhook 重推去重** |
| current_node_instance_id | varchar(64) | null | **检查点:当前执行到的节点实例** |
| input_artefact_ref | varchar(64) | null | 初始输入 artefact |
| started_at | timestamp | null | |
| finished_at | timestamp | null | |
| error | text | null | 失败原因 |
| extra | jsonb | null | 备用扩展 |
| created_at | timestamp | not null | |
| updated_at | timestamp | not null | |

**索引**:
- `idx_job_status_priority (status, priority)` — 队列扫描主索引
- `idx_job_run_id (run_id)` — unique,轨迹查询
- `idx_job_idem (idempotency_key)` — unique,幂等冲突检测
- `idx_job_business_status (business, status)` — 按业务查作业

**模型代码**:
```python
class Job(OpsBaseModel):
    id = CharField(max_length=64, primary_key=True)
    run_id = CharField(max_length=64, unique=True)
    business = CharField(max_length=32)
    template_code = CharField(max_length=64)
    template_version = IntegerField()
    status = CharField(max_length=16)
    priority = SmallIntegerField(default=100)
    trigger_source = CharField(max_length=16)
    trigger_ref = CharField(max_length=128, null=True)
    idempotency_key = CharField(max_length=128, null=True, unique=True)
    current_node_instance_id = CharField(max_length=64, null=True)
    input_artefact_ref = CharField(max_length=64, null=True)
    started_at = DateTimeField(null=True)
    finished_at = DateTimeField(null=True)
    error = TextField(null=True)
    extra = BinaryJSONField(null=True)

    class Meta:
        table_name = "job"
        indexes = (
            (("status", "priority"), False),
            (("business", "status"), False),
        )
```

**设计要点解释**:

- `idempotency_key` **unique + null**:null 表示该 Job 无幂等约束(手动触发)。PostgreSQL 的 unique 约束允许多个 null,不冲突。webhook 触发的 Job 填 event_id,重推时 insert 抛 IntegrityError → 应用层捕获返回已存在 Job。
- `current_node_instance_id` + 下表 `node_instance.checkpoint_data`:两段式检查点。Job 知道续哪个节点,NodeInstance 知道续节点内哪一步。
- `template_code` + `template_version`:作业创建时绑定版本号,运营改模板不影响在途作业(配置一致性)。

---

### 2.5 node_instance(节点执行实例,运行时面)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| id | varchar(64) | PK | |
| job_id | varchar(64) | not null, index | 属哪个作业 |
| node_id | varchar(64) | not null | 模板内节点 id |
| kind | varchar(32) | not null | sync/compliance/split/logistics/echoback/reconcile |
| status | varchar(16) | not null | pending/running/succeeded/failed/skipped/blocked |
| attempt | smallint | default 0 | 重试次数 |
| parent_node_instance_id | varchar(64) | null | DAG 父(join 等父完成) |
| in_artefact_refs | jsonb | null | 输入 artefact ref 数组 |
| out_artefact_ref | varchar(64) | null | 输出 artefact ref |
| leaf_ref | varchar(64) | null | 调用的 LeafRegistration.code |
| leaf_action | varchar(64) | null | 叶子动作(create_waybill/get_order…) |
| started_at | timestamp | null | |
| finished_at | timestamp | null | |
| duration_ms | integer | null | 耗时 |
| error | text | null | |
| checkpoint_data | jsonb | null | **检查点中间态** |
| iteration | smallint | null | 循环轮次(对齐 Span.iteration) |
| created_at | timestamp | not null | |
| updated_at | timestamp | not null | |

**索引**:
- `idx_ni_job (job_id)` — 查一个作业的所有节点
- `idx_ni_job_status (job_id, status)` — 看作业进度
- `idx_ni_blocked (status)` WHERE status='blocked' — 人工 gate 待审批查询

**模型代码**:
```python
class NodeInstance(OpsBaseModel):
    id = CharField(max_length=64, primary_key=True)
    job_id = CharField(max_length=64)
    node_id = CharField(max_length=64)
    kind = CharField(max_length=32)
    status = CharField(max_length=16)
    attempt = SmallIntegerField(default=0)
    parent_node_instance_id = CharField(max_length=64, null=True)
    in_artefact_refs = BinaryJSONField(null=True)
    out_artefact_ref = CharField(max_length=64, null=True)
    leaf_ref = CharField(max_length=64, null=True)
    leaf_action = CharField(max_length=64, null=True)
    started_at = DateTimeField(null=True)
    finished_at = DateTimeField(null=True)
    duration_ms = IntegerField(null=True)
    error = TextField(null=True)
    checkpoint_data = BinaryJSONField(null=True)
    iteration = SmallIntegerField(null=True)

    class Meta:
        table_name = "node_instance"
        indexes = (
            (("job_id",), False),
            (("job_id", "status"), False),
        )
```

**设计要点**:

- `in_artefact_refs` 用 JSONB 数组(拆单后物流节点收多个子单 ref),`out_artefact_ref` 单值(一节点通常产一个主产出)。
- `checkpoint_data` 例:logistics 节点已向 4PX 发了下单请求但响应没收到 → 存 `{request_sent: true, request_id: "xxx"}` → 续跑时不重发(防重复下单)。
- `iteration` 在创建重试 NodeInstance 时累加(物流换承运商第 2 次重试 = iteration=2),Span 表同字段对齐。

---

### 2.6 artefact(产出 store,运行时面)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| ref | varchar(64) | PK | `art_<uuid>` |
| job_id | varchar(64) | not null, index | |
| node_instance_id | varchar(64) | not null | 谁产的 |
| node_id | varchar(64) | not null | 模板节点 id |
| kind | varchar(32) | not null | order_snapshot/split_result/waybill/reconcile_diff/image_url/analysis_result |
| storage | varchar(16) | not null | inline/blob_url |
| payload | jsonb | null | inline 时存这 |
| url | varchar(512) | null | blob_url 时存对象存储 URL |
| content_type | varchar(64) | null | application/json 等 |
| created_at | timestamp | not null | |

**索引**:`idx_art_job (job_id)`

**模型代码**:
```python
class Artefact(OpsBaseModel):
    ref = CharField(max_length=64, primary_key=True)
    job_id = CharField(max_length=64)
    node_instance_id = CharField(max_length=64)
    node_id = CharField(max_length=64)
    kind = CharField(max_length=32)
    storage = CharField(max_length=16)
    payload = BinaryJSONField(null=True)
    url = CharField(max_length=512, null=True)
    content_type = CharField(max_length=64, null=True)

    class Meta:
        table_name = "artefact"
        indexes = ((("job_id",), False),)
```

**设计要点**:

- M1 全 `storage=inline`,`payload` 存订单快照/运单号/风控结果等(几 KB 量级,PG JSONB 无压力)。
- `url` + `content_type` 为 M2 生图(图存对象存储,这里存 URL)预留,M1 不用但字段在。
- `kind` 已泛化到全业务,M2 加 `image_url`、M3 加 `analysis_result` 不改表。

---

### 2.7 span(执行轨迹,G3,运行时面)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| id | varchar(64) | PK | |
| run_id | varchar(64) | not null, index | 对齐 Job.run_id |
| parent_span_id | varchar(64) | null | 树形父 |
| node_instance_id | varchar(64) | null | 关联节点(叶子 span 才有) |
| kind | varchar(16) | not null | middleware/node/leaf/guard/wait |
| name | varchar(64) | not null | input_guard/logistics_call/... |
| status | varchar(16) | not null | ok/err/blocked/timeout |
| started_at | timestamp | not null | |
| finished_at | timestamp | null | |
| duration_ms | integer | null | |
| node_snapshot | jsonb | null | 关键状态快照(参照 PDFlowLog) |
| iteration | smallint | null | 循环轮次(参照 PDFlowLog.iteration) |
| error | text | null | |
| created_at | timestamp | not null | |

**索引**:
- `idx_span_run (run_id)` — 按 run 查轨迹(主查询路径)
- `idx_span_run_parent (run_id, parent_span_id)` — 组装树形
- `idx_span_status WHERE status != 'ok'` — 异常 span 查询

**模型代码**:
```python
class Span(OpsBaseModel):
    id = CharField(max_length=64, primary_key=True)
    run_id = CharField(max_length=64)
    parent_span_id = CharField(max_length=64, null=True)
    node_instance_id = CharField(max_length=64, null=True)
    kind = CharField(max_length=16)
    name = CharField(max_length=64)
    status = CharField(max_length=16)
    started_at = DateTimeField()
    finished_at = DateTimeField(null=True)
    duration_ms = IntegerField(null=True)
    node_snapshot = BinaryJSONField(null=True)
    iteration = SmallIntegerField(null=True)
    error = TextField(null=True)

    class Meta:
        table_name = "span"
        indexes = (
            (("run_id",), False),
            (("run_id", "parent_span_id"), False),
        )
```

**设计要点**:

- 直接对标 ir-ops `PDFlowLog`(run_id/iteration/node_snapshot 三个字段同名同义),补 parent_span_id/duration_ms/status。
- 写入走后台 `asyncio.create_task`(fire-and-forget),主流程不等写 span;失败仅 warn 不影响 Job。
- `node_snapshot` 例:logistics span 存 `{"carrier": "4px", "waybill_no": "YT123", "cost_rmb": 35}`。

---

### 2.8 schema_version(迁移版本账本,元数据)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| version | integer | PK | 迁移版本号 |
| name | varchar(200) | not null | 迁移描述 |
| applied_at | timestamp | not null default now() | |

**模型代码**:
```python
class SchemaVersion(AioModel):
    version = IntegerField(primary_key=True)
    name = CharField(max_length=200)
    applied_at = DateTimeField(default=datetime.now(timezone.utc))

    class Meta:
        database = ops_database_proxy
        table_name = "schema_version"
```

> 不继承 OpsBaseModel(无需 updated_at)。这是给 migrate_runner 用的,与业务无关。

---

## 3. guardrail 库:leaf_registration(叶子注册,F0.6)

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| id | integer | PK autoincrement | |
| code | varchar(64) | unique not null | shopify_api/logistics_4px/... |
| kind | varchar(16) | not null | platform/logistics/imagegen/llm |
| base_url | varchar(200) | not null | |
| auth_config | jsonb | null | 密钥/签名配置(密钥值引用 env 名,不存明文) |
| enabled | boolean | default true | |
| circuit_state | varchar(16) | not null default 'closed' | closed/open/half_open |
| circuit_opened_at | timestamp | null | 熔断开始时间(算冷却) |
| failure_count | integer | default 0 | 连续失败计数 |
| timeout_ms | integer | default 30000 | |
| retry | smallint | default 0 | |
| fallback_leaf_code | varchar(64) | null | 备用叶子(logistics_4px 挂了切 logistics_yunexpress) |
| meta | jsonb | null | 备用 |
| created_at | timestamp | not null | |
| updated_at | timestamp | not null | |

**索引**:
- `idx_leaf_code (code)` — unique,调用前查
- `idx_leaf_enabled (enabled)` — 启用列表
- `idx_leaf_circuit (circuit_state)` WHERE circuit_state != 'closed' — 熔断中叶子监控

**模型代码**:
```python
class LeafRegistration(GuardrailBaseModel):
    """复用 ir-ops GuardrailBaseModel(自带 created_at/updated_at/save 覆盖)。"""
    id = AutoField()
    code = CharField(max_length=64, unique=True)
    kind = CharField(max_length=16)
    base_url = CharField(max_length=200)
    auth_config = BinaryJSONField(null=True)
    enabled = BooleanField(default=True)
    circuit_state = CharField(max_length=16, default="closed")
    circuit_opened_at = DateTimeField(null=True)
    failure_count = IntegerField(default=0)
    timeout_ms = IntegerField(default=30000)
    retry = SmallIntegerField(default=0)
    fallback_leaf_code = CharField(max_length=64, null=True)
    meta = BinaryJSONField(null=True)

    class Meta:
        table_name = "leaf_registration"
        indexes = (
            (("enabled",), False),
        )
```

**设计要点**:

- 继承 ir-ops `GuardrailBaseModel`(同 `model_config` 同库),复用其 `created_at/updated_at` + `save()` 覆盖。
- `auth_config` 存**密钥的 env 变量名**而非明文(如 `{"api_key_env": "SHOPIFY_API_KEY", "hmac_secret_env": "SHOPIFY_SECRET"}`),明文走环境变量。安全合规。
- `circuit_state` + `failure_count` + `circuit_opened_at` 三字段支撑 §6.2 熔断状态机。M1 单进程:内存里维护实时状态 + 定期回写 DB;调用前优先读内存。
- `fallback_leaf_code` 支持 failure_policy=fallback 时的备用叶子切换(配置驱动,不写 if-else)。

---

## 4. 第一个迁移脚本 v001(M1 文件 `src/database/migrations/ops/v001_initial.py`)

playhouse.migrate 的 `migrate()` 函数形式,与上方模型定义一致:

```python
"""v001: ops 库初始表(job/node_instance/artefact/span/workflow_template/trigger/schema_version) + guardrail leaf_registration"""

from playhouse.migrate import migrate, MySQLSchemaEditor  # 注:PG 用 PostgresqlMigrator


def migrate(migrator, database):
    # ops 库表(实际实现里 migrator 由 PooledPostgresqlDatabase 构造)
    migrator.create_table("workflow_template", [
        ("code", CharField(max_length=64, primary_key=True)),
        ("business", CharField(max_length=32, null=False)),
        ("version", IntegerField(null=False)),
        ("nodes", BinaryJSONField(null=False)),
        ("edges", BinaryJSONField(null=False)),
        ("is_active", BooleanField(default=True)),
        ("created_by", CharField(max_length=100, null=False)),
        ("created_at", DateTimeField(null=False)),
        ("updated_at", DateTimeField(null=False)),
    ])
    migrator.add_index("workflow_template", ("business", "is_active"), False)

    migrator.create_table("trigger", [...])         # 同 §2.3
    migrator.create_table("job", [...])             # 同 §2.4
    migrator.add_index("job", ("status", "priority"), False)
    # ... 其余表 + 索引 ...
    migrator.create_table("schema_version", [
        ("version", IntegerField(primary_key=True)),
        ("name", CharField(max_length=200, null=False)),
        ("applied_at", DateTimeField(null=False)),
    ])
```

> 实际项目里,`v001_initial.py` 会展开所有列定义。上方省略号代表"同 §2.x 字段表逐列填入"。`migrator` 由 `migrate_runner.py` 用目标库 `PooledPostgresqlDatabase` + `playhouse.migrate.PostgresqlMigrator` 构造后传入。

**migrate_runner 执行流**(M1 文件 `src/database/migrate_runner.py`):
```python
def run_migrations(database, migrations_dir="src/database/migrations/ops"):
    database.set_allow_sync(True)
    migrator = PostgresqlMigrator(database)
    # 确保 schema_version 表存在(bootstrap)
    database.execute_sql("""
        CREATE TABLE IF NOT EXISTS schema_version (
            version INTEGER PRIMARY KEY,
            name VARCHAR(200) NOT NULL,
            applied_at TIMESTAMP NOT NULL DEFAULT NOW()
        )
    """)
    cur = database.execute_sql("SELECT COALESCE(MAX(version),0) FROM schema_version").fetchone()
    current = cur[0]
    for mod in sorted(Path(migrations_dir).glob("v*.py")):
        version = int(mod.stem.split("_")[0][1:])  # v001_xxx -> 1
        if version <= current:
            continue
        with database.atomic():  # 单版本事务
            imp = importlib.import_module(f"...{mod.stem}")
            imp.migrate(migrator, database)
            database.execute_sql(
                "INSERT INTO schema_version(version,name) VALUES(%s,%s)",
                (version, mod.stem),
            )
    database.set_allow_sync(False)
```

---

## 5. 字段类型 → PostgreSQL 映射速查

| peewee-async 字段 | PostgreSQL 类型 | 用在 |
|---|---|---|
| `CharField(max_length=N)` | varchar(N) | code/status/name |
| `TextField()` | text | error/description |
| `BinaryJSONField()` | jsonb | nodes/edges/config/payload/node_snapshot |
| `IntegerField()` | integer | duration_ms/failure_count |
| `SmallIntegerField()` | smallint | priority/attempt/iteration/retry |
| `BooleanField(default=...)` | boolean | enabled/is_active/closed |
| `DateTimeField(null=...)` | timestamp | started_at/finished_at/created_at |
| `AutoField()` | serial | leaf_registration.id |
| `UUIDField()` | uuid | (M1 用 CharField(64) 存 uuid 字符串,对齐 ir-ops Job 风格) |

> BinaryJSONField 用 `playhouse.postgres_ext`,ir-ops `models.py` 已 import,M1 沿用。

---

## 6. 待定/可调(M1 实现阶段视负载调)

- 各 `varchar(N)` 的 N 是经验值,实际按真实数据调整(如 `error` 可能要 `text` 而非 varchar)。
- 索引在 M1 跑起来后按 EXPLAIN 调整:`idx_job_status_priority` 是队列扫描主索引,最可能需要优化。
- `idempotency_key` 的生成规则:webhook 触发时 = `f"{trigger_code}:{event_id}"`,手动触发 = null。
- 多 worker(M2 起):`LeafRegistration.circuit_state` 状态共享从"内存+定期回写"升级到"DB 原子更新或 Redis"。
