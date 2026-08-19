"""Database models backed by peewee-async (沿用 ir-ops 同构风格).

M1 表定义详见 docs/m1-ddl.md。ops 库 7 表 + guardrail 库 leaf_registration。
Auth/Logs 库沿用 ir-ops 模型,本文件仅给出 ops/guardrail M1 所需。
"""

from __future__ import annotations

from datetime import datetime, timezone

from peewee import (
    AutoField,
    BooleanField,
    CharField,
    CompositeKey,
    DateTimeField,
    BigIntegerField,
    IntegerField,
    SmallIntegerField,
    TextField,
)
from peewee_async import AioModel
from playhouse.postgres_ext import BinaryJSONField

from peewee import DatabaseProxy  # noqa: E402

# ---- Database proxies (沿用 ir-ops 多库代理模式) ----
ops_database_proxy = DatabaseProxy()
guardrail_database_proxy = DatabaseProxy()
auth_database_proxy = DatabaseProxy()
logs_database_proxy = DatabaseProxy()


# ==================== Base models ====================

def _utcnow() -> datetime:
    """callable default: 每次求值(避免 peewee default=固定值陷阱). 返 naive UTC(PG 存无tz)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class OpsBaseModel(AioModel):
    """ops 库基础模型:自带时间戳(照搬 ir-ops GuardrailBaseModel 风格)."""

    created_at = DateTimeField(default=_utcnow)
    updated_at = DateTimeField(default=_utcnow)

    def save(self, *args, **kwargs):  # type: ignore[override]
        self.updated_at = datetime.now(timezone.utc).replace(tzinfo=None)
        return super().save(*args, **kwargs)

    class Meta:
        database = ops_database_proxy


class GuardrailBaseModel(AioModel):
    """guardrail 库基础模型(沿用 ir-ops)."""

    created_at = DateTimeField(default=_utcnow)
    updated_at = DateTimeField(default=_utcnow)

    def save(self, *args, **kwargs):  # type: ignore[override]
        self.updated_at = datetime.now(timezone.utc)
        return super().save(*args, **kwargs)

    class Meta:
        database = guardrail_database_proxy


# ==================== ops 库:配置面 ====================

class WorkflowTemplate(OpsBaseModel):
    """工作流模板(F0.1 主轴二 配置面). 节点/边用 JSONB 声明式定义."""

    code = CharField(max_length=64, primary_key=True)
    business = CharField(max_length=32)
    version = IntegerField()
    nodes = BinaryJSONField()  # [{node_id, kind, leaf_config, retry, timeout_ms, failure_policy, gate?}]
    edges = BinaryJSONField()  # [{from, to, type, condition?, max_iter?}]
    is_active = BooleanField(default=True)
    created_by = CharField(max_length=100)

    class Meta:
        table_name = "workflow_template"
        indexes = ((("business", "is_active"), False),)


class Trigger(OpsBaseModel):
    """触发器(F0.3 主轴三). webhook/cron/manual 统一表达."""

    id = CharField(max_length=64, primary_key=True)
    code = CharField(max_length=64, unique=True)
    type = CharField(max_length=16)  # webhook/cron/manual
    template_code = CharField(max_length=64)
    config = BinaryJSONField()
    is_active = BooleanField(default=True)

    class Meta:
        table_name = "trigger"
        indexes = ((("type", "is_active"), False),)


# ==================== ops 库:运行时面 ====================

class Job(OpsBaseModel):
    """作业(F0.1 主轴一). 一个履约单 = 一个 Job, 状态机总账."""

    id = CharField(max_length=64, primary_key=True)
    run_id = CharField(max_length=64, unique=True)
    business = CharField(max_length=32)
    template_code = CharField(max_length=64)
    template_version = IntegerField()
    status = CharField(max_length=16)  # queued/running/succeeded/failed/cancelled/timeout
    priority = SmallIntegerField(default=100)
    trigger_source = CharField(max_length=16)  # manual/webhook/cron
    trigger_ref = CharField(max_length=128, null=True)  # event_id
    idempotency_key = CharField(max_length=128, null=True, unique=True)  # F1.2 幂等
    current_node_instance_id = CharField(max_length=64, null=True)  # 检查点
    input_artefact_ref = CharField(max_length=64, null=True)
    started_at = DateTimeField(null=True)
    finished_at = DateTimeField(null=True)
    worker_id = CharField(max_length=64, null=True)
    lease_until = DateTimeField(null=True)
    heartbeat_at = DateTimeField(null=True)
    available_at = DateTimeField(default=_utcnow)
    attempt = IntegerField(default=0)
    error = TextField(null=True)
    extra = BinaryJSONField(null=True)

    class Meta:
        table_name = "job"
        indexes = (
            (("status", "priority"), False),
            (("business", "status"), False),
        )


class NodeInstance(OpsBaseModel):
    """节点执行实例(F0.1 主轴二 运行时). 每步执行档案."""

    id = CharField(max_length=64, primary_key=True)
    job_id = CharField(max_length=64)
    node_id = CharField(max_length=64)
    kind = CharField(max_length=32)
    status = CharField(max_length=16)  # pending/running/succeeded/failed/skipped/blocked
    attempt = SmallIntegerField(default=0)
    parent_node_instance_id = CharField(max_length=64, null=True)  # DAG 父(join)
    in_artefact_refs = BinaryJSONField(null=True)  # 输入 artefact ref 数组
    out_artefact_ref = CharField(max_length=64, null=True)
    leaf_ref = CharField(max_length=64, null=True)
    leaf_action = CharField(max_length=64, null=True)
    started_at = DateTimeField(null=True)
    finished_at = DateTimeField(null=True)
    duration_ms = IntegerField(null=True)
    error = TextField(null=True)
    checkpoint_data = BinaryJSONField(null=True)  # 检查点中间态
    iteration = SmallIntegerField(null=True)  # 循环轮次

    class Meta:
        table_name = "node_instance"
        indexes = (
            (("job_id",), False),
            (("job_id", "status"), False),
        )


class Artefact(OpsBaseModel):
    """artefact store(F0.5). 节点间持久化交接产出."""

    ref = CharField(max_length=64, primary_key=True)
    job_id = CharField(max_length=64)
    node_instance_id = CharField(max_length=64)
    node_id = CharField(max_length=64)
    kind = CharField(max_length=32)
    storage = CharField(max_length=16)  # inline/blob_url
    payload = BinaryJSONField(null=True)
    url = CharField(max_length=512, null=True)
    content_type = CharField(max_length=64, null=True)

    class Meta:
        table_name = "artefact"
        indexes = ((("job_id",), False),)


class Span(OpsBaseModel):
    """执行轨迹(G3, 对标 ir-ops PDFlowLog). 每作业一棵 span 树."""

    id = CharField(max_length=64, primary_key=True)
    run_id = CharField(max_length=64)
    parent_span_id = CharField(max_length=64, null=True)
    node_instance_id = CharField(max_length=64, null=True)
    kind = CharField(max_length=16)  # middleware/node/leaf/guard/wait
    name = CharField(max_length=64)
    status = CharField(max_length=16)  # ok/err/blocked/timeout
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


class Prompt(OpsBaseModel):
    """提示词主表(F2.2). 一个 code 对应一组 variant, 模板拼装(决策⑦B)."""

    id = CharField(max_length=64, primary_key=True)
    code = CharField(max_length=100, unique=True)  # 业务标识, 如 product_image_main
    name = CharField(max_length=200)
    kind = CharField(max_length=32)  # image_positive/image_negative/analysis_jiekou(M3)
    current_variant_id = CharField(max_length=64, null=True)  # 当前全量生效 variant
    geo = CharField(max_length=20, null=True)  # 灰度维度: 市场
    country = CharField(max_length=20, null=True)
    product_type = CharField(max_length=50, null=True)
    is_active = BooleanField(default=True)
    created_by = CharField(max_length=100)

    class Meta:
        table_name = "prompt"
        indexes = ((("code", "is_active"), False),)


class PromptVariant(OpsBaseModel):
    """提示词变体(F2.2 + F2.3 灰度). body 是带 {变量} 占位的模板(决策⑦B).
    rollout_status 灰度状态机; rollout_percent 流量比例(0-100)."""

    id = CharField(max_length=64, primary_key=True)
    prompt_id = CharField(max_length=64)
    version = CharField(max_length=100)  # v1/v2/...
    body = TextField()  # 模板, 含 {product_name}/{category}/{country} 等占位
    description = TextField(null=True)  # 修改记录
    # 灰度元数据(M2 新增)
    rollout_status = CharField(max_length=16, default="draft")  # draft/canary/full/retired
    rollout_percent = IntegerField(default=0)  # 0-100, canary 时生效
    metrics = BinaryJSONField(null=True)  # 反馈对照指标占位(M2.5): {orders, likes, ctr, returns}

    class Meta:
        table_name = "prompt_variant"
        indexes = (
            (("prompt_id",), False),
            (("rollout_status",), False),
            (("prompt_id", "version"), True),  # 同 prompt 下 version 唯一
        )


class ProductImport(OpsBaseModel):
    """产品素材导入批次。"""

    id = CharField(max_length=64, primary_key=True)
    filename = CharField(max_length=255)
    imported_count = IntegerField(default=0)
    rejected_rows = BinaryJSONField(null=True)

    class Meta:
        table_name = "product_import"


class Product(OpsBaseModel):
    """实验可选产品及其供模型识别的素图。"""

    id = CharField(max_length=64, primary_key=True)
    import_id = CharField(max_length=64, null=True, index=True)
    sku = CharField(max_length=128, unique=True)
    name = CharField(max_length=255)
    category = CharField(max_length=128, null=True)
    market = CharField(max_length=20, null=True)
    source_image_data_url = TextField(null=True)
    is_active = BooleanField(default=True)

    class Meta:
        table_name = "product"


class PromptExperiment(OpsBaseModel):
    """一次冻结产品集和版本分流配置的 Prompt 实验。"""

    id = CharField(max_length=64, primary_key=True)
    prompt_id = CharField(max_length=64, index=True)
    name = CharField(max_length=255)
    mode = CharField(max_length=16)  # full/ab
    arms = BinaryJSONField()
    channel_ref = CharField(max_length=128, null=True)
    status = CharField(max_length=32, default="queued")
    collection_error = TextField(null=True)

    class Meta:
        table_name = "prompt_experiment"
        indexes = ((('prompt_id', 'status'), False),)


class ExperimentAssignment(OpsBaseModel):
    """冻结的 SKU 分组和其生图 Job，重试时不重新分桶。"""

    id = CharField(max_length=64, primary_key=True)
    experiment_id = CharField(max_length=64, index=True)
    product_id = CharField(max_length=64)
    sku = CharField(max_length=128)
    arm = CharField(max_length=64)
    variant_id = CharField(max_length=64)
    product_snapshot = BinaryJSONField()
    job_id = CharField(max_length=64, null=True)
    status = CharField(max_length=16, default="queued")
    error = TextField(null=True)

    class Meta:
        table_name = "experiment_assignment"
        indexes = ((('experiment_id', 'arm'), False),)


class ExperimentMetricSnapshot(OpsBaseModel):
    """按实验分组保存的真实业务指标快照。"""

    id = CharField(max_length=64, primary_key=True)
    experiment_id = CharField(max_length=64, index=True)
    arm = CharField(max_length=64)
    source = CharField(max_length=128)
    metrics = BinaryJSONField()

    class Meta:
        table_name = "experiment_metric_snapshot"


class AnalysisResult(OpsBaseModel):
    """分析结论表(M3, 决策③b). 血统三元组: 快照+口径+DAG."""

    id = CharField(max_length=64, primary_key=True)
    run_id = CharField(max_length=64, index=True)
    snapshot_fingerprint = CharField(max_length=64, index=True)  # lineage 1: 数据快照
    snapshot_at = DateTimeField(null=True)
    prompt_variant_id = CharField(max_length=64, index=True)  # lineage 2: 口径 variant
    prompt_version = CharField(max_length=100, null=True)
    dag_template_code = CharField(max_length=64)  # lineage 3: DAG 模板
    dag_version = IntegerField(null=True)
    business = CharField(max_length=32, default="analysis")
    result_type = CharField(max_length=32)  # attribution/trend/prediction
    result = BinaryJSONField()  # {main_cause, breakdown, confidence, sample_count}
    sample_count = IntegerField(default=0)

    class Meta:
        table_name = "analysis_result"
        indexes = (
            (("snapshot_fingerprint", "prompt_variant_id"), False),  # 对比查询主索引
            (("business", "result_type"), False),
        )


class Comment(OpsBaseModel):
    """评论表(多源归一: 各评论源 adapter 拉取后落库于此).

    每条评论带 content_type(adapter 补的业务类型: review/qa/ticket...),
    供分析链路按类型分流. source 记来源adapter(shopee_review/yotpo/...).
    """

    id = AutoField()
    source = CharField(max_length=64, index=True)  # adapter 叶子 code, 如 shopee_review
    external_id = CharField(max_length=128, index=True)  # 源侧 ID(去重用)
    content_type = CharField(max_length=32, default="review")  # adapter 补的业务类型
    product_ref = CharField(max_length=128, null=True)  # 商品标识(SKU/product_id)
    text = TextField()
    rating = SmallIntegerField(null=True)
    is_verified = BooleanField(default=False)
    raw = BinaryJSONField(null=True)  # 源原始数据(留底), 归一字段在上面
    fetched_at = DateTimeField(default=datetime.now(timezone.utc))

    class Meta:
        table_name = "comments"
        indexes = (
            (("source", "external_id"), True),  # 跨源去重唯一键
            (("content_type",), False),
        )


# ==================== ops 库:订单摄入 ====================

class IngestionEvent(OpsBaseModel):
    """Kafka inbox record used to deduplicate at-least-once delivery."""

    id = AutoField()
    event_id = CharField(max_length=64, unique=True)
    topic = CharField(max_length=128)
    partition = IntegerField()
    offset = BigIntegerField()
    processed_at = DateTimeField(default=_utcnow)

    class Meta:
        table_name = "ingestion_event"
        indexes = ((('topic', 'partition', 'offset'), True),)


class OrderSnapshot(OpsBaseModel):
    """Manifest for one scoped order snapshot batch."""

    id = CharField(max_length=64, primary_key=True)
    platform = CharField(max_length=64)
    shop_id = CharField(max_length=64)
    batch_id = CharField(max_length=128)
    expected_count = IntegerField()
    received_count = IntegerField(default=0)
    expected_checksum = CharField(max_length=64, null=True)
    actual_checksum = CharField(max_length=64, null=True)
    deadline_at = DateTimeField()
    status = CharField(max_length=16, default="RECEIVING")
    triggered_job_id = CharField(max_length=64, null=True)

    class Meta:
        table_name = "order_snapshot"
        indexes = ((('platform', 'shop_id', 'batch_id'), True),)


class OrderSnapshotLine(OpsBaseModel):
    """A staged order line belonging to an order snapshot."""

    id = AutoField()
    snapshot_id = CharField(max_length=64)
    line_no = IntegerField()
    order_id = CharField(max_length=128)
    payload = BinaryJSONField()

    class Meta:
        table_name = "order_snapshot_line"
        indexes = (
            (('snapshot_id', 'line_no'), True),
            (('snapshot_id', 'order_id'), True),
        )


class ActiveOrderSnapshot(OpsBaseModel):
    """Current complete snapshot pointer for a platform/shop scope."""

    platform = CharField(max_length=64)
    shop_id = CharField(max_length=64)
    snapshot_id = CharField(max_length=64)

    class Meta:
        table_name = "active_order_snapshot"
        primary_key = CompositeKey("platform", "shop_id")


class OutboxEvent(OpsBaseModel):
    """Reliable trigger record written with snapshot activation."""

    id = AutoField()
    aggregate_type = CharField(max_length=64)
    aggregate_id = CharField(max_length=64)
    event_type = CharField(max_length=64)
    payload = BinaryJSONField()
    status = CharField(max_length=16, default="PENDING")
    published_at = DateTimeField(null=True)

    class Meta:
        table_name = "outbox_event"
        indexes = ((('aggregate_type', 'aggregate_id', 'event_type'), True),)


class SchemaVersion(AioModel):
    """迁移版本账本(给 migrate_runner 用, 与业务无关)."""

    version = IntegerField(primary_key=True)
    name = CharField(max_length=200)
    applied_at = DateTimeField(default=datetime.now(timezone.utc))

    class Meta:
        database = ops_database_proxy
        table_name = "schema_version"


# ==================== guardrail 库:叶子治理 ====================

class LeafRegistration(GuardrailBaseModel):
    """叶子注册(F0.6/G2). 外部 API 通讯录 + 熔断状态."""

    id = AutoField()
    code = CharField(max_length=64, unique=True)
    kind = CharField(max_length=16)  # platform/logistics/imagegen/llm
    base_url = CharField(max_length=200)
    auth_config = BinaryJSONField(null=True)  # {api_key_env, hmac_secret_env}
    enabled = BooleanField(default=True)
    circuit_state = CharField(max_length=16, default="closed")  # closed/open/half_open
    circuit_opened_at = DateTimeField(null=True)
    failure_count = IntegerField(default=0)
    timeout_ms = IntegerField(default=30000)
    retry = SmallIntegerField(default=0)
    fallback_leaf_code = CharField(max_length=64, null=True)
    concurrency_limit = IntegerField(null=True)  # M6: 全局并发上限(null=不限流)
    meta = BinaryJSONField(null=True)

    class Meta:
        table_name = "leaf_registration"
        indexes = ((("enabled",), False),)


class SensitiveKeyword(GuardrailBaseModel):
    """敏感词表(F2.4 合规审核). 命中即 blocked(决策⑥不分级)."""

    id = AutoField()
    word = CharField(max_length=255, unique=True)
    word_normalized = CharField(max_length=255, index=True)  # 小写归一, 匹配用
    category = CharField(max_length=100)  # brand_unauthorized/medical_claim/ad_law/inappropriate
    level = SmallIntegerField(default=2)  # M2 不分级(⑥), 全 blocked; 留字段供后期
    is_active = BooleanField(default=True)

    class Meta:
        table_name = "sensitive_keywords"


class SensitiveRegexRule(GuardrailBaseModel):
    """正则敏感规则表(F2.4 合规审核). 命中即 blocked."""

    id = AutoField()
    rule_name = CharField(max_length=255, unique=True)
    pattern = TextField()
    category = CharField(max_length=100)
    level = SmallIntegerField(default=2)
    is_active = BooleanField(default=True)

    class Meta:
        table_name = "sensitive_regex_rules"


__all__ = [
    "ops_database_proxy",
    "guardrail_database_proxy",
    "auth_database_proxy",
    "logs_database_proxy",
    "OpsBaseModel",
    "GuardrailBaseModel",
    "WorkflowTemplate",
    "Trigger",
    "Job",
    "NodeInstance",
    "Artefact",
    "Span",
    "Prompt",
    "PromptVariant",
    "ProductImport",
    "Product",
    "PromptExperiment",
    "ExperimentAssignment",
    "ExperimentMetricSnapshot",
    "AnalysisResult",
    "Comment",
    "IngestionEvent",
    "OrderSnapshot",
    "OrderSnapshotLine",
    "ActiveOrderSnapshot",
    "OutboxEvent",
    "SchemaVersion",
    "LeafRegistration",
    "SensitiveKeyword",
    "SensitiveRegexRule",
]
