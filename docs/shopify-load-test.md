# Shopify 订单端到端压测

这套压测区分两个指标：

- `webhook.requests_per_second`：API 每秒可靠接收并落库的 Shopify 推送数。
- `orders.completed_per_second`：首个 Job 创建到最后 Job 完成期间，每秒完成的唯一订单数；
  使用服务端时间，不包含压测客户端轮询耗时，适合描述业务承载量。

## 1. 启动可控 Shopify 模拟器

```powershell
python scripts/shopify_mock.py --latency-ms 200 --failure-rate 0.01 --rate-limit 100
```

模拟器支持接口延迟、随机 503、每秒限流和 `X-Idempotency-Key` 重放去重。

若要让履约流程调用模拟器，将 `shopify_api` 的 `base_url` 临时改为
`http://127.0.0.1:8101`。库存和物流叶子可以继续使用项目原有 mock，避免把多个变量混在
第一轮基准测试中。

## 2. 准备触发器并启动服务

确认存在指向 `fulfillment_v1` 的 Webhook 触发器，例如：

```http
POST /api/v1/triggers
Content-Type: application/json

{"code":"shopify_order","type":"webhook","template_code":"fulfillment_v1","config":{}}
```

随后分别启动 API 和一个或多个 Worker。

## 3. 运行阶梯压测

压测前确认声明值和数据库真实值一致：

```sql
SHOW max_connections;

SELECT datname, count(*)
FROM pg_stat_activity
GROUP BY datname
ORDER BY datname;
```

启动日志应显示 API/Worker 只初始化 `ops`、`guardrail`，并输出连接预算和池的
`min_size/max_size/used/free`，不得出现数据库地址或凭据。

先预热，再逐级增加订单数和并发，不要一开始只测单个极端值：

```powershell
python scripts/shopify_load_test.py --orders 100 --concurrency 10 --duplicate-rate 0.10
python scripts/shopify_load_test.py --orders 1000 --concurrency 50 --duplicate-rate 0.10
python scripts/shopify_load_test.py --orders 5000 --concurrency 100 --duplicate-rate 0.10
```

`--duplicate-rate 0.10` 表示额外模拟 10% 的 Shopify 重复投递。每轮同时记录数据库 CPU、连接数、
队列积压量和 Worker CPU；当成功率下降、P95 急升或积压无法回落时，上一档是更可信的稳定容量。

延迟直接使用 Job 服务端生命周期时间计算，避免客户端轮询顺序污染尾延迟：

- `queue_p95`：`created_at → started_at`，表示排队等待 Worker 领取的时间。
- `execution_p95`：`started_at → finished_at`，表示 Workflow 实际执行时间。
- `end_to_end_p95`：`created_at → finished_at`，表示服务端端到端处理时间。

简历只使用持续多轮稳定的结果，写成：

> 模拟 Shopify 峰值订单流量，系统在 N Worker 下稳定处理 X 单/s，P95 端到端延迟 Y 秒，
> 10% 重复投递场景下重复任务数为 0。

## 2026-08-16 本机基线

外部叶子使用项目内置 Mock，每个 Worker 8 个执行槽位，所有档位均包含额外 10% 重复投递：

| Worker | 唯一订单 | 成功/失败 | 端到端吞吐 | P95延迟 | 重复任务 |
|---:|---:|---:|---:|---:|---:|
| 1 | 100 | 100/0 | 3.47单/s | 24.9s | 0 |
| 1 | 500 | 500/0 | 3.93单/s | 109.7s | 0 |
| 2 | 500 | 500/0 | 7.62单/s | 51.3s | 0 |
| 2 | 1000 | 1000/0 | 7.87单/s | 102.1s | 0 |
| 4 | 500 | 451/49 | 12.65单/s | 29.7s | 0 |

2 Worker 相对 1 Worker 的吞吐提升约 1.94 倍。4 Worker 档位触发 PostgreSQL
`too many clients already`，失败来自多进程为多个数据库分别创建连接池，并非任务重复领取。
因此当前扩容上限首先受数据库连接预算约束；修复连接池配置前，4 Worker 数据不能作为稳定容量。

## 2026-08-16 有界连接池验收

连接池调整为每进程只初始化 `ops + guardrail`，每库最大4条连接。PostgreSQL
`max_connections=100`，1个API时4 Worker预算50条、8 Worker预算82条。

| Worker | 唯一订单 | 成功/失败 | 端到端吞吐 | P95延迟 | 客户端连接采样 | 重复任务 |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 1000 | 1000/0 | 14.18单/s | 59.4s | 46/50 | 0 |
| 8（第1轮） | 1000 | 1000/0 | 17.34单/s | 55.8s | 78/82 | 0 |
| 8（第2轮） | 1000 | 1000/0 | 22.53单/s | 42.6s | — | 0 |
| 8（第3轮） | 1000 | 1000/0 | 21.40单/s | 44.6s | — | 0 |

8 Worker三轮中位吞吐为21.40单/s，最差P95为55.8秒，三轮均为100%完成、100次重复投递
全部去重。验收日志中未出现 `too many clients`、`OperationalError` 或未处理异常。

4→8 Worker的中位吞吐提升约51%，低于线性扩展，说明连接耗尽已解决，但本机CPU、Webhook
落库或数据库写入开始成为下一阶段瓶颈。该结论是本地Mock基线，不等同于真实Shopify端到端容量。

## 2026-08-16 即时补位优化验收

Worker由固定2秒轮询改为任务完成后立即补位，队列为空时仍保留低频轮询兜底。数据库连接统一使用
UTC会话；吞吐与延迟均使用Job服务端生命周期时间计算，不包含客户端轮询开销。

| Worker | 轮次 | 成功/失败 | 服务端吞吐 | 排队P95 | 执行P95 | 端到端P95 | 重复任务 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 | 1 | 1000/0 | 34.95单/s | 8.81s | 1.06s | 9.64s | 0 |
| 8 | 1 | 1000/0 | 41.93单/s | 1.84s | 1.71s | 3.30s | 0 |
| 8 | 2 | 1000/0 | 44.07单/s | 0.39s | 1.20s | 1.45s | 0 |
| 8 | 3 | 1000/0 | 42.81单/s | 1.37s | 1.41s | 2.58s | 0 |

8 Worker三轮中位吞吐为42.81单/s，最差端到端P95为3.30秒；三轮均100%完成，额外10%
重复投递全部命中幂等且未创建重复任务。4→8 Worker吞吐提升约22%，继续扩容已呈非线性，下一阶段
应优先分析Webhook落库、数据库写入和本机CPU，而不是继续增加Worker。
