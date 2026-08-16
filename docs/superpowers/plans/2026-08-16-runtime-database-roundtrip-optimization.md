# Runtime Database Round-Trip Optimization Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reduce the successful six-node fulfillment path to at most 45 database statements per unique order while preserving leases, recovery, idempotency, and synchronous Job/Node audit writes.

**Architecture:** Bind an immutable Workflow snapshot when the Job is created, use the database unique key as the webhook serialization point, and let one leased runner advance a committed in-memory graph. Collapse node claim and checkpoint into one fenced SQL statement; cache static template/Leaf data for five seconds while checking Leaf safety controls live and persisting breaker state only when it changes.

**Tech Stack:** Python 3.12, asyncio, FastAPI, peewee-async 2.x, aiopg, PostgreSQL, pytest, httpx.

**Spec:** `docs/superpowers/specs/2026-08-16-runtime-database-roundtrip-optimization-design.md`

## Global Constraints

- Do not change Span persistence, connection-pool limits, node failure policies, or external idempotency keys.
- Every orchestration state transition advances in memory only after its PostgreSQL write succeeds.
- Lease ownership and expiry remain mandatory before node execution and result persistence.
- Workflow and Leaf static configuration cache TTL is exactly 5 seconds.
- Leaf `enabled` is checked on every external call; a control-query failure fails closed.
- New Jobs execute the immutable Workflow snapshot stored in `Job.extra.workflow_snapshot`.
- Legacy Jobs may fall back only to a template whose version equals `Job.template_version`.
- Use test-first development and commit each task only after its focused tests pass.

---

### Task 1: Atomic First-Write Webhook Idempotency

**Files:**
- Modify: `src/engine/dao.py`
- Modify: `src/engine/pipeline.py`
- Modify: `tests/test_idempotent_job_creation.py`
- Create: `tests/test_pipeline_idempotency.py`

**Interfaces:**
- Produces: `create_job_with_input(*, job_fields: dict[str, Any], input_payload: dict[str, Any] | None) -> tuple[Job, bool]` using `ON CONFLICT (idempotency_key) DO NOTHING RETURNING`.
- Produces: `mw_idempotency` as a pass-through; `mw_enqueue_job` remains responsible for setting `existing_job_id` from the DAO result.
- Preserves: exactly one Job and one input Artefact for concurrent equal keys.

- [ ] **Step 1: Write a failing pipeline test proving first delivery performs no idempotency pre-read**

```python
# tests/test_pipeline_idempotency.py
import asyncio
from src.engine import pipeline as pipeline_module


def test_idempotency_middleware_defers_to_atomic_create(monkeypatch):
    async def fail_pre_read(key):
        raise AssertionError("first-write path must not pre-read the idempotency key")

    reached = False

    async def next_step():
        nonlocal reached
        reached = True

    monkeypatch.setattr(pipeline_module.dao, "find_job_by_idempotency_key", fail_pre_read)
    ctx = pipeline_module.PipelineContext(
        trigger_source="webhook",
        idempotency_key="shopify:event-1",
        template_code="fulfillment_v1",
    )

    asyncio.run(pipeline_module.mw_idempotency(ctx, next_step))

    assert reached is True
    assert ctx.existing_job_id is None
```

- [ ] **Step 2: Run the middleware test and verify it fails because `find_job_by_idempotency_key` is called**

Run: `python -m pytest tests/test_pipeline_idempotency.py -q`

Expected: FAIL with `first-write path must not pre-read the idempotency key`.

- [ ] **Step 3: Make `mw_idempotency` a pass-through and update its documentation**

```python
async def mw_idempotency(ctx: PipelineContext, nxt: Callable[[], Awaitable[None]]) -> None:
    """Defer idempotency serialization to the Job unique constraint."""
    await nxt()
```

- [ ] **Step 4: Add an integration assertion that concurrent duplicates create one input Artefact total**

Extend `test_concurrent_idempotent_creates_return_one_job_and_one_input_artefact` to query Artefacts for both attempted Job ids, not only the winning id:

```python
artefacts = await Artefact.select().where(
    Artefact.job_id.in_([f"job-{token}-a", f"job-{token}-b"])
).aio_execute()
assert len(artefacts) == 1
```

- [ ] **Step 5: Replace exception-driven insertion with one atomic conflict-targeted insert**

Implement the unique-key branch inside `database.aio_atomic()` with this shape:

```sql
INSERT INTO job (
    id, run_id, business, template_code, template_version, status,
    priority, trigger_source, trigger_ref, idempotency_key, extra,
    created_at, updated_at, available_at, attempt
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 0)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *
```

Use a DAO row mapper to construct `Job`, `psycopg2.extras.Json` for the optional `extra` value, and one naive UTC timestamp for `created_at`, `updated_at`, and `available_at`. If the insert returns no row, call `find_job_by_idempotency_key` and return `(existing, True)`. Only the inserted branch calls `put_artefact` and updates `input_artefact_ref`. Keep the existing ORM branch for `idempotency_key is None`.

- [ ] **Step 6: Run focused idempotency tests**

Run: `python -m pytest tests/test_pipeline_idempotency.py tests/test_idempotent_job_creation.py -q`

Expected: PASS, with the PostgreSQL-backed test skipped only when `ENV_FILE` is unavailable.

- [ ] **Step 7: Commit Task 1**

```bash
git add src/engine/dao.py src/engine/pipeline.py tests/test_pipeline_idempotency.py tests/test_idempotent_job_creation.py
git commit -m "perf: atomically create idempotent jobs"
```

---

### Task 2: Immutable Workflow Snapshot and Five-Second Template Cache

**Files:**
- Create: `src/engine/template_cache.py`
- Modify: `src/engine/pipeline.py`
- Modify: `src/engine/job_manager.py`
- Create: `tests/test_template_cache.py`
- Create: `tests/test_workflow_snapshot.py`

**Interfaces:**
- Produces: `TemplateSnapshot` frozen dataclass with `code`, `version`, `business`, `nodes`, and `edges`.
- Produces: `TemplateCache(ttl_seconds: float = 5.0, clock: Callable[[], float] = time.monotonic, loader: Callable[[str], Awaitable[Any]] = dao.get_active_template)`.
- Produces: `await template_cache.get_active(code: str) -> TemplateSnapshot | None`.
- Produces: `await template_cache.get_legacy(code: str, version: int) -> TemplateSnapshot | None` that returns `None` on version mismatch.
- Consumes: `Job.extra["workflow_snapshot"]` in `JobManager`; legacy Jobs use `get_legacy`.

- [ ] **Step 1: Write failing cache tests for hit, copied data, TTL expiry, and legacy version mismatch**

```python
# tests/test_template_cache.py
import asyncio
from types import SimpleNamespace
from src.engine.template_cache import TemplateCache


def test_template_cache_reuses_for_five_seconds_and_returns_copies():
    async def scenario():
        now = [0.0]
        loads = 0

        async def load(code):
            nonlocal loads
            loads += 1
            return SimpleNamespace(
                code=code, version=3, business="fulfillment",
                nodes=[{"node_id": "sync"}], edges=[],
            )

        cache = TemplateCache(ttl_seconds=5.0, clock=lambda: now[0], loader=load)
        first = await cache.get_active("fulfillment_v1")
        first.nodes.append({"node_id": "mutated"})
        second = await cache.get_active("fulfillment_v1")
        assert loads == 1
        assert second.nodes == [{"node_id": "sync"}]

        now[0] = 5.01
        await cache.get_active("fulfillment_v1")
        assert loads == 2

    asyncio.run(scenario())


def test_legacy_lookup_rejects_different_version():
    async def scenario():
        async def load(code):
            return SimpleNamespace(code=code, version=4, business="fulfillment", nodes=[], edges=[])

        cache = TemplateCache(loader=load)
        assert await cache.get_legacy("fulfillment_v1", 3) is None

    asyncio.run(scenario())
```

- [ ] **Step 2: Run the cache tests and verify import failure**

Run: `python -m pytest tests/test_template_cache.py -q`

Expected: collection ERROR because `src.engine.template_cache` does not exist.

- [ ] **Step 3: Implement the minimal cache**

Use `copy.deepcopy` both when populating and returning snapshots. Store entries as `(expires_at, TemplateSnapshot)` keyed by code. The default loader is `dao.get_active_template`.

```python
@dataclass(frozen=True)
class TemplateSnapshot:
    code: str
    version: int
    business: str
    nodes: list[dict[str, Any]]
    edges: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
```

- [ ] **Step 4: Write a failing test that the pipeline stores a snapshot alongside prompt metadata**

Construct a `PipelineContext`, monkeypatch the cache to return version 7, run `mw_template_resolve` then `mw_enqueue_job`, capture `job_fields`, and assert:

```python
assert captured["extra"]["workflow_snapshot"] == {
    "code": "fulfillment_v1",
    "version": 7,
    "business": "fulfillment",
    "nodes": [{"node_id": "sync", "kind": "sync"}],
    "edges": [],
}
assert captured["template_version"] == 7
```

- [ ] **Step 5: Add `workflow_snapshot` to `PipelineContext` and merge it into `Job.extra`**

Initialize `extra` as a dictionary, add the snapshot unconditionally after template resolution, then merge existing `prompt_variant` and `prompt_variant_shadow` keys. Store `None` only when no metadata exists; new valid Jobs always have the snapshot.

- [ ] **Step 6: Write failing JobManager tests for snapshot preference and legacy mismatch**

```python
# tests/test_workflow_snapshot.py
import asyncio
from types import SimpleNamespace

from src.config import EngineSettings
from src.engine.job_manager import JobManager


def test_job_manager_builds_template_from_job_snapshot(monkeypatch):
    async def fail_legacy(code, version):
        raise AssertionError("snapshot jobs must not query legacy templates")

    manager = JobManager(EngineSettings())
    monkeypatch.setattr(manager.template_cache, "get_legacy", fail_legacy)
    job = SimpleNamespace(
        template_code="fulfillment_v1",
        template_version=1,
        extra={"workflow_snapshot": {
            "code": "fulfillment_v1", "version": 1, "business": "fulfillment",
            "nodes": [{"node_id": "sync", "kind": "sync"}], "edges": [],
        }},
    )

    template = asyncio.run(manager._resolve_template(job))

    assert template.version == 1
    assert template.nodes == [{"node_id": "sync", "kind": "sync"}]


def test_legacy_job_rejects_different_bound_version(monkeypatch):
    async def missing_version(code, version):
        assert (code, version) == ("fulfillment_v1", 2)
        return None

    manager = JobManager(EngineSettings())
    monkeypatch.setattr(manager.template_cache, "get_legacy", missing_version)
    job = SimpleNamespace(
        template_code="fulfillment_v1", template_version=2, extra=None,
    )

    assert asyncio.run(manager._resolve_template(job)) is None
```

- [ ] **Step 7: Implement `JobManager._resolve_template(job)`**

Return a `SimpleNamespace` or `TemplateSnapshot` exposing `.code`, `.version`, `.business`, `.nodes`, and `.edges`. Prefer the deep-copied Job snapshot. For legacy Jobs call `template_cache.get_legacy(job.template_code, job.template_version)`; return `None` on mismatch so `_run_claimed_job` writes an error containing the concrete template code and bound version.

- [ ] **Step 8: Run focused snapshot and cache tests**

Run: `python -m pytest tests/test_template_cache.py tests/test_workflow_snapshot.py tests/test_idempotent_job_creation.py -q`

Expected: PASS.

- [ ] **Step 9: Commit Task 2**

```bash
git add src/engine/template_cache.py src/engine/pipeline.py src/engine/job_manager.py tests/test_template_cache.py tests/test_workflow_snapshot.py
git commit -m "perf: bind jobs to cached workflow snapshots"
```

---

### Task 3: Atomic Fenced Node Claim and Checkpoint

**Files:**
- Modify: `src/engine/dao.py`
- Modify: `src/engine/workflow_runner.py`
- Create: `tests/test_atomic_node_claim.py`
- Modify: `tests/test_job_heartbeat.py`

**Interfaces:**
- Produces: `claim_owned_node(job_id: str, worker_id: str, node_instance_id: str) -> bool`.
- Preserves: `claim_node_instance` for non-Worker/direct runner compatibility.
- Consumes: current Job lease ownership and pending NodeInstance state.

- [ ] **Step 1: Write PostgreSQL integration tests for current, wrong, and expired owners**

Create one running Job and one pending NodeInstance. Assert:

```python
assert await dao.claim_owned_node(job_id, "worker-current", node_id) is True
job = await Job.aio_get_by_id(job_id)
node = await NodeInstance.aio_get_by_id(node_id)
assert job.current_node_instance_id == node_id
assert node.status == "running"
```

For wrong and expired owners, assert `False`, `current_node_instance_id is None`, and node status remains `pending`. Clean both tables in `finally`.

- [ ] **Step 2: Run the atomic claim tests and verify missing-function failure**

Run: `python -m pytest tests/test_atomic_node_claim.py -q`

Expected: FAIL because `claim_owned_node` is absent.

- [ ] **Step 3: Implement one CTE statement in `dao.claim_owned_node`**

```sql
WITH owned AS MATERIALIZED (
    SELECT id FROM job
    WHERE id = %s AND status = 'running' AND worker_id = %s
      AND lease_until >= NOW()
    FOR UPDATE
), claimed AS (
    UPDATE node_instance AS n
    SET status = 'running', started_at = NOW(), updated_at = NOW()
    WHERE n.id = %s AND n.job_id IN (SELECT id FROM owned)
      AND n.status = 'pending'
    RETURNING n.id, n.job_id
)
UPDATE job AS j
SET current_node_instance_id = c.id, updated_at = NOW()
FROM claimed AS c
WHERE j.id = c.job_id
RETURNING j.id
```

Use a fetch callback returning whether one row exists.

- [ ] **Step 4: Replace the Worker branch in `WorkflowRunner._run_one`**

```python
if self.worker_id is not None:
    claimed = await dao.claim_owned_node(self.job.id, self.worker_id, ni.id)
    if not claimed:
        raise JobLeaseLost(f"job {self.job.id} lease ownership lost")
else:
    claimed = await dao.claim_node_instance(ni.id)
    if claimed == 0:
        return
    await dao.update_job_checkpoint(self.job.id, ni.id)
```

- [ ] **Step 5: Run ownership and claiming regressions**

Run: `python -m pytest tests/test_atomic_node_claim.py tests/test_job_claiming.py tests/test_job_heartbeat.py -q`

Expected: PASS.

- [ ] **Step 6: Commit Task 3**

```bash
git add src/engine/dao.py src/engine/workflow_runner.py tests/test_atomic_node_claim.py tests/test_job_heartbeat.py
git commit -m "perf: atomically claim owned workflow nodes"
```

---

### Task 4: Committed In-Memory Workflow Progression

**Files:**
- Modify: `src/engine/workflow_runner.py`
- Modify: `src/engine/dao.py`
- Create: `tests/test_workflow_runtime_state.py`
- Modify: existing WorkflowRunner tests discovered with `rg -l "WorkflowRunner" tests`

**Interfaces:**
- Produces: runner-owned `dict[str, list[NodeInstance]]` state that supports retries by attempt.
- Produces: `_load_runtime_state()`, `_runnable_nodes()`, `_record_created_node(node)`, and `_record_finished_node(node, status, out_ref)` private helpers.
- Consumes: database state once after reset/seed; every helper mutation occurs after the corresponding DAO call succeeds.

- [ ] **Step 1: Write a failing six-node query-count behavior test**

Use real `WorkflowRunner` with DAO fakes returning complete NodeInstance-shaped objects. Count calls to `get_nodes_for_job`, `fetch_runnable_nodes`, and `get_job`. Execute a six-node sequential template whose handlers succeed, then assert:

```python
assert calls["get_nodes_for_job"] <= 2
assert calls["fetch_runnable_nodes"] == 0
assert calls["get_job"] == 0
assert terminal_status == "succeeded"
assert finished_node_ids == ["sync", "compliance", "split", "logistics", "echoback", "reconcile"]
```

The fake for `create_node_instance` must return the newly created object, matching the production DAO contract.

- [ ] **Step 2: Run the Runtime state test and verify repeated-query assertions fail**

Run: `python -m pytest tests/test_workflow_runtime_state.py -q`

Expected: FAIL because the current runner calls `fetch_runnable_nodes` and `get_job` every loop.

- [ ] **Step 3: Load state once after reset and start-node seeding**

Change `_seed_start_nodes` to return created nodes. Then call `get_nodes_for_job` once and build state sorted by `(created_at, attempt)`. Treat `pending` nodes as the initial runnable queue.

- [ ] **Step 4: Replace `_drain_loop` database polling with a local queue**

Pop one runnable batch, run it with `asyncio.gather`, and let successful `_schedule_downstream` append committed children. Do not query Job cancellation; rely on `JobLeaseGuard` renewal plus existing ownership checks. Stop when the queue is empty.

- [ ] **Step 5: Replace downstream full-node reads with committed map evaluation**

For each target, collect parent entries from the map, require every latest non-retry parent status to be `succeeded`, and skip creation if the target attempt already exists. After `dao.create_node_instance` succeeds, add the returned object to state and queue.

- [ ] **Step 6: Update map only after successful writes**

After `finish_node_instance` returns, update the in-memory node fields. After `put_artefact` returns, attach the ref. A test DAO that raises on finish must leave the local status as `running` and must not schedule a child.

- [ ] **Step 7: Finalize from committed local state**

Remove final `get_nodes_for_job` and `get_job`. If any committed node is blocked, leave the Job blocked; if any is failed, call `_finish_job("failed")`; otherwise call `_finish_job("succeeded")`. `finish_owned_job` remains the terminal fencing operation.

- [ ] **Step 8: Run all WorkflowRunner and lease tests**

Run: `python -m pytest tests/test_workflow_runtime_state.py tests/test_job_heartbeat.py tests/test_job_manager_capacity.py -q`

Then run: `python -m pytest $(rg -l "WorkflowRunner" tests) -q` on shells that support command substitution; on PowerShell pass the paths returned by `rg -l` explicitly.

Expected: PASS.

- [ ] **Step 9: Commit Task 4**

```bash
git add src/engine/workflow_runner.py src/engine/dao.py tests/test_workflow_runtime_state.py tests/test_job_heartbeat.py tests/test_job_manager_capacity.py
git commit -m "perf: advance owned workflows in memory"
```

---

### Task 5: Leaf Static Cache and Transition-Only Breaker Persistence

**Files:**
- Create: `src/leaf/config_cache.py`
- Modify: `src/leaf/client.py`
- Modify: `src/leaf/circuit_breaker.py`
- Create: `tests/test_leaf_config_cache.py`
- Create: `tests/test_leaf_breaker_persistence.py`

**Interfaces:**
- Produces: frozen `LeafStaticConfig` with `code`, `kind`, `base_url`, `auth_config`, `timeout_ms`, `retry`, `fallback_leaf_code`, `meta`, and `updated_at`.
- Produces: `LeafConfigCache.get(code) -> LeafStaticConfig | None` with 5-second TTL and deep copies.
- Produces: `load_leaf_control(code) -> tuple[bool, datetime] | None`, queried on every call.
- Produces: `CircuitBreaker.record_success() -> bool` and `record_failure() -> bool`, where the boolean means persistence is required.

- [ ] **Step 1: Write failing cache tests for TTL and immediate disable**

Use injected `clock`, `static_loader`, and `control_loader`. Assert two calls within five seconds load static data once but call the control loader twice. Change control to disabled without advancing the clock and assert the second call is rejected.

- [ ] **Step 2: Write failing breaker persistence tests**

```python
def test_closed_success_does_not_require_persistence():
    breaker = CircuitBreaker("inventory_api", EngineSettings())
    assert breaker.record_success() is False


def test_failure_and_recovery_require_persistence():
    breaker = CircuitBreaker("inventory_api", EngineSettings(circuit_failure_threshold=1))
    assert breaker.record_failure() is True
    assert breaker.record_success() is True
```

- [ ] **Step 3: Run cache and breaker tests and verify failures**

Run: `python -m pytest tests/test_leaf_config_cache.py tests/test_leaf_breaker_persistence.py -q`

Expected: import/signature failures.

- [ ] **Step 4: Implement `LeafConfigCache`**

The control loader performs a narrow select of `code`, `enabled`, and `updated_at`. On every `get`:

1. Load control; return `None` or raise `LeafCallError` on query failure.
2. Reject disabled immediately.
3. Reuse cached static config only when unexpired and cached `updated_at` equals control `updated_at`.
4. Otherwise load and deep-copy the full static fields.

- [ ] **Step 5: Make breaker mutation methods report observable change**

Capture `(state, failure_count, opened_at)` before mutation and compare afterward. `record_failure` always returns `True`; `record_success` returns `False` for closed/zero and `True` when it clears failures or closes half-open.

- [ ] **Step 6: Integrate cache and conditional persistence into `LeafClient.call`**

Replace `LeafRegistration.aio_get_or_none` with `await leaf_config_cache.get(leaf_code)`. Keep auth environment lookup and HTTP behavior unchanged. Wrap success handling as:

```python
if breaker.record_success():
    await _persist_breaker(leaf_code, breaker)
```

Keep persistence after every `record_failure()`.

- [ ] **Step 7: Run all Leaf and fulfillment handler tests**

Run: `python -m pytest tests/test_leaf_config_cache.py tests/test_leaf_breaker_persistence.py tests/test_shopify_mock.py -q`

Also run every existing Leaf test returned by `rg -l "LeafClient|CircuitBreaker" tests`.

Expected: PASS.

- [ ] **Step 8: Commit Task 5**

```bash
git add src/leaf/config_cache.py src/leaf/client.py src/leaf/circuit_breaker.py tests/test_leaf_config_cache.py tests/test_leaf_breaker_persistence.py
git commit -m "perf: cache leaf config and reduce breaker writes"
```

---

### Task 6: Statement Budget, Regression, and Load Acceptance

**Files:**
- Create: `scripts/measure_fulfillment_db_statements.py`
- Create: `tests/test_fulfillment_statement_budget.py`
- Modify: `docs/shopify-load-test.md`

**Interfaces:**
- Produces: a controlled one-order harness that wraps the ops and guardrail database `aio_execute_sql`/query execution boundary and reports statement counts by component.
- Produces: JSON keys `ops_statements`, `guardrail_statements`, `total_statements`, `job_status`, and `duplicate_jobs`.
- Enforces: successful Mock fulfillment uses `total_statements <= 45`; Span INSERT/UPDATE statements remain included.

- [ ] **Step 1: Write a failing statement-budget test around the harness result**

```python
def test_successful_fulfillment_stays_within_statement_budget():
    result = run_statement_measurement()
    assert result["job_status"] == "succeeded"
    assert result["duplicate_jobs"] == 0
    assert result["total_statements"] <= 45
```

Skip only when the configured PostgreSQL integration environment is unavailable.

- [ ] **Step 2: Implement the measurement harness**

Create one unique webhook Job with `LEAF_MOCK=true`, run it through one real `WorkflowRunner`, and count database execution calls at the peewee-async database boundary. Clean only rows carrying the generated idempotency prefix in `finally`. Print the JSON result when invoked as a script.

- [ ] **Step 3: Run the statement budget and full suite**

Run: `python -m pytest tests/test_fulfillment_statement_budget.py -q`

Run: `python -m pytest -q`

Run: `python -m compileall -q src scripts tests`

Run: `git diff --check`

Expected: statement budget PASS, full suite zero failures, compileall exit 0, diff check exit 0.

- [ ] **Step 4: Commit the statement harness before load testing**

```bash
git add scripts/measure_fulfillment_db_statements.py tests/test_fulfillment_statement_budget.py
git commit -m "test: enforce fulfillment database statement budget"
```

- [ ] **Step 5: Run the 4 Worker acceptance test**

Use the established master API/Worker procedure with `LEAF_MOCK=true`, UTC database sessions, one API, 4 Workers, 8 slots each, and pool max 4 per database. Clean only `shopify_order:shopify-load-*` data before and after.

Run:

```powershell
python scripts/shopify_load_test.py --api http://127.0.0.1:8010 --orders 1000 --concurrency 50 --duplicate-rate 0.10 --timeout 180
```

Require 1,000 succeeded, zero failed/timed out, 100 idempotent hits, zero duplicate Jobs, and no connection/traceback errors.

- [ ] **Step 6: Run the 8 Worker acceptance test three times**

Restart API and Workers with `WORKER_COUNT=8`, verify declared budget `82/100`, clean only the generated load data between runs, and execute the same 1,000-order command three times. Calculate median service-window orders/s and worst queue/execution/end-to-end P95.

Acceptance target: median at least 55 unique orders/s, 100% completion, zero duplicate Jobs, and no PostgreSQL connection errors. If throughput misses 55 while statement count is at most 45, stop and report pool-wait/PostgreSQL/CPU evidence instead of adding infrastructure.

- [ ] **Step 7: Document exact results and restore services**

Append a dated table to `docs/shopify-load-test.md` with statement count, 4 Worker result, all three 8 Worker runs, median throughput, worst P95, and comparison with the 42.81 orders/s baseline. Stop temporary processes, restore the original API/Worker, remove temporary logs, and verify zero remaining `shopify_order:shopify-load-*` Jobs.

- [ ] **Step 8: Run final verification and commit acceptance results**

Run: `python -m pytest -q`

Run: `git diff --check`

Run: `git status --short`

Then:

```bash
git add docs/shopify-load-test.md
git commit -m "test: record optimized runtime load results"
```

Expected: full suite zero failures and clean worktree after commit.
