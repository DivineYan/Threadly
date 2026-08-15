# Database Connection Budget Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prevent PostgreSQL connection exhaustion as API and Worker process counts grow, while preserving predictable job backpressure and multi-Worker correctness.

**Architecture:** Give every database an explicit aiopg pool bound, initialize only the databases required by each process role, and reject a declared deployment topology whose calculated maximum exceeds PostgreSQL's connection budget. Keep PgBouncer, timestamp migration, and DAO retry layers outside this change.

**Tech Stack:** Python 3.12, dataclasses, peewee-async 2.x, aiopg, PostgreSQL, pytest

**Spec:** `docs/superpowers/specs/2026-08-16-database-connection-budget-design.md`

## Global Constraints

- Use aiopg parameter names `minsize` and `maxsize` inside `pool_params`.
- Default every database pool to minimum 1 and maximum 4 connections.
- API and Worker roles initialize only `ops` and `guardrail`.
- Preserve `init_database(settings)` as the backward-compatible all-database default for existing scripts/tests.
- Do not add PgBouncer, change PostgreSQL `max_connections`, migrate timestamp columns, or add generic DAO retries.
- Never log credentials, passwords, or DSNs.
- Implement each behavior test-first and run the full suite before load testing.

---

### Task 0: Preserve the existing load-test baseline

**Files:**
- Add: `scripts/shopify_load_test.py`
- Add: `scripts/shopify_mock.py`
- Add: `tests/test_shopify_load_test.py`
- Add: `tests/test_shopify_mock.py`
- Add: `docs/shopify-load-test.md`

**Interfaces:**
- Produces: the already verified load generator and 2026-08-16 baseline used by Task 7.

- [ ] **Step 1: Verify the existing uncommitted load-test artifacts**

Run:

```powershell
python -m pytest tests/test_shopify_load_test.py tests/test_shopify_mock.py -q
python -m compileall -q scripts/shopify_load_test.py scripts/shopify_mock.py
```

Expected: 8 tests pass and compilation exits zero.

- [ ] **Step 2: Commit only the load-test baseline**

```powershell
git add scripts/shopify_load_test.py scripts/shopify_mock.py tests/test_shopify_load_test.py tests/test_shopify_mock.py docs/shopify-load-test.md
git commit -m "test: add Shopify end-to-end load harness"
```

Do not stage unrelated worktree files.

---

### Task 1: Parse and validate bounded pool settings

**Files:**
- Modify: `src/config/settings.py`
- Modify: `.env.example`
- Create: `tests/test_database_pool_settings.py`

**Interfaces:**
- Produces: `DatabaseSettings.pool_min_size: int`
- Produces: `DatabaseSettings.pool_max_size: int`
- Consumes later: `DatabaseManager._init_database()` passes these bounds to peewee-async.

- [ ] **Step 1: Write failing tests for defaults, environment overrides, and invalid bounds**

```python
import pytest

from src.config.settings import DatabaseSettings


def _required(monkeypatch, prefix: str = "OPS") -> None:
    monkeypatch.setenv(f"{prefix}_DATABASE_NAME", "cogniflow_ops")
    monkeypatch.setenv(f"{prefix}_DATABASE_HOST", "localhost")
    monkeypatch.setenv(f"{prefix}_DATABASE_PORT", "5432")
    monkeypatch.setenv(f"{prefix}_DATABASE_USER", "postgres")
    monkeypatch.setenv(f"{prefix}_DATABASE_PASSWORD", "secret")


def test_database_pool_defaults_are_bounded(monkeypatch):
    _required(monkeypatch)
    monkeypatch.delenv("OPS_DATABASE_POOL_MIN_SIZE", raising=False)
    monkeypatch.delenv("OPS_DATABASE_POOL_MAX_SIZE", raising=False)

    settings = DatabaseSettings.from_env("OPS")

    assert settings.pool_min_size == 1
    assert settings.pool_max_size == 4


def test_database_pool_reads_environment(monkeypatch):
    _required(monkeypatch)
    monkeypatch.setenv("OPS_DATABASE_POOL_MIN_SIZE", "0")
    monkeypatch.setenv("OPS_DATABASE_POOL_MAX_SIZE", "2")

    settings = DatabaseSettings.from_env("OPS")

    assert (settings.pool_min_size, settings.pool_max_size) == (0, 2)


@pytest.mark.parametrize(("minimum", "maximum"), [(-1, 2), (2, 1), (0, 0)])
def test_database_pool_rejects_invalid_bounds(monkeypatch, minimum, maximum):
    _required(monkeypatch)
    monkeypatch.setenv("OPS_DATABASE_POOL_MIN_SIZE", str(minimum))
    monkeypatch.setenv("OPS_DATABASE_POOL_MAX_SIZE", str(maximum))

    with pytest.raises(ValueError, match="pool"):
        DatabaseSettings.from_env("OPS")
```

- [ ] **Step 2: Run the focused test and confirm RED**

Run:

```powershell
python -m pytest tests/test_database_pool_settings.py -q
```

Expected: failures because `DatabaseSettings` has no pool fields or validation.

- [ ] **Step 3: Add fields and validation to `DatabaseSettings`**

Implement the equivalent of:

```python
@dataclass(frozen=True)
class DatabaseSettings:
    name: str
    host: str
    port: int
    user: str
    password: str
    pool_min_size: int = 1
    pool_max_size: int = 4

    def __post_init__(self) -> None:
        if self.pool_min_size < 0 or self.pool_max_size < 1:
            raise ValueError("database pool bounds must be non-negative with max >= 1")
        if self.pool_min_size > self.pool_max_size:
            raise ValueError("database pool min cannot exceed max")
```

Populate both fields in `from_env()` using `<PREFIX>_DATABASE_POOL_MIN_SIZE` and
`<PREFIX>_DATABASE_POOL_MAX_SIZE`.

- [ ] **Step 4: Document all four database pool variables in `.env.example`**

For each `OPS`, `AUTH`, `GUARDRAIL`, and `LOGS` block add:

```dotenv
<PREFIX>_DATABASE_POOL_MIN_SIZE=1
<PREFIX>_DATABASE_POOL_MAX_SIZE=4
```

- [ ] **Step 5: Run focused tests and confirm GREEN**

Run: `python -m pytest tests/test_database_pool_settings.py -q`

Expected: all tests pass.

- [ ] **Step 6: Commit Task 1**

```powershell
git add src/config/settings.py .env.example tests/test_database_pool_settings.py
git commit -m "feat: configure bounded database pools"
```

---

### Task 2: Pass exact bounds into aiopg pools

**Files:**
- Modify: `src/database/__init__.py`
- Modify: `tests/test_database_close.py`
- Create: `tests/test_database_pool_initialization.py`

**Interfaces:**
- Consumes: `DatabaseSettings.pool_min_size`, `pool_max_size`
- Produces: `peewee_async.PostgresqlDatabase(..., pool_params={"minsize": int, "maxsize": int})`

- [ ] **Step 1: Write a failing constructor-wiring test**

Monkeypatch `src.database.peewee_async.PostgresqlDatabase` with a recording fake and call
`DatabaseManager._init_database()` using a `DatabaseSettings` with min 0/max 3. Assert:

```python
assert captured["pool_params"] == {"minsize": 0, "maxsize": 3}
```

Also assert the fake database's synchronous `close()` is called after the bootstrap connectivity
check. Cover both the normal existing-database path and the create-database fallback path.

The fake must implement `connect()`, `set_allow_sync()`, and `close()` so the test exercises the
real manager path rather than duplicating its implementation.

- [ ] **Step 2: Run the test and confirm RED**

Run: `python -m pytest tests/test_database_pool_initialization.py -q`

Expected: `pool_params` is absent.

- [ ] **Step 3: Pass pool settings in `_init_database()`**

Add only this behavior to the existing constructor:

```python
pool_params={
    "minsize": db_settings.pool_min_size,
    "maxsize": db_settings.pool_max_size,
},
```

Apply the same bounds to the temporary `postgres` connection used for database creation, but force
that helper to `minsize=1, maxsize=1` because it performs one administrative operation.

Close both temporary synchronous connections immediately after their checks. The returned database
object may retain its async backend; its synchronous bootstrap connection must be closed before
`_init_database()` returns.

- [ ] **Step 4: Extend close tests to cover multiple initialized pools**

Put two `FakeDatabase` objects into `manager._databases`, call `close_all()`, and assert both are
closed and `_databases == {}`.

- [ ] **Step 5: Run database unit tests**

Run:

```powershell
python -m pytest tests/test_database_pool_initialization.py tests/test_database_close.py -q
```

Expected: all pass.

- [ ] **Step 6: Commit Task 2**

```powershell
git add src/database/__init__.py tests/test_database_pool_initialization.py tests/test_database_close.py
git commit -m "feat: bound aiopg connection pools"
```

---

### Task 3: Initialize databases by process role

**Files:**
- Modify: `src/database/__init__.py`
- Modify: `main.py`
- Modify: `src/engine/worker.py`
- Modify: `src/database/migrate.py`
- Create: `tests/test_database_roles.py`

**Interfaces:**
- Produces: `DatabaseManager.initialize(settings, databases: Collection[str] | None = None) -> None`
- Produces: `init_database(settings, databases: Collection[str] | None = None) -> DatabaseManager`
- Preserves: omitting `databases` initializes `ops`, `guardrail`, `auth`, and `logs`.

- [ ] **Step 1: Write failing role-selection tests**

Build a fake `Settings`, monkeypatch `manager._init_database`, then assert:

```python
manager.initialize(settings, databases=("ops", "guardrail"))
assert initialized_names == ["ops", "guardrail"]
```

Also test an unknown name:

```python
with pytest.raises(ValueError, match="unknown database"):
    manager.initialize(settings, databases=("ops", "missing"))
```

Finally assert that `manager.initialize(settings)` retains all four names for compatibility.

- [ ] **Step 2: Run the role tests and confirm RED**

Run: `python -m pytest tests/test_database_roles.py -q`

Expected: `initialize()` does not accept `databases`.

- [ ] **Step 3: Implement explicit role selection without lazy initialization**

Use a fixed settings map:

```python
database_settings = {
    "ops": settings.ops_database,
    "guardrail": settings.guardrail_database,
    "auth": settings.auth_database,
    "logs": settings.logs_database,
}
selected = tuple(databases) if databases is not None else tuple(database_settings)
```

Validate all selected names before initializing any pool. Initialize and bind only the selected
database proxies. Preserve the existing `get_database()` error for an omitted name.

- [ ] **Step 4: Change production callers to explicit roles**

Use:

```python
init_database(settings, databases=("ops", "guardrail"))
```

in `main.py`, `src/engine/worker.py`, and `src/database/migrate.py`. Leave scripts and integration
tests on the backward-compatible default unless their current behavior proves they require less.

- [ ] **Step 5: Run role, API health, and engine tests**

Run:

```powershell
python -m pytest tests/test_database_roles.py tests/test_database_close.py tests/test_job_manager_capacity.py tests/test_worker_shutdown.py -q
```

Expected: all pass.

- [ ] **Step 6: Commit Task 3**

```powershell
git add src/database/__init__.py main.py src/engine/worker.py src/database/migrate.py tests/test_database_roles.py
git commit -m "refactor: scope database pools by process role"
```

---

### Task 4: Reject unsafe deployment connection budgets

**Files:**
- Modify: `src/config/settings.py`
- Create: `src/database/connection_budget.py`
- Create: `tests/test_connection_budget.py`
- Modify: `main.py`
- Modify: `src/engine/worker.py`
- Modify: `.env.example`

**Interfaces:**
- Produces: `ConnectionBudgetSettings(max_connections, reserved_connections, api_processes, worker_processes)`
- Produces: `calculate_connection_budget(settings: Settings) -> ConnectionBudget`
- Produces: `validate_connection_budget(settings: Settings) -> ConnectionBudget`
- `ConnectionBudget` contains `required`, `available`, `api_per_process`, and `worker_per_process`.

- [ ] **Step 1: Write failing pure budget tests**

Cover a safe and unsafe topology. With `ops.max=4`, `guardrail.max=4`, one API, four Workers,
`max_connections=100`, and `reserved=10`, assert:

```python
assert budget.api_per_process == 8
assert budget.worker_per_process == 8
assert budget.required == 50  # 10 + 1*8 + 4*8
assert budget.available == 100
```

With `max_connections=40`, assert `validate_connection_budget()` raises `ValueError` containing
`required=50` and `available=40`. Add environment parsing tests for:

```dotenv
POSTGRES_MAX_CONNECTIONS=100
POSTGRES_RESERVED_CONNECTIONS=10
API_PROCESS_COUNT=1
WORKER_COUNT=4
```

Use exact defaults `max_connections=100`, `reserved_connections=10`, `api_processes=1`, and
`worker_processes=1`. `ConnectionBudgetSettings.from_env()` reads `WORKER_COUNT` for budget
calculation; add a consistency test proving it matches `EngineSettings.worker_count` for the same
environment.

- [ ] **Step 2: Run the budget tests and confirm RED**

Run: `python -m pytest tests/test_connection_budget.py -q`

Expected: imports or attributes are missing.

- [ ] **Step 3: Implement the pure budget model**

The function must calculate from the two role database sets `("ops", "guardrail")`. It must not
connect to PostgreSQL. Return a frozen dataclass so startup logs and tests consume the same result.

- [ ] **Step 4: Validate once at API and Worker startup**

Call `validate_connection_budget(settings)` before `init_database(...)`. Log only counts:

```text
database budget role=worker required=50 available=100 process_max=8
```

Do not log database URLs or credentials.

- [ ] **Step 5: Document topology variables**

Add the four variables above to `.env.example`, including a comment that
`POSTGRES_MAX_CONNECTIONS` must match `SHOW max_connections` for deployment validation.

- [ ] **Step 6: Run budget and startup-related tests**

Run:

```powershell
python -m pytest tests/test_connection_budget.py tests/test_engine_settings.py tests/test_database_roles.py -q
```

Expected: all pass.

- [ ] **Step 7: Commit Task 4**

```powershell
git add src/config/settings.py src/database/connection_budget.py tests/test_connection_budget.py main.py src/engine/worker.py .env.example
git commit -m "feat: enforce database connection budget"
```

---

### Task 5: Add pool diagnostics without exposing secrets

**Files:**
- Modify: `src/database/__init__.py`
- Create: `tests/test_database_pool_snapshot.py`

**Interfaces:**
- Produces: `DatabaseManager.pool_snapshot() -> dict[str, dict[str, int | bool | None]]`
- Snapshot fields: `min_size`, `max_size`, `connected`, `used`, `free`.

- [ ] **Step 1: Write failing snapshot tests with fake backends**

Create one fake connected pool exposing `_used` and `_free`, and one disconnected backend. Assert
the returned snapshot has only counts and booleans. Explicitly assert serialized output does not
contain `password`, `user`, `host`, or `dsn` keys.

- [ ] **Step 2: Run snapshot tests and confirm RED**

Run: `python -m pytest tests/test_database_pool_snapshot.py -q`

Expected: `pool_snapshot` is missing.

- [ ] **Step 3: Implement a read-only best-effort snapshot**

Read configured bounds from each database's `pool_params`. For aiopg, read `len(pool._used)` and
`len(pool._free)` only when those attributes exist; otherwise return `None`. Do not make a database
query and do not expose connection parameters.

- [ ] **Step 4: Log one startup snapshot after initialization**

Log database names and numeric pool state at INFO. Keep per-request and per-claim paths free of
snapshot logging.

- [ ] **Step 5: Run snapshot and close tests**

Run:

```powershell
python -m pytest tests/test_database_pool_snapshot.py tests/test_database_close.py -q
```

Expected: all pass.

- [ ] **Step 6: Commit Task 5**

```powershell
git add src/database/__init__.py tests/test_database_pool_snapshot.py
git commit -m "feat: expose safe database pool diagnostics"
```

---

### Task 6: Update operations guide and run regression suite

**Files:**
- Modify: `docs/shopify-load-test.md`
- Modify: `docs/job-lease-runbook.md`

**Interfaces:**
- Consumes: pool settings, budget validation, `scripts/shopify_load_test.py`
- Produces: reproducible deployment and load-test commands.

- [ ] **Step 1: Add an exact connection-budget runbook section**

Document:

```sql
SHOW max_connections;
SELECT datname, count(*)
FROM pg_stat_activity
GROUP BY datname
ORDER BY datname;
```

Include the arithmetic for one API plus 2/4/8 Workers, the expected pool variables, startup failure
meaning, rollback to the previous Worker count, and the rule that runtime `too many clients` is a
failed release even when aggregate throughput rises.

- [ ] **Step 2: Run the complete automated suite**

Run:

```powershell
python -m pytest -q
python -m compileall -q src scripts
git diff --check
```

Expected: all tests pass, compilation exits zero, and diff check is clean.

- [ ] **Step 3: Commit documentation and regression state**

```powershell
git add docs/shopify-load-test.md docs/job-lease-runbook.md
git commit -m "docs: document connection budget operations"
```

---

### Task 7: Four-Worker and eight-Worker acceptance tests

**Files:**
- Modify only if measurement defects are found: `scripts/shopify_load_test.py`
- Record results: `docs/shopify-load-test.md`

**Interfaces:**
- Consumes: API, Worker, PostgreSQL, Shopify load generator.
- Produces: an evidence table containing process count, configured connection budget, observed peak
  PostgreSQL connections, completion/failure counts, duplicate jobs, throughput, and P95/P99.

- [ ] **Step 1: Verify runtime configuration before generating load**

Run `SHOW max_connections` and the `pg_stat_activity` query. Confirm startup logs report only
`ops` and `guardrail` for every Worker and calculated required connections do not exceed available.

- [ ] **Step 2: Run the four-Worker release gate**

Run:

```powershell
python scripts/shopify_load_test.py --orders 1000 --concurrency 100 --duplicate-rate 0.10 --timeout 300
```

Required result:

- 1000 completed, 0 failed, 0 timed out;
- 100 idempotent hits and 0 duplicate jobs;
- no `too many clients` in API/Worker/PostgreSQL logs;
- observed connections remain within the declared budget.

If this gate fails, stop. Capture the exact error and do not proceed to eight Workers.

- [ ] **Step 3: Run the eight-Worker capacity probe only after Step 2 passes**

Repeat the same workload with eight Workers. If configured budget exceeds PostgreSQL capacity, the
expected result is startup rejection before accepting jobs. If startup is allowed, require the same
correctness criteria as four Workers and record performance without declaring it stable from one run.

- [ ] **Step 4: Repeat the highest passing configuration three times**

Use fresh run IDs and clean only `shopify_order:shopify-load-*` data between runs. Report median
throughput and worst P95; do not select the single best run.

- [ ] **Step 5: Record acceptance evidence and commit**

```powershell
git add docs/shopify-load-test.md
git commit -m "test: record bounded pool load results"
```

The implementation is complete only after the four-Worker gate passes and all automated tests are
freshly green. Eight Workers is a capacity result, not a mandatory release gate.
