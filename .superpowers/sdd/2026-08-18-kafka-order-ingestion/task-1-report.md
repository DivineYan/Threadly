# Task 1 implementation report — event contract and checksum

## Files changed

- `src/ingestion/__init__.py`: adds the ingestion package.
- `src/ingestion/contracts.py`: adds strict discriminated Pydantic event models,
  `parse_event`, and canonical snapshot checksums.
- `tests/test_order_ingestion_contracts.py`: covers all event variants, required
  IDs, line-number validation, canonical checksum invariance, and duplicate line
  rejection.

## Design decisions

- The three event variants share a Pydantic base model with `extra="forbid"`.
  The union is discriminated by `event_type`, so unrecognized variants and extra
  fields are rejected at the contract boundary.
- IDs/platform fields and numeric counters use Pydantic strict scalar types;
  `occurred_at` remains a `datetime` so Kafka JSON ISO timestamps are accepted.
- Checksums consume only `line_no`, `order_id`, and `payload`, sort by
  `line_no`, reject duplicate numbers, serialize each row with the specified
  canonical JSON options, and feed the UTF-8 bytes to SHA-256 without separators
  between rows or trailing newlines.

## Commands and results

- `pytest tests/test_order_ingestion_contracts.py -v` — unavailable initially:
  `pytest` was not installed.
- `uv run pytest tests/test_order_ingestion_contracts.py -v` — blocked by
  inaccessible user-level uv directories.
- `UV_CACHE_DIR=<worktree>/.uv-cache uv run --no-project --python
  'C:\Program Files\Python310\python.exe' --with pytest --with
  'pydantic>=2.8.0' pytest tests/test_order_ingestion_contracts.py -v` —
  **5 passed**. This uses the available Python 3.10 interpreter in an isolated
  test environment; the project itself requires Python 3.12.
- `git diff --check` — passed (no whitespace errors).
- `black --target-version py310 --check src/ingestion
  tests/test_order_ingestion_contracts.py` — passed.

## Self-review

- Scope is limited to the new `src.ingestion` event contract and its tests; no
  Job Manager, leases, reaper, or PostgreSQL queue code changed.
- Required validation paths and checksum canonicalization are directly covered.
- The checksum test asserts a hand-derived SHA-256 digest and verifies payload
  JSON key-order invariance; a separate test protects duplicate line detection.

## Fix round 1 — snapshot scope binding

### Files changed

- `src/ingestion/contracts.py`: reject checksum input that spans multiple
  `(platform, shop_id)` pairs before hashing.
- `tests/test_order_ingestion_contracts.py`: adds mixed-platform and mixed-shop
  rejection cases with distinct line numbers.

### Command and output

- `UV_CACHE_DIR=<worktree>/.uv-cache uv run --no-project --python
  'C:\Program Files\Python310\python.exe' --with pytest --with
  'pydantic>=2.8.0' pytest tests/test_order_ingestion_contracts.py -v` —
  **7 passed**.
- `black --target-version py310 --check src/ingestion
  tests/test_order_ingestion_contracts.py` — passed.

### Commit

- `fix: enforce order snapshot scope`.
