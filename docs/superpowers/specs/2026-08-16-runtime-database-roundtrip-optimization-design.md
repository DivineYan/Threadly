# Runtime Database Round-Trip Optimization Design

## Goal

Reduce database contention in the fulfillment path without weakening lease ownership,
crash recovery, idempotency, or audit durability. Span persistence remains unchanged.

The optimized six-node `fulfillment_v1` path should use no more than 45 database
statements per successful unique order in the controlled Mock benchmark. The 8 Worker,
1,000-order benchmark should remain 100% successful with zero duplicate Jobs and target
at least 55 unique orders/s median across three runs.

## Scope

Included:

- Runtime in-memory progression for one owned Job.
- Atomic node claim plus Job checkpoint update.
- Workflow template and Leaf static-configuration caching.
- First-write webhook idempotency using the database unique constraint.
- Circuit-breaker persistence only when observable state changes.

Excluded:

- Span buffering, batching, sampling, or schema changes.
- Kafka, Redis Streams, or another queue.
- Increasing connection-pool limits or Worker counts beyond the existing budget.
- Changing node failure policies or external-side-effect idempotency semantics.

## Current Bottleneck

At 8 Workers, unique Job completion (42.81/s median) closely matches unique webhook
ingress. Queue P95 is at most 1.84 seconds, so Workers are no longer primarily blocked by
the scheduler. More Workers reduce API ingress because API and Workers compete for the
same PostgreSQL instance.

The current Runtime repeatedly reads the same state:

- `_drain_loop` reloads the Job and runnable nodes for every graph step.
- `_schedule_downstream` reloads all NodeInstances for every outgoing edge.
- `_finalize` reloads all NodeInstances and the Job again.
- Every node claim performs a Job ownership lock, a node update, and a Job checkpoint
  update as separate statements.
- Every external call reads LeafRegistration and persists a successful breaker snapshot,
  even when the breaker remained closed with zero failures.
- Every first webhook delivery checks the idempotency key before attempting insertion.

Span writes are intentionally retained, so this design targets orchestration reads,
control writes, and ingress queries.

## Runtime State Model

After a Worker owns a Job, `WorkflowRunner` loads its NodeInstances once after resetting
any stale `running` nodes and seeding the start node. It builds an in-memory state map by
`node_id` and a runnable queue.

The map is a scheduling projection, not the source of truth:

- Every node transition is still committed to PostgreSQL before the map advances.
- A database error aborts the Job execution path; the map never marks an uncommitted
  transition successful.
- A recovered Job rebuilds the map from PostgreSQL, so no in-memory state is required for
  crash recovery.
- One valid lease owns a Job at a time. Existing node optimistic conditions remain as
  defense in depth.

Cancellation no longer requires a Job query on every graph step. Cancelling a Job changes
its status away from `running`; the next heartbeat renewal then fails and the existing
`JobLeaseGuard` stops the runner. Explicit ownership checks remain before and after every
external node execution.

For downstream scheduling, the runner evaluates parent completion from its committed
in-memory map. It creates a child NodeInstance only after all declared parents have
succeeded, then adds the returned instance to the map and runnable queue. Existing-node
checks use the map, preventing duplicate creation within the owner process. Database
state rebuilt during recovery and the single valid Job owner prevent duplicate creation
across process restarts.

Finalization evaluates the committed map and calls `finish_owned_job`; the conditional
terminal update is still the fencing point that rejects stale Workers.

## Atomic Node Claim and Checkpoint

A new DAO operation replaces three statements used before node execution:

```text
lock owned Job row
update NodeInstance pending -> running
update Job.current_node_instance_id
```

The operation uses one PostgreSQL statement with CTEs:

1. Select and lock the Job only when status is `running`, `worker_id` matches, and the
   lease has not expired.
2. Update the requested NodeInstance only when it is `pending` and the owned Job exists.
3. Update the Job checkpoint only when the node update succeeded.
4. Return whether the claim succeeded.

This preserves the current transaction boundary and fencing semantics while removing two
client/server round trips. Result persistence remains inside `owned_job_transaction`
because Artefact creation, NodeInstance completion, and downstream creation must commit
together while the Job row is fenced.

## Workflow Template Binding and Cache

The pipeline already resolves an active template before creating a Job. It will store an
immutable `workflow_snapshot` in `Job.extra` containing:

- template code and version;
- business;
- nodes and edges.

This makes the Job's existing `template_version` binding real: a configuration update
cannot change a Workflow halfway through execution. New Jobs receive the new snapshot;
already-created Jobs retain the old graph.

API template resolution uses a five-second in-process TTL cache keyed by template code.
The cached object is copied before being placed in a Job to prevent accidental mutation.
Workers use `workflow_snapshot` and therefore do not query WorkflowTemplate for new Jobs.
Legacy Jobs without a snapshot fall back to a five-second cache keyed by
`(template_code, template_version)` and verify that the returned version matches. A
missing legacy version fails explicitly rather than silently executing a different graph.

Five seconds is the accepted maximum delay before a new Job observes a static template
change. In-flight Jobs never change versions.

## Leaf Configuration and Circuit State

Leaf configuration is split logically into static and control data.

Static data is cached in each Worker for five seconds:

- base URL;
- authentication environment-variable reference;
- timeout and retry settings;
- fallback Leaf code;
- kind and metadata needed by the caller.

Safety controls are read on every external call with a narrow query:

- `enabled`;
- `updated_at`.

If `enabled` is false, the call fails immediately. If `updated_at` differs from the cached
configuration token, the Worker refreshes the complete static configuration before the
call. Therefore disable operations do not wait for TTL expiry, while ordinary static
reads avoid repeatedly materializing the full row.

The circuit breaker remains process-local as it is today. Persistence changes from
"update after every success" to:

- persist every failure;
- persist transitions between closed/open/half-open;
- persist a success only when it clears a non-zero failure count or closes a probe.

A normal successful call on an already-closed breaker performs no breaker UPDATE. This
removes three Guardrail writes from the successful fulfillment path without changing
failure visibility.

## Webhook Idempotency

The pipeline will stop performing a pre-read for every idempotency key. Job creation uses
the existing unique `job.idempotency_key` constraint as the serialization point:

1. `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING` attempts the Job.
2. If inserted, create the input Artefact and update its reference in the same transaction.
3. If not inserted, read and return the existing Job; do not create an Artefact.

For first deliveries, this removes the pre-read. Duplicate deliveries pay for one failed
insert attempt plus one lookup, which is acceptable because the measured workload is 90%
first deliveries and 10% duplicates. Concurrent duplicate requests block on the unique
index and converge on exactly one committed Job.

Idempotency still applies before any external side effect because webhooks only enqueue;
Workers retain node-level idempotency keys for inventory, logistics, and Shopify writes.

## Failure and Consistency Semantics

- Lease expiry during an external call: the external service may have completed, but the
  stale Worker cannot persist orchestration state. The stable node idempotency key makes
  recovery replay safe.
- Cache refresh failure: use an unexpired cached static value; after TTL expiry, fail the
  call rather than using stale routing indefinitely. Safety-control query failure fails
  closed.
- Legacy Job without a matching template version: mark failed with an explicit missing
  version error.
- Atomic node claim returns false: do not execute the handler or change in-memory state.
- Database write failure: do not advance the in-memory graph; let existing lease recovery
  rebuild state from committed rows.

## Testing

Unit and integration tests must prove:

- The six-node success path does not reload all NodeInstances per node.
- Atomic claim updates both NodeInstance and Job checkpoint only for the current unexpired
  owner, and changes neither for stale ownership.
- A task completing still wakes scheduling immediately.
- A Job executes its stored template snapshot after the active template changes.
- Legacy version mismatch fails explicitly.
- Leaf static config respects five-second TTL, while disable is observed on the next call.
- Closed/healthy breaker successes do not write snapshots; failures and recovery do.
- Concurrent webhook duplicates create one Job and one input Artefact.
- Existing heartbeat, recovery, failure-policy, checkpoint, and fencing tests stay green.

The benchmark must run 4 Workers once and 8 Workers three times with 1,000 unique orders,
10% duplicate deliveries, and `LEAF_MOCK=true`. Record webhook rate, service-window
orders/s, queue/execution/end-to-end P95, duplicate Jobs, database errors, and the counted
database statements per unique successful order.

## Rollout

Implement and commit in four independently testable stages:

1. Atomic webhook creation and template snapshot binding.
2. Atomic node claim plus in-memory Runtime progression.
3. Template/Leaf caching and breaker transition-only persistence.
4. Full regression, database-statement count, and 4/8 Worker benchmark.

No stage increases connection limits. If the 55 orders/s target is missed after the
statement-count target is met, profile pool wait, PostgreSQL statement latency, and CPU
before proposing a new queue or database architecture.
