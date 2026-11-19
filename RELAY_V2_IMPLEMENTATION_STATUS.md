# Relay v2 Implementation Status

Relay is being built as a durable execution runtime and state control plane for AI agents that perform risky, state-changing tool calls. PostgreSQL is the source of truth; Redis Streams provide delivery; the Python worker executes actions; the WAL records durable intent and outcomes.

## What has been built

### 1. Workflow repository and submission path

The Go workflow repository in `gateway/internal/repository/workflow_repository.go` provides:

- workflow creation and retrieval;
- idempotent creation using the caller-provided `idempotency_key`;
- safe handling of concurrent submissions with `ON CONFLICT`;
- durable workflow snapshot fields:
  - workflow ID;
  - business status;
  - queue status;
  - current step;
  - task payload;
  - token budget;
  - secret reference;
  - timestamps;
- lookup of workflows whose queue status is still `PENDING`;
- key-checked transition from `PENDING` to `QUEUED`.

The gateway exposes:

- `POST /v1/workflows/execute`;
- `GET /v1/workflows/{id}`.

The workflow is committed to PostgreSQL before queue delivery is relied upon. Raw provider credentials are not stored; callers provide a `secret_ref`.

### 2. PostgreSQL state and WAL

`gateway/internal/db/schema.go` creates:

#### `workflows`

The current durable snapshot of a workflow. It includes:

```text
status       = business execution state
queue_status = delivery state for the master Redis task
current_step = current action number
```

#### `wal_events`

The append-only action history. The current worker uses:

```text
INTENT  → recorded before the external action
SUCCESS → recorded after the action result is confirmed
```

The WAL also has fields for future `FAILED`, token accounting, and compensation events.

#### `compensating_actions`

The schema foundation for deterministic undo actions. Execution is not implemented yet.

### 3. Python worker and fake provider

The worker in `worker/main.py`:

1. Consumes the Redis master task.
2. Validates `workflow_id` and `task_key`.
3. Loads the workflow from PostgreSQL.
4. Rejects a task whose key does not match the workflow's persisted `idempotency_key`.
5. Acknowledges already-successful workflows without executing them again.
6. Uses a PostgreSQL advisory lock for the current action.
7. Writes WAL `INTENT`.
8. Executes the deterministic fake provider.
9. Writes WAL `SUCCESS` and updates the workflow snapshot.
10. Publishes transient Redis Pub/Sub telemetry.
11. Acknowledges Redis only after durable persistence succeeds.

This currently proves one deterministic action, not a real LLM loop.

### 4. Queue state and idempotent task identity

Redis task messages contain:

```text
workflow_id
task_key = workflows.idempotency_key
```

The key is checked at both boundaries:

- the gateway requires the key to match before marking a workflow `QUEUED`;
- the worker requires the key to match before executing an action.

The action-level WAL key is more specific:

```text
workflow_id:step:<step_number>:fake
```

This separates:

- workflow/task identity;
- action identity;
- WAL event identity.

### 5. Queue reconciliation

The current Go service starts a separate background goroutine. Every five seconds it:

1. Finds only workflows where `queue_status = 'PENDING'`.
2. Checks Redis for an exact `workflow_id + task_key` match.
3. If the task exists, repairs PostgreSQL by marking the workflow `QUEUED`.
4. If the task is missing, publishes it and then marks the workflow `QUEUED`.
5. Tracks failed reconciliation attempts in memory.
6. Uses a mutex-protected retry map.
7. Stops retrying a workflow after three attempts during the current gateway process.

## Queue reconciliation architecture

```text
                 every 5 seconds
          +--------------------------+
          | Go queue reconciler       |
          | goroutine                 |
          | sync.Mutex retry tracker  |
          +------------+-------------+
                       |
                       v
          PostgreSQL workflows
          queue_status = PENDING
                       |
                       v
          Scan Redis agent_tasks
          exact match:
          workflow_id + task_key
                 /              \
              found             absent
                |                 |
                v                 v
       mark workflow QUEUED   XADD task to Redis
                                  |
                                  v
                         mark workflow QUEUED

       failed reconciliation attempt: retry up to 3 times
```

The reconciler only examines workflows still marked `PENDING`. If Redis already contains the exact task, it repairs the database state without adding another queue entry. If the task is absent, it publishes it before marking the workflow `QUEUED`.

## Transactional Outbox interpretation

The recent queue-reconciliation work solves the same cross-system failure concern as a Transactional Outbox: PostgreSQL remembers that a workflow still needs delivery when Redis publishing is interrupted.

The current implementation is **outbox-inspired, not a strict Transactional Outbox implementation**:

- it stores delivery state in `workflows.queue_status`;
- it does not yet have a separate append-only outbox table;
- workflow creation and a separate Redis publish are not one atomic database transaction;
- retry state is currently in memory and is lost when the gateway restarts.

For the current one-master-task-per-workflow design, the workflow column is a deliberately simple implementation. A strict outbox can be introduced later if Relay needs multiple durable delivery events, durable retry history, or stronger dispatch guarantees.

## Recent implementation commits

```text
324766d  feat: add v2 WAL worker bridge
          Added the first PostgreSQL WAL + Python fake-provider execution path.

b773dca  feat: implement queue status tracking and reconciler for workflows
          Added workflows.queue_status and periodic retry of failed Redis delivery.

e19a620  feat: make workflow delivery idempotent
          Added stable task keys, PostgreSQL advisory locks, and duplicate-action protection.

ac0de70  fix: validate workflow queue idempotency key
          Made Redis task keys use the persisted workflow idempotency key and validate exact matches.
```

The enhanced exact Redis matching and three-attempt in-memory reconciler documentation/code currently remain uncommitted after `ac0de70`.

## Not Yet Shipped

- Durable retry state across gateway restarts.
- Worker leases and heartbeats.
- `XPENDING` and `XCLAIM` recovery.
- Provider status reconciliation after an uncertain external call.
- Forward retry classification and backoff.
- Deterministic compensation execution.
- LLM/ReAct orchestration.
- Token budget accounting from real LLM responses.
- Chaos tests and integration tests.

## Current Proof Target

```text
Submit workflow
  -> PostgreSQL workflow row
  -> Redis agent_tasks message
  -> Python worker writes INTENT
  -> fake provider returns deterministic output
  -> WAL stores input and output
  -> workflow reaches SUCCESS
  -> Redis message is ACKed last
```

The next proof should:

1. Submit a workflow.
2. Force Redis delivery to fail.
3. Confirm the PostgreSQL row remains `queue_status = 'PENDING'`.
4. Restore Redis and let the reconciler recover the task.
5. Start the worker.
6. Confirm `INTENT`, provider execution, `SUCCESS`, and final workflow completion.
7. Inject a duplicate task and confirm the provider does not execute twice.

After that, the next runtime milestone is worker crash recovery with leases, heartbeats, `XPENDING`, and `XCLAIM`, followed by the real LLM/ReAct loop.
