# DistributedTaskEngine: Project Walkthrough

This guide describes what the repository actually implements, including its
failure windows. It is an educational distributed task-processing service,
not a claim of production deployment or exactly-once execution.

## 1. Purpose

The project accepts task requests, persists their state, schedules them by
priority and optional execution time, and lets independent worker processes
execute them. It records retries, terminal failures, worker heartbeats, and
monitoring data. The React dashboard reads the existing FastAPI APIs.

The database is the durable record of a task's state. Redis stores priority
list entries used for queue visibility and worker wake-ups. Business work in
`app/worker.py::_execute_task` is currently simulated: the name `FAIL_TEST`
raises a deliberate exception and other tasks sleep for the configured
simulation delay. Replace that function with application-specific handlers
before treating this as a business-task service.

## 2. Overall architecture

```mermaid
flowchart LR
  Operator[Browser / operator] -->|HTTP| UI[React dashboard]
  UI -->|same-origin in Compose| Nginx[Nginx frontend]
  Nginx --> API[FastAPI API]
  API --> DB[(SQLite locally<br/>PostgreSQL in Compose)]
  API --> Redis[(Redis priority lists)]
  Scheduler[Scheduler process] --> DB
  Scheduler --> Redis
  WorkerA[Worker process A] --> Redis
  WorkerA --> DB
  WorkerB[Worker process B] --> Redis
  WorkerB --> DB
  API --> Monitor[Monitoring routes]
  Monitor --> DB
  Monitor --> Redis
  Migrator[One-shot Alembic job] --> DB
```

In the current worker loop, `BRPOP` removes a queue entry, but the worker then
selects the next due pending task from the database instead of executing the
returned task ID directly. This lets the database remain authoritative and
lets a worker continue to discover pending work during a Redis outage. As a
consequence, Redis list depth is not guaranteed to equal the number of unique
pending tasks: duplicate or stale list entries can exist temporarily.

## 3. Repository structure

### Backend

| Path | Responsibility |
| --- | --- |
| `app/main.py` | Creates the FastAPI app, installs configured CORS/security headers, applies development migrations, and maps database errors to a generic response. |
| `app/server.py` | Reads API bind/worker settings and starts Uvicorn; `--reload` is the development option. |
| `app/config.py` | Loads `.env`, validates environment-specific settings, and supplies immutable settings. |
| `app/database.py` | Creates the SQLAlchemy engine/session factory, performs dialect-aware upserts, and exposes Alembic upgrade helpers. |
| `app/models.py` | SQLAlchemy models for tasks, idempotency records, creation events, executions, workers, and DLQ records. |
| `app/schemas.py` | Pydantic request/response shapes and timezone/status validation. |
| `app/api/tasks.py` | Create/list/read/delete/cancel task endpoints. |
| `app/api/dead_letter.py` | List/read/redrive DLQ endpoints. |
| `app/api/monitoring.py` | Health and monitoring endpoints. |
| `app/services/task_service.py` | Task persistence, idempotency hashing, cancellation, and DLQ state transitions. |
| `app/services/monitoring_service.py` | Database aggregates, heartbeat status, Redis queue inspection, and failure history. |
| `app/queue.py` | Redis list names and operations (`LPUSH`, `BRPOP`, `LREM`, `PING`, `LLEN`). |
| `app/scheduler.py` | Finds due tasks, reserves enqueue work, retries enqueue after failure, and handles scheduler signals. |
| `app/worker.py` | Atomic claim, task handler, execution history, retry/DLQ transitions, heartbeats, stale recovery, and shutdown. |
| `app/migrate.py` | One-shot command that applies Alembic revisions. |
| `migrations/` | Alembic environment and versioned schema revisions. |

### Frontend

| Path | Responsibility |
| --- | --- |
| `frontend/src/api.js` | Shared fetch client, `VITE_API_BASE_URL`, `ApiError`, and task/monitoring/DLQ calls. |
| `frontend/src/MonitoringContext.jsx` | Polls the five monitoring routes, aborts superseded refreshes, and retains last successful endpoint data. |
| `frontend/src/App.jsx` | Navigation, dashboard, task management, worker/queue/failure views, and DLQ actions. |
| `frontend/src/components.jsx` | Shared cards, alerts, charts-as-bars, loading/empty states, and status presentation. |
| `frontend/src/styles.css` | Responsive visual design. |
| `frontend/src/*.test.*` | Vitest and Testing Library API/UI coverage. |
| `frontend/Dockerfile`, `frontend/nginx.conf` | Vite production build and unprivileged Nginx serving/proxy/security headers. |

## 4. API and data flow

`TaskCreate` accepts a required name, optional description, status (default
`pending`), priority (default `medium`), and optional timezone-aware
`scheduled_at`. The optional `Idempotency-Key` is an HTTP header. A task row
and a `task_creation_events` row are committed before a queue enqueue is
attempted. A new task returns `201`; an idempotency replay returns `200`;
payload mismatch returns `409`; a matching key whose task was deleted returns
`410`.

The principal task endpoints are:

| Endpoint | Implemented behavior |
| --- | --- |
| `POST /tasks` | Validate/persist task, record creation, optionally deduplicate by idempotency key, then try to enqueue if due. |
| `GET /tasks`, `GET /tasks/{task_id}` | List all task rows or return one row; current list is unpaginated. |
| `POST /tasks/{task_id}/cancel` | Conditional pending-to-cancelled transition; `404` if absent, `409` if no longer pending. |
| `DELETE /tasks/{task_id}` | Delete task row and best-effort remove queued copies; this does not stop an already running handler. |
| `GET /dead-letter-tasks[/{task_id}]` | Read persistent DLQ records. |
| `POST /dead-letter-tasks/{task_id}/retry` | Conditionally reset a failed task with the same ID; `202` accepted, `404`/`409` for missing or ineligible records. |
| `/health`, `/health/live`, `/health/ready` | Process, liveness, and dependency checks. Readiness requires both DB and Redis. |
| `/monitoring/overview`, `/metrics`, `/workers`, `/queues`, `/failures` | Read-only monitoring snapshots. Exact schemas and metric definitions are in `MONITORING.md`. |

The application does not implement authentication or authorization. Idempotency
keys are globally scoped rather than scoped to a user or tenant.

## 5. Task submission and worker lifecycle

```mermaid
sequenceDiagram
  participant C as Client
  participant A as FastAPI
  participant D as SQL database
  participant R as Redis
  participant W as Worker
  C->>A: POST /tasks + optional Idempotency-Key
  A->>A: Pydantic validation and canonical SHA-256 payload hash
  A->>D: Commit task, idempotency mapping, creation event
  A->>D: Reserve due enqueue (enqueued_at)
  A->>R: LPUSH task ID to priority list
  alt Redis unavailable
    A->>D: Clear reservation when possible
    A-->>C: Return persisted task; scheduler can recover it
  else Redis available
    A-->>C: Return task
  end
  W->>R: BRPOP ordered priority list keys
  W->>D: Select highest-priority due pending task
  W->>D: Conditional UPDATE pending -> in_progress
  W->>D: Commit execution row and worker counters
  W->>W: Run task handler
  W->>D: Commit completed or failure/retry/DLQ state
```

The worker's database query, not the popped ID, chooses the task to execute.
That is why conditional DB claim state—not Redis message uniqueness—is the
important duplicate-execution guard.

## 6. Multiple workers, priority, and atomic claims

Workers are separate Python processes (or containers), each with its own
database/Redis connection pools and generated worker ID. In Compose, scale the
`worker` service. Keep `WORKER_ID` unset for replicas; assigning the same
explicit ID to two live workers causes them to overwrite one worker registry
row.

Each worker finds a candidate from due `pending` rows ordered by priority
(`high`, `medium`, `low`), then enqueue/schedule/create time and a tie-breaker.
SQLite uses `rowid` as an insertion-order tie-breaker. Other dialects use
`task_id`; PostgreSQL therefore has deterministic ordering, not a strict
insertion-order guarantee for tied timestamps. Redis itself uses `LPUSH` plus
`BRPOP`, giving FIFO behavior within an individual Redis list; the DB query
still decides actual work selection.

The claim is an atomic conditional update:

```text
UPDATE tasks
SET status = 'in_progress'
WHERE task_id = :id AND status = 'pending' AND scheduled_at <= now
```

Only the process that updates one row owns the claim. A competing worker sees
zero updated rows and skips. The status predicate is also what makes
cancellation race safely with claiming: if cancellation changes `pending`
first, claim fails; if claim changes it first, cancellation returns `409`.
Neither action can undo an already-running external side effect.

This is strict priority. Under a continuous high-priority workload, lower
priorities can starve; there is no aging, weighted-fair scheduler, or per-tenant
quota.

## 7. Delayed scheduling

```mermaid
flowchart TD
  Request[POST with scheduled_at] --> Validate[Require timezone and normalize UTC]
  Validate --> Persist[Persist task as pending]
  Persist --> Due{scheduled_at <= now?}
  Due -->|yes| Reserve[Conditional DB enqueue reservation]
  Due -->|no| Wait[Scheduler polls DB]
  Wait --> Ready{Task due and unreserved/stale?}
  Ready -->|no| Wait
  Ready -->|yes| Reserve
  Reserve --> Commit[Commit enqueued_at]
  Commit --> Redis[LPUSH priority list]
  Redis --> Worker[Worker DB query and atomic claim]
```

The scheduler runs a bounded DB query (default batch size 100) at a configurable
poll interval (default one second). It reserves a pending due task by setting
`enqueued_at` before pushing the Redis list entry. If it dies in that gap, an
expired reservation is reconsidered after
`ENQUEUED_TASK_STALE_TIMEOUT_SECONDS`. If Redis fails, the reservation is
cleared when possible and a later scheduler pass can retry.

## 8. Retries and the dead-letter queue

`retry_count` counts retries already scheduled, not the initial execution.
With the default `max_retries=3`, the initial attempt may be followed by up to
three retry attempts. On retry number `n`, the worker waits `2**n` seconds
(2, 4, then 8 seconds with defaults); there is no jitter or configurable cap.

```mermaid
flowchart TD
  Start[Worker attempt fails] --> Next[Calculate next retry_count]
  Next --> Within{next_retry_count <= max_retries?}
  Within -->|yes| Delay[Wait 2**retry_count seconds]
  Delay --> RetryTx[Commit execution failed and task pending]
  RetryTx --> Enqueue[Try to enqueue; scheduler recovers if unavailable]
  Within -->|no| FinalTx[Commit task failed, execution failed, DLQ record]
  FinalTx --> Operator[Operator inspects DLQ]
  Operator --> Redrive[POST /dead-letter-tasks/id/retry]
  Redrive --> Reset[Same task ID, pending, retry_count reset]
  Reset --> Resolved[Mark existing DLQ record resolved, increment redrive_count]
```

The terminal task update, execution outcome, and DLQ upsert are in one
database transaction. A manual redrive also atomically resets the task and
marks the existing DLQ record resolved before it tries Redis. It does not
create a second DLQ record. If the task fails terminally again, the existing
record can become active again and its failure count increases.

There is no jitter, so many failing tasks can retry in synchronized bursts.
External side-effect handlers must be idempotent because retries may repeat
work.

## 9. Worker heartbeat, stale recovery, and shutdown

The worker updates its `workers` row on a dedicated heartbeat thread. While
active, the heartbeat also refreshes the task's `updated_at` lease timestamp.
This prevents a healthy task whose handler runs longer than the stale timeout
from being mistaken for a crashed worker. Configuration rejects a stale-task
timeout that is not greater than the heartbeat interval.

```mermaid
flowchart TD
  Claim[Atomic pending -> in_progress claim] --> Attempt[Commit running execution and worker state]
  Attempt --> Handler[Run synchronous handler; heartbeat refreshes lease]
  Handler -->|normal return| Complete[Commit task completed and execution succeeded]
  Handler -->|process crash / heartbeat stops| Expired{Task lease older than timeout?}
  Expired -->|no| Wait[Wait for next worker recovery scan]
  Wait --> Expired
  Expired -->|yes| Recover[Conditional stale update; mark running execution interrupted]
  Recover --> Retry{Retry budget remains?}
  Retry -->|yes| Pending[Increment retry_count, return task to pending]
  Retry -->|no| DLQ[Mark task failed and persist DLQ]
```

On SIGINT/SIGTERM, the worker stops claiming new work, allows its synchronous
current handler to return if the process stop deadline permits, stops the
heartbeat thread, and marks itself offline. A force-killed process cannot run
cleanup; its task remains recoverable after the lease expires. The lease
reduces accidental concurrent work but cannot prove a worker has not completed
an external side effect before it stopped heartbeating.

## 10. Idempotency and transaction boundaries

`task_payload_hash` serializes the validated `TaskCreate` model with sorted
keys and compact JSON separators, then computes SHA-256. `IdempotencyRecord`
has the key as a unique primary key. SQLite/PostgreSQL dialect-specific
`INSERT ... ON CONFLICT DO NOTHING` chooses one concurrent request; a replay
with the same hash returns the original task, and a different hash returns
`409`. Equivalent timezone offsets normalize to the same UTC value before
hashing.

The idempotency record is global, has no expiration, and survives task
deletion. A same-key retry after deletion returns `410`, prompting the client
to use a new key. There is no user/tenant identity to scope keys because the
API has no authentication.

Task state and execution/DLQ state are committed in the database. Redis writes
cannot share a transaction with the SQL database. `enqueued_at` is a
recoverable reservation, not a distributed transaction. This closes some
lost-enqueue windows, but allows duplicate Redis list entries and does not
provide exactly-once task effects.

## 11. SQLite, PostgreSQL, and migrations

SQLite is the default for local development and isolated tests. It has a
configured busy timeout and works well for a single-machine learning setup;
it is not the selected design for multiple writable application containers.
Production settings reject SQLite. Compose uses a persistent PostgreSQL
volume, pool settings, and dialect-specific upserts. PostgreSQL was not
available in the audit environment, so live PostgreSQL compatibility and
migration behavior remain unverified.

Alembic revision `0001_initial_deployment_schema` delegates to the
schema-upgrade helper. It uses `create_all` for new tables and additive
compatibility steps for older task/DLQ schemas; the legacy SQLite task-status
change rebuild verifies the copied row count and restores indexes/triggers.
This baseline is intentionally irreversible. Back up before upgrades and
restore a verified backup rather than trying to downgrade it. Future schema
changes should be new versioned revisions; migrations do not transfer the
existing SQLite file into PostgreSQL.

## 12. Monitoring and dashboard

The monitoring API distinguishes:

- **Task-state metrics:** retained task rows counted once by current status.
- **Execution metrics:** attempts, so retries can make attempt counts exceed
  task counts.
- **Queue metrics:** Redis `LLEN` values; unavailable Redis produces null
  depths/degraded status instead of fake zeroes.
- **Worker metrics:** heartbeats and cumulative attempt counters; old
  heartbeats are reported offline at read time.
- **Failure history:** bounded to the 50 newest failed/interrupted attempts.

`frontend/src/MonitoringContext.jsx` polls overview, metrics, workers, queues,
and failures; failed endpoints retain their last good data and expose an error.
Task and DLQ screens call the existing list/detail/action routes. The frontend
shows task status rates separately from execution attempt counts. The
dashboard uses small count visualizations rather than invented time-series
data.

## 13. Docker Compose and CI

Compose runs PostgreSQL, password-protected Redis with AOF `everysec`, a
one-shot `migrate` service, API, scheduler, scalable workers, and unprivileged
Nginx. The API, scheduler, and worker depend on migration completion and
database/Redis health. DB and Redis are not published to host ports; the API
and frontend ports are configurable. Backend containers use a non-root account
and read-only root filesystem where practical. Redis/PostgreSQL persistent
volumes are named.

The GitHub Actions workflow tests Python on 3.12, compiles sources, audits
runtime dependencies, runs frontend tests/build/audit on Node 24, and validates
Compose/builds images with CI-only placeholder passwords. The workflow file
was reviewed locally but not run in GitHub during this audit.

## 14. Current limitations and future improvements

### Known behavior or limitation

- No application authentication, authorization, tenant isolation, or rate
  limiting. Do not expose this API publicly without a trusted security layer.
- `TaskCreate` currently accepts `status`; callers can initialize a task as
  `completed`, `failed`, `cancelled`, or `in_progress` without worker history.
  Normal callers should omit it. Tightening it should be handled as an API
  contract change.
- `DELETE /tasks/{id}` removes a row regardless of task state. It is not a
  cancellation signal and cannot stop a handler already running.
- Task and DLQ list endpoints are unpaginated. Monitoring caps worker and
  failure lists, but execution history and creation events have no retention
  policy.
- Strict priority can starve medium/low work. There is no retry jitter,
  tenant fairness, Redis HA, or external-effect deduplication.
- The task handler is a simulation, not production business processing.
- Docker, PostgreSQL, and Redis runtime deployment were unavailable during the
  audit and are not claimed as verified.

### Sensible next steps

1. Put authentication/authorization, per-user idempotency scope, TLS, and rate
   limits in front of the API before exposing it beyond a trusted network.
2. Decide on a versioned API where initial task status is server-owned and
   delete semantics are restricted or represented as a separate cancellation
   operation.
3. Add pagination and retention/archival policies for task lists and history.
4. Add retry jitter and backoff caps; define task-handler idempotency contracts.
5. Add live PostgreSQL/Redis integration tests and validate Compose builds in
   CI or a Docker-enabled environment.
6. Measure a full workload with real workers, scheduler, Redis, and PostgreSQL
   before making throughput claims.
7. Consider weighted priority scheduling, event-driven wakeups, and worker
   capacity limits if workload and starvation measurements justify them.
