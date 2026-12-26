# Amazon SDE Internship Interview Prep

These are practice answers grounded in this repository. Keep answers honest:
the task handler is simulated, the API outage smoke run is not worker
throughput, and Docker/PostgreSQL runtime validation was unavailable in the
audit environment.

## A. Project fundamentals

### 1. What problem does this project solve?

- **Simple:** It accepts work now and lets worker processes execute it later.
- **Technical:** The API persists task state, priority, and optional execution
  time; workers claim due tasks and record attempts, retries, and terminal
  failures.
- **Code:** [app/api/tasks.py](./app/api/tasks.py),
  [app/worker.py](./app/worker.py), and
  [app/models.py](./app/models.py).
- **Example:** A client creates a high-priority report task; the API records it
  even if Redis enqueue fails, and later scheduler/worker scans can recover it.

### 2. Why did you build it?

- **Simple:** To study the parts around background work, not just write a
  function that runs once in an HTTP request.
- **Technical:** The project brings persistence, async scheduling, competing
  workers, retries, idempotency, failure handling, and monitoring together.
- **Code:** The end-to-end implementation spans
  [app/](./app/) and [frontend/](./frontend/).
- **Example:** I can trace one task from validated POST body to committed row,
  worker claim, execution record, and dashboard metric.

### 3. What makes it a distributed task-processing system?

- **Simple:** The API, scheduler, and workers are separate processes that
  coordinate through shared services.
- **Technical:** Processes share PostgreSQL/SQLite state and Redis lists rather
  than in-memory task objects; conditional database updates coordinate claims.
- **Code:** [docker-compose.yml](./docker-compose.yml),
  [app/queue.py](./app/queue.py), and
  [app/worker.py](./app/worker.py).
- **Example:** Two worker containers can attempt the same pending task, but
  only the one whose conditional update changes a row proceeds.

### 4. Explain the complete architecture.

- **Simple:** FastAPI accepts and reports tasks, the database owns task state,
  Redis holds priority list entries, and workers execute.
- **Technical:** The scheduler reserves due rows, then pushes IDs to Redis;
  workers use the database to select and atomically claim work. Monitoring
  joins database metrics with Redis queue inspection.
- **Code:** [app/main.py](./app/main.py),
  [app/scheduler.py](./app/scheduler.py),
  [app/worker.py](./app/worker.py), and
  [app/services/monitoring_service.py](./app/services/monitoring_service.py).
- **Example:** A dashboard refresh reads `/monitoring/overview` and
  `/monitoring/metrics`; it does not calculate fake metrics locally.

### 5. What happens when a user submits a task?

- **Simple:** The API validates it, saves it, and tries to put due work on the
  queue.
- **Technical:** Pydantic normalizes timezone-aware `scheduled_at`; the service
  commits the task and creation event, optionally commits an idempotency
  mapping, and the scheduler helper records an enqueue reservation before
  `LPUSH`.
- **Code:** [app/schemas.py](./app/schemas.py),
  [app/services/task_service.py](./app/services/task_service.py), and
  [app/api/tasks.py](./app/api/tasks.py).
- **Example:** A Redis exception after persistence is logged; the task remains
  in the database and is recoverable rather than returning a false “not
  created” result.

### 6. Which components are real and which are demonstrations?

- **Simple:** Coordination, persistence, retry state, and monitoring are real;
  the actual business handler is a simulation.
- **Technical:** `_execute_task` deliberately raises for `FAIL_TEST` and
  sleeps for other tasks. It is not a real report, payment, or external
  integration.
- **Code:** [app/worker.py](./app/worker.py).
- **Example:** I can show retry and DLQ transitions with `FAIL_TEST`, but I
  should not claim production business processing.

## B. Data structures and algorithms

### 7. How is FIFO implemented?

- **Simple:** Redis uses a list as a queue for each priority.
- **Technical:** The producer calls `LPUSH`; `BRPOP` removes from the opposite
  end, yielding FIFO within each list. In this implementation, the popped ID
  is a wake-up/hint; the worker chooses actual work from the database.
- **Code:** [app/queue.py](./app/queue.py) and
  [app/worker.py](./app/worker.py).
- **Example:** If IDs A then B are pushed to the medium list, the Redis pop
  order is A then B, but database ordering still chooses the worker's task.

### 8. How does priority scheduling work?

- **Simple:** High tasks are considered before medium, then low.
- **Technical:** `_next_pending_task_id` uses a SQL `CASE` expression to order
  pending, due rows by priority and then time/tie-breaker. Redis also has
  separate lists, and `BRPOP` lists are ordered high to low.
- **Code:** [app/worker.py](./app/worker.py) and
  [app/queue.py](./app/queue.py).
- **Example:** A newly due high-priority task can be selected before an older
  low-priority task. This is strict priority and can starve low work.

### 9. What are the time and space complexities?

- **Simple:** Queue push/pop is constant-time per list operation; database
  scans and history storage grow with data.
- **Technical:** Redis list `LPUSH`/`BRPOP` are O(1) for one end operation.
  The worker and scheduler use indexed/filtering SQL queries but still sort
  candidate rows; actual cost depends on row counts, query plan, and indexes.
  Persisted task/history storage is O(tasks + attempts).
- **Code:** [app/queue.py](./app/queue.py),
  [app/worker.py](./app/worker.py), and
  [app/models.py](./app/models.py).
- **Example:** A million retained task rows make the current unpaginated
  `GET /tasks` and polling queries a scalability concern; I would measure query
  plans before claiming a bound.

### 10. Why hash an idempotency payload?

- **Simple:** The hash lets the service tell whether a repeated key means the
  same request or a conflicting request.
- **Technical:** The validated model is serialized to canonical sorted,
  compact JSON and hashed with SHA-256. Hash computation is O(payload size);
  it is a fingerprint, not encryption or authentication.
- **Code:** `task_payload_hash` in
  [app/services/task_service.py](./app/services/task_service.py).
- **Example:** The same key and same normalized `scheduled_at` replay the
  original task; the same key with a different priority returns `409`.

### 11. Why SHA-256?

- **Simple:** It gives a fixed-length digest for comparing request payloads.
- **Technical:** Canonical serialization ensures field order does not change
  the digest; SHA-256 has negligible accidental collision probability for this
  use. The key is still stored separately and uniquely in the database.
- **Code:** [app/services/task_service.py](./app/services/task_service.py).
- **Example:** A task name and priority produce a stable 64-character
  hexadecimal digest, while changing the name changes the expected digest.

### 12. What is the important atomic operation?

- **Simple:** Claiming a task is one conditional database update.
- **Technical:** The update requires `status='pending'` and due time, then sets
  `in_progress`; one row changed means success, zero means another worker or
  state transition won.
- **Code:** `process_task` in [app/worker.py](./app/worker.py).
- **Example:** Two threads may both read the same candidate ID; only one claim
  update changes the row and invokes the handler.

### 13. What indexes exist and why?

- **Simple:** Indexes help common task, execution, worker, and DLQ lookups.
- **Technical:** Models define indexes for task status/scheduled time, task
  execution history/outcome, worker status/heartbeat, creation-event time,
  and DLQ resolution/failure time.
- **Code:** [app/models.py](./app/models.py) and
  [app/database.py](./app/database.py).
- **Example:** Monitoring recent failures filters by execution outcome and
  orders by finish time; this query is bounded to 50 records.

### 14. What is the scheduling/polling complexity?

- **Simple:** The scheduler checks the database periodically rather than
  sleeping exactly until every task's due time.
- **Technical:** Each scheduler pass queries at most the configured batch size
  of due, pending, unreserved/stale rows; each worker also polls and selects
  from due pending rows. Sorting and index selectivity determine actual cost.
- **Code:** `schedule_due_tasks_once` in
  [app/scheduler.py](./app/scheduler.py) and
  `_next_pending_task_id` in [app/worker.py](./app/worker.py).
- **Example:** With the default one-second scheduler poll, a task becoming due
  just after a scan may wait roughly one poll interval plus load; this is not a
  hard latency guarantee.

## C. Operating systems and concurrency

### 15. What is the difference between processes and threads here?

- **Simple:** Workers are independent processes; each worker process also has
  a heartbeat thread.
- **Technical:** Processes have separate Python memory and connection pools.
  The heartbeat thread shares local worker state under a lock and writes
  liveness data while the main worker thread handles task work.
- **Code:** [app/worker.py](./app/worker.py).
- **Example:** Scaling Compose workers creates separate worker IDs and
  processes; the heartbeat thread does not itself execute a second task.

### 16. How do multiple workers coordinate?

- **Simple:** They share the database and use an atomic state transition to
  decide who owns each task.
- **Technical:** Candidate selection is advisory. `UPDATE ... WHERE status =
  'pending'` is the authoritative claim; Redis duplicates cannot make two
  workers both win that status transition.
- **Code:** `process_task` in [app/worker.py](./app/worker.py).
- **Example:** `test_concurrent_workers_only_claim_task_once` blocks one handler,
  starts another worker, and verifies the handler ran once.

### 17. What race condition does atomic claiming prevent?

- **Simple:** It prevents two workers from concurrently executing a task just
  because they both saw it pending.
- **Technical:** The compare-and-update is executed in the database, where
  concurrent writes serialize; only one sees a one-row update.
- **Code:** [app/worker.py](./app/worker.py) and
  [tests/test_worker.py](./tests/test_worker.py).
- **Example:** A second process calls `process_task(task_id)` while the first
  handler is blocked; it records no execution attempt.

### 18. Why do transaction boundaries matter?

- **Simple:** State changes that must agree are saved together.
- **Technical:** A claim, running attempt, and processed counter are committed
  before execution; task terminal state, execution outcome, and DLQ upsert are
  committed together. Redis cannot join the SQL transaction.
- **Code:** [app/worker.py](./app/worker.py) and
  [app/services/task_service.py](./app/services/task_service.py).
- **Example:** If the terminal DLQ transaction fails, rollback prevents a
  task from being marked failed without its corresponding DLQ record.

### 19. What happens if a worker crashes?

- **Simple:** The task remains in progress until another worker considers its
  lease stale, then it is interrupted and retried or dead-lettered.
- **Technical:** Active heartbeats refresh `Task.updated_at`; stale recovery
  conditionally increments retry state, marks running execution attempts
  interrupted, and returns the task to pending or failed.
- **Code:** `_heartbeat_once` and `_recover_stale_tasks` in
  [app/worker.py](./app/worker.py).
- **Example:** If a process is killed mid-handler, a later recovery scan
  records `WorkerLeaseExpired` and requeues if retry budget remains.

### 20. How does graceful shutdown work?

- **Simple:** The worker stops taking new tasks and tries to finish its current
  synchronous handler before exiting.
- **Technical:** SIGINT/SIGTERM set a stop event; the worker leaves its loop,
  stops and joins the heartbeat thread, marks the registry record offline, and
  closes Redis. Container hard-stop deadlines still matter.
- **Code:** `main` and `start_worker` in [app/worker.py](./app/worker.py).
- **Example:** If the container deadline kills a long-running handler, the
  next worker must use stale recovery; no shutdown code can run after SIGKILL.

### 21. How is a stale task distinguished from a long task?

- **Simple:** A healthy active worker renews the task timestamp at each
  heartbeat.
- **Technical:** `updated_at` acts as the task lease. The stale timeout must be
  greater than the heartbeat interval, validated in settings; missing
  heartbeats eventually let recovery proceed.
- **Code:** `_heartbeat_once` in [app/worker.py](./app/worker.py) and
  validation in [app/config.py](./app/config.py).
- **Example:** A task running for longer than five minutes remains fresh if its
  worker continues heartbeating every ten seconds.

### 22. How does cancellation race with execution?

- **Simple:** Cancellation succeeds only while the task is pending.
- **Technical:** The cancel update and worker claim both condition on current
  status. Whichever transition commits first determines the winner; queue
  cleanup is best effort after database cancellation.
- **Code:** `cancel_pending_task` in
  [app/services/task_service.py](./app/services/task_service.py) and
  `process_task` in [app/worker.py](./app/worker.py).
- **Example:** If claim wins first, the API returns `409`; it does not pretend
  to stop an already-running external operation.

## D. Distributed systems

### 23. Is delivery at-most-once, at-least-once, or exactly-once?

- **Simple:** The intended recovery behavior is at-least-once.
- **Technical:** A stale in-progress task can be reset and retried. The
  database claim prevents concurrent claims while its state is valid, but a
  crash after external work and before commit can repeat the work.
- **Code:** [app/worker.py](./app/worker.py) and
  [app/scheduler.py](./app/scheduler.py).
- **Example:** A handler that sent an email and died before writing
  `completed` may send the email again after recovery.

### 24. Why is exactly-once execution difficult?

- **Simple:** The service cannot atomically commit both a database update and
  an arbitrary external side effect.
- **Technical:** The worker can lose its process or network after the side
  effect succeeds but before the task completion transaction commits. A retry
  cannot know whether the external system applied the first request.
- **Code:** The handler/commit boundary is in `process_task` in
  [app/worker.py](./app/worker.py).
- **Example:** A payment handler needs a payment-provider idempotency key or an
  outbox/inbox design; this repository does not implement that integration.

### 25. How does API idempotency work?

- **Simple:** A client supplies a key so retrying the same create request does
  not create a second task.
- **Technical:** The service inserts a unique key/hash/task-ID mapping with a
  dialect-aware conflict-ignore. Same payload returns the original task;
  different payload returns `409`.
- **Code:** `create_task_idempotently` in
  [app/services/task_service.py](./app/services/task_service.py).
- **Example:** Retrying a POST after a client timeout with the same key returns
  the original task ID.

### 26. How are duplicate client requests handled?

- **Simple:** The API uses the idempotency key, not request timing, to identify
  a replay.
- **Technical:** A primary-key conflict serializes concurrent inserts. The
  payload digest is compared after the conflict; a deleted original task
  yields `410`.
- **Code:** [app/api/tasks.py](./app/api/tasks.py) and
  [app/services/task_service.py](./app/services/task_service.py).
- **Example:** Two clients concurrently submit the same key and canonical
  body; only one task row is created.

### 27. What are Redis and PostgreSQL responsible for?

- **Simple:** PostgreSQL owns durable task state; Redis holds queue lists.
- **Technical:** Task state, idempotency, execution attempts, workers, and DLQ
  are SQL rows. Redis is used for prioritized list entries and queue-depth
  observation, while the worker's current selector reads pending tasks from
  SQL.
- **Code:** [app/models.py](./app/models.py),
  [app/queue.py](./app/queue.py), and
  [app/worker.py](./app/worker.py).
- **Example:** Losing Redis loses recent list entries, not the persisted task
  row; reservation expiry and DB polling help recover work.

### 28. How do you handle the database/queue dual-write problem?

- **Simple:** The code uses a database reservation and recovery, not a
  distributed transaction.
- **Technical:** It commits `enqueued_at`, then pushes to Redis; a stale
  reservation can be reconsidered. If enqueue fails, it clears the reservation
  when possible. A lost response after a successful `LPUSH` can still create a
  duplicate list entry.
- **Code:** `enqueue_due_task` in
  [app/scheduler.py](./app/scheduler.py).
- **Example:** If the scheduler dies after the DB reservation but before
  `LPUSH`, a later scheduler pass reclaims it after the configured timeout.

### 29. What is a retry storm and how does this project mitigate it?

- **Simple:** A retry storm is many failing tasks retrying together and
  overwhelming a recovering dependency.
- **Technical:** The code has exponential delay but no random jitter or
  configurable cap; synchronized failures can therefore align.
- **Code:** Failure handling in [app/worker.py](./app/worker.py).
- **Example:** A future improvement is capped exponential backoff with jitter
  and a global retry budget; it is not present today.

### 30. Explain the exponential backoff.

- **Simple:** Later retry attempts wait longer than early ones.
- **Technical:** For next retry count `n`, delay is `2**n` seconds. With
  defaults, retries wait 2, 4, and 8 seconds; `max_retries=3` means at most
  three retries after the original attempt.
- **Code:** `process_task` in [app/worker.py](./app/worker.py).
- **Example:** A transient exception on the first attempt sets retry count 1
  and schedules the next attempt after two seconds.

### 31. What is the DLQ and how does redrive work?

- **Simple:** The DLQ keeps a durable record of tasks that exhausted retries;
  an operator can retry the original task.
- **Technical:** Task failure and DLQ upsert are atomic. Redrive atomically
  resets the task to pending, clears retry/error fields, resolves the existing
  DLQ record, and increments `redrive_count`; queue failure remains recoverable.
- **Code:** [app/worker.py](./app/worker.py),
  [app/services/task_service.py](./app/services/task_service.py), and
  [app/api/dead_letter.py](./app/api/dead_letter.py).
- **Example:** A corrected downstream service can receive a manual redrive
  using `POST /dead-letter-tasks/{task_id}/retry`.

## E. Backend and database

### 32. Why FastAPI?

- **Simple:** It gives the project typed HTTP routes and generated API
  documentation.
- **Technical:** Route functions use dependency injection for SQLAlchemy
  sessions and Pydantic response models for validation/serialization.
- **Code:** [app/main.py](./app/main.py) and
  [app/api/tasks.py](./app/api/tasks.py).
- **Example:** `POST /tasks` declares a `TaskCreate` body and returns a
  validated `TaskRead`.

### 33. What makes an API REST-like here?

- **Simple:** Tasks are resources addressed by URLs and acted on using HTTP
  methods.
- **Technical:** `POST` creates, `GET` reads, `DELETE` removes, and specialized
  `POST` actions cancel or redrive. Status codes communicate outcomes.
- **Code:** [app/api/tasks.py](./app/api/tasks.py) and
  [app/api/dead_letter.py](./app/api/dead_letter.py).
- **Example:** A missing task returns `404`; cancellation of a task that is no
  longer pending returns `409`.

### 34. Why SQLAlchemy?

- **Simple:** It lets the application work with typed models and sessions
  rather than hand-writing every CRUD operation.
- **Technical:** The ORM supplies declarative mappings and transactions; the
  code uses SQLite/PostgreSQL dialect inserts where `ON CONFLICT` behavior is
  needed.
- **Code:** [app/database.py](./app/database.py),
  [app/models.py](./app/models.py), and
  [app/services/task_service.py](./app/services/task_service.py).
- **Example:** The idempotency insert uses the active dialect's insert builder
  but keeps the key conflict behavior in one service.

### 35. What does Pydantic do?

- **Simple:** It validates input and shapes API output.
- **Technical:** `TaskCreate` enforces field lengths, priority/status literals,
  trims names, and requires timezone-aware schedules; response models convert
  SQLAlchemy objects into JSON.
- **Code:** [app/schemas.py](./app/schemas.py).
- **Example:** A naive local timestamp is rejected instead of being silently
  interpreted in an unknown timezone.

### 36. Why keep SQLite and PostgreSQL?

- **Simple:** SQLite makes local development simple; PostgreSQL is the chosen
  multi-container production database.
- **Technical:** Multiple writable containers should not share one SQLite
  file. The configured SQLAlchemy engine uses SQLite timeout settings locally
  and pooled PostgreSQL connections in production.
- **Code:** [app/config.py](./app/config.py) and
  [app/database.py](./app/database.py).
- **Example:** `APP_ENV=production` rejects a SQLite `DATABASE_URL`.
  PostgreSQL runtime behavior remains unverified until tested against a live
  server.

### 37. What is Alembic doing?

- **Simple:** It gives schema changes a version and an explicit upgrade
  command.
- **Technical:** `app.migrate` invokes `command.upgrade(..., "head")`; Compose
  runs one migration service, while development API startup can auto-upgrade.
  The initial revision is intentionally irreversible.
- **Code:** [app/migrate.py](./app/migrate.py),
  [migrations/env.py](./migrations/env.py), and
  [migrations/versions/0001_initial_deployment_schema.py](./migrations/versions/0001_initial_deployment_schema.py).
- **Example:** Re-running upgrade on the isolated legacy SQLite fixture
  preserves task/idempotency data and leaves Alembic at the same revision.

### 38. Which HTTP status codes matter?

- **Simple:** The response distinguishes success, missing records, conflicts,
  and validation errors.
- **Technical:** New POST is `201`; idempotency replay `200`; redrive `202`;
  delete `204`; missing `404`; state/key conflicts `409`; deleted idempotent
  target `410`; Pydantic invalid input `422`.
- **Code:** [app/api/tasks.py](./app/api/tasks.py) and
  [app/api/dead_letter.py](./app/api/dead_letter.py).
- **Example:** The frontend retains `ApiError.status` and shows backend
  details for `404` and `409`.

### 39. What input-validation issue did the audit find?

- **Simple:** The task-create schema still permits callers to provide an
  initial status.
- **Technical:** `TaskCreate.status` is a full `TaskStatus` literal, so a
  caller can create a task already marked `completed` or `cancelled` without
  any worker attempt. This can skew status-based metrics.
- **Code:** [app/schemas.py](./app/schemas.py) and
  [app/api/tasks.py](./app/api/tasks.py).
- **Example:** The UI omits the field and the default is `pending`; changing
  the API to make it server-owned should be an explicit versioned contract
  change, not a hidden alteration.

## F. Testing and production

### 40. How is the backend tested?

- **Simple:** pytest covers API behavior, state transitions, and concurrency
  using isolated SQLite databases and test doubles.
- **Technical:** Tests use temporary file DBs or in-memory `StaticPool`,
  monkeypatch Redis, exercise thread barriers for claim/idempotency races, and
  check migration preservation.
- **Code:** [tests/](./tests/).
- **Example:** The worker race test holds one execution open while a second
  tries to claim; API tests make concurrent requests with the same key.

### 41. What is the difference between unit and integration testing here?

- **Simple:** Unit-like tests isolate a helper; integration tests connect
  multiple repository components in one process or test client.
- **Technical:** A scheduler-to-worker test uses a fake Redis list plus the
  real SQLAlchemy test schema; it verifies the flow but is not a live Redis or
  PostgreSQL integration test.
- **Code:** [tests/test_scheduler.py](./tests/test_scheduler.py) and
  [tests/test_alembic_migrations.py](./tests/test_alembic_migrations.py).
- **Example:** The migration test runs Alembic twice against a temporary
  legacy SQLite schema and verifies preserved rows.

### 42. What did the load runner measure?

- **Simple:** It submits a chosen number of tasks concurrently and reports
  measured HTTP latencies and task/execution data when available.
- **Technical:** Counts are limited to 100/500/1000; requests use unique
  idempotency keys and mixed priorities; task wait/duration/retry metrics come
  from the run's database rows.
- **Code:** [loadtests/run_load.py](./loadtests/run_load.py).
- **Example:** The recorded 100-request run had Redis deliberately unavailable,
  no worker/scheduler, and zero completion polling; it is an API outage-path
  measurement, not task throughput.

### 43. What monitoring is available?

- **Simple:** It reports task states, execution attempts, worker heartbeats,
  Redis depths, and failures.
- **Technical:** Task status rates are based on retained task rows; execution
  duration and success/failure attempt totals come from `task_executions`.
  Monitoring degrades with null queue depths when Redis is unavailable.
- **Code:** [app/services/monitoring_service.py](./app/services/monitoring_service.py)
  and [MONITORING.md](./MONITORING.md).
- **Example:** A retried task counts once in current task state but can
  contribute several execution attempts.

### 44. How does logging avoid leaking exception contents?

- **Simple:** The JSON formatter keeps event context and exception type but
  omits raw traceback messages.
- **Technical:** The formatter serializes selected allow-listed fields and
  traceback frame filenames/line numbers, not `record.exc_text`.
- **Code:** [app/logging_config.py](./app/logging_config.py).
- **Example:** A Redis exception's message containing a password-like value is
  checked not to appear in the monitoring logging test.

### 45. What are the health checks?

- **Simple:** Liveness says the API process responds; readiness also checks
  dependencies.
- **Technical:** `/health` and `/health/live` do not require database/Redis;
  `/health/ready` returns 503 unless both are reachable. Compose has service
  healthchecks for Postgres, Redis, API, and frontend.
- **Code:** [app/api/monitoring.py](./app/api/monitoring.py) and
  [docker-compose.yml](./docker-compose.yml).
- **Example:** Redis outage can make readiness fail even though the API
  process remains alive and can still persist some task requests.

### 46. How is Docker used?

- **Simple:** It packages API, workers, scheduler, database, Redis, and UI as
  separate services.
- **Technical:** Compose uses PostgreSQL/Redis volumes, a one-shot migration
  dependency, non-root app images, and read-only filesystems where practical.
- **Code:** [Dockerfile](./Dockerfile),
  [frontend/Dockerfile](./frontend/Dockerfile), and
  [docker-compose.yml](./docker-compose.yml).
- **Example:** `docker compose up --build --scale worker=3` requests several
  worker replicas; this command was not run in the audit environment.

### 47. What does CI verify, and what are the security limits?

- **Simple:** CI is configured to run tests, builds, dependency checks, and
  container configuration/build steps.
- **Technical:** The workflow targets Python 3.12 and Node 24, uses SQLite in
  tests, audits pinned runtime packages and npm packages, and supplies only
  placeholder credentials for container builds. The project still has no
  authentication, authorization, or rate limit.
- **Code:** [.github/workflows/ci.yml](./.github/workflows/ci.yml),
  [app/config.py](./app/config.py), and [README.md](./README.md).
- **Example:** A green local test suite does not prove a PostgreSQL deployment
  or a public API is secure.

## Difficult follow-up questions

### 1. What if Redis accepts a message but the worker crashes before updating the database?

Redis acceptance occurs after the database enqueue reservation commit. The
worker claim is a separate SQL conditional update, and stale queue entries are
not authority to execute. The task remains pending until a worker claims it;
if Redis loses a recent AOF write, database polling/reservation recovery can
still find it. The trade-off is possible duplicate list entries, not exactly
once.

### 2. What if two workers claim the same task simultaneously?

Both may select the same candidate, but only one `UPDATE ... WHERE status =
pending` changes a row. The loser sees `rowcount != 1` and skips. The guarantee
depends on the database transaction semantics and was tested with concurrent
SQLite worker threads; a live PostgreSQL contention test remains future work.

### 3. What if a payment succeeds and the worker crashes before completion commits?

Recovery can rerun the task and the payment side effect can repeat. The handler
must use the provider's idempotency key or another deduplication protocol. This
repository has API request idempotency, not a general external-effect
transaction.

### 4. How do you prevent duplicate task submissions?

Clients send `Idempotency-Key`. The DB has a unique mapping to the payload
hash/task ID; same payload replays the prior task, different payload is `409`.
Keys are global and never expire, so tenant scoping/retention is a future API
design requirement.

### 5. Why can retries cause duplicate side effects?

The worker cannot know whether a remote side effect occurred if the process
dies before persisting success. At-least-once retries choose recoverability
over suppressing every duplicate. Handler-level idempotency is needed.

### 6. How would you handle millions of tasks?

First measure PostgreSQL query plans, queue wait, task-list endpoints, and
history size. Then add paginated APIs, indexes suited to the priority/due
query, retention/archival, bounded concurrency, and likely partitioning or
specialized queue infrastructure. I would not claim current queries scale to
millions without measurements.

### 7. How would you prevent priority starvation?

Use weighted round-robin, aging, reserved worker capacity, or per-priority
quotas while preserving a way to promote old work. The current SQL ordering is
strict priority, so it can starve lower priorities.

### 8. How would you replace polling with event-driven scheduling?

Use a durable scheduler/index and notifications as wakeups, but retain the
database as authority. A notification can be lost, so listeners need a
periodic reconciliation scan or durable change stream. The current polling
design is simpler and recoverable but adds delay and query load.

### 9. How would you scale workers horizontally?

Scale independent worker processes against PostgreSQL and Redis, budget
per-process SQL/Redis connection pools, and monitor queue age and DB
contention. The conditional claim already coordinates ordinary competitors;
I would validate with real PostgreSQL load and task lease behavior before
increasing replicas.

### 10. How would you secure the API?

Add authentication, authorization, tenant scope, TLS, rate limits, audit
events, and secret management at an application or trusted gateway boundary.
Restrict CORS and network access, but do not claim CORS is authentication.
Those controls are not implemented here.

### 11. What happens if PostgreSQL is unavailable?

API database-dependent routes fail; readiness is 503. Workers cannot persist
claims/completions, and scheduler cannot reserve tasks. Process supervisors
may restart startup failures, but durable recovery requires PostgreSQL to
return. The local audit did not exercise a live PG outage.

### 12. What happens if Redis is unavailable?

Readiness becomes 503 and queue inspection reports degraded/null depths. API
task creation is committed first and logs the enqueue failure; scheduler
retries, and workers also poll the database for pending tasks. This design
reduces Redis as a single point for discovering durable tasks, but it does not
make queue depth meaningful during outage.

### 13. How would you monitor queue latency?

Record enqueue/eligible time, first claim time, completion time, and attempt
number; report queue-wait percentiles separately from execution duration. The
load runner currently estimates queue wait from first `started_at` minus the
later of creation and schedule time; this is a measured per-run metric, not a
production histogram.

### 14. How would you implement tenant isolation?

Introduce an authenticated principal and `tenant_id` on tasks, idempotency
records, DLQ records, and monitoring queries. Add tenant predicates and
possibly compound uniqueness (`tenant_id`, key), then test cross-tenant
authorization. No tenant model exists today.

### 15. What would you redesign for much higher traffic?

I would start from measured bottlenecks. Likely changes include pagination,
history retention, event-driven wakeups with reconciliation, capped jittered
retries, fair scheduling, PostgreSQL integration/load tests, managed Redis
availability, and auth/tenant isolation. I would preserve atomic DB claims and
idempotent handlers instead of promising exactly-once execution.
