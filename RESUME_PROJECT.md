# Resume Project Description

## Project title

**DistributedTaskEngine — Redis-Backed Distributed Task Processing Service**

## Resume bullets

- Built a FastAPI and SQLAlchemy task-processing service with persistent task
  state, priority scheduling, timezone-aware delayed execution, and independent
  workers coordinated by conditional database claims.
- Implemented request idempotency, bounded exponential retries, stale-worker
  recovery, persistent dead-letter records, and operator redrive while
  documenting at-least-once delivery and external-side-effect failure windows.
- Developed a React/Vite monitoring dashboard for task state, execution
  attempts, workers, Redis queue depths, and failure history; added tests,
  Alembic migration scaffolding, Docker Compose services, and CI configuration.

## Longer application description

DistributedTaskEngine is an academic distributed-systems project that accepts
task requests through FastAPI, persists task and execution state with
SQLAlchemy, schedules work using Redis priority lists and a database-backed
scheduler, and executes tasks in independent worker processes. It includes
idempotency keys, delayed tasks, conditional task claims, exponential retries,
stale-worker recovery, a persistent dead-letter queue, and monitoring APIs.
A React/Vite dashboard presents operational state and supports task and DLQ
actions. The repository also contains SQLite development support, PostgreSQL
production-oriented configuration, Alembic scaffolding, Docker Compose
configuration, tests, and a GitHub Actions workflow. The task handler is
currently a simulation; the Docker/PostgreSQL stack has not been runtime
verified in this environment.

## 30-second interview explanation

“I built DistributedTaskEngine to understand the reliability problems around
background work. FastAPI validates and persists tasks; a scheduler handles due
times and Redis priority lists; independent workers claim tasks with a
conditional database update so two workers do not normally execute the same
claim at once. I added idempotent task creation, retry and dead-letter flows,
worker heartbeats, and a React operations dashboard. It is at-least-once, not
exactly-once, and the task handler is still a simulation.”

## 60-second interview explanation

“The project separates API, scheduler, and worker processes. SQLAlchemy stores
the durable task state, idempotency mapping, task-creation history, worker
records, execution attempts, and dead-letter records. Redis stores priority
list entries, but the worker's actual selection comes from a database query
and an atomic `pending`-to-`in_progress` update. Scheduled work is persisted
until due, retries use exponential delays, and exhausted tasks are recorded in
the DLQ. Manual redrive resets the original task ID and marks the existing DLQ
record resolved. The dashboard reads monitoring endpoints and keeps task
status counts distinct from execution-attempt counts. A crash after an
external side effect but before the completion commit can cause the work to
run again, so I would require idempotent handlers. PostgreSQL and Docker
configuration are present, but I have not claimed a successful live
deployment.”

## Two-minute technical explanation

“A client submits a Pydantic-validated task to FastAPI. The service commits the
task and creation event first. If the client supplies an idempotency key, a
unique database mapping stores the key, SHA-256 hash of canonicalized
validated payload, and task ID. A replay with the same payload gets the
original task; a mismatch gets a conflict. For a due task, the scheduler
helper commits an `enqueued_at` reservation and then pushes the ID to the
appropriate Redis list. If the Redis call fails, the reservation is cleared
when possible and the durable task can be retried by a later scheduler pass.

“Workers are independent processes. A worker blocks briefly on Redis, then
queries the database for the highest-priority due pending task. It claims the
task with one conditional update; only one competing worker can change that
row from pending to in progress. The worker commits a running execution record
and worker counters before invoking the handler. On failure it records the
attempt, applies exponential delay, and returns the task to pending or commits
a failed task and DLQ record together. A heartbeat refreshes worker liveness
and the active task lease. If the worker disappears and that lease expires,
another process records the attempt as interrupted and retries or dead-letters
the task.

“This improves recovery, but it does not produce exactly-once side effects:
the external action and SQL completion cannot be committed atomically. I would
make handlers idempotent and use an external idempotency token or outbox
pattern. SQLite is the local/test choice; production configuration requires
PostgreSQL rather than a shared SQLite file. The repository includes Alembic,
Compose, a dashboard, tests, and CI configuration, but live PostgreSQL/Docker
runtime validation remains to be done. The current task handler is a
simulation, and the API still needs authentication and authorization before
public exposure.”
