# DistributedTaskEngine

DistributedTaskEngine is a FastAPI task service with persistent task state,
Redis priority queues, independent workers, delayed scheduling, retries, a
dead-letter queue (DLQ), and a React monitoring dashboard. Task state in the
database is authoritative; Redis is a scheduling transport, not the task
record store.

## Architecture

```mermaid
flowchart LR
  Browser -->|same-origin HTTP| Frontend[Nginx + React]
  Frontend --> API[FastAPI API]
  API --> DB[(PostgreSQL in Compose<br/>SQLite for local development)]
  Scheduler --> DB
  Scheduler --> Redis[(Redis priority lists)]
  Worker[Worker processes] --> Redis
  Worker --> DB
  API --> Redis
  Migrator[One-shot Alembic migration] --> DB
```

Services are independently deployable. Compose starts PostgreSQL, Redis, one
migration job, the API, one scheduler, scalable workers, and Nginx serving the
frontend. Monitoring includes both task-level state and execution-attempt
history; these are distinct metrics.

## Technology stack

- **API:** FastAPI, Pydantic request/response models, Uvicorn.
- **Persistence:** SQLAlchemy; SQLite for development/tests and PostgreSQL for
  the Compose production-shaped stack.
- **Queue and scheduler:** Redis lists plus a database-backed task registry and
  scheduler.
- **Migrations:** Alembic.
- **Workers:** independent Python processes with database-conditional task
  claims, retries, heartbeats, and recovery.
- **Dashboard:** React, Vite, and Nginx.
- **Verification:** pytest, Vitest/Testing Library, GitHub Actions, and an
  opt-in Python HTTP load runner.

## Project layout

| Path | Purpose |
| --- | --- |
| `app/` | FastAPI routes, SQLAlchemy models/services, Redis queue, worker, scheduler, settings, and logging. |
| `migrations/` | Versioned Alembic schema migration. |
| `tests/` | Backend tests, including migration, configuration, worker, scheduler, and API cases. |
| `frontend/` | React/Vite dashboard, frontend tests, production Nginx image/configuration. |
| `loadtests/` | Opt-in isolated HTTP load-measurement runner. |
| `docker-compose.yml` | Production-shaped multi-service local deployment. |
| `MONITORING.md` | Monitoring endpoint schemas and metric definitions. |
| `FRONTEND.md` | Frontend architecture and local development. |

## Requirements

- CI is configured to test CPython 3.12 and 3.14 (Docker uses Python 3.14).
  Python 3.13 is not currently included in the CI matrix.
- Node.js 24 and npm for frontend development.
- Redis for local task scheduling.
- PostgreSQL for containerized/multi-replica production-style operation.
- Docker Compose v2 for the container stack.

SQLite remains the default for local development and tests. The production
configuration rejects SQLite: a single SQLite file is not appropriate as a
shared writable database for independently scaled containers. Compose uses a
persistent PostgreSQL volume instead.

## Local development

In PowerShell, from the repository root:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

Start a local Redis service. For a development-only container option:

```powershell
docker run --rm --name dte-redis -p 6379:6379 redis:8-alpine
```

Or use a local Redis installation/WSL and set `REDIS_URL` accordingly. Then
start the API:

```powershell
.\.venv\Scripts\python.exe -m app.server --reload
```

For development, API startup applies the Alembic schema migration by default.
The same migration can be invoked explicitly (also useful when automatic
migration is disabled):

```powershell
.\.venv\Scripts\python.exe -m app.migrate
```

Run workers and scheduler in separate terminals:

```powershell
.\.venv\Scripts\python.exe -m app.worker
.\.venv\Scripts\python.exe -m app.scheduler
```

The local database defaults to `tasks.db` in the repository root. Set
`DATABASE_URL` to use another SQLite file or a PostgreSQL database. Do not
point tests or load tests at a database containing user data.

Install and start the frontend in another terminal:

```powershell
Set-Location .\frontend
npm ci
Copy-Item .env.example .env.local
npm run dev
```

The Vite server proxies existing API route prefixes to `http://localhost:8000`.
See [FRONTEND.md](./FRONTEND.md) for the full frontend settings and workflow.

## Environment configuration

Application configuration is parsed and validated in `app/config.py`. Copy
`.env.example` to `.env`; `.env` and other environment files are ignored by
Git. Use a secret manager or the hosting platform's secret mechanism instead
of a committed file for shared or production deployments. Never commit actual
passwords or tokens.

### Backend and deployment variables

| Variable | Default | Description |
| --- | --- | --- |
| `APP_ENV` | `development` | `development`, `test`, or `production`. Production requires PostgreSQL and Redis URLs and disallows automatic API migration. |
| `LOG_LEVEL` | `INFO` | Standard Python logging level. |
| `DATABASE_URL` | Repository `tasks.db` SQLite file | SQLAlchemy URL. Production must use `postgresql+psycopg://...`. URL-encode special characters in credentials. |
| `DATABASE_POOL_SIZE` | `5` | SQLAlchemy pool size per API process/worker. |
| `DATABASE_MAX_OVERFLOW` | `10` | Maximum overflow connections per process. |
| `DATABASE_POOL_TIMEOUT_SECONDS` | `30` | Wait for a pooled connection before failing. |
| `DATABASE_POOL_RECYCLE_SECONDS` | `1800` | Recycle pooled connections after this many seconds. |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | SQLite lock wait, local SQLite only. |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection URL; use `rediss://` for TLS where supported. |
| `REDIS_CONNECT_TIMEOUT_SECONDS` | `5` | Redis connection timeout. |
| `REDIS_SOCKET_TIMEOUT_SECONDS` | `15` | Redis socket read/write timeout. |
| `REDIS_HEALTH_CHECK_INTERVAL_SECONDS` | `30` | Redis connection health-check interval. |
| `REDIS_MAX_CONNECTIONS` | `100` | Per-process Redis connection-pool limit. |
| `WORKER_HEARTBEAT_INTERVAL_SECONDS` | `10` | Worker heartbeat period. |
| `WORKER_OFFLINE_TIMEOUT_SECONDS` | `30` | Heartbeat age after which monitoring reports a worker offline. |
| `WORKER_STALE_TASK_TIMEOUT_SECONDS` | `300` | Age threshold used to recover work left in progress by a lost worker. |
| `WORKER_POLL_INTERVAL_SECONDS` | `1` | Idle worker polling interval. |
| `WORKER_SHUTDOWN_GRACE_SECONDS` | `30` | Deadline for the heartbeat thread to stop during worker shutdown. |
| `TASK_PROCESSING_DELAY_SECONDS` | `3` | Delay used by the repository's simulated task processor; not a production workload control. |
| `WORKER_ID` | Generated per process | Optional local worker identity. Concurrent workers need distinct IDs; Compose deliberately leaves it unset so scaled replicas remain distinct. |
| `WORKER_VERSION` | Python runtime version | Optional worker version label. |
| `SCHEDULER_POLL_INTERVAL_SECONDS` | `1` | Scheduler polling period. |
| `SCHEDULER_BATCH_SIZE` | `100` | Maximum number of due tasks handled per scheduler pass. |
| `ENQUEUED_TASK_STALE_TIMEOUT_SECONDS` | `60` | Reclaim a database queue reservation if a scheduler dies before Redis enqueue is confirmed. |
| `API_HOST` | `127.0.0.1` | API bind address; Compose sets `0.0.0.0` inside its network. |
| `API_PORT` | `8000` | API listen port. |
| `API_WORKERS` | `2` | Uvicorn processes; each process has its own DB/Redis pools. |
| `CORS_ALLOWED_ORIGINS` | Empty | Comma-separated exact browser origins; same-origin Compose frontend needs none. Wildcard origins are rejected. |
| `API_DOCS_ENABLED` | Enabled outside production | Enables OpenAPI/Swagger documentation routes. Compose disables them. |
| `AUTO_MIGRATE` | Enabled outside production | Apply Alembic migrations during API startup. Must be disabled in production; Compose runs a single migration service. |
| `POSTGRES_USER` | `distributed_task_engine` | Compose PostgreSQL username. |
| `POSTGRES_DB` | `distributed_task_engine` | Compose database name. |
| `POSTGRES_PASSWORD` | No safe default | Required by Compose. Set a long URL-safe secret outside source control. |
| `REDIS_PASSWORD` | No safe default | Required by Compose; inject via ignored `.env` locally and a secret manager in deployment. |
| `API_PORT_PUBLISH` | `8000` | Host port published for FastAPI in Compose. |
| `FRONTEND_PORT` | `8080` | Host port published for the Nginx frontend. |
| `WORKER_REPLICAS` | `2` | Worker replica count for Compose. |
| `VITE_API_BASE_URL` | Empty | Optional frontend API origin; leave empty for same-origin Nginx proxying. |

Frontend-only `VITE_DEV_PROXY_TARGET` and
`VITE_MONITORING_POLL_INTERVAL_MS` are documented in
[FRONTEND.md](./FRONTEND.md). Vite `VITE_` values are public build-time
configuration and must never contain secrets.

## Docker Compose

Copy the example, replace both placeholder passwords with unique URL-safe
secrets, and start the stack:

```powershell
Copy-Item .env.example .env
# Edit .env and replace POSTGRES_PASSWORD and REDIS_PASSWORD before startup.
docker compose up --build
```

Open the frontend at `http://localhost:8080`; the API is also available at
`http://localhost:8000`. Scale workers with:

```powershell
docker compose up --build --scale worker=4
```

`WORKER_REPLICAS` configures the Compose service replica count where supported;
`--scale worker=N` is the explicit Compose CLI override. PostgreSQL and Redis
are not published to host ports. Compose uses named volumes `postgres_data`
and `redis_data`; the API and worker containers do not share a SQLite file.
The images run as non-root users, use read-only root filesystems where
practical, and receive credentials only at runtime. Use a secrets manager,
network controls, TLS termination, and backups for an actual deployment.

Apply schema upgrades separately in an existing deployment:

```powershell
docker compose run --rm migrate
```

The migration job is also a dependency of the API, workers, and scheduler on a
fresh `docker compose up`. It is not run independently by each worker.

## Database migrations, backup, and restore

Alembic revisions live in `migrations/`; the initial revision upgrades the
existing schema additively and includes compatibility handling for older
SQLite task tables. It preserves rows and does not drop `tasks.db`. Take a
backup before changing schema or switching database engines. Migrations are
not an automated SQLite-to-PostgreSQL data transfer.

For a Compose PostgreSQL backup, write a plain SQL dump inside the container
and copy it out (this avoids PowerShell text-redirection encoding issues):

```powershell
$postgresContainer = docker compose ps -q postgres
docker compose exec -T postgres pg_dump -U distributed_task_engine -d distributed_task_engine --file=/tmp/dte-backup.sql
docker cp "${postgresContainer}:/tmp/dte-backup.sql" .\distributed_task_engine-backup.sql
```

Restore into a separately verified target database (never overwrite a
production volume without a reviewed recovery procedure):

```powershell
$postgresContainer = docker compose ps -q postgres
docker cp .\distributed_task_engine-backup.sql "${postgresContainer}:/tmp/dte-restore.sql"
docker compose exec -T postgres psql -U distributed_task_engine -d distributed_task_engine -f /tmp/dte-restore.sql
```

The PostgreSQL commands above use the example database/user names; set them to
the values configured in `.env`. Store backups outside the repository and
verify restoration periodically. For local SQLite, stop all application
processes and make a byte-for-byte copy of `tasks.db` before migrations; retain
the original until the upgraded copy has been validated.

## API, monitoring, and security

Local development exposes FastAPI's OpenAPI UI at `/docs` and schema at
`/openapi.json`. Production Compose disables those docs by default. Existing
task, dead-letter, health, and monitoring routes are unchanged. Monitoring
schemas, sample responses, endpoint semantics, and metric definitions are in
[MONITORING.md](./MONITORING.md).

Primary routes:

| Route | Behavior |
| --- | --- |
| `POST /tasks` | Validate and persist a task; optional `Idempotency-Key` header and timezone-aware `scheduled_at`. |
| `GET /tasks`, `GET /tasks/{task_id}` | List all tasks or read one task. The list is currently unpaginated. |
| `POST /tasks/{task_id}/cancel` | Atomically cancel a pending task; returns `409` if it is no longer pending. |
| `DELETE /tasks/{task_id}` | Delete the task row. This is not a cancellation mechanism for in-progress work. |
| `GET /dead-letter-tasks`, `GET /dead-letter-tasks/{task_id}` | List or inspect persistent DLQ records. |
| `POST /dead-letter-tasks/{task_id}/retry` | Redrive the same task ID; `202` on acceptance and `404`/`409` on unavailable states. |
| `GET /health`, `/health/live`, `/health/ready` | Process health, liveness, and dependency readiness. Readiness requires the database and Redis. |
| `GET /monitoring/overview`, `/metrics`, `/workers`, `/queues`, `/failures` | Current monitoring snapshots; see the endpoint schemas in `MONITORING.md`. |

`TaskCreate` currently includes a status field with the task-status enum. Omit
it for normal submissions so the task starts `pending`; accepting other
initial statuses can create terminal-looking rows without a worker execution.
This compatibility behavior is documented as an audit finding rather than
silently changing the established request contract.

There is **no authentication or authorization** in this project. Do not expose
the API to an untrusted network as-is. Put it behind an authenticated gateway
or implement an application auth design before public deployment. CORS is not
authentication. Rate limiting is also not built in; apply it at a trusted
gateway if needed. Logs avoid task payloads, credentials, and raw exception
messages. The frontend and API set baseline security headers; TLS and
deployment-specific host/network policy remain the operator's responsibility.

## Delivery and failure behavior

The database is the authoritative task state. Redis lists carry scheduling
notifications. Enqueue reservations expire after
`ENQUEUED_TASK_STALE_TIMEOUT_SECONDS`, allowing the scheduler to re-enqueue
work if it stopped after marking a task enqueued but before the Redis write
completed. A database conditional claim prevents two workers from
simultaneously claiming the same current task state.

Delivery is **at least once**, not exactly once. A worker can complete an
external side effect and crash before committing completion; stale-task
recovery may then execute the task again. Handlers that call external systems
must use their own idempotency strategy. Redis persistence uses AOF with
`appendfsync everysec`, which can lose a very recent Redis write after an
abrupt host failure; database-backed reservation recovery can restore pending
work, but does not remove duplicate-execution windows. Graceful SIGINT/SIGTERM
stops new claims and lets current synchronous processing finish before worker
shutdown when the container stop deadline permits. The worker then stops
heartbeats and marks itself offline. If the deadline expires while a task is
still running, forced termination relies on stale-task recovery.

## Tests and checks

From the repository root:

```powershell
.\.venv\Scripts\python.exe -m pytest
.\.venv\Scripts\python.exe -m compileall -q app migrations loadtests tests
git diff --check
```

Frontend checks (from `frontend/`):

```powershell
npm ci
npm test
npm run build
npm audit --audit-level=moderate
```

The GitHub Actions workflow runs backend tests/compilation/audit, frontend
tests/build/audit, and Compose validation/image builds.

## Isolated load test

The load runner accepts only 100, 500, or 1,000 task submissions and refuses
the repository `tasks.db`. It needs an isolated database, API, scheduler, and
worker. Its HTTP request measurements are real; queue waiting and execution
measurements are read from task/execution rows for that run. It reports no
fabricated benchmark baseline.

Example after starting an isolated local stack on a separate database and
Redis instance:

```powershell
.\.venv\Scripts\python.exe -m loadtests.run_load `
  --base-url http://localhost:8000 `
  --database-url sqlite:///C:/temp/dte-loadtest.db `
  --count 100 `
  --concurrency 10 `
  --confirm-isolated
```

The load runner creates tasks and can create scheduled or intentionally
failing tasks with `--delay-every` and `--retry-every`. Use those options only
against disposable isolated infrastructure. Do not run it against a
developer, shared, or production database. The result includes request
throughput, average/p50/p95/p99 latency, HTTP error rate, terminal task
completion, execution duration, queue wait, and retries when the endpoint and
database are available. Record CPU, memory, OS, Python/Redis/database versions,
worker count, workload options, and the raw result alongside any published
benchmark. No benchmark result is claimed until actually measured.

### Measured API outage-path smoke run

On 2026-12-26, the isolated runner submitted 100 tasks with concurrency 10 to
a single local API process using a temporary SQLite database while its Redis
URL pointed at an unused local port. The host was Windows 11 Home Single
Language (build 26300), AMD Ryzen 7 7445HS (6 cores / 12 logical processors),
16 GiB RAM, and Python 3.14.6. No scheduler or worker was running, and the
completion polling window was explicitly set to zero.

Observed HTTP results from the latest run: 100 accepted, 0 request errors,
19.308 submissions/s, average latency 482.832 ms, p50 455.446 ms, p95
661.762 ms, p99 771.718 ms. There were no execution attempts or queue-wait
measurements, and no completion poll was performed. Completion metrics are
therefore unobserved, not zero. This verifies request behavior under Redis
unavailability only; it is **not** an execution-throughput or completion
benchmark. Docker and a local Redis server were not available to run a full
worker/scheduler workload on this machine.

## Project and interview documents

- [PROJECT_WALKTHROUGH.md](./PROJECT_WALKTHROUGH.md) explains the architecture,
  request paths, worker coordination, recovery, deployment, and limitations.
- [INTERVIEW_PREP.md](./INTERVIEW_PREP.md) contains project-specific interview
  questions and difficult follow-ups with references to the implementation.
- [RESUME_PROJECT.md](./RESUME_PROJECT.md) provides feature-accurate resume and
  interview descriptions.
- [FINAL_AUDIT.md](./FINAL_AUDIT.md) records verification status, findings,
  trade-offs, and recommended next steps.

## Known limitations

- Authentication, authorization, and application-level rate limiting are not
  implemented.
- Delivery is at least once; tasks with external side effects need
  idempotency-aware handlers.
- PostgreSQL live migration and failover validation require an actual
  PostgreSQL service; unit tests use isolated SQLite.
- Redis is persisted with AOF but is not a Redis HA cluster or managed
  failover deployment.
- Execution history is append-only and has no retention policy.
- Docker deployment validation depends on Docker Compose availability.
- This repository's task processor is a demonstration/simulation. It is not
  evidence of application-specific throughput or business-task behavior.
