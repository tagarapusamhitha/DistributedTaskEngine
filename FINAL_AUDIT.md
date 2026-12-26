# Phase 9 Final Project Audit

## Executive summary

The audit inspected the existing API contracts, persistence/migrations,
scheduler, Redis queue, worker lifecycle and recovery, monitoring, dashboard,
container scaffolding, CI, load runner, tests, and project documentation. Five
targeted correctness/safety issues were fixed without changing endpoint
schemas or adding backend features. The complete backend and frontend test
suites pass, the frontend production bundle builds, dependency audits are
clean, and Compose YAML parses.

This is not a production deployment certification. Docker and a live
PostgreSQL/Redis stack were unavailable, so container images, migrations on
PostgreSQL, and a multi-worker workload were not run. The task handler is a
simulation, and the service has no authentication or authorization.

## What was inspected

- Git worktree, recent commit history, Python/frontend manifests, ignore
  configuration, and environment examples. The worktree was clean at the
  start of the audit; the starting `HEAD` was `8c82dca` (`Prepare distributed
  task engine for production`).
- Root documentation: `README.md`, `MONITORING.md`, `FRONTEND.md`, and project
  configuration/deployment documentation.
- FastAPI startup, configuration, routes, Pydantic schemas, task and DLQ
  services, SQLAlchemy models/database layer, Alembic revisions, Redis
  operations, scheduler, workers, monitoring, and health checks.
- React/Vite API client, monitoring polling, views, tests, production
  Dockerfile, and Nginx configuration.
- Docker Compose, backend Dockerfile, CI workflow, dependency manifests,
  isolated load runner, and existing backend/frontend tests.

See [PROJECT_WALKTHROUGH.md](./PROJECT_WALKTHROUGH.md) for implementation
details and diagrams, and [INTERVIEW_PREP.md](./INTERVIEW_PREP.md) for
repository-specific interview preparation.

## Changes made

### Correctness and reliability fixes

1. **Long-running task lease renewal:** worker heartbeats now refresh the
   active task's lease timestamp. Previously, a healthy handler running longer
   than the stale-task threshold could be mistaken for a dead worker and
   recovered while still executing. Configuration validation now requires the
   stale timeout to exceed the heartbeat interval.
2. **Delete queue cleanup:** task deletion now best-effort removes matching
   Redis list entries. Redis cleanup failure is logged and does not turn a
   committed database deletion into a misleading API failure. Deletion remains
   distinct from cancellation and cannot stop an already running handler.
3. **Load-runner database protection:** the runner now refuses SQLite database
   targets anywhere inside the repository, not only a file named `tasks.db`.
   This protects backup databases from accidental load-test writes.
4. **Honest completion reporting:** when task completion polling is disabled
   or not completed, task outcome/completion metrics are `null` and explicitly
   marked unobserved, rather than represented as zero.
5. **Stale frontend detail responses:** task and DLQ detail views now ignore
   responses for an earlier selection, preventing an out-of-order network
   response from replacing the currently selected record.

Regression tests were added for these behaviors. Existing endpoint contracts
and database files were preserved.

### Documentation delivered

- [PROJECT_WALKTHROUGH.md](./PROJECT_WALKTHROUGH.md): architecture, data flow,
  database/Redis roles, failure windows, deployment structure, and limitations.
- [INTERVIEW_PREP.md](./INTERVIEW_PREP.md): project-specific question/answer
  practice and difficult follow-ups.
- [RESUME_PROJECT.md](./RESUME_PROJECT.md): fact-checked resume bullets and
  30/60/120-second project explanations.
- [README.md](./README.md): updated setup, architecture/audit notes, load-run
  caveat, and links to the supporting documents.

## Verification results

| Check | Result |
| --- | --- |
| Backend test suite | **106 passed**, 1 warning, 6.97 seconds |
| Frontend tests | **13 passed** across 2 test files |
| Frontend production build | **Passed**; Vite 8.4.6 built 1,568 modules |
| Python compilation | **Passed** for `app`, `migrations`, `loadtests`, and `tests` |
| `git diff --check` | **Passed** |
| Backend runtime dependency audit | **Passed**; no known vulnerabilities reported |
| Frontend dependency audit | **Passed**; 0 vulnerabilities reported |
| Compose YAML parse | **Passed**; expected `postgres`, `redis`, `migrate`, `api`, `worker`, `scheduler`, and `frontend` services found |
| Docker Compose validation/image build | **Not run**; Docker executable unavailable |
| Live PostgreSQL migration/runtime validation | **Not run** |
| Full API + Redis + scheduler + worker load test | **Not run**; Redis/Docker unavailable |
| GitHub Actions workflow | Inspected, **not run** in GitHub |

The one backend warning is a dependency deprecation warning from
`starlette.testclient` about its use with `httpx`; it did not fail tests. The
test run used the repository's isolated test setup. No existing task database
was intentionally opened for a load test or deleted.

### Measured isolated smoke run

The latest measurement used an isolated temporary SQLite database outside the
repository, one local API process, 100 submissions, concurrency 10, a
deliberately unreachable Redis port, and completion polling set to zero.
Scheduler and worker processes were not running. The host was Windows; CPU
model and memory were not recorded. Observed results:

- 100 accepted submissions; 0 HTTP errors.
- Throughput: **19.308 submissions/second**.
- Latency: average **482.832 ms**, p50 **455.446 ms**, p95 **661.762 ms**,
  p99 **771.718 ms**.
- Task completion, queue waiting time, execution duration, and worker
  throughput: **unobserved**.

This measures only API submission behavior in the Redis-unavailable path. It
is not a worker throughput benchmark, a Redis recovery test, or evidence of
production performance. Do not compare it as a performance improvement over
another workload.

## Verified architecture and delivery behavior

- SQL task state is authoritative. Redis priority-list entries are queue hints;
  workers select due work from the database, so queue depth can contain stale
  or duplicate IDs and need not equal unique pending-task count.
- Worker claims use a conditional database state transition. This prevents
  two workers from both successfully claiming the same pending row under the
  supported database semantics.
- The scheduler persists/reserves enqueue work and can retry tasks whose Redis
  enqueue failed or whose reservation became stale.
- Retry count describes scheduled retries after an initial attempt. With
  defaults, retry delays are exponential (2, 4, 8 seconds); there is no jitter
  or cap.
- Delivery is **at least once**, not exactly once. A crash after an external
  side effect but before the task completion commit can cause the task to run
  again. Real handlers need idempotent effects or an application-level
  deduplication/outbox design.
- SQLite is suitable for local development/tests; the Compose topology uses
  PostgreSQL rather than a shared SQLite file for multiple services.
- `POST /tasks` persists before enqueue. Idempotency keys are globally scoped,
  have no expiry, and replay the existing task for a matching canonical
  payload.

## Security assessment

### Verified

- No hardcoded production credentials were added.
- Backend runtime dependency audit reported no known vulnerabilities.
- Frontend dependency audit reported zero vulnerabilities.
- The frontend production server/proxy configuration and Compose environment
  wiring were inspected; YAML parses.
- Python errors are mapped to a generic API response by the existing
  application handler. This does not substitute for authorization.

### Limitations / not a penetration test

- There is no authentication, authorization, tenant isolation, or rate
  limiting. Task creation, deletion, cancellation, and DLQ redrive must not be
  exposed publicly without an access-control design.
- Idempotency keys are global, not tenant-scoped. Avoid putting secrets or
  sensitive user data in task names/descriptions/errors. Failure details can
  be returned through monitoring/DLQ data.
- CORS and security headers are not access control. Production exposure still
  requires TLS, network restrictions, credential management, and review of
  allowed origins.
- `TaskCreate.status` accepts a caller-supplied initial state, including
  values other than `pending`. This is an existing contract and was not
  tightened in this compatibility-preserving audit; a versioned API should
  make initial status server-owned to prevent misleading status metrics.
- The load runner's SQLite guard does not establish that a PostgreSQL target
  is disposable. Always validate the target database and use isolated
  infrastructure before running load tests.
- No penetration test, container image scan, secret scanner, or exhaustive
  transitive source audit was run.

## Known limitations and trade-offs

- **Handler is simulated:** `app/worker.py` simulates work; this repository
  does not demonstrate a real external business operation.
- **Cancellation and deletion differ:** cancel is pending-only. Delete removes
  the record and best-effort queue copies but cannot interrupt a running
  handler or reverse its side effects.
- **Priority fairness:** strict high/medium/low ordering can starve lower
  priorities during sustained higher-priority load.
- **Retry policy:** exponential delay has no jitter or configurable maximum,
  so synchronized failures may create retry bursts.
- **List scalability:** task and DLQ list APIs are unpaginated; execution
  history is append-only without a retention policy.
- **Redis availability:** Redis is not configured as a highly available
  cluster. Durable task state and scheduler rescans support recovery, but
  Redis loss can delay dispatch and queue inspection.
- **Database/deployment validation:** PostgreSQL and Docker configuration
  exist, but no live PostgreSQL migration, Docker image build, or Compose
  startup was verified in this environment.
- **Migration baseline:** the initial Alembic baseline is intentionally
  irreversible; back up user data before any production migration.
- **No deployment claim:** Compose and CI scaffolding are not evidence of a
  deployed or production-ready service.

## Recommended next steps

1. Make initial task status server-owned in a versioned API contract.
2. Add authentication/authorization, tenant-scoped idempotency, and an
   explicit sensitive-data policy before any public deployment.
3. Run migration and concurrency tests against a disposable PostgreSQL
   instance; build and start the Compose stack with Docker available.
4. Add list pagination/retention, retry jitter/caps, and fair scheduling if
   workload requirements justify them.
5. Replace the simulated handler with a real idempotent operation and test the
   side-effect/crash recovery boundary.
6. Run a full isolated multi-worker load/failure suite and record the machine,
   dependency versions, workload, and raw results before making performance
   claims.

## Files changed in Phase 9

### Modified

- `README.md`
- `app/api/tasks.py`
- `app/config.py`
- `app/worker.py`
- `frontend/src/App.jsx`
- `frontend/src/App.test.jsx`
- `loadtests/run_load.py`
- `tests/test_api.py`
- `tests/test_config.py`
- `tests/test_load_runner.py`
- `tests/test_worker.py`

### Added

- `FINAL_AUDIT.md`
- `INTERVIEW_PREP.md`
- `PROJECT_WALKTHROUGH.md`
- `RESUME_PROJECT.md`

No commit or push was made.
