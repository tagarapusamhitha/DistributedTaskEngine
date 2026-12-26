# Monitoring and observability

Phase 6 adds structured application logs, persistent worker heartbeats, task
execution history, and health/monitoring APIs. The existing task table remains
the source of truth for each task's current status. Redis remains the source of
truth for the priority queues; inspection does not consume queue items.

## Architecture

- `task_creation_events` keeps one creation record per task ID, including tasks
  later deleted. On its first migration it is backfilled from tasks still in
  the configured database. Tasks deleted before this migration cannot be
  reconstructed.
- `task_executions` records each claimed execution attempt, its worker, start
  and finish times, duration, outcome, and a safe exception category. A worker
  crash is not inferred from a missing heartbeat: the existing stale-task
  recovery logic records an interrupted attempt when it recovers a stale task.
- `workers` stores the latest registration, status, heartbeat, current task,
  and cumulative processed/completed/failed counters for each worker ID.
  Stale heartbeats are reported as offline at read time; records are retained.
- Retry and DLQ metrics are derived from task retry fields, execution history,
  and the existing DLQ records. Manual redrives increment the existing
  `redrive_count`; no parallel retry/DLQ state is created.
- Monitoring queries use SQL aggregates or bounded lists (500 workers and 50
  recent failures). Redis queue checks use `PING` and `LLEN` only.

## Logging

Application logs are newline-delimited JSON with an ISO-8601 UTC timestamp,
level, logger, event, and allow-listed contextual fields such as `task_id`,
`worker_id`, `priority`, and `error_type`. Exceptions include their type and
stack frame locations, but not exception text or source-code lines, which can
contain sensitive values. Task payloads, credentials, and Redis URLs are not
logged.

Set `LOG_LEVEL` to a standard Python level such as `DEBUG`, `INFO`, `WARNING`,
`ERROR`, or `CRITICAL`. The default is `INFO`; an invalid level prevents
application startup rather than silently selecting a different level.

## Worker heartbeat and offline detection

Workers register before processing and update their heartbeat from a dedicated
background thread, so heartbeat waits do not delay task execution. A graceful
shutdown records the worker as offline. A worker is considered offline when
its last heartbeat is older than `WORKER_OFFLINE_TIMEOUT_SECONDS`, even if its
stored status was active or idle. A stale heartbeat alone does not change task
state or establish that a task failed.

By default, each process gets a host/process/random worker ID. Set `WORKER_ID`
only when a stable identity is desired, and give each concurrently running
worker a distinct value to retain independent records. Existing counters are
preserved when a stable worker ID registers again. Worker counters are
execution-attempt counters: `total_processed_task_count` increments when a
task is claimed, `completed_task_count` increments for successful attempts,
and `failed_task_count` increments for failed attempts (including failures
that are later retried). Interrupted attempts are processed but are neither
completed nor counted as failed executions.

## Metrics and formulas

- `total_created`: number of task creation events. Tasks deleted after
  monitoring migration remain counted.
- `retained_total` and counts by status: current task rows, each counted once
  regardless of retries.
- Successful/failed executions and execution duration: execution attempts,
  not unique tasks. Average and maximum duration include finished successful
  and failed attempts; interrupted and running attempts are excluded.
- `task_success_rate = completed tasks / (completed + failed tasks)`.
- `task_failure_rate = failed tasks / (completed + failed tasks)`.
  Cancelled, pending, and in-progress tasks are excluded. Both rates are
  `0.0` when the denominator is zero. These status-based rates count each
  retained task once.
- `total_retry_attempts`: number of recorded execution attempts marked as a
  retry. `tasks_awaiting_retries` counts pending tasks with `retry_count > 0`.
- `retry_exhaustion_count`: sum of DLQ `failure_count` values, representing
  recorded terminal-failure events. Active/resolved DLQ counts are record
  counts; manual redrive count is the sum of `redrive_count`.
- `most_recent_failure_at` is the latest finished failed/interrupted execution
  or DLQ failure timestamp.
- Queue depths are Redis list lengths. Scheduled pending tasks are a separate
  database count of pending tasks whose scheduled time is still in the future;
  they are not included in Redis queue depths.

Execution history is additive and unbounded. It is indexed and queried with
aggregates, but deployments with very long histories may eventually need a
separately planned retention policy.

## Health and monitoring endpoints

All responses are JSON and validated against Pydantic response models.

### `GET /health`

Basic process response; does not check dependencies.

```json
{"status":"ok","checked_at":"2025-01-01T12:00:00Z"}
```

### `GET /health/live`

Liveness only; returns HTTP 200 while the API process can answer.

```json
{"status":"alive"}
```

### `GET /health/ready`

Checks the configured SQL database and Redis. Returns HTTP 200 only when both are available;
otherwise returns HTTP 503 with each dependency status.

```json
{
  "status":"ready",
  "database_status":"available",
  "redis_status":"available",
  "checked_at":"2025-01-01T12:00:00Z"
}
```

### `GET /monitoring/overview`

Consolidated snapshot. If the database is unavailable, database-derived sections are
`null`; if Redis is unavailable, queue depths are `null` and the response is
degraded rather than raising an API error.

```json
{
  "generated_at":"2025-01-01T12:00:00Z",
  "application_status":"healthy",
  "database_status":"available",
  "redis_status":"available",
  "workers":{"total":1,"active":1,"idle":0,"offline":0},
  "tasks":{
    "total_created":12,"retained_total":12,"pending":2,"in_progress":1,
    "completed":7,"failed":1,"cancelled":1
  },
  "executions":{
    "total_successful_executions":8,"total_failed_executions":3,
    "average_execution_duration_ms":125.5,
    "maximum_execution_duration_ms":410.0,
    "task_success_rate":0.875,"task_failure_rate":0.125
  },
  "retries":{
    "total_retry_attempts":2,"tasks_awaiting_retries":1,
    "retry_exhaustion_count":1,"active_dlq_records":1,
    "resolved_dlq_records":0,"manual_dlq_redrive_count":0,
    "most_recent_failure_at":"2025-01-01T11:58:00Z",
    "common_failure_categories":[{"category":"TimeoutError","count":2}]
  },
  "queues":{
    "status":"healthy","redis_status":"available",
    "database_status":"available",
    "depths":{"high":1,"medium":2,"low":0},
    "total_queued_tasks":3,"scheduled_pending_tasks":2,
    "checked_at":"2025-01-01T12:00:00Z",
    "last_successful_queue_check":"2025-01-01T12:00:00Z",
    "inspection_error":null
  }
}
```

### `GET /monitoring/workers`

Lists up to 500 workers, most recently heartbeating first. `truncated` indicates
that more worker records exist.

```json
{
  "generated_at":"2025-01-01T12:00:00Z",
  "offline_timeout_seconds":30.0,
  "counts":{"total":1,"active":1,"idle":0,"offline":0},
  "workers":[{
    "worker_id":"worker-host-1234-abcd1234","host_name":"worker-host",
    "process_id":1234,"worker_version":"3.12.0","status":"active",
    "started_at":"2025-01-01T11:00:00Z",
    "last_heartbeat_at":"2025-01-01T11:59:59Z",
    "heartbeat_age_seconds":1.0,"current_task_id":"task-id",
    "completed_task_count":7,"failed_task_count":1,
    "total_processed_task_count":10
  }],
  "truncated":false
}
```

### `GET /monitoring/metrics`

Returns the task, execution, and retry/DLQ metrics described above.

```json
{
  "generated_at":"2025-01-01T12:00:00Z",
  "tasks":{
    "total_created":12,"retained_total":12,"pending":2,"in_progress":1,
    "completed":7,"failed":1,"cancelled":1
  },
  "executions":{
    "total_successful_executions":8,"total_failed_executions":3,
    "average_execution_duration_ms":125.5,
    "maximum_execution_duration_ms":410.0,
    "task_success_rate":0.875,"task_failure_rate":0.125
  },
  "retries":{
    "total_retry_attempts":2,"tasks_awaiting_retries":1,
    "retry_exhaustion_count":1,"active_dlq_records":1,
    "resolved_dlq_records":0,"manual_dlq_redrive_count":0,
    "most_recent_failure_at":"2025-01-01T11:58:00Z",
    "common_failure_categories":[{"category":"TimeoutError","count":2}]
  }
}
```

### `GET /monitoring/queues`

Returns Redis queue depths and the separate future-scheduled pending count. On
Redis failure, the endpoint still returns HTTP 200 with `status: "degraded"`,
unavailable status, null depths, and an error category. The last successful
queue check timestamp is process-local and is not retained across API restarts.

```json
{
  "status":"healthy","redis_status":"available",
  "database_status":"available",
  "depths":{"high":1,"medium":2,"low":0},
  "total_queued_tasks":3,"scheduled_pending_tasks":2,
  "checked_at":"2025-01-01T12:00:00Z",
  "last_successful_queue_check":"2025-01-01T12:00:00Z",
  "inspection_error":null
}
```

### `GET /monitoring/failures`

Returns retry/DLQ totals and up to 50 most recent failed or interrupted
execution attempts. Task fields can be `null` if the task was deleted.

```json
{
  "generated_at":"2025-01-01T12:00:00Z",
  "retries":{
    "total_retry_attempts":2,"tasks_awaiting_retries":1,
    "retry_exhaustion_count":1,"active_dlq_records":1,
    "resolved_dlq_records":0,"manual_dlq_redrive_count":0,
    "most_recent_failure_at":"2025-01-01T11:58:00Z",
    "common_failure_categories":[{"category":"TimeoutError","count":2}]
  },
  "recent_failures":[{
    "task_id":"task-id","worker_id":"worker-host-1234-abcd1234",
    "outcome":"failed","execution_at":"2025-01-01T11:58:00Z",
    "duration_ms":100.0,"retry_attempt":true,
    "error_category":"TimeoutError","current_task_status":"failed",
    "priority":"high","retry_count":3,"max_retries":3
  }],
  "truncated":false
}
```

## Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `LOG_LEVEL` | `INFO` | Python logging level. |
| `WORKER_HEARTBEAT_INTERVAL_SECONDS` | `10` | Positive finite interval between worker heartbeat updates. |
| `WORKER_OFFLINE_TIMEOUT_SECONDS` | `30` | Positive finite age after which a worker is reported offline. |
| `WORKER_ID` | Generated per process | Optional stable worker identity; use a distinct value for each concurrent worker. |
| `WORKER_VERSION` | Python runtime version | Optional worker version label. |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection URL. Do not expose it in monitoring output or logs. |
| `REDIS_CONNECT_TIMEOUT_SECONDS` | `5` | Positive finite Redis connection timeout. |
| `REDIS_SOCKET_TIMEOUT_SECONDS` | `15` | Positive finite Redis socket timeout. |
| `SCHEDULER_POLL_INTERVAL_SECONDS` | `1` | Scheduler poll interval. |

The default Redis URL retains the existing Windows setup. For WSL or a remote
Redis instance, set `REDIS_URL` to the reachable host and port for that
environment; never assume that `localhost` refers to the same network namespace.

The central validated settings also include `APP_ENV`, `DATABASE_URL`,
`DATABASE_POOL_SIZE`, `DATABASE_MAX_OVERFLOW`,
`DATABASE_POOL_TIMEOUT_SECONDS`, `DATABASE_POOL_RECYCLE_SECONDS`,
`SQLITE_BUSY_TIMEOUT_MS`, `REDIS_SOCKET_TIMEOUT_SECONDS`,
`REDIS_HEALTH_CHECK_INTERVAL_SECONDS`, `REDIS_MAX_CONNECTIONS`,
`WORKER_STALE_TASK_TIMEOUT_SECONDS`, `WORKER_POLL_INTERVAL_SECONDS`,
`WORKER_SHUTDOWN_GRACE_SECONDS`, `SCHEDULER_BATCH_SIZE`,
`ENQUEUED_TASK_STALE_TIMEOUT_SECONDS`, `API_HOST`, `API_PORT`, `API_WORKERS`,
`CORS_ALLOWED_ORIGINS`, `API_DOCS_ENABLED`, and `AUTO_MIGRATE`. Defaults and
deployment-specific variables are listed in [README.md](./README.md).

SQLite remains the default for local development and tests. Production settings
require PostgreSQL and Redis. The Compose migration service runs Alembic once
before the API, worker, and scheduler services; workers do not initialize or
migrate the database. Back up the database before applying schema changes.

## Limitations

- The last successful queue inspection is in-memory per API process; it resets
  after restart.
- Worker registrations are retained and can grow over time. Offline status is
  computed from the heartbeat age, not by deleting records.
- Database execution history is append-only; no retention/compaction policy is
  introduced in this phase.
- Historical task creations from before the first monitoring migration can
  only be backfilled for task rows that still exist at migration time.
- Health readiness requires both the database and Redis, while `/health` and
  `/health/live` intentionally remain available to report process liveness.
