import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import statistics
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin
from urllib.request import Request, urlopen
from uuid import uuid4

from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import make_url

from app.config import ROOT_DIR


def percentile(values: list[float], quantile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(quantile * len(ordered)) - 1)
    return round(ordered[index], 3)


def stats(values: list[float]) -> dict[str, float | None]:
    return {
        "average": round(statistics.fmean(values), 3) if values else None,
        "p50": percentile(values, 0.50),
        "p95": percentile(values, 0.95),
        "p99": percentile(values, 0.99),
    }


def request_json(
    base_url: str,
    path: str,
    *,
    payload: dict[str, object] | None = None,
    idempotency_key: str | None = None,
    timeout: float,
) -> tuple[int, object, float]:
    headers = {"Accept": "application/json"}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode("utf-8")
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key
    request_url = urljoin(base_url.rstrip("/") + "/", path.lstrip("/"))
    request = Request(request_url, body, headers)
    started = time.perf_counter()
    try:
        with urlopen(request, timeout=timeout) as response:
            response_body = response.read()
            status_code = response.status
    except HTTPError as exc:
        response_body = exc.read()
        status_code = exc.code
    except (TimeoutError, URLError, OSError) as exc:
        return 0, str(exc), (time.perf_counter() - started) * 1000
    duration_ms = (time.perf_counter() - started) * 1000
    try:
        parsed_body = json.loads(response_body) if response_body else None
    except json.JSONDecodeError:
        parsed_body = response_body.decode("utf-8", errors="replace")
    return status_code, parsed_body, duration_ms


def as_utc(value: object) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def ensure_isolated_database(database_url: str) -> None:
    url = make_url(database_url)
    if url.get_backend_name() == "sqlite" and url.database not in (
        None,
        "",
        ":memory:",
    ):
        database_path = Path(url.database)
        if not database_path.is_absolute():
            database_path = ROOT_DIR / database_path
        resolved_database_path = database_path.resolve()
        if (
            resolved_database_path == ROOT_DIR
            or ROOT_DIR in resolved_database_path.parents
        ):
            raise ValueError(
                "Refusing to benchmark SQLite files inside the repository; "
                "use an isolated database outside it"
            )


def collect_execution_metrics(
    database_url: str,
    task_ids: list[str],
) -> dict[str, object]:
    if not task_ids:
        return {
            "queue_wait_seconds": stats([]),
            "execution_duration_ms": stats([]),
            "execution_attempts": 0,
            "attempt_retry_rate": None,
            "task_retry_rate": None,
        }

    engine = create_engine(database_url, pool_pre_ping=True)
    task_query = text(
        "SELECT task_id, created_at, scheduled_at, retry_count "
        "FROM tasks WHERE task_id IN :task_ids"
    ).bindparams(bindparam("task_ids", expanding=True))
    execution_query = text(
        "SELECT task_id, started_at, duration_ms, retry_attempt "
        "FROM task_executions WHERE task_id IN :task_ids "
        "ORDER BY task_id, started_at"
    ).bindparams(bindparam("task_ids", expanding=True))

    try:
        with engine.connect() as connection:
            task_rows = connection.execute(
                task_query,
                {"task_ids": task_ids},
            ).mappings().all()
            execution_rows = connection.execute(
                execution_query,
                {"task_ids": task_ids},
            ).mappings().all()
    finally:
        engine.dispose()

    tasks_by_id = {row["task_id"]: row for row in task_rows}
    starts_by_id: dict[str, datetime] = {}
    wait_times = []
    for row in execution_rows:
        task_id = row["task_id"]
        started_at = as_utc(row["started_at"])
        if started_at is not None:
            starts_by_id.setdefault(task_id, started_at)
    for task_id, first_started_at in starts_by_id.items():
        task = tasks_by_id.get(task_id)
        if task is None:
            continue
        created_at = as_utc(task["created_at"])
        scheduled_at = as_utc(task["scheduled_at"])
        eligible_times = [
            value
            for value in (created_at, scheduled_at)
            if value is not None
        ]
        eligible_at = max(eligible_times) if eligible_times else None
        if eligible_at is not None:
            wait_times.append(max((first_started_at - eligible_at).total_seconds(), 0))

    durations = [
        float(row["duration_ms"])
        for row in execution_rows
        if row["duration_ms"] is not None
    ]
    retry_attempts = sum(bool(row["retry_attempt"]) for row in execution_rows)
    retried_tasks = sum(int(row["retry_count"] or 0) > 0 for row in task_rows)
    return {
        "queue_wait_seconds": stats(wait_times),
        "execution_duration_ms": stats(durations),
        "execution_attempts": len(execution_rows),
        "attempt_retry_rate": (
            round(retry_attempts / len(execution_rows), 4)
            if execution_rows
            else None
        ),
        "task_retry_rate": (
            round(retried_tasks / len(task_rows), 4) if task_rows else None
        ),
    }


def summarize_completion(
    task_ids: list[str],
    task_statuses: dict[str, str],
    *,
    observed: bool,
) -> dict[str, int | float | None | bool]:
    if not observed:
        return {
            "completion_observed": False,
            "completed": None,
            "failed": None,
            "terminal": None,
            "completion_rate": None,
            "successful_task_rate": None,
            "timed_out_or_missing": None,
        }

    completed = sum(status == "completed" for status in task_statuses.values())
    failed = sum(status == "failed" for status in task_statuses.values())
    terminal = completed + failed
    return {
        "completion_observed": True,
        "completed": completed,
        "failed": failed,
        "terminal": terminal,
        "completion_rate": round(terminal / len(task_ids), 4) if task_ids else None,
        "successful_task_rate": (
            round(completed / len(task_ids), 4) if task_ids else None
        ),
        "timed_out_or_missing": max(len(task_ids) - terminal, 0),
    }


def run(args: argparse.Namespace) -> dict[str, object]:
    ensure_isolated_database(args.database_url)
    run_id = uuid4().hex[:12]
    request_latencies: list[float] = []
    task_ids: list[str] = []
    request_errors = 0
    submission_started = time.perf_counter()

    def submit(index: int) -> tuple[bool, str | None, float]:
        is_retry_case = args.retry_every and (index + 1) % args.retry_every == 0
        name = "FAIL_TEST" if is_retry_case else f"load-{run_id}-{index}"
        payload: dict[str, object] = {
            "name": name,
            "priority": ("high", "medium", "low")[index % 3],
        }
        if args.delay_every and (index + 1) % args.delay_every == 0:
            scheduled_at = datetime.now(timezone.utc) + timedelta(
                seconds=args.delay_seconds
            )
            payload["scheduled_at"] = scheduled_at.isoformat()
        status_code, response_body, duration_ms = request_json(
            args.base_url,
            "/tasks",
            payload=payload,
            idempotency_key=f"load-{run_id}-{index}",
            timeout=args.request_timeout,
        )
        successful = status_code in (200, 201) and isinstance(response_body, dict)
        task_id = response_body.get("task_id") if successful else None
        return successful, task_id if isinstance(task_id, str) else None, duration_ms

    with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        futures = [
            executor.submit(submit, index)
            for index in range(args.count)
        ]
        for future in as_completed(futures):
            successful, task_id, latency = future.result()
            request_latencies.append(latency)
            if successful and task_id:
                task_ids.append(task_id)
            else:
                request_errors += 1

    submit_duration = time.perf_counter() - submission_started
    task_statuses: dict[str, str] = {}
    completion_observed = False
    deadline = time.monotonic() + args.completion_timeout
    while task_ids and time.monotonic() < deadline:
        status_code, task_list, _ = request_json(
            args.base_url,
            "/tasks",
            timeout=args.request_timeout,
        )
        if status_code == 200 and isinstance(task_list, list):
            completion_observed = True
            submitted = set(task_ids)
            task_statuses = {
                task["task_id"]: task["status"]
                for task in task_list
                if isinstance(task, dict)
                and task.get("task_id") in submitted
                and isinstance(task.get("status"), str)
            }
        terminal_count = sum(
            status in {"completed", "failed"} for status in task_statuses.values()
        )
        if terminal_count == len(task_ids):
            break
        time.sleep(args.poll_interval)

    task_measurements = collect_execution_metrics(args.database_url, task_ids)
    return {
        "workload": {
            "submitted": args.count,
            "accepted": len(task_ids),
            "concurrency": args.concurrency,
            "retry_every": args.retry_every,
            "delay_every": args.delay_every,
            "completion_timeout_seconds": args.completion_timeout,
        },
        "requests": {
            "throughput_per_second": round(args.count / submit_duration, 3)
            if submit_duration
            else None,
            "submission_duration_seconds": round(submit_duration, 3),
            "latency_ms": stats(request_latencies),
            "error_count": request_errors,
            "error_rate": round(request_errors / args.count, 4),
        },
        "tasks": {
            **summarize_completion(
                task_ids,
                task_statuses,
                observed=completion_observed,
            ),
        },
        **task_measurements,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Submit a measured load workload to an isolated DTE deployment."
    )
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--count", type=int, choices=(100, 500, 1000), default=100)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--request-timeout", type=float, default=10.0)
    parser.add_argument("--completion-timeout", type=float, default=120.0)
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--retry-every", type=int, default=0)
    parser.add_argument("--delay-every", type=int, default=0)
    parser.add_argument("--delay-seconds", type=float, default=10.0)
    parser.add_argument(
        "--confirm-isolated",
        action="store_true",
        help="Required acknowledgement: this script creates tasks in the target.",
    )
    args = parser.parse_args()
    if not args.confirm_isolated:
        parser.error(
            "Pass --confirm-isolated only after verifying the target is isolated"
        )
    if args.concurrency <= 0 or args.request_timeout <= 0 or args.poll_interval <= 0:
        parser.error("Concurrency and timeout values must be positive")
    if args.completion_timeout < 0 or args.delay_seconds < 0:
        parser.error("Completion and scheduled delay values cannot be negative")
    if args.retry_every < 0 or args.delay_every < 0:
        parser.error("Retry and delay intervals cannot be negative")
    return args


if __name__ == "__main__":
    print(json.dumps(run(parse_args()), indent=2))
