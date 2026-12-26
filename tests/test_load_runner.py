import pytest

from app.config import ROOT_DIR
from loadtests.run_load import (
    ensure_isolated_database,
    percentile,
    summarize_completion,
)


def test_load_runner_refuses_repository_database() -> None:
    with pytest.raises(ValueError, match="inside the repository"):
        ensure_isolated_database("sqlite:///tasks.db")

    with pytest.raises(ValueError, match="inside the repository"):
        ensure_isolated_database("sqlite:///tasks_backup_before_phase4.db")


def test_load_runner_accepts_a_separate_sqlite_database(tmp_path) -> None:
    database_path = tmp_path / "load-test.db"

    ensure_isolated_database(f"sqlite:///{database_path.as_posix()}")

    assert database_path != ROOT_DIR / "tasks.db"


def test_load_runner_percentiles_use_nearest_rank() -> None:
    assert percentile([30.0, 10.0, 20.0], 0.50) == 20.0
    assert percentile([], 0.99) is None


def test_load_runner_does_not_report_unobserved_tasks_as_incomplete() -> None:
    metrics = summarize_completion(["task-1"], {}, observed=False)

    assert metrics["completion_observed"] is False
    assert metrics["completion_rate"] is None
    assert metrics["timed_out_or_missing"] is None


def test_load_runner_reports_polled_pending_tasks_as_not_terminal() -> None:
    metrics = summarize_completion(
        ["task-1"],
        {"task-1": "pending"},
        observed=True,
    )

    assert metrics["completion_observed"] is True
    assert metrics["completion_rate"] == 0.0
    assert metrics["timed_out_or_missing"] == 1
