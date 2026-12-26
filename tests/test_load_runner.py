import pytest

from app.config import ROOT_DIR
from loadtests.run_load import ensure_isolated_database, percentile


def test_load_runner_refuses_repository_database() -> None:
    with pytest.raises(ValueError, match="developer tasks.db"):
        ensure_isolated_database("sqlite:///tasks.db")


def test_load_runner_accepts_a_separate_sqlite_database(tmp_path) -> None:
    database_path = tmp_path / "load-test.db"

    ensure_isolated_database(f"sqlite:///{database_path.as_posix()}")

    assert database_path != ROOT_DIR / "tasks.db"


def test_load_runner_percentiles_use_nearest_rank() -> None:
    assert percentile([30.0, 10.0, 20.0], 0.50) == 20.0
    assert percentile([], 0.99) is None
