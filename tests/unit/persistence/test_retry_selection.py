import sqlite3
from pathlib import Path

import pytest

from rundra.domain.models import RunId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.persistence import RunStoreError, SqliteTaskStore


def test_retry_selects_sparse_failures_and_rejects_incomplete_state(
    tmp_path: Path,
) -> None:
    store = SqliteTaskStore(tmp_path)
    run_id = RunId.new()
    space = TaskSpace(2, SeedRange(10, 12))
    store.create(run_id, space)
    store.initialize_compact_submission(run_id, ("12_0",), scheduler_job_ids=("12",))
    with pytest.raises(RunStoreError, match="nonterminal"):
        store.failed_coordinates(run_id, space)
    with sqlite3.connect(store.path(run_id)) as db:
        db.execute("UPDATE task_state SET execution_state = 'SUCCEEDED'")
        db.execute(
            "UPDATE task_state SET execution_state = 'FAILED' WHERE ordinal IN (1, 4)"
        )
        db.execute(
            "UPDATE task_state SET execution_state = 'CANCELLED' WHERE ordinal = 5"
        )
    assert store.failed_coordinates(run_id, space) == (
        space.coordinate(1),
        space.coordinate(4),
    )
    with pytest.raises(RunStoreError, match="mismatch"):
        store.failed_coordinates(run_id, TaskSpace(2, SeedRange(20, 22)))
    with sqlite3.connect(store.path(run_id)) as db:
        db.execute("DELETE FROM task_state WHERE ordinal = 2")
    with pytest.raises(RunStoreError, match="incomplete"):
        store.failed_coordinates(run_id, space)
