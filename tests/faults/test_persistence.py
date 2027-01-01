"""Durable state before and after interrupted writes, including competing clients."""

from __future__ import annotations

import errno
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest

from rundra.domain.models import RunId, TaskId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.persistence import JsonRunStore, SqliteTaskStore, SubmissionReceiptStore
from rundra.persistence.errors import RunStoreConflictError, RunStoreError
from tests.integration.test_monitoring_incidents import _saved_run


@pytest.mark.parametrize("published", [False, True])
def test_atomic_replace_failure_can_be_reconciled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, published: bool
) -> None:
    before = _saved_run(tmp_path, "RUNNING")
    after = replace(before, native_state="RUNNING")
    rename = os.replace

    def fail(source, destination):
        if published:
            rename(source, destination)
        raise OSError(errno.ENOSPC, "injected storage fault")

    with monkeypatch.context() as fault:
        fault.setattr(os, "replace", fail)
        with pytest.raises(RunStoreError, match="injected storage fault"):
            JsonRunStore(tmp_path).update(after, expected=before)
    fresh = JsonRunStore(tmp_path)
    assert fresh.list() == (after if published else before,)
    fresh.update(after, expected=before)
    assert fresh.list() == (after,)


def test_two_run_writers_cannot_silently_replace_each_other(tmp_path: Path) -> None:
    record = _saved_run(tmp_path, "RUNNING")
    barrier = Barrier(2, timeout=5)

    def writer(label: str) -> str | None:
        store = JsonRunStore(tmp_path)
        before = store.load(record.run.id)
        barrier.wait()
        try:
            store.update(replace(before, native_state=label), expected=before)
        except RunStoreConflictError:
            return None
        return label

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(writer, ("OBSERVATION_A", "OBSERVATION_B"), timeout=15))
    assert results.count(None) == 1
    assert JsonRunStore(tmp_path).load(record.run.id).native_state == next(
        v for v in results if v
    )


def test_unreadable_receipt_is_not_proof_of_non_dispatch(tmp_path: Path) -> None:
    record = _saved_run(tmp_path, "STAGING")
    run_id = record.run.id
    receipts = SubmissionReceiptStore(tmp_path)
    receipts.reserve_child(run_id)
    assert receipts.undispatched(run_id)
    path = receipts.path(run_id)
    path.write_bytes(b'{"format_version":')
    assert not receipts.undispatched(run_id)
    with pytest.raises(RunStoreError, match="Invalid scheduler submission receipt"):
        receipts.load(run_id)
    path.unlink()
    path.symlink_to(tmp_path / "missing")
    assert not receipts.undispatched(run_id)


def test_failed_shard_transaction_never_promotes_partial_coverage(
    tmp_path: Path,
) -> None:
    run = RunId("run_" + "8" * 32)
    store = SqliteTaskStore(tmp_path)
    store.create(run, TaskSpace(1, SeedRange(0, 2)))
    store.initialize_compact_submission(run, ("27_0",), scheduler_job_ids=("27",))
    store.update_batch(
        run,
        tuple(
            replace(state, execution_state=ExecutionState.SUCCEEDED, exit_code=0)
            for state in store.all_states(run)
        ),
    )
    store.set_all_retrieval(run, RetrievalState.PENDING)
    tasks = tuple(TaskId.from_ordinal(index) for index in range(3))
    shards = (("a.tar", {tasks[0]: 0}), ("b.tar", {tasks[1]: 0, tasks[2]: 0}))
    with closing(sqlite3.connect(store.path(run))) as db:
        db.execute("""CREATE TRIGGER quota BEFORE UPDATE OF retrieval_state ON task_state
                    WHEN NEW.ordinal=1 BEGIN SELECT RAISE(ABORT,'quota exhausted'); END;""")
    with pytest.raises(RunStoreError, match="quota exhausted"):
        store.ingest_result_shards(run, shards)
    fresh = SqliteTaskStore(tmp_path)
    assert fresh.counts(run).retrieval[RetrievalState.PENDING] == 3
    assert not fresh.known_result_shards(run, tasks[:1])
    with closing(sqlite3.connect(store.path(run))) as db:
        db.execute("DROP TRIGGER quota")
    with pytest.raises(RunStoreError, match="cover 1 of 3"):
        fresh.ingest_result_shards(run, shards[:1])
    assert fresh.counts(run).retrieval[RetrievalState.PENDING] == 3
    assert fresh.ingest_result_shards(run, shards) == 3
    assert fresh.counts(run).retrieval[RetrievalState.SUCCEEDED] == 3
    assert set(fresh.known_result_shards(run, tasks)) == {"a.tar", "b.tar"}
