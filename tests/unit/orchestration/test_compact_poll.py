from __future__ import annotations

from io import BytesIO
from pathlib import Path

import pytest

from rundra.adapters.local import LocalTransport
from rundra.domain.models import RunId, TaskId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.orchestration import journal_delta
from rundra.orchestration.service import _journal_facts
from rundra.persistence import SqliteTaskStore
from rundra.persistence.errors import RunStoreConflictError

RUN = RunId("run_1234567890abcdef1234567890abcdef")


def test_delta_commit_rollback_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = SqliteTaskStore(tmp_path)
    space = TaskSpace(1, SeedRange(0, 2))
    store.create(RUN, space)
    store.initialize_compact_submission(RUN, ("19_0",), scheduler_job_ids=("19",))
    events = []
    lane = tmp_path / "19_0.lane-0.attempt-0.tsv"
    lane.write_bytes(b"RUNDRA_TASK_EVENTS\t2\nSTART\ttask_000000\t0\t10\tn\n")
    transport = LocalTransport()
    observations = {"19_0": ("RUNNING", "RUNNING")}

    def resolve(current, worker, started, code):
        events.append(code)
        if code is not None:
            return (
                ExecutionState.FAILED if code else ExecutionState.SUCCEEDED,
                "DONE",
                code,
            )
        return (
            ExecutionState.RUNNING if started else ExecutionState.QUEUED,
            "ACTIVE",
            None,
        )

    def poll():
        api = SqliteTaskStore(tmp_path).polling(RUN)
        snapshot = api.snapshot()
        spool = BytesIO()
        delta = journal_delta.read_poll_delta(
            transport, str(tmp_path), snapshot.workers, snapshot.cursors, spool
        )
        assert delta is not None
        heads, reset = delta
        size = spool.tell()
        spool.seek(0)
        sample = api.apply(
            snapshot,
            observations,
            _journal_facts(spool, (size,), 3),
            resolve,
            heads,
            spool,
            reset=reset,
        )
        return sample, size

    monkeypatch.setattr(journal_delta, "_BLOCK_BYTES", 16)
    assert poll()[1] == lane.stat().st_size
    stale = store.polling(RUN).snapshot()
    assert len(events) == 3
    assert poll()[1] == 0
    assert len(events) == 3
    appended = b"FINISH\ttask_000000\t0\t0\t20\tn\n"
    with lane.open("ab") as output:
        output.write(appended)
    assert poll() == ((1, 10, 20), len(appended))
    assert events == [None, None, None, 0]
    assert store.journal_cache(RUN) == {lane.name: lane.read_bytes()}
    with pytest.raises(RunStoreConflictError):
        store.polling(RUN).apply(
            stale, observations, (), resolve, {}, BytesIO(), reset=True
        )
    before = store.polling(RUN).snapshot()
    good = lane.read_bytes() + b"FINISH\ttask_000001\t0\t7\t21\tn\n"
    lane.write_bytes(good + b"FINISH\ttask_000000\t0\t1\t20\tn\n")
    with pytest.raises(ValueError, match="conflict"):
        poll()
    assert store.polling(RUN).snapshot() == before
    assert store.counts(RUN).execution[ExecutionState.FAILED] == 0
    lane.write_bytes(good)
    assert poll()[0].completed == 2
    aggregate = tmp_path / "19_0.attempt-0.tsv"
    aggregate.write_bytes(good + b"FINISH\ttask_000002\t0\t0\t23\tn\n")
    assert poll()[0] == (3, 10, 23)
    assert store.journal_cache(RUN) == {aggregate.name: aggregate.read_bytes()}
    assert store.failed_coordinates(RUN, space) == (space.coordinate(1),)
    store.set_all_retrieval(RUN, RetrievalState.PENDING)
    assert store.counts(RUN).retrieval[RetrievalState.PENDING] == 3
    assert not store.known_result_shards(RUN, (TaskId.from_ordinal(2),))
    store.ingest_result_shards(
        RUN,
        (("a.tar", {TaskId.from_ordinal(2): 0}),),
        selected=(TaskId.from_ordinal(2),),
    )
    assert store.known_result_shards(RUN, (TaskId.from_ordinal(2),)) == ("a.tar",)
    assert (
        store.known_result_shards(RUN, (TaskId.from_ordinal(0), TaskId.from_ordinal(2)))
        == ()
    )
    assert store.counts(RUN).retrieval[RetrievalState.SUCCEEDED] == 1


def test_replaced_lane_forces_consistent_multi_file_replay(tmp_path: Path) -> None:
    transport = LocalTransport()
    left, right = (tmp_path / f"3.lane-{n}.tsv" for n in range(2))
    left.write_bytes(b"aaa\n")
    right.write_bytes(b"bbb\n")
    initial = journal_delta.read_poll_delta(
        transport, str(tmp_path), ("3",), {}, BytesIO()
    )
    assert initial is not None
    left.write_bytes(b"ccc\n")
    spool = BytesIO()
    result = journal_delta.read_poll_delta(
        transport, str(tmp_path), ("3",), initial[0], spool
    )
    assert result is not None and result[1]
    assert spool.getvalue() == b"ccc\nbbb\n"
    right.unlink()
    spool = BytesIO()
    result = journal_delta.read_poll_delta(
        transport, str(tmp_path), ("3",), result[0], spool
    )
    assert result is not None and result[1]
    assert spool.getvalue() == b"ccc\n"
