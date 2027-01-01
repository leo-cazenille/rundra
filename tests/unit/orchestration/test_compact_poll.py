from __future__ import annotations

from io import BytesIO
from pathlib import Path

import pytest

from rundra.adapters.local import LocalTransport
from rundra.domain.models import RunId, TaskId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.orchestration import journal_delta
from rundra.orchestration.service import _full_compact_journal_text, _journal_facts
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


@pytest.mark.parametrize("worker", ["19_0", "19[0].pbs.example.org"])
@pytest.mark.parametrize("mode", ["inline", "ranges", "full"])
def test_polls_during_shard_index_and_event_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, worker: str, mode: str
) -> None:
    store = SqliteTaskStore(tmp_path)
    store.create(RUN, TaskSpace(1, SeedRange(0, 1)))
    store.initialize_compact_submission(RUN, (worker,), scheduler_job_ids=("19",))
    lane_prefix = f"{worker}_0" if "[" in worker else worker
    lane = tmp_path / f"{lane_prefix}.lane-0.attempt-0.tsv"
    other_lane = tmp_path / f"{lane_prefix}.lane-1.attempt-0.tsv"
    scratch_index = lane.with_suffix(".tsv.1234")
    start = b"RUNDRA_TASK_EVENTS\t2\nSTART\ttask_000000\t0\t10\tnode1\n"
    finish = b"FINISH\ttask_000000\t0\t9\t20\tnode1\n"
    other_finish = b"FINISH\ttask_000001\t0\t0\t20\tnode1\n"
    lane.write_bytes(start)
    other_lane.write_bytes(other_finish)
    scratch_index.write_bytes(b"task_000000\t9\n")
    transport = LocalTransport()
    if mode == "ranges":
        monkeypatch.setattr(journal_delta, "_BLOCK_BYTES", 16)

    def resolve(current, reference, started, code):
        assert reference == worker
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
        if mode == "full":
            spool.write(
                _full_compact_journal_text(transport, str(tmp_path), (worker,)).encode()
            )
            cursors, reset = {}, True
            sizes = (spool.tell(),)
        else:
            delta = journal_delta.read_poll_delta(
                transport, str(tmp_path), (worker,), snapshot.cursors, spool
            )
            assert delta is not None
            cursors, reset = delta
            assert scratch_index.name not in cursors
            sizes = tuple(
                size - (0 if reset else snapshot.cursors.get(name, (0, ""))[0])
                for name, (size, _) in cursors.items()
            )
        spool.seek(0)
        return api.apply(
            snapshot,
            {worker: ("RUNNING", "RUNNING")},
            _journal_facts(
                spool,
                sizes,
                2,
                partial_lanes=frozenset(
                    index
                    for index, (name, (_, digest)) in enumerate(cursors.items())
                    if not digest and journal_delta.is_live_lane_journal(name)
                ),
            ),
            resolve,
            cursors,
            spool,
            reset=reset,
        )

    # A two-column scratch row cannot complete task 0 before its FINISH.
    assert poll().completed == 1
    lane.write_bytes(start + finish[:-2])
    assert poll().completed == 1
    assert [state.exit_code for state in store.all_states(RUN)] == [None, 0]
    lane.write_bytes(start + finish)
    assert poll().completed == 2
    aggregate = "19_0.attempt-0.tsv" if "[" not in worker else f"{worker}.tsv"
    (tmp_path / aggregate).write_bytes(start + finish + other_finish)
    scratch_index.unlink()
    assert poll().completed == 2
    assert [state.exit_code for state in store.all_states(RUN)] == [9, 0]
