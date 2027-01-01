"""Replayable journal faults. The oracle is the payload's original exit-code map."""

from __future__ import annotations

import hashlib
import os
import random
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from threading import Barrier

import pytest

from rundra.domain.models import RunId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.domain.states import ExecutionState
from rundra.orchestration.service import _bundle_task_outcome, _journal_facts
from rundra.persistence import SqliteTaskStore
from rundra.persistence.errors import RunStoreConflictError, RunStoreError
from rundra.ports import SchedulerObservation, SchedulerReference

RUN = RunId("run_" + "d" * 32)
WORKER = SchedulerObservation(
    SchedulerReference("27_0"), ExecutionState.RUNNING, "RUNNING"
)
LANE = "27_0.lane-0.attempt-0.tsv"
HEADER = b"RUNDRA_TASK_EVENTS\t2\n"
TOTAL = 12


def _initialize(root: Path) -> None:
    store = SqliteTaskStore(root)
    store.create(RUN, TaskSpace(1, SeedRange(0, TOTAL - 1)))
    store.initialize_compact_submission(RUN, ("27_0",), scheduler_job_ids=("27",))


def _event(index: int, code: int | None) -> bytes:
    task = f"task_{index:06d}"
    if code is None:
        return f"START\t{task}\t0\t{index + 1}\tn\n".encode()
    return f"FINISH\t{task}\t0\t{code}\t{index + 20}\tn\n".encode()


def _poll(
    root: Path,
    journal: bytes,
    *,
    reset: bool = False,
    barrier: Barrier | None = None,
    truncate: bool = False,
) -> None:
    api = SqliteTaskStore(root).polling(RUN)
    snapshot = api.snapshot()
    if barrier is not None:
        barrier.wait()
    name = "27_0.attempt-0.tsv" if reset else LANE
    offset = 0 if reset else snapshot.cursors.get(name, (0, ""))[0]
    suffix = journal[offset:]
    spool = BytesIO(suffix[:-1] if truncate else suffix)

    def resolve(current, worker, started, code):
        assert worker == "27_0"
        return _bundle_task_outcome(
            current, WORKER, started=started, code=code, compact=True
        )

    api.apply(
        snapshot,
        {"27_0": ("RUNNING", "RUNNING")},
        _journal_facts(spool, (len(suffix),), TOTAL),
        resolve,
        {name: (len(journal), hashlib.sha256(journal).hexdigest())},
        spool,
        reset=reset,
    )


@pytest.mark.parametrize(
    "seed", range(max(1, min(256, int(os.environ.get("RUNDRA_FAULT_SEEDS", "4")))))
)
def test_reordered_repeated_and_interrupted_observations(
    tmp_path: Path, seed: int
) -> None:
    _initialize(tmp_path)
    rng = random.Random(seed)
    codes = [rng.choice([0, 0, 9, 125]) for _ in range(TOTAL)]
    events = [(index, code) for index in range(TOTAL) for code in (None, codes[index])]
    rng.shuffle(events)
    # Exact replay is legal, even if a delayed START arrives after FINISH.
    events.extend(rng.choices(events, k=8))
    started = set()
    finished = {}
    journal = HEADER
    for pos in range(0, len(events), 4):
        batch = events[pos : pos + 4]
        payload = b"".join(_event(*event) for event in batch)
        latest = journal + payload
        if pos == 4:
            store = SqliteTaskStore(tmp_path)
            previous = store.polling(RUN).snapshot()
            with pytest.raises((ValueError, RunStoreError), match="length|Truncated"):
                _poll(tmp_path, latest, truncate=True)
            assert store.polling(RUN).snapshot() == previous
            assert store.journal_cache(RUN) == {LANE: journal}
        journal = latest
        _poll(tmp_path, journal)
        for index, code in batch:
            if code is None:
                started.add(index)
            else:
                finished[index] = code

        store = SqliteTaskStore(tmp_path)
        counts = store.counts(RUN).execution
        assert counts[ExecutionState.SUCCEEDED] == sum(
            code == 0 for code in finished.values()
        )
        assert counts[ExecutionState.FAILED] == sum(
            code != 0 for code in finished.values()
        )
        assert counts[ExecutionState.RUNNING] == len(started - finished.keys())
        assert counts[ExecutionState.QUEUED] == TOTAL - len(started | finished.keys())
        assert [state.exit_code for state in store.all_states(RUN)] == [
            finished.get(i) for i in range(TOTAL)
        ]

    stable = store.all_states(RUN)
    before = store.polling(RUN).snapshot()
    with pytest.raises(ValueError, match="conflict"):
        _poll(tmp_path, journal + _event(0, 255))
    assert store.polling(RUN).snapshot() == before
    assert store.all_states(RUN) == stable
    # The final aggregate replaces the live lane, not an additional set of Tasks.
    aggregate = HEADER + b"".join(
        _event(index, code) for index, code in enumerate(codes)
    )
    _poll(tmp_path, aggregate, reset=True)
    assert store.all_states(RUN) == stable
    assert store.journal_cache(RUN) == {"27_0.attempt-0.tsv": aggregate}


def test_late_poll_cannot_overwrite_a_competing_snapshot(tmp_path: Path) -> None:
    _initialize(tmp_path)
    _poll(tmp_path, HEADER)
    barrier = Barrier(2, timeout=5)
    short = HEADER + _event(0, 0)
    long = short + _event(1, 23)

    def watch(journal: bytes) -> bytes | None:
        try:
            _poll(tmp_path, journal, barrier=barrier)
        except RunStoreConflictError:
            return None
        return journal

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(watch, (short, long), timeout=15))
    assert results.count(None) == 1
    persisted = SqliteTaskStore(tmp_path)
    assert persisted.journal_cache(RUN) == {LANE: next(x for x in results if x)}
    _poll(tmp_path, long)
    assert [task.exit_code for task in persisted.all_states(RUN)[:2]] == [0, 23]
    assert persisted.journal_cache(RUN) == {LANE: long}
