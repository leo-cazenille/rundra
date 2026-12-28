from pathlib import Path

import pytest

from rundra.domain.models import RunId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.domain.states import ExecutionState
from rundra.orchestration.service import (
    _bundle_run_state,
    _bundle_task_outcome,
    _monotonic_observed_state,
)
from rundra.persistence import SqliteTaskStore
from rundra.ports import SchedulerObservation, SchedulerReference


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize(
    ("worker_state", "journal_code", "expected", "exit_code"),
    [
        (ExecutionState.FAILED, 0, ExecutionState.SUCCEEDED, 0),
        (ExecutionState.SUCCEEDED, 7, ExecutionState.FAILED, 7),
        (ExecutionState.CANCELLED, None, ExecutionState.CANCELLED, None),
        (ExecutionState.UNKNOWN, None, ExecutionState.UNKNOWN, None),
        (ExecutionState.SUCCEEDED, None, ExecutionState.FAILED, 125),
    ],
)
def test_worker_exit_does_not_replace_task_evidence(
    compact: bool,
    worker_state: ExecutionState,
    journal_code: int | None,
    expected: ExecutionState,
    exit_code: int | None,
) -> None:
    worker = SchedulerObservation(
        SchedulerReference("51_0"),
        worker_state,
        worker_state.value,
        exit_code=1 if worker_state is ExecutionState.FAILED else None,
    )
    state, native, code = _bundle_task_outcome(
        ExecutionState.RUNNING,
        worker,
        started=True,
        code=journal_code,
        compact=compact,
    )
    assert (state, code) == (expected, exit_code)
    if exit_code == 125:
        assert native == "BUNDLE_JOURNAL_MISSING"


@pytest.mark.parametrize(
    ("task", "first_worker", "final"),
    [
        (ExecutionState.SUCCEEDED, ExecutionState.FAILED, ExecutionState.FAILED),
        (ExecutionState.FAILED, ExecutionState.SUCCEEDED, ExecutionState.FAILED),
        (ExecutionState.SUCCEEDED, ExecutionState.SUCCEEDED, ExecutionState.SUCCEEDED),
    ],
)
def test_terminal_tasks_wait_for_every_worker_to_publish(
    task: ExecutionState, first_worker: ExecutionState, final: ExecutionState
) -> None:
    tasks = (task, ExecutionState.SUCCEEDED)
    active = _bundle_run_state(
        ExecutionState.RUNNING, tasks, (first_worker, ExecutionState.RUNNING), {}
    )
    assert active is ExecutionState.RUNNING
    assert (
        _bundle_run_state(active, tasks, (first_worker, ExecutionState.SUCCEEDED), {})
        is final
    )


@pytest.mark.parametrize("state", [ExecutionState.FAILED, ExecutionState.CANCELLED])
def test_preparation_failure_closes_compact_tasks_without_scientific_exits(
    tmp_path: Path, state: ExecutionState
) -> None:
    store = SqliteTaskStore(tmp_path)
    run_id = RunId.new()
    store.create(run_id, TaskSpace(1, SeedRange(10, 12)))
    store.initialize_compact_submission(run_id, ("51_0",), scheduler_job_ids=("51",))
    native = f"PREPARATION_{state.value}"
    store.finish_blocked_tasks(run_id, state, native)
    reopened = SqliteTaskStore(tmp_path)
    assert reopened.counts(run_id).execution[state] == 3
    for task in reopened.all_states(run_id):
        assert (task.native_state, task.exit_code) == (native, None)


def test_scheduler_observations_do_not_regress_portable_execution_state() -> None:
    assert (
        _monotonic_observed_state(ExecutionState.RUNNING, ExecutionState.SUBMITTED)
        is ExecutionState.RUNNING
    )
    assert (
        _monotonic_observed_state(ExecutionState.RUNNING, ExecutionState.QUEUED)
        is ExecutionState.RUNNING
    )
    assert (
        _monotonic_observed_state(ExecutionState.QUEUED, ExecutionState.SUBMITTED)
        is ExecutionState.QUEUED
    )
    assert (
        _monotonic_observed_state(ExecutionState.RUNNING, ExecutionState.SUCCEEDED)
        is ExecutionState.SUCCEEDED
    )
