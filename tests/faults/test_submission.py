"""Separate scheduler effects from what a restarted client can prove."""

from collections import deque
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from rundra.cli import campaign_operations as campaigns
from rundra.cli import operations
from rundra.domain.campaigns import CampaignSubmissionState
from rundra.domain.states import ExecutionState
from rundra.orchestration.service import OrchestrationError
from rundra.persistence import (
    JsonRunStore,
    SqliteTaskStore,
    SubmissionReceiptOutcome,
    SubmissionReceiptStore,
)
from rundra.persistence.campaign_store import JsonCampaignStore
from rundra.ports import SchedulerObservation, SchedulerReference
from tests.fakes import FakeScheduler
from tests.faults.client import CAMPAIGN, lose_client
from tests.integration.test_fake_slurm_lifecycle import (
    _RUN_ID,
    ScriptedTransport,
    _request,
    _service,
)
from tests.unit.cli.test_campaign_reliability import _plan


@pytest.fixture(autouse=True)
def no_remote_access():
    with patch(
        "rundra.adapters.ssh.SSHTransport.run",
        side_effect=AssertionError("unexpected remote command"),
    ):
        yield


def _effects(root: Path) -> list[str]:
    path = root / "accepted"
    return path.read_text().splitlines() if path.exists() else []


@pytest.mark.parametrize(
    ("point", "accepted", "error"),
    [
        ("science-before-intent", False, "SUBMISSION_RECEIPT_NOT_FOUND"),
        ("science-dispatch", False, "SUBMISSION_OUTCOME_UNKNOWN"),
        ("science-accepted", True, "SUBMISSION_OUTCOME_UNKNOWN"),
        ("science-id", True, "SUBMISSION_OUTCOME_UNKNOWN"),
        ("science-receipt", True, None),
        ("run-published", True, None),
    ],
)
def test_boundary_does_not_duplicate_or_invent_cancellation(
    tmp_path: Path, point: str, accepted: bool, error: str | None
) -> None:
    lose_client(tmp_path, "submit", point)
    data = tmp_path / "records"
    expected = [f"{_RUN_ID} science 41"] if accepted else []
    assert _effects(tmp_path) == expected
    if point != "run-published":
        scheduler = FakeScheduler(deque(), deque(), deque())
        cancelled = operations.cancel_operation(
            str(_RUN_ID), JsonRunStore(data), scheduler=scheduler
        )
        assert cancelled.error and cancelled.error.code == "SUBMISSION_OUTCOME_UNKNOWN"
        assert not scheduler.cancel_calls
    for _ in range(2):
        result = operations.resume_operation(
            str(_RUN_ID), JsonRunStore(data), SubmissionReceiptStore(data)
        )
        saved = JsonRunStore(data).load(_RUN_ID)
        if error:
            assert result.error and result.error.code == error
            assert saved.run.state is ExecutionState.STAGING
            assert not saved.scheduler_job_ids
        else:
            assert result.ok, result.error
            assert saved.scheduler_job_ids == ("41",)
            assert saved.run.state is ExecutionState.SUBMITTED
    assert _effects(tmp_path) == expected


@pytest.mark.parametrize(
    ("code", "expected", "outcome"),
    [
        (255, "SUBMISSION_OUTCOME_UNKNOWN", SubmissionReceiptOutcome.UNCERTAIN),
        (1, "SCHEDULER_SUBMISSION_FAILED", SubmissionReceiptOutcome.REJECTED),
    ],
)
def test_transport_loss_is_not_scheduler_rejection(
    tmp_path: Path, code: int, expected: str, outcome: SubmissionReceiptOutcome
) -> None:
    service, transport, store = _service(
        tmp_path,
        deque(
            [(code, "", "connection lost" if code == 255 else "invalid account or qos")]
        ),
    )
    receipts = SubmissionReceiptStore(store.data_dir)
    service._submission_receipts = receipts
    with pytest.raises(OrchestrationError) as failure:
        service.submit_one(_request(tmp_path))
    assert failure.value.code == expected
    assert receipts.load(_RUN_ID).outcome is outcome
    resumed = operations.resume_operation(str(_RUN_ID), store, receipts)
    if code == 255:
        assert resumed.error and resumed.error.code == expected
    else:
        assert resumed.ok and resumed.value.action == "rejected"
    assert sum("sbatch" in " ".join(c.argv) for c in transport.commands) == 1


@pytest.mark.parametrize(
    ("point", "error", "jobs"),
    [
        ("builder-accepted", "SUBMISSION_OUTCOME_UNKNOWN", ["builder 41"]),
        ("builder-receipt", "PREPARATION_ONLY", ["builder 41"]),
        (
            "science-accepted",
            "SUBMISSION_OUTCOME_UNKNOWN",
            ["builder 41", "science 42"],
        ),
        ("science-receipt", None, ["builder 41", "science 42"]),
    ],
)
def test_preparation_does_not_prove_science_dispatch(
    tmp_path: Path, point: str, error: str | None, jobs: list[str]
) -> None:
    lose_client(tmp_path, "prepared", point)
    data = tmp_path / "records"
    receipts = SubmissionReceiptStore(data)
    store = JsonRunStore(data)
    result = operations.resume_operation(str(_RUN_ID), store, receipts)
    assert (result.error.code if result.error else None) == error
    record = store.load(_RUN_ID)
    assert record.preparation.builder_scheduler_id == (
        None if point == "builder-accepted" else "41"
    )
    assert record.scheduler_job_ids == (("42",) if error is None else ())
    scheduler = FakeScheduler(deque(), deque(), deque())
    if error == "PREPARATION_ONLY":
        builder = SchedulerReference("41")
        scheduler.cancel_script.append(
            (SchedulerObservation(builder, ExecutionState.CANCELLED, "CANCELLED"),)
        )
        closed = operations.cancel_operation(str(_RUN_ID), store, scheduler=scheduler)
        assert closed.ok, closed.error
        assert scheduler.cancel_calls == [(builder,)]
        assert store.load(_RUN_ID).run.state is ExecutionState.CANCELLED
    elif error:
        blocked = operations.cancel_operation(str(_RUN_ID), store, scheduler=scheduler)
        assert blocked.error and blocked.error.code == error
        assert not scheduler.cancel_calls
        assert store.load(_RUN_ID) == record
    assert _effects(tmp_path) == [f"{_RUN_ID} {job}" for job in jobs]


@pytest.mark.parametrize("point", ["science-id", "science-receipt"])
def test_compact_recovery_can_actually_monitor_the_original_workers(
    tmp_path: Path, point: str
) -> None:
    lose_client(tmp_path, "compact", point)
    data = tmp_path / "records"
    store = JsonRunStore(data)
    tasks = SqliteTaskStore(data)
    result = operations.resume_operation(
        str(_RUN_ID), store, SubmissionReceiptStore(data)
    )
    assert result.ok, result.error
    record = store.load(_RUN_ID)
    assert record.is_compact and record.scheduler_job_ids == ("41",)
    assert record.scheduler_metadata["result_shards"] is True
    assert record.scheduler_metadata["result_shard_root"].endswith(
        "/output/.rundra-shards"
    )
    observations = tuple(
        SchedulerObservation(
            SchedulerReference(f"41_{i}"), ExecutionState.RUNNING, "RUNNING"
        )
        for i in range(2)
    )
    scheduler = FakeScheduler(deque(), deque([observations]), deque())
    transport = ScriptedTransport(
        deque([(0, "FINISH\ttask_000000\t0\t0\t42\tnode01\n", "")])
    )
    status = operations.status_operation(
        str(_RUN_ID),
        store,
        scheduler=scheduler,
        transport=transport,
        task_store=tasks,
        summary=True,
    )
    assert status.ok, status.error
    assert status.value.task_counts == {"QUEUED": 999, "SUCCEEDED": 1}
    assert transport.commands[0].argv[-2:] == ("41_0", "41_1")
    assert not scheduler.submit_calls
    assert _effects(tmp_path) == [f"{_RUN_ID} science 41"]


@pytest.mark.parametrize(
    "point", ["reservation", "science-accepted", "science-receipt"]
)
def test_campaign_restarts_at_the_frozen_child(tmp_path: Path, point: str) -> None:
    lose_client(tmp_path, "campaign", point)
    data = tmp_path / "records"
    plan = _plan(tmp_path)
    store = JsonCampaignStore(data)
    left, right = store.load(CAMPAIGN).launches
    assert left.submission_state is CampaignSubmissionState.SUBMITTED
    assert right.submission_state is CampaignSubmissionState.SUBMITTING
    expected = [f"{left.run_id} science 41"]
    if point != "reservation":
        expected.append(f"{right.run_id} science 42")
    assert _effects(tmp_path) == expected

    from rundra.results import OperationResult

    submit = Mock(return_value=OperationResult.success("submit", right.run_id))
    for _ in range(2):
        result = campaigns.campaign_resume_operation(plan, CAMPAIGN, submitter=submit)
        if point == "science-accepted":
            assert (
                result.error
                and result.error.code == "CAMPAIGN_SUBMISSION_OUTCOME_UNKNOWN"
            )
        else:
            assert result.ok, result.error
    assert [call.args[1] for call in submit.call_args_list] == (
        [right.run_id] if point == "reservation" else []
    )
    latest = store.load(CAMPAIGN)
    assert latest.launches[0] == left and latest.launches[1].run_id == right.run_id
    assert _effects(tmp_path) == expected


def test_builder_cancellation_needs_confirmation(tmp_path: Path) -> None:
    lose_client(tmp_path, "prepared", "builder-receipt")
    data = tmp_path / "records"
    store = JsonRunStore(data)
    recovery = operations.resume_operation(
        str(_RUN_ID), store, SubmissionReceiptStore(data)
    )
    assert recovery.error and recovery.error.code == "PREPARATION_ONLY"
    builder = SchedulerReference("41")
    scheduler = FakeScheduler(
        deque(),
        deque(),
        deque(
            [
                (SchedulerObservation(builder, ExecutionState.RUNNING, "RUNNING"),),
                (SchedulerObservation(builder, ExecutionState.CANCELLED, "CANCELLED"),),
            ]
        ),
    )
    pending = operations.cancel_operation(str(_RUN_ID), store, scheduler=scheduler)
    assert pending.error and pending.error.code == "SCHEDULER_CANCEL_FAILED"
    assert store.load(_RUN_ID).run.state is ExecutionState.STAGING
    closed = operations.cancel_operation(str(_RUN_ID), store, scheduler=scheduler)
    assert closed.ok, closed.error
    assert store.load(_RUN_ID).run.state is ExecutionState.CANCELLED
    assert scheduler.cancel_calls == [(builder,), (builder,)]
