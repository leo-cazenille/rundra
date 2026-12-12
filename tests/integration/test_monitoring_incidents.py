from __future__ import annotations

import json
from collections import deque
from pathlib import Path

import pytest

from rundra.adapters.local import LocalTransport
from rundra.adapters.slurm import SlurmQueryError, SlurmScheduler
from rundra.cli.main import main
from rundra.cli.operations import await_runs_operation
from rundra.domain.states import ExecutionState
from rundra.persistence import JsonRunStore, SubmissionReceiptStore, record_from_dict
from rundra.ports import SchedulerObservation, SchedulerReference
from tests.fakes import FakeScheduler


def _saved_run(tmp_path: Path, state: str):
    fixture = Path(__file__).parents[2] / "docs/schemas/run-record-v1.json"
    doc = json.loads(fixture.read_text())
    doc["run"]["target"]["scheduler"]["kind"] = "slurm"
    doc["run"]["target"]["workspace"] = str(tmp_path)
    doc["run"]["state"] = doc["run"]["tasks"][0]["state"] = state
    doc["run"]["retrieval_state"] = "NOT_REQUESTED"
    doc["completed_at"] = None
    doc["task_retrieval_states"] = {"task_000000": "NOT_REQUESTED"}
    doc["task_exit_codes"] = {}
    doc["native_state"] = None
    doc["task_native_states"] = {}
    doc["artifacts"] = []
    staging = state == "STAGING"
    doc["scheduler_job_ids"] = [] if staging else ["27"]
    doc["task_scheduler_ids"] = {} if staging else {"task_000000": "27"}
    if staging:
        doc["started_at"] = doc["submitted_at"] = None
    record = record_from_dict(doc)
    JsonRunStore(tmp_path).create(record)
    return record


def test_await_outage_keeps_last_observation_and_recovers_same_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = _saved_run(tmp_path, "RUNNING")
    reference = SchedulerReference("27")
    outage = SlurmQueryError("transport unavailable", transient=True, exit_code=255)
    scheduler = FakeScheduler(
        deque(),
        deque(
            [
                (SchedulerObservation(reference, ExecutionState.RUNNING, "RUNNING"),),
                outage,
                outage,
                (
                    SchedulerObservation(
                        reference, ExecutionState.SUCCEEDED, "COMPLETED", exit_code=0
                    ),
                ),
            ]
        ),
        deque(),
    )

    def observe():
        return await_runs_operation(
            (str(record.run.id),),
            JsonRunStore(tmp_path),
            scheduler=scheduler,
            transport=LocalTransport(),
            sleeper=lambda _: None,
            query_failure_limit=1,
        )

    stopped = observe()
    assert stopped.error is not None
    assert stopped.error.details["stage"] == "observation_unavailable"
    assert stopped.error.details["last_confirmed_state"] == "RUNNING"
    assert stopped.error.details["evidence_source"] == "scheduler observation"
    assert "Do not resubmit" in stopped.error.message

    def unexpected_query(*args, **kwargs):
        pytest.fail("reading cached Run state queried the scheduler")

    monkeypatch.setattr(SlurmScheduler, "query", unexpected_query)
    store = JsonRunStore(tmp_path)
    cached = store.load(record.run.id)
    observed_at = stopped.error.details["evidence_at"]
    store_args = ["--data-dir", str(tmp_path)]
    list_args = ["list", *store_args]
    inspect_args = ["inspect", str(record.run.id), *store_args]
    main([*list_args, "--json"])
    listed = json.loads(capsys.readouterr().out)["runs"][0]
    assert listed["state"] == "RUNNING"
    assert listed["last_scheduler_observation_at"] == observed_at
    for mode in ([], ["--summary"]):
        main([*inspect_args, *mode, "--json"])
        inspected = json.loads(capsys.readouterr().out)
        assert inspected["last_scheduler_observation_at"] == observed_at
    for args in (list_args, inspect_args):
        main(args)
        assert f"Last scheduler observation: {observed_at}" in capsys.readouterr().out
    assert store.load(record.run.id) == cached

    resumed = observe()
    assert (
        resumed.value is not None
        and resumed.value.statuses[0].state is ExecutionState.SUCCEEDED
    )
    assert scheduler.submit_calls == scheduler.cancel_calls == []


@pytest.mark.parametrize("receipt_saved", [False, True])
def test_restart_after_acceptance_never_submits_again(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    receipt_saved: bool,
) -> None:
    record = _saved_run(tmp_path, "STAGING")
    receipts = SubmissionReceiptStore(tmp_path)
    task = record.run.tasks[0].id
    pending = receipts.begin(record.run.id, (task,), record.run.created_at)
    # The scheduler accepted 27. The client stopped just before or just after
    # the acceptance receipt reached disk, before updating the RunRecord.
    if receipt_saved:
        receipts.complete(pending, ("27",), {task: "27"}, record.run.created_at)

    def unexpected(*args, **kwargs):
        pytest.fail("resume attempted a duplicate submission")

    monkeypatch.setattr(SlurmScheduler, "submit", unexpected)
    for _ in range(2):
        main(["resume", str(record.run.id), "--data-dir", str(tmp_path), "--json"])
        result = json.loads(capsys.readouterr().out)
        assert result["ok"] is receipt_saved
        if not receipt_saved:
            assert "UNKNOWN" in result["error"]["code"]
    saved = JsonRunStore(tmp_path).load(record.run.id)
    assert saved.scheduler_job_ids == (("27",) if receipt_saved else ())
