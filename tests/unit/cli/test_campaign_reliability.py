from __future__ import annotations

from pathlib import Path
from unittest.mock import Mock

import pytest

from rundra.cli import campaign_operations as campaigns
from rundra.cli.main import _expand_campaign_run_ids
from rundra.cli.operations import PurgeValue
from rundra.domain.campaigns import CampaignId, CampaignSubmissionState
from rundra.domain.models import RunId
from rundra.persistence.campaign_store import JsonCampaignStore
from rundra.results import OperationError, OperationResult
from tests.unit.cli.test_campaign_operations import _write_inputs


def _plan(root: Path, *, first: int = 0) -> campaigns.CampaignPlanValue:
    experiment = _write_inputs(
        root,
        campaigns=f"""
  pair:
    on_submit_failure: stop
    launches:
      - {{name: left, seed: {first}}}
      - {{name: right, seed: 2}}
""",
    )
    planned = campaigns.campaign_plan_operation(
        experiment,
        campaign_name="pair",
        targets_file=root / "targets.yaml",
        data_dir=root / "records",
    )
    assert planned.ok and planned.value is not None
    return planned.value


def _submit(root: Path) -> CampaignId:
    result = campaigns.campaign_submit_operation(
        _plan(root),
        submitter=lambda _, run, count: OperationResult.success("submit", run),
        framework_version="test",
    )
    assert result.value is not None
    return result.value.campaign_id


def test_recovery_rejects_changed_assignment_and_competing_coordinator(
    tmp_path: Path,
) -> None:
    plan = _plan(tmp_path)
    campaign = CampaignId.new()
    data = tmp_path / "records"
    interrupted = campaigns.campaign_submit_operation(
        plan,
        campaign_id_factory=lambda: campaign,
        submitter=lambda *_: OperationResult.failure(
            "submit", OperationError("SUBMISSION_OUTCOME_UNKNOWN", "connection lost")
        ),
    )
    assert not interrupted.ok
    resumer = Mock(side_effect=AssertionError("must not attempt scheduler recovery"))
    with JsonCampaignStore(data).lifecycle_lock(campaign):
        busy = campaigns.campaign_resume_operation(plan, campaign, resumer=resumer)
        assert busy.error and busy.error.code == "CAMPAIGN_STORE_ERROR"
    mismatch = campaigns.campaign_resume_operation(
        _plan(tmp_path, first=1), campaign, resumer=resumer
    )
    assert mismatch.error and mismatch.error.code == "CAMPAIGN_PLAN_MISMATCH"
    for blocked in (
        campaigns.campaign_wait_operation(campaign, data, timeout=0),
        _expand_campaign_run_ids([str(campaign)], data),
        campaigns.campaign_purge_operation(campaign, data, confirm=str(campaign)),
    ):
        assert blocked.error and blocked.error.code == "CAMPAIGN_RECOVERY_REQUIRED"
    assert (
        JsonCampaignStore(data).load(campaign).launches[0].submission_state
        is CampaignSubmissionState.UNKNOWN
    )


def test_stopped_campaign_is_terminal_without_launching_skipped_children(
    tmp_path: Path,
) -> None:
    plan = _plan(tmp_path)
    campaign = CampaignId.new()
    submitted = Mock(
        return_value=OperationResult.failure(
            "submit", OperationError("SCHEDULER_SUBMISSION_FAILED", "rejected")
        )
    )
    result = campaigns.campaign_submit_operation(
        plan, campaign_id_factory=lambda: campaign, submitter=submitted
    )
    assert not result.ok
    waited = campaigns.campaign_wait_operation(
        campaign, tmp_path / "records", timeout=0
    )
    assert waited.value and not waited.value.timed_out
    assert waited.value.status.state == "FAILED"
    assert not campaigns.campaign_resume_operation(
        plan, campaign, submitter=submitted
    ).ok
    assert submitted.call_count == 1


def test_selected_fetch_validates_all_selectors_before_any_transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    campaign = _submit(tmp_path)
    data = tmp_path / "records"
    fetch = Mock(return_value=OperationResult.success("fetch", object()))
    monkeypatch.setattr(campaigns, "fetch_operation", fetch)
    for invalid in ("missing/0", "right/3", "left/task_000000", "right/"):
        result = campaigns.campaign_fetch_operation(
            campaign, data, tasks=["left/0", invalid]
        )
        assert not result.ok
    fetch.assert_not_called()
    selected = campaigns.campaign_fetch_operation(campaign, data, tasks=["right/0"])
    assert selected.value and [item.name for item in selected.value.launches] == [
        "right"
    ]
    fetch.assert_called_once()
    assert fetch.call_args.kwargs["tasks"] == ["task_000000"]


def test_campaign_purge_checks_every_child_before_deletion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    campaign = _submit(tmp_path)
    data = tmp_path / "records"
    purge = Mock(
        side_effect=[
            OperationResult.success("purge", Mock(spec=PurgeValue)),
            OperationResult.failure(
                "purge", OperationError("RUN_NOT_TERMINAL", "running")
            ),
        ]
    )
    monkeypatch.setattr(campaigns, "purge_operation", purge)
    result = campaigns.campaign_purge_operation(campaign, data, confirm=str(campaign))
    assert result.error and result.error.code == "RUN_NOT_TERMINAL"
    assert [call.kwargs["dry_run"] for call in purge.call_args_list] == [True, True]
    assert JsonCampaignStore(data).load(campaign).id == campaign


def test_campaign_wait_retries_only_transient_snapshots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delays: list[float] = []
    error = OperationError(
        "SCHEDULER_QUERY_FAILED", "lost connection", {"retryable": True}
    )
    status = Mock(return_value=OperationResult.failure("status", error))
    monkeypatch.setattr(campaigns, "campaign_status_operation", status)
    campaign = CampaignId.new()
    result = campaigns.campaign_wait_operation(
        campaign, Path("records"), query_failure_limit=3, sleeper=delays.append
    )
    assert result.error and result.error.details["consecutive_failures"] == 3
    assert delays == [2.0, 2.0]
    status.return_value = OperationResult.failure(
        "status", OperationError("BAD_JOURNAL", "bad")
    )
    result = campaigns.campaign_wait_operation(
        campaign, Path("records"), sleeper=delays.append
    )
    assert result.error and result.error.code == "BAD_JOURNAL"
    assert status.call_count == 4


def test_campaign_cancel_continues_after_one_unreachable_child(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    campaign = _submit(tmp_path)
    data = tmp_path / "records"
    calls: list[RunId] = []

    def cancel(run_id: RunId, _: Path) -> OperationResult[object]:
        calls.append(run_id)
        if len(calls) == 1:
            return OperationResult.failure(
                "cancel", OperationError("UNAVAILABLE", "offline")
            )
        return OperationResult.success("cancel", object())

    monkeypatch.setattr(campaigns, "_cancel_campaign_child", cancel)
    result = campaigns.campaign_cancel_operation(campaign, data)
    assert result.error and result.error.details["failed_run_ids"] == (str(calls[0]),)
    assert len(calls) == 2
    assert (
        JsonCampaignStore(data).load(campaign).launches[1].submission_state
        is CampaignSubmissionState.CANCELLED
    )
