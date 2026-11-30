from datetime import UTC, datetime
from pathlib import Path

from rundra.cli import campaign_usage
from rundra.cli.usage_operations import UsageRow, UsageValue
from rundra.domain.campaigns import (
    CampaignFailurePolicy,
    CampaignId,
    CampaignLaunchRecord,
    CampaignRecord,
)
from rundra.domain.models import RunId
from rundra.domain.usage import ResourceUsage
from rundra.persistence import JsonCampaignStore
from rundra.results import OperationError, OperationResult


def test_campaign_usage_pages_targets_and_keeps_partial_measurement_coverage(
    tmp_path: Path, monkeypatch
) -> None:
    campaign_id = CampaignId.new()
    ids = [RunId.new() for _ in range(3)]
    launches = tuple(
        CampaignLaunchRecord(f"batch-{i}", run_id, target, count, tmp_path / str(i))
        for i, (run_id, target, count) in enumerate(
            zip(ids, ["alpha", "alpha", "beta"], [101, 1, 1], strict=True)
        )
    )
    JsonCampaignStore(tmp_path).create(
        CampaignRecord(
            1,
            "0.1.8",
            campaign_id,
            "sweep",
            tmp_path / "campaign.yaml",
            tmp_path / "experiment.yaml",
            datetime.now(UTC),
            next(iter(CampaignFailurePolicy)),
            False,
            launches,
        )
    )
    calls = []

    def read(run_id, store, *, task_store, tasks, preparation, offset, limit):
        calls.append((run_id, offset))
        if run_id == str(ids[1]):
            return OperationResult.failure(
                "usage", OperationError("RUN_NOT_FOUND", "missing child")
            )
        sample = ResourceUsage(
            "gnu_time",
            cpu_seconds=36,
            elapsed_seconds=42,
            memory_bytes=10,
            memory_scope="max_process_rss",
        )
        items = tuple(
            UsageRow(str(i), "available", sample)
            if i < 100
            else UsageRow(str(i), "not_recorded", None)
            for i in range(offset, min(101, offset + limit))
        )
        return OperationResult.success(
            "usage",
            UsageValue(
                run_id,
                "alpha",
                "slurm",
                "task",
                datetime.now(UTC),
                "available",
                items,
                offset,
                limit,
                101,
            ),
        )

    monkeypatch.setattr(campaign_usage, "usage_operation", read)
    report = campaign_usage.campaign_usage_operation(
        str(campaign_id), tmp_path, tasks=True, limit=1
    )
    assert report.value is not None
    body = report.value.document()
    assert body["next_offset"] == 1
    (row,) = body["items"]
    assert row["target"] == "alpha"
    assert row["measured"] == 100 and row["expected"] == row["logical_tasks"] == 102
    assert row["observed_cpu_hours"] == 1
    assert row["mean_elapsed_seconds"] == row["max_elapsed_seconds"] == 42
    assert row["max_memory_bytes_by_scope"] == {"max_process_rss": 10}
    assert row["missing"] == {"unavailable": 1, "not_recorded": 1}
    assert calls == [(str(ids[0]), 0), (str(ids[0]), 100), (str(ids[1]), 0)]
