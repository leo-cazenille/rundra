"""Read campaign accounting in bounded pages without refreshing any Run."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from rundra.cli.usage_operations import (
    DEFAULT_USAGE_LIMIT,
    usage_document,
    usage_operation,
)
from rundra.domain.campaigns import CampaignId
from rundra.domain.models import RunId
from rundra.persistence import (
    CampaignNotFoundError,
    JsonCampaignStore,
    JsonRunStore,
    RunStoreError,
    SqliteTaskStore,
)
from rundra.results import OperationError, OperationResult

type Writer = Callable[[str, object], None]


@dataclass(slots=True)
class _Totals:
    launches: int = 0
    logical_tasks: int = 0
    expected: int = 0
    unknown_denominator: bool = False
    measured: int = 0
    cpu_samples: int = 0
    cpu_seconds: float = 0
    elapsed_samples: int = 0
    elapsed_seconds: float = 0
    longest: float | None = None
    memory: dict[str, int] = field(default_factory=dict)
    missing: Counter[str] = field(default_factory=Counter)
    unreadable_launches: int = 0

    def document(self, target: str) -> dict[str, Any]:
        return {
            "target": target,
            "launches": self.launches,
            "logical_tasks": self.logical_tasks,
            "expected": None if self.unknown_denominator else self.expected,
            "measured": self.measured,
            "cpu_samples": self.cpu_samples,
            "observed_cpu_hours": self.cpu_seconds / 3600 if self.cpu_samples else None,
            "elapsed_samples": self.elapsed_samples,
            "mean_elapsed_seconds": self.elapsed_seconds / self.elapsed_samples
            if self.elapsed_samples
            else None,
            "max_elapsed_seconds": self.longest,
            "max_memory_bytes_by_scope": dict(sorted(self.memory.items())),
            "missing": dict(sorted(self.missing.items())),
            "unreadable_launches": self.unreadable_launches,
        }


@dataclass(frozen=True, slots=True)
class CampaignUsageValue:
    campaign_id: str
    scope: str
    observed_at: str
    items: tuple[dict[str, Any], ...]
    offset: int
    limit: int
    total: int

    def document(self) -> dict[str, Any]:
        end = self.offset + len(self.items)
        return {
            "campaign_id": self.campaign_id,
            "scope": self.scope,
            "observed_at": self.observed_at,
            "items": list(self.items),
            "offset": self.offset,
            "limit": self.limit,
            "total": self.total,
            "next_offset": end if end < self.total else None,
        }

    def human(self) -> str:
        lines = [f"Usage: {self.campaign_id} ({self.scope}, by target)"]
        for item in self.items:
            hours = item["observed_cpu_hours"]
            cpu = "unknown" if hours is None else f"{hours:.4g}"
            expected = item["expected"] if item["expected"] is not None else "unknown"
            lines.append(
                f"  {item['target']}: measured={item['measured']}/{expected} CPU-hours={cpu} "
                f"mean elapsed (s)={item['mean_elapsed_seconds']} missing={item['missing']}"
            )
        return "\n".join(lines)


def _collect(
    run_id: RunId,
    count: int,
    scope: str,
    totals: _Totals,
    store: JsonRunStore,
    task_store: SqliteTaskStore,
    writer: Writer | None = None,
) -> None:
    totals.launches += 1
    totals.logical_tasks += count
    offset = 0
    while True:
        result = usage_operation(
            str(run_id),
            store,
            task_store=task_store,
            tasks=scope == "task",
            preparation=scope == "preparation",
            offset=offset,
            limit=100,
        )
        if result.value is None:
            totals.unreadable_launches += 1
            if offset == 0:
                if scope == "task":
                    totals.expected += count
                    totals.missing["unavailable"] += count
                else:
                    totals.unknown_denominator = True
            if writer is not None:
                writer(
                    f"usage/{run_id}/{scope}-{offset}.json",
                    {
                        "run_id": str(run_id),
                        "scope": scope,
                        "offset": offset,
                        "status": "unavailable",
                        "code": result.error.code
                        if result.error
                        else "USAGE_UNAVAILABLE",
                    },
                )
            return
        page = result.value
        if offset == 0:
            totals.expected += page.total
        if writer is not None:
            writer(f"usage/{run_id}/{scope}-{offset}.json", usage_document(page))
        if page.status in {"not_enabled", "unsupported"}:
            totals.missing[page.status] += page.total - offset
            return
        for row in page.items:
            sample = row.sample
            if sample is None:
                totals.missing[row.status] += 1
                continue
            totals.measured += 1
            if sample.cpu_seconds is not None:
                totals.cpu_seconds += sample.cpu_seconds
                totals.cpu_samples += 1
            if sample.elapsed_seconds is not None:
                totals.elapsed_seconds += sample.elapsed_seconds
                totals.elapsed_samples += 1
                totals.longest = max(totals.longest or 0, sample.elapsed_seconds)
            if sample.memory_scope is not None and sample.memory_bytes is not None:
                totals.memory[sample.memory_scope] = max(
                    totals.memory.get(sample.memory_scope, 0), sample.memory_bytes
                )
        if page.next_offset is None:
            return
        offset = page.next_offset


def campaign_usage_operation(
    selector: str,
    data_dir: Path,
    *,
    tasks: bool = False,
    task: str | None = None,
    preparation: bool = False,
    offset: int = 0,
    limit: int = DEFAULT_USAGE_LIMIT,
) -> OperationResult[CampaignUsageValue]:
    if (
        task is not None
        or (tasks and preparation)
        or not 1 <= limit <= 100
        or offset < 0
    ):
        return OperationResult.failure(
            "usage",
            OperationError(
                "CLI_USAGE_ERROR",
                "For campaigns, select jobs, --preparation, or --tasks; use a child Run ID for --task. Target pages contain 1 to 100 targets.",
            ),
        )
    try:
        campaign = JsonCampaignStore(data_dir).load(CampaignId(selector))
    except (ValueError, CampaignNotFoundError):
        return OperationResult.failure(
            "usage", OperationError("CAMPAIGN_NOT_FOUND", "Campaign not found")
        )
    except (OSError, RunStoreError):
        return OperationResult.failure(
            "usage",
            OperationError(
                "CAMPAIGN_RECORD_UNAVAILABLE", "Could not read the campaign record"
            ),
        )
    names = sorted({launch.target for launch in campaign.launches})
    selected = {name: _Totals() for name in names[offset : offset + limit]}
    scope = "task" if tasks else "preparation" if preparation else "job"
    observed = datetime.now(UTC).isoformat()
    store, task_store = JsonRunStore(data_dir), SqliteTaskStore(data_dir)
    for child in campaign.launches:
        if child.target in selected:
            _collect(
                child.run_id,
                child.task_count,
                scope,
                selected[child.target],
                store,
                task_store,
            )
    return OperationResult.success(
        "usage",
        CampaignUsageValue(
            selector,
            scope,
            observed,
            tuple(group.document(name) for name, group in selected.items()),
            offset,
            limit,
            len(names),
        ),
    )


def archive_usage(selector: str, data_dir: Path, writer: Writer) -> None:
    """Keep the raw timed pages and the summary derived from exactly those pages."""
    store, task_store = JsonRunStore(data_dir), SqliteTaskStore(data_dir)
    if selector.startswith("campaign_"):
        campaign = JsonCampaignStore(data_dir).load(CampaignId(selector))
        children = [
            (child.run_id, child.target, child.task_count)
            for child in campaign.launches
        ]
    else:
        run = store.load(RunId(selector))
        children = [
            (
                run.run.id,
                run.run.target.name,
                run.task_space.task_count if run.task_space else len(run.run.tasks),
            )
        ]
    observed = datetime.now(UTC).isoformat()
    scopes: dict[str, object] = {}
    for scope in ("job", "preparation", "task"):
        groups: dict[str, _Totals] = {}
        for run_id, target, count in children:
            _collect(
                run_id,
                count,
                scope,
                groups.setdefault(target, _Totals()),
                store,
                task_store,
                writer,
            )
        scopes[scope] = [groups[name].document(name) for name in sorted(groups)]
    writer(
        "usage/summary.json",
        {
            "format_version": 1,
            "id": selector,
            "observed_at": observed,
            "scopes": scopes,
        },
    )
