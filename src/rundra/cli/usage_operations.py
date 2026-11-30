from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

from rundra.adapters.local import LocalTransport
from rundra.cli.operations import _load_record, _record_ssh_transport, _record_workspace
from rundra.domain.models import TaskId
from rundra.domain.records import RunRecord
from rundra.domain.states import ExecutionState
from rundra.domain.usage import ResourceUsage
from rundra.orchestration.task_usage import read_task_usage
from rundra.persistence.base import RunStore
from rundra.persistence.errors import RunStoreError
from rundra.persistence.task_store import SqliteTaskStore
from rundra.ports import SchedulerUsageProvider, Transport, UsageQueryError
from rundra.results import OperationError, OperationResult
from rundra.scheduler_registry import scheduler_for_target

DEFAULT_USAGE_LIMIT: Final = 50
_MAX_USAGE_LIMIT = 100
_TERMINAL = {ExecutionState.SUCCEEDED, ExecutionState.FAILED, ExecutionState.CANCELLED}


@dataclass(frozen=True, slots=True)
class UsageRow:
    identifier: str
    status: str
    sample: ResourceUsage | None


@dataclass(frozen=True, slots=True)
class UsageValue:
    run_id: str
    target: str
    backend: str
    scope: str
    observed_at: datetime
    status: str
    items: tuple[UsageRow, ...]
    offset: int
    limit: int
    total: int

    @property
    def next_offset(self) -> int | None:
        end = self.offset + len(self.items)
        return end if end < self.total else None


def usage_operation(
    run_id: str,
    store: RunStore,
    *,
    task_store: SqliteTaskStore | None = None,
    tasks: bool = False,
    task: str | None = None,
    preparation: bool = False,
    offset: int = 0,
    limit: int = DEFAULT_USAGE_LIMIT,
) -> OperationResult[UsageValue]:
    """Read scheduler accounting or opted-in Task samples without refreshing state."""
    if (
        type(limit) is not int
        or not 1 <= limit <= _MAX_USAGE_LIMIT
        or type(offset) is not int
        or offset < 0
        or sum((tasks, task is not None, preparation)) > 1
    ):
        return OperationResult.failure(
            "usage",
            OperationError(
                "CLI_USAGE_ERROR",
                "Select at most one usage scope, a limit of 1 to 100, and a nonnegative offset",
            ),
        )
    record, error = _load_record(run_id, store)
    if error is not None:
        return OperationResult.failure("usage", error)
    assert record is not None
    target = record.run.target
    select_tasks = tasks or task is not None
    scope = "task" if select_tasks else "preparation" if preparation else "job"
    if select_tasks:
        try:
            task_ids, total = _task_page(record, task, offset, limit)
        except ValueError:
            return OperationResult.failure(
                "usage",
                OperationError("TASK_NOT_FOUND", "Selected Task is not in this Run"),
            )
        identifiers = tuple(str(task_id) for task_id in task_ids)
    else:
        try:
            refs = _scheduler_ids(record, task_store, preparation=preparation)
        except RunStoreError:
            return OperationResult.failure(
                "usage",
                OperationError(
                    "TASK_STATE_UNAVAILABLE",
                    "Could not read compact worker scheduler IDs",
                ),
            )
        total = len(refs)
        identifiers = refs[offset : offset + limit]
        task_ids = ()

    samples: Mapping[str, ResourceUsage] = {}
    missing = "not_recorded"
    if select_tasks and not record.experiment.measure_tasks:
        missing = "not_enabled"
    elif not select_tasks and target.scheduler.kind == "local":
        missing = "unsupported"
    elif identifiers:
        try:
            transport: Transport = (
                LocalTransport()
                if target.transport.kind == "local"
                else _record_ssh_transport(record)
            )
            if select_tasks:
                samples = read_task_usage(
                    transport, _record_workspace(record).metadata, task_ids
                )
            else:
                scheduler = scheduler_for_target(target, transport)
                if isinstance(scheduler, SchedulerUsageProvider):
                    samples = scheduler.job_usage(
                        identifiers, live=record.run.state not in _TERMINAL
                    )
                else:
                    missing = "unsupported"
        except (UsageQueryError, OSError, ValueError):
            missing = "unavailable"
    rows = tuple(
        UsageRow(identifier, "available", sample)
        if (sample := samples.get(identifier)) is not None and sample.has_measurements
        else UsageRow(identifier, missing, None)
        for identifier in identifiers
    )
    return OperationResult.success(
        "usage",
        UsageValue(
            str(record.run.id),
            target.name,
            target.scheduler.kind,
            scope,
            datetime.now(UTC),
            "available" if any(row.sample is not None for row in rows) else missing,
            rows,
            offset,
            limit,
            total,
        ),
    )


def _task_page(
    record: RunRecord, requested: str | None, offset: int, limit: int
) -> tuple[tuple[TaskId, ...], int]:
    if record.task_space is not None:
        count = record.task_space.task_count
        if requested is None:
            return (
                tuple(
                    TaskId.from_ordinal(i)
                    for i in range(offset, min(offset + limit, count))
                ),
                count,
            )
        task = TaskId(requested)
        ordinal = int(requested.removeprefix("task_"))
        if ordinal >= count or task != TaskId.from_ordinal(ordinal):
            raise ValueError("Task is outside the compact Task space")
        return (task,) if offset == 0 else (), 1
    selected = tuple(
        item.id
        for item in record.run.tasks
        if requested is None or str(item.id) == requested
    )
    if requested is not None and not selected:
        raise ValueError("Task is outside the materialized Run")
    return selected[offset : offset + limit], len(selected)


def _scheduler_ids(
    record: RunRecord, store: SqliteTaskStore | None, *, preparation: bool
) -> tuple[str, ...]:
    if preparation:
        prep_id = (
            None
            if record.preparation is None
            else record.preparation.builder_scheduler_id
        )
        return (prep_id,) if prep_id is not None else ()
    if record.is_compact and record.scheduler_job_ids:
        if store is None:
            raise RunStoreError("Compact worker state is required")
        workers = store.distinct_scheduler_ids(record.run.id)
        if workers:
            return workers
    return tuple(
        dict.fromkeys(record.task_scheduler_ids.values() or record.scheduler_job_ids)
    )


def usage_document(value: UsageValue) -> dict[str, Any]:
    """Render the shared JSON body without exposing scheduler diagnostics."""
    return {
        "run_id": value.run_id,
        "target": value.target,
        "backend": value.backend,
        "scope": value.scope,
        "observed_at": value.observed_at.isoformat(),
        "status": value.status,
        "offset": value.offset,
        "limit": value.limit,
        "total": value.total,
        "next_offset": value.next_offset,
        "items": [_usage_row(row) for row in value.items],
    }


def _usage_row(row: UsageRow) -> dict[str, Any]:
    sample = row.sample
    return {
        "id": row.identifier,
        "status": row.status,
        "source": None if sample is None else sample.source,
        "elapsed_seconds": None if sample is None else sample.elapsed_seconds,
        "cpu_seconds": None if sample is None else sample.cpu_seconds,
        "allocated_cpus": None if sample is None else sample.allocated_cpus,
        "memory_bytes": None if sample is None else sample.memory_bytes,
        "memory_scope": None if sample is None else sample.memory_scope,
        "average_task_cpu_seconds": None
        if sample is None
        else sample.average_task_cpu_seconds,
        "native_cpu_percent": None if sample is None else sample.native_cpu_percent,
    }


def render_usage(value: UsageValue) -> str:
    lines = [
        f"Usage: {value.run_id} ({value.target}, {value.scope})",
        f"Observed: {value.observed_at.isoformat()} ({value.status})",
        f"Showing {len(value.items)} of {value.total} (offset {value.offset})",
    ]
    for row in value.items:
        fields = _usage_row(row)
        if row.sample is None:
            lines.append(f"  {row.identifier}: {row.status}")
        else:
            counts = " ".join(
                f"{key}={item}"
                for key, item in fields.items()
                if key not in {"id", "status"} and item is not None
            )
            lines.append(f"  {row.identifier}: {counts}")
    if value.next_offset is not None:
        lines.append(f"Next page: --offset {value.next_offset}")
    return "\n".join(lines)
