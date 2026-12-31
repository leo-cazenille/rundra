"""Synthetic compact Run measurements; no scheduler jobs or SSH connections."""

from __future__ import annotations

import argparse
import json
import resource
import subprocess
import sys
import tempfile
import tracemalloc
from datetime import UTC, datetime
from pathlib import Path, PurePath, PurePosixPath
from time import perf_counter

from rundra.adapters.local import LocalTransport
from rundra.domain.models import (
    BackendConfig,
    Command,
    ConfigSnapshot,
    ExperimentSpec,
    ResourceRequest,
    RunId,
    Target,
)
from rundra.domain.records import RunRecord
from rundra.domain.scaling import (
    CompactRun,
    ExecutionPolicy,
    SeedRange,
    WorkerPoolPolicy,
)
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.domain.sweeps import ExpandedConfig
from rundra.orchestration.planner import create_scalable_plan
from rundra.orchestration.service import _compact_observed_record
from rundra.persistence import SqliteTaskStore
from rundra.ports import CommandResult, SchedulerObservation, SchedulerReference


class Meter(LocalTransport):
    supports_incremental_journals = True

    def __init__(self) -> None:
        self.received = 0
        self.calls = 0

    def run(self, command: Command) -> CommandResult:
        result = super().run(command)
        self.received += len(result.stdout.encode())
        self.calls += 1
        return result


class Worker:
    state = ExecutionState.RUNNING
    calls = 0

    def query(
        self, references: tuple[SchedulerReference, ...]
    ) -> tuple[SchedulerObservation, ...]:
        self.calls += 1
        return tuple(
            SchedulerObservation(ref, self.state, self.state.value)
            for ref in references
        )


def measure(size: int, root: Path, planning_only: bool) -> dict[str, object]:
    target = Target(
        "synthetic",
        BackendConfig("ssh", {"host": "unused.invalid"}),
        BackendConfig("slurm"),
        BackendConfig("rsync"),
        BackendConfig("apptainer"),
        PurePosixPath("/simulated"),
    )
    spec = ExperimentSpec(
        1, "scale", Command(("simulate", "{config}", "{seed}")), ResourceRequest()
    )
    policy = ExecutionPolicy(
        100_000_000,
        10_000,
        800,
        1001,
        1000,
        20_000,
        WorkerPoolPolicy(100_000, 64, 100, 2, 8),
    )
    cfg = ExpandedConfig(ConfigSnapshot(PurePath("config.yaml"), "mode: test\n"))
    tracemalloc.start()
    start = perf_counter()
    plan = create_scalable_plan(
        spec,
        (cfg,),
        target,
        seeds=SeedRange(0, size - 1),
        policy=policy,
        strategy="worker-pool",
        workers=1,
    )
    report: dict[str, object] = {
        "tasks": size,
        "plan_seconds": perf_counter() - start,
        "plan_peak_bytes": tracemalloc.get_traced_memory()[1],
        "preview": len(plan.units),
        "planning_only": planning_only,
    }
    tracemalloc.stop()
    space = plan.task_space
    assert space is not None and space.task_count == size and len(plan.units) <= 10
    if planning_only:
        return report
    run_id = RunId.new()
    store = SqliteTaskStore(root)
    observed = datetime.now(UTC)
    record = RunRecord(
        format_version=4,
        framework_version="benchmark",
        run=CompactRun(
            id=run_id,
            experiment_name=spec.name,
            target=target,
            tasks=(),
            created_at=observed,
            state=ExecutionState.SUBMITTED,
            retrieval_state=RetrievalState.NOT_REQUESTED,
        ),
        experiment=spec,
        source_root=root,
        scheduler_job_ids=("19",),
        submitted_at=observed,
        scheduler_metadata={"bundle_status_root": str(root)},
        task_space=space,
        task_state_store=PurePath(store.path(run_id).name),
        execution_strategy=plan.strategy,
        retrieval_policy="manifest",
    )
    start = perf_counter()
    store.create(run_id, space)
    store.initialize_compact_submission(run_id, ("19_0",), scheduler_job_ids=("19",))
    report["submission_state_seconds"] = perf_counter() - start
    lane = root / "19_0.lane-0.tsv"
    with lane.open("w", encoding="ascii") as output:
        output.write("RUNDRA_TASK_EVENTS\t2\n")
        for i in range(size - 1):
            output.write(f"FINISH\ttask_{i:06d}\t0\t{int(i < 10)}\t1690000000\tc1\n")
    worker = Worker()
    for stage in ("initial", "unchanged", "append", "terminal"):
        if stage == "append":
            with lane.open("a", encoding="ascii") as output:
                output.write(f"FINISH\ttask_{size - 1:06d}\t0\t0\t1690000061\tc1\n")
        if stage == "terminal":
            worker.state = ExecutionState.SUCCEEDED
        meter = Meter()
        store = SqliteTaskStore(root)
        tracemalloc.start()
        start = perf_counter()
        record = _compact_observed_record(
            record, worker, meter, store, datetime.now(UTC)
        )
        elapsed = perf_counter() - start
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        report[stage] = dict(
            seconds=elapsed, peak_bytes=peak, received=meter.received, calls=meter.calls
        )
        if stage in {"unchanged", "append"}:
            assert meter.calls == 1 and meter.received < 512
        assert (record.run.state is ExecutionState.FAILED) == (stage == "terminal")
    start = perf_counter()
    assert store.counts(run_id).execution[ExecutionState.FAILED] == 10
    report["summary_seconds"] = perf_counter() - start
    start = perf_counter()
    assert len(store.page(run_id, offset=size - 10, limit=10).tasks) == 10
    report["page_seconds"] = perf_counter() - start
    start = perf_counter()
    assert len(store.failed_coordinates(run_id, space)) == 10
    report["retry_selection_seconds"] = perf_counter() - start
    report["database_bytes"] = store.path(run_id).stat().st_size
    report["scheduler_queries"] = worker.calls
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=int, nargs="+", default=[1000, 10000])
    parser.add_argument("--planning-only", action="store_true")
    args = parser.parse_args()
    for size in args.tasks:
        if not 11 <= size <= (100_000_000 if args.planning_only else 1_000_000):
            parser.error(
                "Use 11 to 1,000,000 Tasks or --planning-only through 100,000,000"
            )
    for size in args.tasks:
        if len(args.tasks) > 1:
            subprocess.run(
                [
                    sys.executable,
                    __file__,
                    "--tasks",
                    str(size),
                    *(["--planning-only"] if args.planning_only else []),
                ],
                check=True,
            )
            continue
        with tempfile.TemporaryDirectory() as temp:
            report = measure(size, Path(temp), args.planning_only)
            report["peak_rss_kib_linux"] = resource.getrusage(
                resource.RUSAGE_SELF
            ).ru_maxrss
            print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
