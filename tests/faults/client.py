"""Disposable client for deterministic process-loss tests, never imported by Rundra."""

from __future__ import annotations

import os
import subprocess
import sys
from collections import deque
from dataclasses import replace
from pathlib import Path, PurePosixPath
from unittest.mock import patch

from rundra.cli import campaign_operations as campaigns
from rundra.cli import operations as ops
from rundra.cli import retry_operations as retries
from rundra.cli.export_operations import export_operation
from rundra.domain.campaigns import CampaignId
from rundra.domain.models import RunId
from rundra.domain.preparation import (
    PreparationConfig,
    PreparationImage,
    PreparationPlan,
    PreparationSourceWorkingTree,
)
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.domain.sweeps import ExpandedConfig
from rundra.orchestration.planner import create_plan
from rundra.orchestration.preparation import (
    PreparedSource,
    create_remote_preparation_spec,
    remote_preparation_record,
)
from rundra.orchestration.service import RunExecutionRequest
from rundra.persistence import JsonRunStore, SqliteTaskStore, SubmissionReceiptStore
from rundra.persistence.purge_store import PurgeReceiptStore
from rundra.ports import FetchResult, SchedulerObservation, SchedulerReference
from rundra.results import OperationResult
from tests.fakes import FakeScheduler, FakeStager
from tests.integration import test_fake_slurm_lifecycle as slurm
from tests.unit.cli.test_campaign_reliability import _plan

CRASH = 86
CAMPAIGN = CampaignId("campaign_" + "c" * 32)


def lose_client(root: Path, operation: str, point: str) -> None:
    """A failed assertion, import error or hang must never count as a crash."""
    result = subprocess.run(
        (sys.executable, "-m", "tests.faults.client", str(root), operation, point),
        cwd=Path(__file__).resolve().parents[2],
        env={**os.environ, "HOME": str(root), "PYTHONUNBUFFERED": "1"},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == CRASH, (operation, point, result.stderr, result.stdout)
    assert (root / "checkpoint").read_text() == f"{operation}:{point}"


def _prepared(root: Path) -> RunExecutionRequest:
    source = root / "source"
    source.mkdir()
    (source / "run.py").write_text("print(17)\n")
    preparation = PreparationPlan(
        PreparationConfig(
            PreparationSourceWorkingTree(),
            PreparationImage(
                PurePosixPath("test.sif"), "library://example/test:1", "ab" * 32
            ),
            None,
        ),
        source_mode="working_tree",
        source_root=source,
    )
    original = slurm._request(root)
    target = original.plan.target
    remote = create_remote_preparation_spec(
        preparation,
        PreparedSource(source, "cd" * 32, "snapshot_working_tree", "working-tree"),
        target,
        "ef" * 32,
    )
    provenance = remote_preparation_record(remote, target)
    experiment = replace(
        original.experiment,
        container=replace(original.experiment.container, image=provenance.image_path),
    )
    return RunExecutionRequest(
        create_plan(
            experiment,
            original.plan.units[0].config,
            target,
            seeds=(17,),
            preparation=preparation,
        ),
        experiment,
        source,
        root / "retrieved",
        preparation=provenance,
        remote_preparation=remote,
    )


def _submit(root: Path, kind: str, stop, run_id: RunId = slurm._RUN_ID) -> None:
    records = root / "records"
    tasks = SqliteTaskStore(records)
    service, transport, store = slurm._service(root, deque(), task_store=tasks)
    service._run_id_factory = lambda: run_id
    receipts = SubmissionReceiptStore(records)
    service._submission_receipts = receipts

    if kind == "compact":
        request = slurm._request(root)
        compact = slurm._compact_plan(request)
        request = replace(
            request,
            plan=compact,
            max_concurrent_jobs=2,
            max_workers=2,
            compact_plan=compact,
            compact_configs=(ExpandedConfig(request.plan.units[0].config),),
            worker_resources=compact.worker_resources,
            shard_outputs=True,
        )
    elif kind == "prepared":
        request = _prepared(root)
    else:
        request = slurm._request(root)

    target = slurm.DefinitionBuildTransport(PurePosixPath("/images/test.sif"))

    if run_id != slurm._RUN_ID and (root / "accepted").exists():
        target.next_job_id = 42

    def dispatch(command):
        if "sbatch" not in " ".join(command.argv):
            return target.run(command)
        phase = (
            "builder" if kind == "prepared" and target.next_job_id == 41 else "science"
        )
        stop(phase + "-dispatch")
        result = target.run(command)
        # This file represents the scheduler, not data available to recovery.
        with (root / "accepted").open("a") as log:
            log.write(f"{run_id} {phase} {result.stdout.strip()}\n")
        stop(phase + "-accepted")
        return result

    original_write = SubmissionReceiptStore._write

    def write(self, receipt, *, replace):
        phase = "builder" if self.data_dir == records / "preparation" else "science"
        if not replace:
            stop(phase + "-before-intent")
        if receipt.completed:
            stop(phase + "-id")
        original_write(self, receipt, replace=replace)
        if receipt.completed:
            stop(phase + "-receipt")

    original_update = store.update

    def publish(record, *, expected):
        original_update(record, expected=expected)
        if record.scheduler_job_ids:
            stop("run-published")

    with (
        patch.object(transport, "run", dispatch),
        patch.object(SubmissionReceiptStore, "_write", write),
        patch.object(store, "update", publish),
    ):
        service.submit_one(request)


def _run(root: Path, operation: str, point: str) -> None:
    def stop(name: str) -> None:
        if name == point:
            (root / "checkpoint").write_text(f"{operation}:{point}")
            os._exit(CRASH)  # deliberately skip context manager cleanup

    data = root / "records"
    store = JsonRunStore(data)
    if operation in {"submit", "compact", "prepared"}:
        _submit(root, operation, stop)
        return
    if operation == "campaign":

        def dispatch(source, launch, run_id, confirmed):
            if launch.name == "right":
                stop("reservation")
            _submit(
                root,
                "submit",
                stop if launch.name == "right" else lambda _: None,
                run_id,
            )
            return OperationResult.success("submit", run_id)

        with patch.object(campaigns, "_submit_campaign_child", dispatch):
            result = campaigns.campaign_submit_operation(
                _plan(root), campaign_id_factory=lambda: CAMPAIGN
            )
            raise AssertionError(result.error)
    (record,) = store.list()
    run_id = str(record.run.id)
    if operation in {"wait", "await"}:
        observation = SchedulerObservation(
            SchedulerReference(record.scheduler_job_ids[0]),
            ExecutionState.RUNNING,
            "RUNNING",
        )
        scheduler = FakeScheduler(deque(), deque([(observation,)]), deque())
        wait, selector = (
            (ops.wait_operation, run_id)
            if operation == "wait"
            else (ops.await_runs_operation, (run_id,))
        )
        result = wait(
            selector,
            store,
            scheduler=scheduler,
            transport=slurm.ScriptedTransport(deque()),
            sleeper=lambda _: stop("observed"),
        )
    elif operation == "cancel":
        scheduler = FakeScheduler(deque(), deque(), deque())

        def cancel(refs):
            (root / "cancelled").write_text(refs[0].native_id)
            stop("acknowledged")

        with patch.object(scheduler, "cancel", cancel):
            result = ops.cancel_operation(run_id, store, scheduler=scheduler)
    elif operation == "fetch":

        def transfer(request):
            stop("pending")
            return FetchResult(())

        original_update = store.update

        def update(value, *, expected):
            if value.run.retrieval_state is RetrievalState.SUCCEEDED:
                stop("before-commit")
            original_update(value, expected=expected)

        stager = FakeStager(deque(), deque())
        with (
            patch.object(stager, "fetch", transfer),
            patch.object(store, "update", update),
        ):
            result = ops.fetch_operation(
                run_id, store, root / "results", mode="copy", stager=stager
            )
    elif operation == "purge":
        receipts = PurgeReceiptStore(data)
        assert (
            Path(record.run.target.workspace).resolve()
            == (root / "workspaces").resolve()
        )
        rename = Path.rename

        def hide(path, target):
            renamed = rename(path, target)
            if path.name == "output":
                stop("after-rename")
            return renamed

        with (
            patch.object(Path, "rename", hide),
            patch.object(
                receipts,
                "replace_last",
                side_effect=lambda *args, **kwargs: stop("before-receipt"),
            ),
        ):
            result = ops.purge_operation(
                run_id, store, receipts, confirm=run_id, purger=ops.LocalPurger()
            )
    elif operation == "export":
        link = os.link

        def publish(src, dst, *args, **kwargs):
            stop("before-link")
            link(src, dst, *args, **kwargs)
            stop("after-link")

        with patch.object(os, "link", publish):
            result = export_operation(
                run_id, data, root / "bundle.tar.gz", include_results=False
            )
    elif operation == "retry":
        lineage = retries._write_lineage

        def persist(*args):
            lineage(*args)
            stop("lineage")

        with patch.object(retries, "_write_lineage", persist):
            result = retries.retry_operation(
                run_id, data, root / "targets.yaml", confirm_tasks=1
            )
            assert result.ok, result.error
            stop("finished")
    else:
        raise ValueError(operation)
    raise AssertionError(f"Missed fault {operation}:{point}: {result.error}")


if __name__ == "__main__":
    with patch(
        "rundra.adapters.ssh.SSHTransport.run",
        side_effect=AssertionError("unexpected SSH"),
    ):
        root = Path(sys.argv[1])
        assert (
            root.is_absolute() and root == Path.home() and root.name.startswith("test_")
        )
        _run(root, sys.argv[2], sys.argv[3])
