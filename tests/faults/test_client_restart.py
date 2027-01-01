from __future__ import annotations

import json
import os
import subprocess
import sys
import tarfile
from collections import deque
from importlib.resources import files
from pathlib import Path

import pytest
import yaml

from rundra.cli import operations as ops
from rundra.cli.export_operations import export_operation
from rundra.cli.retry_operations import LINEAGE_DIRECTORY, retry_operation
from rundra.domain.models import Artifact, ArtifactKind, RunId
from rundra.domain.purge import PurgeOutcome
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.persistence import JsonRunStore
from rundra.persistence.purge_store import PurgeReceiptStore
from rundra.ports import FetchResult, SchedulerObservation, SchedulerReference
from tests.fakes import FakeScheduler, FakeStager
from tests.faults.client import lose_client
from tests.integration.test_fake_slurm_lifecycle import (
    _RUN_ID,
    ScriptedTransport,
    _request,
    _service,
)


def _submitted(root: Path):
    service, _, store = _service(root, deque([(0, "42\n", "")]))
    service.submit_one(_request(root))
    return store


def _terminal(root: Path):
    store = _submitted(root)
    result = ops.status_operation(
        str(_RUN_ID),
        store,
        scheduler=_scheduler(ExecutionState.SUCCEEDED),
        transport=ScriptedTransport(deque()),
    )
    assert result.ok, result.error
    return store.load(_RUN_ID)


def _scheduler(state: ExecutionState) -> FakeScheduler:
    observed = SchedulerObservation(
        SchedulerReference("42"), state, state.value, exit_code=0
    )
    return FakeScheduler(deque(), deque([(observed,)]), deque())


@pytest.mark.parametrize("operation", ["wait", "await"])
def test_watcher_process_dies_after_first_observation(
    tmp_path: Path, operation: str
) -> None:
    _submitted(tmp_path)
    lose_client(tmp_path, operation, "observed")
    store = JsonRunStore(tmp_path / "records")
    latest = store.load(_RUN_ID)
    assert latest.run.state is ExecutionState.RUNNING
    assert latest.scheduler_job_ids == ("42",)
    scheduler = _scheduler(ExecutionState.SUCCEEDED)
    run_id = str(_RUN_ID)
    watch, selector = (
        (ops.wait_operation, run_id)
        if operation == "wait"
        else (ops.await_runs_operation, (run_id,))
    )
    result = watch(
        selector,
        store,
        scheduler=scheduler,
        transport=ScriptedTransport(deque()),
        timeout=5,
    )
    assert result.ok, result.error
    assert store.load(_RUN_ID).run.state is ExecutionState.SUCCEEDED
    assert scheduler.query_calls == [(SchedulerReference("42"),)]
    assert not scheduler.cancel_calls and not scheduler.submit_calls


def test_cancel_after_lost_reply_observes_original_job_first(tmp_path: Path) -> None:
    _submitted(tmp_path)
    lose_client(tmp_path, "cancel", "acknowledged")
    store = JsonRunStore(tmp_path / "records")
    assert (tmp_path / "cancelled").read_text() == "42"
    assert store.load(_RUN_ID).run.state is ExecutionState.SUBMITTED
    scheduler = _scheduler(ExecutionState.CANCELLED)
    result = ops.status_operation(
        str(_RUN_ID), store, scheduler=scheduler, transport=ScriptedTransport(deque())
    )
    assert result.ok, result.error
    assert result.value.state is ExecutionState.CANCELLED
    assert ops.cancel_operation(str(_RUN_ID), store, scheduler=scheduler).ok
    assert not scheduler.cancel_calls and not scheduler.submit_calls


@pytest.mark.parametrize("point", ["pending", "before-commit"])
def test_fetch_restart_requires_fresh_evidence(tmp_path: Path, point: str) -> None:
    original = _terminal(tmp_path)
    lose_client(tmp_path, "fetch", point)
    store = JsonRunStore(tmp_path / "records")
    interrupted = store.load(_RUN_ID)
    assert interrupted.run.retrieval_state is RetrievalState.PENDING
    assert interrupted.artifacts == original.artifacts
    path = tmp_path / "results/output/real.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{}")
    stager = FakeStager(
        deque(),
        deque(
            [
                OSError("interrupted copy"),
                FetchResult((Artifact(ArtifactKind.RAW_RESULT, path, size_bytes=2),)),
            ]
        ),
    )

    def fetch():
        return ops.fetch_operation(
            str(_RUN_ID), store, tmp_path / "results", stager=stager, mode="copy"
        )

    failed = fetch()
    assert failed.error and failed.error.code == "RESULT_RETRIEVAL_FAILED"
    assert store.load(_RUN_ID).run.retrieval_state is RetrievalState.FAILED
    assert store.load(_RUN_ID).artifacts == original.artifacts
    recovered = fetch()
    assert recovered.ok, recovered.error
    saved = store.load(_RUN_ID)
    assert saved.run.retrieval_state is RetrievalState.SUCCEEDED
    assert [
        item.path for item in saved.artifacts if item.kind is ArtifactKind.RAW_RESULT
    ] == [path]
    assert len(stager.fetch_calls) == 2


@pytest.mark.parametrize("point", ["before-link", "after-link"])
def test_export_publishes_all_or_nothing(tmp_path: Path, point: str) -> None:
    original = _terminal(tmp_path)
    lose_client(tmp_path, "export", point)
    data = tmp_path / "records"
    archive = tmp_path / "bundle.tar.gz"
    assert archive.exists() == (point == "after-link")
    previous = archive.read_bytes() if archive.exists() else None
    again = export_operation(str(_RUN_ID), data, archive, include_results=False)
    if previous is not None:
        assert again.error and again.error.code == "EXPORT_DESTINATION_EXISTS"
        assert archive.read_bytes() == previous
    else:
        assert again.ok, again.error
    with tarfile.open(archive) as bundle:
        manifest = json.load(bundle.extractfile("manifest.json"))
        assert manifest["run_ids"] == [str(_RUN_ID)]
        assert set(bundle.getnames()) == set(manifest["files"]) | {"manifest.json"}
    assert JsonRunStore(data).load(_RUN_ID) == original


@pytest.fixture
def local_failure(tmp_path: Path):
    source = tmp_path / "project"
    source.mkdir()
    experiment = source / "experiment.yaml"
    experiment.write_text("""\
version: 1
experiment: {name: fault-test}
command:
  argv: [python3, payload.py, "{config}", "{seed}", /workspace/output/result.json]
resources: {memory: 16MiB, walltime: "00:01:00"}
outputs: {include: [result.json]}
""")
    (source / "payload.py").write_text(
        "import sys\nfrom pathlib import Path\nPath(sys.argv[3]).write_text(sys.argv[2])\nsys.exit(19)\n"
    )
    (source / "config.yaml").write_text("original: true\n")
    target = tmp_path / "targets.yaml"
    settings = yaml.safe_load(
        files("rundra").joinpath("defaults", "targets.yaml").read_text()
    )
    settings["targets"]["local"]["workspace"] = str(tmp_path / "workspaces")
    target.write_text(yaml.safe_dump(settings))
    data = tmp_path / "records"
    result = subprocess.run(
        (
            sys.executable,
            "-m",
            "rundra",
            "run",
            str(experiment),
            "--target",
            "local",
            "--targets-file",
            str(target),
            "--seed",
            "17",
            "--destination",
            str(tmp_path / "copy"),
            "--data-dir",
            str(data),
            "--json",
        ),
        capture_output=True,
        check=False,
        text=True,
        timeout=30,
        env={**os.environ, "HOME": str(tmp_path)},
    )
    assert result.returncode == 2, result.stderr or result.stdout
    record = JsonRunStore(data).load(RunId(json.loads(result.stdout)["run"]["run_id"]))
    assert record.run.state is ExecutionState.FAILED
    return record


@pytest.mark.parametrize("point", ["lineage", "finished"])
def test_retry_interruption_keeps_parent_and_exact_child_identity(
    tmp_path: Path, local_failure, point: str
) -> None:
    data = tmp_path / "records"
    parent = local_failure
    lose_client(tmp_path, "retry", point)
    store = JsonRunStore(data)
    (lineage,) = (data / LINEAGE_DIRECTORY).glob("run_*.json")
    document = json.loads(lineage.read_text())
    assert document["parent_run_id"] == str(parent.run.id)
    assert [(item["parent_task_id"], item["seed"]) for item in document["tasks"]] == [
        ("task_000000", 17)
    ]
    records = store.list()
    assert store.load(parent.run.id) == parent
    if point == "lineage":
        assert len(records) == 1
    else:
        assert len(records) == 2
        child = store.load(RunId(document["run_id"]))
        assert child.scheduler_metadata["retry_parent_run_id"] == str(parent.run.id)
        assert [task.seed for task in child.run.tasks] == [17]
        assert child.run.state is ExecutionState.FAILED
    # A new confirmed retry is a new request. Only preview here.
    preview = retry_operation(str(parent.run.id), data, tmp_path / "targets.yaml")
    assert preview.ok and preview.value.run_id is None
    assert store.list() == records


@pytest.mark.parametrize(
    ("point", "outcome"),
    [
        ("after-rename", PurgeOutcome.RESUMED),
        ("before-receipt", PurgeOutcome.ALREADY_ABSENT),
    ],
)
def test_purge_interruption_preserves_confirmation_boundary(
    tmp_path: Path, local_failure, point: str, outcome: PurgeOutcome
) -> None:
    data = tmp_path / "records"
    parent = local_failure
    run_id = parent.run.id
    root = tmp_path / "workspaces/runs" / str(run_id)
    assert (root / "output").is_dir()
    retained = root / "source/payload.py"
    payload = retained.read_bytes()
    lose_client(tmp_path, "purge", point)
    receipts = PurgeReceiptStore(data)
    assert receipts.load(run_id).attempts[-1].outcome is PurgeOutcome.PENDING
    assert not (root / "output").exists()
    store = JsonRunStore(data)
    denied = ops.purge_operation(str(run_id), store, receipts, workspace=True)
    assert denied.error and denied.error.code == "PURGE_CONFIRMATION_REQUIRED"
    result = ops.purge_operation(str(run_id), store, receipts, confirm=str(run_id))
    assert result.ok, result.error
    assert receipts.load(run_id).attempts[-1].outcome is outcome
    assert retained.read_bytes() == payload
    assert store.load(run_id) == parent
