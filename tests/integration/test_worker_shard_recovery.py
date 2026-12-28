from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from rundra.adapters.slurm import render_slurm_compact_bundle_manifest
from rundra.domain.models import Command, ResourceRequest
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.orchestration.shards import extract_shard, read_shard_index
from rundra.ports import CompactSchedulerArrayRequest


@pytest.mark.parametrize("interrupted_after_rename", [False, True])
def test_restart_seals_finished_tasks_under_their_original_attempt(
    tmp_path: Path, interrupted_after_rename: bool
) -> None:
    status = tmp_path / "metadata/bundle-status"
    output = tmp_path / "output"
    shards = output / ".rundra-shards"
    finished = output / "task_000000"
    for path in (status, shards, finished, tmp_path / "runtime"):
        path.mkdir(parents=True)
    (finished / "original.txt").write_bytes(b"first attempt")
    (status / "91_0.lane-0.attempt-0.tsv").write_text(
        "RUNDRA_TASK_EVENTS\t2\n"
        "START\ttask_000000\t0\t1\tnode01\n"
        "FINISH\ttask_000000\t0\t0\t2\tnode01\n",
        encoding="utf-8",
    )
    prior = shards / "91_0.lane-0.attempt-0.tar"
    if interrupted_after_rename:
        prior.write_bytes(b"not yet sealed")
    calls = tmp_path / "calls"
    request = CompactSchedulerArrayRequest(
        TaskSpace(1, SeedRange(7, 8)),
        (
            Command(
                (
                    "sh",
                    "-c",
                    'echo "$1" >> "$2"',
                    "task",
                    "__RUNDRA_TASK_ID__",
                    str(calls),
                )
            ),
        ),
        ResourceRequest(),
        ResourceRequest(),
        tmp_path / "metadata/tasks.sh",
        worker_count=1,
        output_root=output,
        shard_root=shards,
        infrastructure_retry_limit=1,
        requeue_limit=2,
    )
    script = render_slurm_compact_bundle_manifest(request, status_root=status)
    subprocess.run(
        ["/bin/sh", "-c", script, "rundra-compact-worker", "0"],
        cwd=tmp_path,
        env={
            **os.environ,
            "SLURM_ARRAY_JOB_ID": "91",
            "SLURM_ARRAY_TASK_ID": "0",
            "SLURM_PROCID": "0",
            "SLURM_RESTART_COUNT": "1",
        },
        check=True,
        timeout=15,
    )

    assert calls.read_text(encoding="utf-8").splitlines() == ["task_000001"]
    current = shards / "91_0.lane-0.attempt-1.tar"
    for shard, task in ((prior, "task_000000"), (current, "task_000001")):
        assert shard.with_suffix(".tar.sha256").is_file()
        assert read_shard_index(shard).task_exit_codes == {task: 0}
    retrieved = tmp_path / "retrieved"
    extract_shard(prior, retrieved)
    assert (retrieved / "task_000000/original.txt").read_bytes() == b"first attempt"
