"""Stop a real generated lane rather than constructing its restart files."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from rundra.adapters.slurm import render_slurm_compact_bundle_manifest
from rundra.domain.models import Command, ResourceRequest
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.orchestration.shards import (
    ShardError,
    extract_shard,
    read_verified_shard_index,
)
from rundra.ports import CompactSchedulerArrayRequest


@pytest.mark.parametrize(
    ("checkpoint", "budget"),
    [("before-finish", 0), ("before-finish", 1), ("before-checksum", 1)],
)
def test_lane_restart_obeys_durable_finish_and_retry_budget(
    tmp_path: Path, checkpoint: str, budget: int
) -> None:
    output = tmp_path / "output"
    status = tmp_path / "metadata/bundle-status"
    shards = output / ".rundra-shards"
    calls = tmp_path / "calls"
    for path in (status, shards, tmp_path / "runtime"):
        path.mkdir(parents=True)
    command = Command(
        (
            "sh",
            "-c",
            'printf "%s:%s\\n" "$1" "$SLURM_RESTART_COUNT" >> "$2"; '
            'printf "%s" "$SLURM_RESTART_COUNT" > "$3/$1/value"',
            "task",
            "__RUNDRA_TASK_ID__",
            str(calls),
            str(output),
        )
    )
    request = CompactSchedulerArrayRequest(
        TaskSpace(1, SeedRange(7, 8)),
        (command,),
        ResourceRequest(),
        ResourceRequest(),
        tmp_path / "metadata/tasks.sh",
        worker_count=1,
        output_root=output,
        shard_root=shards,
        infrastructure_retry_limit=budget,
        requeue_limit=2,
    )
    script = render_slurm_compact_bundle_manifest(request, status_root=status)
    before_finish = checkpoint == "before-finish"
    anchor = (
        "        task_status=$?"
        if before_finish
        else '      mv -- "$shard_tmp" "$shard"'
    )
    assert script.splitlines().count(anchor) == 1

    def worker(code: str, attempt: int, expected: int) -> None:
        result = subprocess.run(
            ["/bin/sh", "-c", code, "rundra-compact-worker", "0"],
            cwd=tmp_path,
            env={
                **os.environ,
                "SLURM_ARRAY_JOB_ID": "91",
                "SLURM_ARRAY_TASK_ID": "0",
                "SLURM_PROCID": "0",
                "SLURM_RESTART_COUNT": str(attempt),
            },
            check=False,
            capture_output=True,
            timeout=15,
        )
        assert result.returncode == expected, result.stderr

    worker(script.replace(anchor, anchor + "\n        exit 86"), 0, 86)
    first = "task_000000"
    second = "task_000001"
    journal = (status / "91_0.lane-0.attempt-0.tsv").read_text()
    assert journal.count("FINISH\t") == (0 if before_finish else 2)
    if not before_finish:
        with pytest.raises(ShardError, match="checksum is missing"):
            read_verified_shard_index(shards / "91_0.lane-0.attempt-0.tar")
    worker(script, 1, 0)
    # Restarting beyond the scheduler limit must not touch the lane again.
    worker(script, 3, 75)
    expected = [f"{first}:0"]
    if before_finish and budget:
        expected.append(f"{first}:1")
    expected.append(f"{second}:{int(before_finish)}")
    assert calls.read_text().splitlines() == expected

    results = tmp_path / "retrieved"
    outcomes = {}
    for archive in sorted(shards.glob("*.tar")):
        index = read_verified_shard_index(archive)
        assert outcomes.keys().isdisjoint(index.task_exit_codes)
        outcomes.update(index.task_exit_codes)
        extract_shard(archive, results)
    exhausted = before_finish and not budget
    assert outcomes == {first: 125 if exhausted else 0, second: 0}
    assert (results / second / "value").read_text() == str(int(before_finish))
    if exhausted:
        assert not (results / first / "value").exists()
    else:
        assert (results / first / "value").read_text() == str(int(before_finish))

    # A valid sidecar cannot authenticate a partial copy.
    archive = next(shards.glob("*.tar"))
    archive.chmod(0o600)
    archive.write_bytes(archive.read_bytes()[:512])
    with pytest.raises(ShardError, match="checksum mismatch"):
        read_verified_shard_index(archive)
