from __future__ import annotations

from pathlib import Path

from rundra.adapters.local import LocalTransport
from rundra.domain.models import Command, TaskId
from rundra.orchestration.hardware import (
    parse_hardware_snapshot,
    read_task_hardware,
    record_task_hardware_command,
)


def test_numeric_gpu_mask_does_not_claim_scheduler_assignment() -> None:
    sample = parse_hardware_snapshot(
        "RUNDRA_HARDWARE 1\nworker01\n2026-12-12T12:00:00Z\n1\n0\n"
        "GPU-12345678-1234-1234-1234-123456789abc, Tesla V100-SXM2-32GB, 32768, 550.54.15\n"
    )

    assert sample is not None and sample.gpu_scope == "visible_only"
    assert sample.document()["gpus"] == [
        {
            "model": "Tesla V100-SXM2-32GB",
            "memory_total_bytes": 32 << 30,
            "driver_version": "550.54.15",
        }
    ]


def test_unwritable_hardware_directory_does_not_change_task_exit(
    tmp_path: Path,
) -> None:
    metadata = tmp_path / "not-a-directory"
    metadata.touch()
    task = TaskId.from_ordinal(0)
    transport = LocalTransport()
    result = transport.run(
        record_task_hardware_command(
            Command(("sh", "-c", "printf once; exit 23")),
            metadata_root=metadata,
            task_id=str(task),
            gpu_requested=True,
        )
    )
    assert (result.exit_code, result.stdout) == (23, "once")
    assert read_task_hardware(transport, metadata, (task,)) == {}
