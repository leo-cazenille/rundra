from dataclasses import replace
from pathlib import Path

import pytest

from rundra.adapters import placement_capacity
from rundra.cli.placement_operations import _allocate_seeds, placement_plan_operation
from rundra.domain.models import ResourceRequest
from rundra.domain.node_inventory import NodeCpuInfo, NodeGpuGroup, NodeGpuInventory
from rundra.results import OperationResult
from tests.unit.adapters.test_placement_capacity import Inventory
from tests.unit.cli.test_placement_operations import _inputs, _partition


def test_whole_allocations_must_fit_the_same_slurm_node(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    node = NodeCpuInfo(
        "n1",
        "node",
        None,
        "available",
        8,
        0,
        8,
        memory_total_bytes=8 * 1024**3,
        memory_allocated_bytes=0,
        gpus=NodeGpuInventory((NodeGpuGroup("A100", 2),), 1),
    )
    nodes = (
        (node, {"cpu"}),
        (replace(node, name="n2", cpu_idle=1, cpu_allocated=7), {"cpu"}),
        (replace(node, name="n3", memory_allocated_bytes=8 * 1024**3), {"cpu"}),
        (replace(node, name="n4", gpus=None), {"cpu"}),
        (replace(node, name="n5"), {"other"}),
        (replace(node, name="n6", availability="unavailable"), {"cpu"}),
    )
    monkeypatch.setattr(placement_capacity, "slurm_partition_nodes", lambda *_: nodes)
    request = ResourceRequest(cpus_per_task=2, gpus_per_task=1, memory_bytes=1024**3)
    (observed,) = placement_capacity.slurm_placement_inventory(
        Inventory(), request, (_partition(idle=32, allocated=8),)
    )
    assert observed.cpu_idle == 2
    assert observed.cpu_other == 30
    assert observed.utilization_percent == 20


def test_placement_survives_unreachable_target_and_rejects_short_partition(
    tmp_path: Path,
) -> None:
    experiment, targets, project = _inputs(tmp_path)

    def observe(_: Path, name: str):
        if name == "alpha":
            raise OSError("timeout")
        item = _partition(idle=8, allocated=0)
        if name == "beta":
            item = replace(item, max_walltime_seconds=60)
        return OperationResult.success("plan", (item,))

    result = placement_plan_operation(
        experiment,
        targets_file=targets,
        project_file=project,
        seeds="3:7",
        observer=observe,
    )
    assert result.value and result.value.placement
    assert result.value.placement.selected_targets == ("gamma",)
    assert "walltime" in result.value.placement.targets[1].reason


@pytest.mark.parametrize(
    ("count", "weights", "expected"),
    [(9, (8, 1), (8, 1)), (10, (5, 3, 2), (5, 3, 2)), (4, (100, 1, 1), (2, 1, 1))],
)
def test_seed_apportionment_preserves_exact_fit_and_nonempty_ranges(
    count: int, weights: tuple[int, ...], expected: tuple[int, ...]
) -> None:
    assert _allocate_seeds(count, weights) == expected
