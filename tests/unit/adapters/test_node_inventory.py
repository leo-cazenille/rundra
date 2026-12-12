from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from rundra.adapters.htcondor import HTCondorScheduler
from rundra.adapters.pbs import OpenPBSScheduler
from rundra.adapters.slurm import SlurmScheduler
from rundra.domain.models import Command
from rundra.ports import (
    CapabilityCheck,
    CommandResult,
    NodeInventoryQueryError,
    NodeInventoryUnavailable,
    SchedulerNodeInventoryProvider,
)


class _InventoryTransport:
    def __init__(self, stdout: str, *, exit_code: int = 0, stderr: str = "") -> None:
        self.stdout = stdout
        self.stderr = stderr
        self.exit_code = exit_code
        self.calls: list[Command] = []

    def check(self) -> CapabilityCheck:
        return CapabilityCheck("test")

    def run(self, command: Command) -> CommandResult:
        self.calls.append(command)
        now = datetime.now(UTC)
        return CommandResult(
            command=command,
            exit_code=self.exit_code,
            stdout=self.stdout,
            stderr=self.stderr,
            started_at=now,
            finished_at=now,
        )


def test_slurm_capacity_and_topology_are_independent() -> None:
    transport = _InventoryTransport(
        "NodeName=big CoresPerSocket=8 CPUAlloc=8 CPUEfctv=24 CPUTot=32 "
        "NodeHostName=big.example Sockets=2 State=MIXED ThreadsPerCore=2\n"
        "NodeName=small CPUAlloc=0 CPUTot=4 State=IDLE\n"
        "NodeName=drained CPUAlloc=0 CPUTot=12 State=IDLE+DRAIN "
        "Reason=operator comment CPUAlloc=44 State=IDLE\n"
        "NodeName=special CPUAlloc=0 CPUTot=8 CoreSpecCount=2 State=IDLE\n"
        "NodeName=unknown CPUAlloc=0 CPUTot=8 State=NEW_STATE\n"
    )
    scheduler = SlurmScheduler(transport, scontrol="/opt/slurm/bin/scontrol")
    assert isinstance(scheduler, SchedulerNodeInventoryProvider)
    big, small, drained, specialized, unknown = scheduler.node_inventory()

    assert big.host == "big.example"
    assert (big.cpu_total, big.cpu_allocated, big.cpu_idle, big.logical_threads) == (
        32,
        8,
        16,
        32,
    )
    assert (small.cpu_idle, small.logical_threads) == (4, None)
    assert (drained.availability, drained.cpu_allocated, drained.cpu_idle) == (
        "unavailable",
        0,
        0,
    )
    assert specialized.cpu_idle is None
    assert unknown.cpu_idle is None
    assert [call.argv for call in transport.calls] == [
        ("/opt/slurm/bin/scontrol", "--details", "--oneliner", "show", "nodes")
    ]


def test_slurm_reports_gpu_models_and_separates_ram_measurements() -> None:
    transport = _InventoryTransport(
        "NodeName=mixed State=MIXED RealMemory=262144 AllocMem=65536 FreeMem=196000 "
        "Gres=gpu:a6000:2(S:0,1),gpu:v100:4(S:1),shard:8 "
        "GresUsed=gpu:a6000:1(IDX:0),gpu:v100:2(IDX:2,3),shard:4(0/4,4/4)\n"
        "NodeName=untyped State=ALLOCATED Gres=gpu:4 AllocTRES=cpu=8,gres/gpu=2\n"
        "NodeName=aggregate State=MIXED Gres=gpu:a6000:2,gpu:v100:2 "
        "AllocTRES=cpu=8,gres/gpu=2,gres/gpu:a6000=1\n"
        "NodeName=idle State=IDLE Gres=gpu:a6000:2 GresUsed=gpu:a6000:0(IDX:N/A)\n"
        "NodeName=cpu State=IDLE Gres=(null)\n"
        "NodeName=unknown State=DOWN Gres=gpu:v100:2 FreeMem=18446744073709551614\n"
        "NodeName=malformed State=IDLE Gres=gpu:broken RealMemory=N/A\n"
    )
    mixed, untyped, aggregate, idle, cpu, unknown, malformed = SlurmScheduler(
        transport
    ).node_inventory()
    mib = 1 << 20
    assert (mixed.memory_total_bytes, mixed.memory_allocated_bytes) == (
        262144 * mib,
        65536 * mib,
    )
    assert mixed.memory_free_bytes == 196000 * mib
    assert mixed.gpus is not None
    assert (mixed.gpus.total, mixed.gpus.allocated) == (6, 3)
    assert [(item.model, item.total, item.allocated) for item in mixed.gpus.models] == [
        ("a6000", 2, 1),
        ("v100", 4, 2),
    ]
    assert untyped.gpus is not None
    assert untyped.gpus.allocated == untyped.gpus.models[0].allocated == 2
    assert untyped.gpus.models[0].model is None
    assert aggregate.gpus is not None and aggregate.gpus.allocated == 2
    assert [item.allocated for item in aggregate.gpus.models] == [1, None]
    assert idle.gpus is not None and idle.gpus.allocated == 0
    assert cpu.gpus is not None and cpu.gpus.total == 0
    assert unknown.gpus is not None and unknown.gpus.allocated is None
    assert unknown.memory_free_bytes is None
    assert malformed.gpus is None and malformed.memory_total_bytes is None


def test_pbs_preserves_vnodes_and_unknown_counts() -> None:
    available = {"host": "physical-host", "ncpus": "8", "mem": "16gb", "ngpus": 2}
    transport = _InventoryTransport(
        json.dumps(
            {
                "nodes": {
                    "host[0]": {
                        "state": "free",
                        "resources_available": available,
                        "resources_assigned": {"ncpus": 2, "mem": "4096mb", "ngpus": 1},
                    },
                    "host[1]": {
                        "state": "offline, stale",
                        "resources_available": available,
                    },
                    "host[2]": {
                        "state": "free",
                        "resources_available": available,
                    },
                },
            }
        )
    )
    first, second, third = OpenPBSScheduler(transport).node_inventory()
    assert {item.kind for item in (first, second, third)} == {"vnode"}
    assert first.host == second.host == third.host == "physical-host"
    assert (first.cpu_total, first.cpu_allocated, first.cpu_idle) == (8, 2, 6)
    assert (second.cpu_allocated, second.cpu_idle) == (None, 0)
    assert third.cpu_idle is None
    assert first.logical_threads is None
    assert first.memory_total_bytes == 16 << 30
    assert first.memory_allocated_bytes == 4 << 30
    assert first.memory_free_bytes is None
    assert first.gpus is not None and first.gpus.allocated == 1
    assert first.gpus.models[0].model is None
    assert third.gpus is not None and third.gpus.allocated is None
    assert [call.argv for call in transport.calls] == [
        ("pbsnodes", "-av", "-F", "json")
    ]


def _slot(machine: str, slot: str, cpus: int, **fields: Any) -> dict[str, Any]:
    return {
        "Name": f"{slot}@{machine}",
        "Machine": machine,
        "Cpus": cpus,
        "State": "Unclaimed",
        "Activity": "Idle",
        **fields,
    }


def test_htcondor_never_counts_dynamic_children_twice() -> None:
    transport = _InventoryTransport(
        json.dumps(
            [
                _slot("static", "slot1", 2, Memory=4096),
                _slot(
                    "static", "slot2", 2, State="Claimed", Activity="Idle", Memory=2048
                ),
                _slot("static", "slot3", 2, Draining=True, Memory=1024),
                _slot(
                    "partitioned",
                    "slot1",
                    4,
                    PartitionableSlot=True,
                    TotalSlotCpus=8,
                    Memory=8192,
                    TotalSlotMemory=16384,
                ),
                _slot(
                    "partitioned",
                    "slot1_1",
                    4,
                    DynamicSlot=True,
                    State="Claimed",
                    Memory=8192,
                ),
                _slot("overlap", "slot1", 3, PartitionableSlot=True, TotalSlotCpus=8),
                _slot("overlap", "slot2", 3, PartitionableSlot=True, TotalSlotCpus=8),
                _slot("parent-missing", "slot1_1", 4, DynamicSlot=True),
            ]
        )
    )
    static, partitioned, overlap, parent_missing = HTCondorScheduler(
        transport
    ).node_inventory()
    assert (static.cpu_total, static.cpu_allocated, static.cpu_idle) == (6, 2, 2)
    assert (partitioned.cpu_total, partitioned.cpu_allocated, partitioned.cpu_idle) == (
        8,
        4,
        4,
    )
    assert partitioned.logical_threads is None
    assert (static.memory_total_bytes, static.memory_allocated_bytes) == (
        7 << 30,
        2 << 30,
    )
    assert (partitioned.memory_total_bytes, partitioned.memory_allocated_bytes) == (
        16 << 30,
        8 << 30,
    )
    assert partitioned.gpus is None
    for item in (overlap, parent_missing):
        assert item.availability == "unknown"
        assert (item.cpu_total, item.cpu_allocated, item.cpu_idle) == (None, None, None)
        assert item.memory_total_bytes is None
    assert len(transport.calls) == 1
    assert transport.calls[0].argv[:3] == ("condor_status", "-json", "-attributes")


@pytest.mark.parametrize(
    ("exit_code", "output", "error"),
    [
        (255, "", NodeInventoryQueryError),
        (127, "", NodeInventoryUnavailable),
        (0, '{"nodes":{},"nodes":{}}', NodeInventoryQueryError),
        (0, '{"unexpected":{}}', NodeInventoryQueryError),
    ],
)
def test_inventory_query_failure_is_not_an_empty_inventory(
    exit_code: int, output: str, error: type[Exception]
) -> None:
    transport = _InventoryTransport(output, exit_code=exit_code, stderr="secret")
    with pytest.raises(error) as raised:
        OpenPBSScheduler(transport).node_inventory()
    assert "secret" not in str(raised.value)
