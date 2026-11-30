from __future__ import annotations

import json
from collections import deque
from datetime import UTC, datetime

import pytest

from rundra.adapters.placement_capacity import (
    condor_placement_inventory,
    pbs_placement_inventory,
)
from rundra.domain.models import Command, ResourceRequest
from rundra.ports import CapabilityCheck, CommandResult, PlacementCapacityUnknown


class Inventory:
    def __init__(self, *docs: object) -> None:
        self.docs = deque(docs)
        self.commands: list[tuple[str, ...]] = []

    def check(self) -> CapabilityCheck:
        return CapabilityCheck("test")

    def run(self, command: Command) -> CommandResult:
        self.commands.append(command.argv)
        at = datetime.now(UTC)
        return CommandResult(command, 0, json.dumps(self.docs.popleft()), "", at, at)


def test_pbs_uses_live_queue_headroom_and_whole_vnode_fit() -> None:
    server = {"Server": {"site": {"scheduling": True, "default_queue": "workq"}}}
    q = {
        "queue_type": "Execution",
        "started": "True",
        "enabled": True,
        "resources_available": {"ncpus": 8},
        "resources_assigned": {"ncpus": 5},
    }
    node = {
        "state": "free",
        "resources_available": {"ncpus": 64, "mem": "8gb"},
        "resources_assigned": {"ncpus": 2, "mem": "1gb"},
    }
    transport = Inventory(
        server,
        {"Queue": {"workq": q}},
        {
            "nodes": {
                "a": node,
                "b": {**node, "queue": "private"},
                "c": {**node, "state": "offline"},
            }
        },
    )
    (item,) = pbs_placement_inventory(
        transport, ResourceRequest(cpus_per_task=2, memory_bytes=1024**3), qstat="qstat"
    )
    assert item.name == "workq" and item.cpu_idle == 2
    assert [command[0] for command in transport.commands] == [
        "qstat",
        "qstat",
        "pbsnodes",
    ]


@pytest.mark.parametrize(
    "policy",
    [
        {"acl_group_enable": True},
        {"max_run_res": {"ncpus": "[u:PBS_GENERIC=20]"}},
        {"queue_type": "Route"},
        {"started": False},
    ],
)
def test_pbs_does_not_guess_queue_admission(policy: dict[str, object]) -> None:
    queue = {"queue_type": "Execution", "enabled": True, "started": True, **policy}
    transport = Inventory(
        {"Server": {"s": {"scheduling": True, "default_queue": "q"}}},
        {"Queue": {"q": queue}},
    )
    with pytest.raises(PlacementCapacityUnknown):
        pbs_placement_inventory(transport, ResourceRequest(), qstat="qstat")


def test_condor_ignores_dynamic_children_and_evaluates_fit() -> None:
    stamp = int(datetime.now(UTC).timestamp())
    slot = {
        "Name": "slot1@n",
        "Machine": "n",
        "Cpus": 20,
        "Memory": 2048,
        "PartitionableSlot": True,
        "TotalSlotCpus": 32,
        "Requirements": True,
        "State": "Unclaimed",
        "Activity": "Idle",
        "LastHeardFrom": stamp,
    }
    rows = [slot, {**slot, "Name": "slot1_1@n", "DynamicSlot": True}]
    (item,) = condor_placement_inventory(
        Inventory(rows), ResourceRequest(cpus_per_task=2, memory_bytes=1024**3)
    )
    assert (item.cpu_total, item.cpu_allocated, item.cpu_idle) == (32, 12, 4)
    for patch in (
        {"Requirements": "TARGET.Owner == other"},
        {"LastHeardFrom": 0},
        {"Memory": None},
        {"Draining": True},
    ):
        with pytest.raises(PlacementCapacityUnknown):
            condor_placement_inventory(
                Inventory([{**slot, **patch}]), ResourceRequest(memory_bytes=1024**3)
            )
