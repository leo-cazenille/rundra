from __future__ import annotations

import json
import os
import re
import socket
from collections.abc import Mapping
from math import prod

from rundra.domain.models import Command
from rundra.domain.node_inventory import NodeAvailability, NodeCpuInfo
from rundra.ports import NodeInventoryQueryError, NodeInventoryUnavailable, Transport

_SLURM_AVAILABLE = frozenset({"IDLE", "MIXED", "ALLOCATED", "CLOUD", "DYNAMIC_NORM"})
_SLURM_UNAVAILABLE = frozenset(
    {
        "COMPLETING",
        "DOWN",
        "DRAIN",
        "FAIL",
        "FAILING",
        "FUTURE",
        "INVALID_REG",
        "MAINT",
        "NO_RESPOND",
        "POWERED_DOWN",
        "POWERING_DOWN",
        "POWERING_UP",
        "RESERVED",
    }
)
_PBS_AVAILABLE = frozenset({"free", "job-busy"})
_PBS_UNAVAILABLE = frozenset(
    {
        "busy",
        "down",
        "job-exclusive",
        "maintenance",
        "offline",
        "offline_by_mom",
        "provisioning",
        "resv-exclusive",
        "stale",
        "unresolvable",
        "wait-provisioning",
    }
)
_CONDOR_CLAIMED = frozenset({"claimed", "matched", "preempting"})
_CONDOR_UNAVAILABLE = frozenset({"backfill", "delete", "drained", "owner", "shutdown"})
_CONDOR_ATTRIBUTES = (
    "Name,Machine,MyAddress,SlotType,PartitionableSlot,DynamicSlot,BackfillSlot,"
    "BrokenSlotCpus,State,Activity,Draining,Cpus,TotalSlotCpus"
)


def _read(transport: Transport, argv: tuple[str, ...]) -> str:
    try:
        result = transport.run(Command(argv, environment={"LC_ALL": "C"}))
    except FileNotFoundError:
        raise NodeInventoryUnavailable("Node inventory command is missing") from None
    except (OSError, RuntimeError, ValueError):
        raise NodeInventoryQueryError("Node inventory transport failed") from None
    if result.exit_code in {126, 127} or (
        result.exit_code in {1, 2}
        and re.search(
            r"(?:unknown|unrecognized|invalid|illegal) (?:option|argument)"
            r"|invalid output format|unknown output format",
            result.stderr,
            re.IGNORECASE,
        )
    ):
        raise NodeInventoryUnavailable("Node inventory command is unavailable")
    if result.exit_code != 0:
        raise NodeInventoryQueryError("Scheduler node inventory command failed")
    return result.stdout


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    document = dict(pairs)
    if len(document) != len(pairs):
        raise ValueError("Duplicate inventory fields")
    return document


def _decode(output: str) -> object:
    try:
        return json.loads(output, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        raise NodeInventoryQueryError(
            "Malformed scheduler node inventory JSON"
        ) from None


def _name(value: object) -> str | None:
    if (
        isinstance(value, str)
        and value
        and value not in {"(null)", "N/A"}
        and value.isprintable()
        and not any(c.isspace() for c in value)
    ):
        return value
    return None


def _count(value: object) -> int | None:
    if type(value) is int:
        return value if value >= 0 else None
    if (
        isinstance(value, str)
        and len(value) <= 20
        and value.isascii()
        and value.isdecimal()
    ):
        return int(value)
    return None


def _availability(
    states: set[str], available: frozenset[str], unavailable: frozenset[str]
) -> NodeAvailability:
    if states & unavailable:
        return "unavailable"
    if states and states <= available:
        return "available"
    return "unknown"


def _idle(
    availability: NodeAvailability, capacity: int | None, allocated: int | None
) -> int | None:
    if availability == "unavailable":
        return 0
    if availability == "available" and capacity is not None and allocated is not None:
        return max(0, capacity - allocated)
    return None


def local_node_inventory() -> tuple[NodeCpuInfo, ...]:
    """Observe the client host without measuring load or starting a process."""
    name = socket.gethostname()
    affinity = None
    if hasattr(os, "sched_getaffinity"):
        try:
            affinity = len(os.sched_getaffinity(0))
        except (OSError, NotImplementedError):
            pass
    return (
        NodeCpuInfo(
            name,
            "local",
            name,
            "available",
            logical_threads=os.cpu_count(),
            local_affinity_cpus=affinity,
        ),
    )


def slurm_node_inventory(
    transport: Transport, executable: str
) -> tuple[NodeCpuInfo, ...]:
    """Read configured node resources without depending on Slurm's JSON plugins."""
    output = _read(transport, (executable, "--oneliner", "show", "nodes"))
    nodes = []
    for line in output.splitlines():
        if not line.strip():
            continue
        if not line.startswith("NodeName="):
            raise NodeInventoryQueryError("Malformed Slurm node record")
        # Free-form comments and reasons can contain strings resembling fields.
        record = re.split(r" (?:Reason|Comment|Extra)=", line, maxsplit=1)[0]
        fields = dict(token.split("=", 1) for token in record.split() if "=" in token)
        name = _name(fields.get("NodeName"))
        if name is None:
            raise NodeInventoryQueryError("Slurm node record has no name")
        total = _count(fields.get("CPUTot"))
        allocated = _count(fields.get("CPUAlloc"))
        effective = _count(fields.get("CPUEfctv"))
        if (
            "CPUEfctv" not in fields
            and _count(fields.get("CoreSpecCount")) in {None, 0}
            and _name(fields.get("CPUSpecList")) is None
            and _count(fields.get("CPUErr")) in {None, 0}
        ):
            effective = total
        state = _availability(
            set(fields.get("State", "").upper().split("+")),
            _SLURM_AVAILABLE,
            _SLURM_UNAVAILABLE,
        )
        topology = tuple(
            _count(fields.get(field))
            for field in ("Sockets", "CoresPerSocket", "ThreadsPerCore")
        )
        threads = (
            prod(value for value in topology if value is not None)
            if all(value is not None and value > 0 for value in topology)
            else None
        )
        nodes.append(
            NodeCpuInfo(
                name,
                "node",
                _name(fields.get("NodeHostName")),
                state,
                total,
                allocated,
                _idle(state, effective, allocated),
                threads,
            )
        )
    return tuple(nodes)


def pbs_node_inventory(transport: Transport) -> tuple[NodeCpuInfo, ...]:
    """Use vnode identities rather than summing possibly aliased host resources."""
    document = _decode(_read(transport, ("pbsnodes", "-av", "-F", "json")))
    if not isinstance(document, dict) or not isinstance(document.get("nodes"), dict):
        raise NodeInventoryQueryError("Malformed OpenPBS vnode inventory")
    nodes = []
    for key, entry in document["nodes"].items():
        name = _name(key)
        if name is None or not isinstance(entry, dict):
            raise NodeInventoryQueryError("Malformed OpenPBS vnode record")
        available = entry.get("resources_available")
        assigned = entry.get("resources_assigned")
        total = _count(available.get("ncpus")) if isinstance(available, dict) else None
        host = _name(available.get("host")) if isinstance(available, dict) else None
        allocated = (
            _count(assigned.get("ncpus")) if isinstance(assigned, dict) else None
        )
        raw_state = entry.get("state")
        states = (
            set(re.split(r"[,\s]+", raw_state.casefold().strip()))
            if isinstance(raw_state, str)
            else set()
        )
        state = _availability(states, _PBS_AVAILABLE, _PBS_UNAVAILABLE)
        nodes.append(
            NodeCpuInfo(
                name,
                "vnode",
                host,
                state,
                total,
                allocated,
                _idle(state, total, allocated),
            )
        )
    return tuple(nodes)


def htcondor_node_inventory(transport: Transport) -> tuple[NodeCpuInfo, ...]:
    """Group slot advertisements without counting partitioned CPUs twice."""
    document = _decode(
        _read(transport, ("condor_status", "-json", "-attributes", _CONDOR_ATTRIBUTES))
    )
    if not isinstance(document, list):
        raise NodeInventoryQueryError("Malformed HTCondor slot inventory")
    machines: dict[str, list[Mapping[str, object]]] = {}
    for slot in document:
        if not isinstance(slot, dict):
            raise NodeInventoryQueryError("Malformed HTCondor slot record")
        machine = _name(slot.get("Machine"))
        if machine is None or _name(slot.get("Name")) is None:
            raise NodeInventoryQueryError("HTCondor slot record has no identity")
        machines.setdefault(machine, []).append(slot)
    return tuple(_condor_machine(name, slots) for name, slots in machines.items())


def _condor_machine(name: str, slots: list[Mapping[str, object]]) -> NodeCpuInfo:
    unknown = NodeCpuInfo(name, "machine", name, "unknown")
    roots = [
        slot
        for slot in slots
        if slot.get("DynamicSlot") is not True
        and str(slot.get("SlotType", "")).casefold() != "dynamic"
    ]
    addresses = {
        address
        for slot in roots
        if (address := _name(slot.get("MyAddress"))) is not None
    }
    if (
        not roots
        or len(addresses) > 1
        or len({slot.get("Name") for slot in roots}) != len(roots)
        or any(
            slot.get("BackfillSlot") is True
            or _count(slot.get("BrokenSlotCpus")) not in {None, 0}
            for slot in slots
        )
    ):
        return unknown
    parents = [
        slot
        for slot in roots
        if slot.get("PartitionableSlot") is True
        or str(slot.get("SlotType", "")).casefold() == "partitionable"
    ]
    if parents and len(roots) != 1:
        return unknown
    if not parents and len(roots) != len(slots):
        return unknown
    states = [_condor_availability(slot) for slot in roots]
    state: NodeAvailability = (
        "available"
        if "available" in states
        else "unknown"
        if "unknown" in states
        else "unavailable"
    )
    if parents:
        parent = parents[0]
        total = _count(parent.get("TotalSlotCpus"))
        remaining = _count(parent.get("Cpus"))
        if total is not None and remaining is not None and remaining > total:
            return unknown
        allocated = None if total is None or remaining is None else total - remaining
        return NodeCpuInfo(
            name,
            "machine",
            name,
            state,
            total,
            allocated,
            _condor_idle(parent, states[0], remaining),
        )
    totals = [_count(slot.get("Cpus")) for slot in roots]
    allocated_counts = [
        total
        if str(slot.get("State", "")).casefold() in _CONDOR_CLAIMED
        else None
        if availability == "unknown"
        else 0
        for slot, availability, total in zip(roots, states, totals, strict=True)
    ]
    idle_counts = [
        _condor_idle(slot, availability, total)
        for slot, availability, total in zip(roots, states, totals, strict=True)
    ]
    return NodeCpuInfo(
        name,
        "machine",
        name,
        state,
        _sum_known(totals),
        _sum_known(allocated_counts),
        _sum_known(idle_counts),
    )


def _sum_known(counts: list[int | None]) -> int | None:
    return (
        None if None in counts else sum(count for count in counts if count is not None)
    )


def _condor_availability(slot: Mapping[str, object]) -> NodeAvailability:
    if slot.get("Draining") is True:
        return "unavailable"
    return _availability(
        {str(slot.get("State", "")).casefold()},
        _CONDOR_CLAIMED | {"unclaimed"},
        _CONDOR_UNAVAILABLE,
    )


def _condor_idle(
    slot: Mapping[str, object], availability: NodeAvailability, remaining: int | None
) -> int | None:
    if availability == "unavailable":
        return 0
    if availability == "unknown":
        return None
    if str(slot.get("State", "")).casefold() != "unclaimed":
        return 0
    activity = slot.get("Activity")
    if not isinstance(activity, str) or not activity:
        return None
    return remaining if activity.casefold() == "idle" else 0
