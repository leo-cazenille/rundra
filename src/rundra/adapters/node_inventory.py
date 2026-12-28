from __future__ import annotations

import json
import os
import re
import socket
from collections.abc import Mapping
from math import prod

from rundra.domain.models import Command
from rundra.domain.node_inventory import (
    NodeAvailability,
    NodeCpuInfo,
    NodeGpuGroup,
    NodeGpuInventory,
)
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
    "BrokenSlotCpus,BrokenSlotMemory,State,Activity,Draining,Cpus,TotalSlotCpus,"
    "Memory,TotalSlotMemory"
)
_MIB = 1 << 20
_GPU_GRES = re.compile(r"gpu(?::([a-zA-Z0-9_.-]+))?:([0-9]{1,20})(?:\([^()]*\))*")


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


def _local_memory_bytes(pages_name: str) -> int | None:
    try:
        pages = os.sysconf(pages_name)
        page_size = os.sysconf("SC_PAGE_SIZE")
    except (AttributeError, OSError, ValueError):
        return None
    return pages * page_size if pages >= 0 and page_size > 0 else None


def _mib_bytes(value: object) -> int | None:
    count = _count(value)
    if count is None or count >= (1 << 64) - 2:
        return None
    return count * _MIB


def _slurm_gpu_counts(gres: str | None) -> dict[str | None, int] | None:
    if gres is None:
        return None
    if gres in {"", "(null)"}:
        return {}
    counts: dict[str | None, int] = {}
    # Socket and allocated device index lists can themselves contain commas.
    for token in re.split(r",(?=[^()]*(?:\(|$))", gres):
        if re.match(r"gpu(?=$|[:(])", token) is None:
            continue
        match = _GPU_GRES.fullmatch(token)
        if match is None:
            return None
        model = match[1]
        counts[model] = counts.get(model, 0) + int(match[2])
    return counts


def _slurm_allocated_gpu_tres(value: str) -> dict[str | None, int] | None:
    entries = []
    for token in value.split(","):
        key, separator, count = token.partition("=")
        if (key == "gres/gpu" or key.startswith("gres/gpu:")) and separator:
            entries.append(f"{key.removeprefix('gres/')}:{count}")
    return _slurm_gpu_counts(",".join(entries)) if entries else None


def _slurm_gpu_inventory(fields: Mapping[str, str]) -> NodeGpuInventory | None:
    configured = _slurm_gpu_counts(fields.get("Gres"))
    if configured is None or (None in configured and len(configured) > 1):
        return None
    configured = {model: count for model, count in configured.items() if count > 0}
    if not configured:
        return NodeGpuInventory((), 0)
    used = _slurm_gpu_counts(fields.get("GresUsed"))
    detailed = used is not None
    if used is None:
        used = _slurm_allocated_gpu_tres(fields.get("AllocTRES", ""))
    allocated = None
    if used is not None:
        allocated = used.get(None)
        if allocated is None and detailed:
            allocated = sum(used.values())
        if allocated is not None and allocated > sum(configured.values()):
            allocated, used = None, None
    models = []
    for model, count in sorted(configured.items(), key=lambda item: item[0] or ""):
        observed = None
        if allocated == 0 or len(configured) == 1:
            observed = allocated
        if observed is None and used is not None:
            observed = used.get(model)
            if observed is None and detailed and used.keys() <= configured.keys():
                observed = 0
        models.append(
            NodeGpuGroup(
                model,
                count,
                observed if observed is not None and observed <= count else None,
            )
        )
    return NodeGpuInventory(tuple(models), allocated)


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
            memory_total_bytes=_local_memory_bytes("SC_PHYS_PAGES"),
            memory_free_bytes=_local_memory_bytes("SC_AVPHYS_PAGES"),
        ),
    )


def slurm_node_inventory(
    transport: Transport, executable: str
) -> tuple[NodeCpuInfo, ...]:
    """Read configured node resources without depending on Slurm's JSON plugins."""
    return tuple(node for node, _ in slurm_partition_nodes(transport, executable))


def slurm_partition_nodes(
    transport: Transport, executable: str
) -> tuple[tuple[NodeCpuInfo, frozenset[str]], ...]:
    """Keep partition membership alongside each scheduler-visible node."""
    output = _read(transport, (executable, "--details", "--oneliner", "show", "nodes"))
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
        partitions = frozenset(fields.get("Partitions", "").split(","))
        node = NodeCpuInfo(
            name,
            "node",
            _name(fields.get("NodeHostName")),
            state,
            total,
            allocated,
            _idle(state, effective, allocated),
            threads,
            memory_total_bytes=_mib_bytes(fields.get("RealMemory")),
            memory_allocated_bytes=_mib_bytes(fields.get("AllocMem")),
            memory_free_bytes=_mib_bytes(fields.get("FreeMem")),
            gpus=_slurm_gpu_inventory(fields),
        )
        nodes.append((node, partitions))
    return tuple(nodes)


def _pbs_memory_bytes(value: object) -> int | None:
    match = re.fullmatch(r"([0-9]{1,18})([kmgt]?)b", str(value).lower())
    if match is None:
        return None
    return int(match[1]) << (10 * ("", "k", "m", "g", "t").index(match[2]))


def _pbs_gpu_inventory(
    total: int | None, allocated: int | None
) -> NodeGpuInventory | None:
    if total is None:
        return None
    if total == 0:
        return NodeGpuInventory((), 0)
    if allocated is not None and allocated > total:
        allocated = None
    return NodeGpuInventory((NodeGpuGroup(None, total, allocated),), allocated)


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
        raw_available = entry.get("resources_available")
        raw_assigned = entry.get("resources_assigned")
        available = raw_available if isinstance(raw_available, dict) else {}
        assigned = raw_assigned if isinstance(raw_assigned, dict) else {}
        total = _count(available.get("ncpus"))
        host = _name(available.get("host"))
        allocated = _count(assigned.get("ncpus"))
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
                memory_total_bytes=_pbs_memory_bytes(available.get("mem")),
                memory_allocated_bytes=_pbs_memory_bytes(assigned.get("mem")),
                gpus=_pbs_gpu_inventory(
                    _count(available.get("ngpus")), _count(assigned.get("ngpus"))
                ),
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
        memory_total = _mib_bytes(parent.get("TotalSlotMemory"))
        memory_remaining = _mib_bytes(parent.get("Memory"))
        memory_allocated = None
        if (
            memory_total is not None
            and memory_remaining is not None
            and memory_remaining <= memory_total
            and _count(parent.get("BrokenSlotMemory")) in {None, 0}
        ):
            memory_allocated = memory_total - memory_remaining
        return NodeCpuInfo(
            name,
            "machine",
            name,
            state,
            total,
            allocated,
            _condor_idle(parent, states[0], remaining),
            memory_total_bytes=memory_total,
            memory_allocated_bytes=memory_allocated,
        )
    totals = [_count(slot.get("Cpus")) for slot in roots]
    memory_totals = [_mib_bytes(slot.get("Memory")) for slot in roots]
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
        _condor_allocated(roots, states, totals),
        _sum_known(idle_counts),
        memory_total_bytes=_sum_known(memory_totals),
        memory_allocated_bytes=_condor_allocated(roots, states, memory_totals),
    )


def _condor_allocated(
    slots: list[Mapping[str, object]],
    states: list[NodeAvailability],
    totals: list[int | None],
) -> int | None:
    return _sum_known(
        [
            total
            if str(slot.get("State", "")).casefold() in _CONDOR_CLAIMED
            else None
            if availability == "unknown"
            else 0
            for slot, availability, total in zip(slots, states, totals, strict=True)
        ]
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
