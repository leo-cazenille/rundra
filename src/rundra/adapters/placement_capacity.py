"""Conservative, read-only capacity observations for a concrete allocation."""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from rundra.adapters.node_inventory import _decode, _read, slurm_partition_nodes
from rundra.domain.models import ResourceRequest
from rundra.ports import PlacementCapacityUnknown, SchedulerPartition, Transport


def _unknown(reason: str) -> PlacementCapacityUnknown:
    return PlacementCapacityUnknown(reason)


def _count(value: object) -> int | None:
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,18}", value):
        return int(value)
    return None


def _bytes(value: object) -> int | None:
    match = re.fullmatch(r"([0-9]{1,18})([kmgt]?)b", str(value).lower())
    if match is None:
        return None
    return int(match[1]) << (10 * ("", "k", "m", "g", "t").index(match[2]))


def _shape(request: ResourceRequest) -> tuple[int, int]:
    if request.nodes != 1 or request.gpus_per_task:
        raise _unknown("GPU or multi-node placement eligibility is unknown")
    return request.tasks * request.cpus_per_task, request.memory_bytes or 0


def _fit(cpus: int, memory: int | None, width: int, needed: int) -> int:
    return (
        width * min(cpus // width, (memory or 0) // needed)
        if needed
        else width * (cpus // width)
    )


def _partition(
    name: str, count: int, total: int, allocated: int, idle: int
) -> tuple[SchedulerPartition, ...]:
    if not count or not total:
        raise _unknown("no usable scheduler capacity was reported for this request")
    return (
        SchedulerPartition(
            name,
            True,
            "up",
            None,
            "unknown",
            "(null)",
            count,
            allocated,
            idle,
            total - allocated - idle,
            total,
        ),
    )


def _object(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise _unknown("scheduler returned incomplete capacity evidence")
    return value


def slurm_placement_inventory(
    transport: Transport,
    request: ResourceRequest,
    inventory: tuple[SchedulerPartition, ...],
    *,
    scontrol: str = "scontrol",
) -> tuple[SchedulerPartition, ...]:
    """Cap partition idle CPUs at whole allocations co-located on usable nodes."""
    if request.nodes != 1:
        raise _unknown("multi-node Slurm requests require explicit targeting")
    options = request.native.get("slurm", {})
    if options.get("constraint") or options.get("gres") or options.get("reservation"):
        raise _unknown("Slurm resource constraints require explicit targeting")
    nodes = slurm_partition_nodes(transport, scontrol)
    width = request.tasks * request.cpus_per_task
    needed_gpus = request.tasks * request.gpus_per_task
    needed_memory = ((request.memory_bytes or 0) + 2**20 - 1) // 2**20 * 2**20
    capacity: dict[str, int] = {}
    seen: set[str] = set()
    for node, partitions in nodes:
        if node.name in seen:
            raise _unknown("Slurm node inventory contains duplicate nodes")
        seen.add(node.name)
        if node.availability != "available" or node.cpu_idle is None:
            continue
        if options.get("exclusive") and node.cpu_allocated != 0:
            continue
        fits = node.cpu_idle // width
        if needed_memory:
            if node.memory_total_bytes is None or node.memory_allocated_bytes is None:
                continue
            available = max(0, node.memory_total_bytes - node.memory_allocated_bytes)
            fits = min(fits, available // needed_memory)
        if needed_gpus:
            if node.gpus is None or node.gpus.allocated is None:
                continue
            fits = min(fits, (node.gpus.total - node.gpus.allocated) // needed_gpus)
        if options.get("exclusive"):
            fits = min(1, fits)
        for partition in partitions:
            capacity[partition] = capacity.get(partition, 0) + fits * width
    result = []
    for item in inventory:
        if item.cpu_idle is None or item.cpu_other is None:
            result.append(item)
            continue
        usable = min(item.cpu_idle // width * width, capacity.get(item.name, 0))
        result.append(
            replace(
                item, cpu_idle=usable, cpu_other=item.cpu_other + item.cpu_idle - usable
            )
        )
    return tuple(result)


def _pbs_enabled(value: object) -> bool:
    return str(value).casefold() == "true"


def _pbs_policy(
    attrs: dict[str, Any], request: ResourceRequest, width: int, memory: int
) -> None:
    if any(
        (key.startswith("acl_") and key.endswith("_enable") and _pbs_enabled(value))
        or key.startswith(
            ("max_run", "max_queued", "max_user_", "max_group_", "max_project_")
        )
        for key, value in attrs.items()
    ):
        raise _unknown("PBS account or queue limits cannot be evaluated for this user")
    for field in ("resources_min", "resources_max"):
        for resource, limit in _object(attrs.get(field, {})).items():
            if resource == "ncpus":
                amount, bound = width, _count(limit)
            elif resource == "mem":
                amount, bound = memory, _bytes(limit)
            elif resource == "walltime" and request.walltime is not None:
                parts = re.fullmatch(r"(\d+):([0-5]\d):([0-5]\d)", str(limit))
                amount = int(request.walltime.total_seconds())
                bound = (
                    int(parts[1]) * 3600 + int(parts[2]) * 60 + int(parts[3])
                    if parts
                    else None
                )
            else:
                raise _unknown(
                    "PBS publishes a resource constraint Rundra cannot evaluate"
                )
            if bound is None or (
                amount < bound if field == "resources_min" else amount > bound
            ):
                raise _unknown(
                    "requested allocation is outside the reported PBS resource limits"
                )


def pbs_placement_inventory(
    transport: Transport, request: ResourceRequest, *, qstat: str
) -> tuple[SchedulerPartition, ...]:
    width, memory = _shape(request)
    native = request.native.get("pbs", {})
    if native.keys() - {"queue", "priority"}:
        raise _unknown(
            "PBS native account or placement constraints require explicit targeting"
        )
    server_doc = _object(_decode(_read(transport, (qstat, "-Bf", "-F", "json"))))
    servers = _object(server_doc.get("Server"))
    if len(servers) != 1:
        raise _unknown("PBS did not identify one scheduling server")
    server = _object(next(iter(servers.values())))
    name = native.get("queue", server.get("default_queue"))
    if (
        not _pbs_enabled(server.get("scheduling"))
        or not isinstance(name, str)
        or not name
    ):
        raise _unknown("PBS scheduling is disabled or its default queue is unknown")
    queues = _object(
        _object(_decode(_read(transport, (qstat, "-Qf", "-F", "json")))).get("Queue")
    )
    queue = _object(queues.get(name))
    if queue.get("queue_type") != "Execution" or not all(
        _pbs_enabled(queue.get(key)) for key in ("enabled", "started")
    ):
        raise _unknown("PBS queue is stopped, disabled or a routing queue")
    for attrs in (server, queue):
        _pbs_policy(attrs, request, width, memory)
    nodes = _object(
        _object(_decode(_read(transport, ("pbsnodes", "-av", "-F", "json")))).get(
            "nodes"
        )
    )
    total = allocated = idle = known = 0
    for raw in nodes.values():
        node = _object(raw)
        if node.get("queue") not in (None, "", name):
            continue
        available = _object(node.get("resources_available", {}))
        assigned = _object(node.get("resources_assigned", {}))
        cpus, used = _count(available.get("ncpus")), _count(assigned.get("ncpus"))
        if cpus is None:
            continue
        total += cpus
        if used is None or used > cpus:
            continue
        state = str(node.get("state", "")).lower()
        if state not in {"free", "job-busy"}:
            continue
        allocated += used
        mem, used_mem = _bytes(available.get("mem")), _bytes(assigned.get("mem"))
        if memory and (mem is None or used_mem is None):
            continue
        known += 1
        idle += _fit(cpus - used, max(0, (mem or 0) - (used_mem or 0)), width, memory)
    # A server/queue consumable is a ceiling on top of the per-vnode fit.
    for attrs in (server, queue):
        caps = _object(attrs.get("resources_available", {}))
        assigned = _object(attrs.get("resources_assigned", {}))
        for resource, limit in caps.items():
            if resource not in {"ncpus", "mem"}:
                raise _unknown("PBS publishes an unassessed consumable resource")
            if resource == "mem" and not memory:
                continue
            parse = _count if resource == "ncpus" else _bytes
            cap, used = parse(limit), parse(assigned.get(resource))
            if cap is None or used is None:
                raise _unknown("PBS queue or server resource headroom is unknown")
            idle = min(
                idle,
                max(0, cap - used)
                // (width if resource == "ncpus" else memory)
                * width,
            )
    return _partition(name, known, total, allocated, idle)


def condor_placement_inventory(
    transport: Transport, request: ResourceRequest
) -> tuple[SchedulerPartition, ...]:
    width, memory = _shape(request)
    if request.native.get("htcondor"):
        raise _unknown("HTCondor native job constraints require an explicit match")
    attrs = (
        "Name,Machine,MyAddress,State,Activity,Start,Requirements,Cpus,Memory,SlotType,"
        "PartitionableSlot,DynamicSlot,BackfillSlot,BrokenSlotCpus,TotalSlotCpus,"
        "Draining,LastHeardFrom,ClassAdLifetime"
    )
    ads = _decode(_read(transport, ("condor_status", "-json", "-attributes", attrs)))
    if not isinstance(ads, list):
        raise _unknown("HTCondor collector returned no slot advertisements")
    now = int(datetime.now(UTC).timestamp())
    machines: dict[str, list[dict[str, Any]]] = {}
    for raw in ads:
        ad = _object(raw)
        if (
            ad.get("DynamicSlot") is True
            or str(ad.get("SlotType", "")).lower() == "dynamic"
        ):
            continue
        machine = ad.get("Machine")
        if not isinstance(machine, str) or not machine:
            raise _unknown("HTCondor slot identity is unknown")
        machines.setdefault(machine, []).append(ad)
    total = allocated = idle = known = 0
    for slots in machines.values():
        if not all(
            isinstance(slot.get("Name"), str)
            and isinstance(slot.get("MyAddress", ""), str)
            for slot in slots
        ):
            continue
        if (
            len({s.get("Name") for s in slots}) != len(slots)
            or len({s.get("MyAddress") for s in slots}) != 1
            or (
                len(slots) > 1
                and any(
                    s.get("PartitionableSlot")
                    or str(s.get("SlotType", "")).lower() == "partitionable"
                    for s in slots
                )
            )
        ):
            continue
        for slot in slots:
            stamp = _count(slot.get("LastHeardFrom"))
            lifetime = _count(slot.get("ClassAdLifetime", 900))
            if (
                stamp is None
                or lifetime is None
                or not 0 <= now - stamp <= min(lifetime, 900)
            ):
                continue
            if (
                not slot.get("Name")
                or slot.get("BackfillSlot")
                or slot.get("Draining")
                or _count(slot.get("BrokenSlotCpus", 0)) != 0
            ):
                continue
            cpus = _count(slot.get("Cpus"))
            parent = (
                slot.get("PartitionableSlot") is True
                or str(slot.get("SlotType", "")).lower() == "partitionable"
            )
            size = _count(slot.get("TotalSlotCpus")) if parent else cpus
            if size is None or cpus is None or cpus > size:
                continue
            total += size
            if slot.get("State") != "Unclaimed" or slot.get("Activity") != "Idle":
                if slot.get("State") == "Claimed":
                    allocated += size - cpus if parent else size
                continue
            allocated += size - cpus
            # A collector ad without a job context cannot establish that an
            # owner-dependent Requirements/START expression will match.
            if (
                slot.get("Requirements") is not True
                or slot.get("Start", True) is not True
            ):
                continue
            mem = _count(slot.get("Memory"))
            if memory and mem is None:
                continue
            known += 1
            fits = _fit(cpus, None if mem is None else mem * 1024**2, width, memory)
            idle += fits if parent else min(fits, width)
    if not known:
        raise _unknown(
            "no fresh, idle HTCondor slot with an unconditional match and known resources"
        )
    return _partition("pool", known, total, allocated, idle)
