from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

type NodeKind = Literal["node", "vnode", "machine", "local"]
type NodeAvailability = Literal["available", "unavailable", "unknown"]


@dataclass(frozen=True, slots=True)
class NodeGpuGroup:
    """Scheduler GPU units of one advertised model (or no model label)."""

    model: str | None
    total: int
    allocated: int | None = None

    def __post_init__(self) -> None:
        if self.model is not None and (
            not self.model
            or not self.model.isprintable()
            or any(c.isspace() for c in self.model)
        ):
            raise ValueError("GPU model must be a nonblank scheduler label")
        if type(self.total) is not int or self.total < 0:
            raise ValueError("GPU count must be nonnegative")
        _validate_allocation(self.allocated, self.total)


@dataclass(frozen=True, slots=True)
class NodeGpuInventory:
    """Known configured GPU inventory with optional whole-unit allocation counts."""

    models: tuple[NodeGpuGroup, ...]
    allocated: int | None = None

    def __post_init__(self) -> None:
        if len({item.model for item in self.models}) != len(self.models):
            raise ValueError("GPU model labels must be unique")
        _validate_allocation(self.allocated, self.total)

    @property
    def total(self) -> int:
        return sum(item.total for item in self.models)


def _validate_allocation(allocated: int | None, total: int) -> None:
    if allocated is not None and (
        type(allocated) is not int or not 0 <= allocated <= total
    ):
        raise ValueError("GPU allocation must be within the configured count")


@dataclass(frozen=True, slots=True)
class NodeCpuInfo:
    """Resource inventory for one scheduler-visible node or the local host."""

    name: str
    kind: NodeKind
    host: str | None
    availability: NodeAvailability
    cpu_total: int | None = None
    cpu_allocated: int | None = None
    cpu_idle: int | None = None
    logical_threads: int | None = None
    local_affinity_cpus: int | None = None
    memory_total_bytes: int | None = None
    memory_allocated_bytes: int | None = None
    memory_free_bytes: int | None = None
    gpus: NodeGpuInventory | None = None

    def __post_init__(self) -> None:
        for name in (self.name,) if self.host is None else (self.name, self.host):
            if not name or not name.isprintable() or any(c.isspace() for c in name):
                raise ValueError("Node identities must be nonblank printable names")
        for count in (
            self.cpu_total,
            self.cpu_allocated,
            self.cpu_idle,
            self.logical_threads,
            self.local_affinity_cpus,
        ):
            if count is not None and (type(count) is not int or count < 0):
                raise ValueError("Node CPU counts must be nonnegative or unknown")
        for size in (
            self.memory_total_bytes,
            self.memory_allocated_bytes,
            self.memory_free_bytes,
        ):
            if size is not None and (type(size) is not int or size < 0):
                raise ValueError("Node RAM sizes must be nonnegative or unknown")
