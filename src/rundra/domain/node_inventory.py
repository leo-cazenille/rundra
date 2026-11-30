from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

type NodeKind = Literal["node", "vnode", "machine", "local"]
type NodeAvailability = Literal["available", "unavailable", "unknown"]


@dataclass(frozen=True, slots=True)
class NodeCpuInfo:
    """One scheduler-visible node or the client host for local execution."""

    name: str
    kind: NodeKind
    host: str | None
    availability: NodeAvailability
    cpu_total: int | None = None
    cpu_allocated: int | None = None
    cpu_idle: int | None = None
    logical_threads: int | None = None
    local_affinity_cpus: int | None = None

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
