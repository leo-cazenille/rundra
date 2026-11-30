from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

type MemoryScope = Literal[
    "max_task_rss", "max_process_rss", "job_reported", "job_peak"
]


@dataclass(frozen=True, slots=True)
class ResourceUsage:
    """Measured resources for one allocation or one logical Task launch."""

    source: str
    cpu_seconds: float | None = None
    elapsed_seconds: float | None = None
    memory_bytes: int | None = None
    memory_scope: MemoryScope | None = None
    allocated_cpus: int | None = None
    average_task_cpu_seconds: float | None = None
    native_cpu_percent: float | None = None

    @property
    def has_measurements(self) -> bool:
        return any(
            value is not None
            for value in (
                self.cpu_seconds,
                self.elapsed_seconds,
                self.memory_bytes,
                self.average_task_cpu_seconds,
                self.native_cpu_percent,
            )
        )
