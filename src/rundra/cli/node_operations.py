from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

from rundra.adapters.local import LocalTransport
from rundra.cli.capability_doctor import _transport
from rundra.config.errors import ConfigError
from rundra.config.targets import load_targets
from rundra.domain.node_inventory import NodeCpuInfo
from rundra.ports import (
    NodeInventoryQueryError,
    NodeInventoryUnavailable,
    SchedulerNodeInventoryProvider,
    Transport,
)
from rundra.results import OperationError, OperationResult
from rundra.scheduler_registry import scheduler_for_target

DEFAULT_NODE_PAGE_SIZE: Final = 50
MAX_NODE_PAGE_SIZE: Final = 200


@dataclass(frozen=True, slots=True)
class NodesValue:
    target: str
    backend: str
    observed_at: datetime
    items: tuple[NodeCpuInfo, ...]
    offset: int
    limit: int
    total: int

    @property
    def next_offset(self) -> int | None:
        end = self.offset + len(self.items)
        return end if end < self.total else None


def nodes_operation(
    source: Path,
    target_name: str,
    *,
    node: str | None = None,
    limit: int = DEFAULT_NODE_PAGE_SIZE,
    offset: int = 0,
) -> OperationResult[NodesValue]:
    """Query one target using a read-only scheduler capability."""
    if (
        type(limit) is not int
        or not 1 <= limit <= MAX_NODE_PAGE_SIZE
        or type(offset) is not int
        or offset < 0
    ):
        return OperationResult.failure(
            "nodes",
            OperationError(
                "CLI_USAGE_ERROR",
                f"Node page limit must be 1 to {MAX_NODE_PAGE_SIZE} and offset nonnegative",
            ),
        )
    if node is not None and (
        not node or not node.isprintable() or any(c.isspace() for c in node)
    ):
        return OperationResult.failure(
            "nodes", OperationError("CLI_USAGE_ERROR", "Node name must be nonblank")
        )
    try:
        target = load_targets(source).get(target_name)
    except ConfigError as error:
        return OperationResult.failure(
            "nodes",
            OperationError(
                error.code,
                error.message,
                {"source": str(error.source), "path": error.path},
            ),
        )
    if target is None:
        return OperationResult.failure(
            "nodes",
            OperationError(
                "TARGET_NOT_FOUND",
                f"Target {target_name!r} is not configured",
                {"target": target_name},
            ),
        )

    backend = target.scheduler.kind
    details = {"target": target_name, "backend": backend}
    try:
        transport: Transport = (
            LocalTransport() if target.transport.kind == "local" else _transport(target)
        )
        scheduler = scheduler_for_target(target, transport)
        if not isinstance(scheduler, SchedulerNodeInventoryProvider):
            raise NodeInventoryUnavailable("Scheduler has no node inventory")
        items = scheduler.node_inventory()
        if len({item.name for item in items}) != len(items):
            raise NodeInventoryQueryError("Scheduler returned duplicate node names")
    except NodeInventoryUnavailable:
        return OperationResult.failure(
            "nodes",
            OperationError(
                "NODE_INVENTORY_UNAVAILABLE",
                "Node inventory support or its scheduler utility is unavailable",
                details,
            ),
        )
    except (NodeInventoryQueryError, OSError, ValueError):
        return OperationResult.failure(
            "nodes",
            OperationError(
                "NODE_INVENTORY_QUERY_FAILED",
                "Could not read node inventory from the configured target",
                details,
            ),
        )
    observed_at = datetime.now(UTC)
    if node is not None:
        items = tuple(item for item in items if item.name == node)
        if not items:
            return OperationResult.failure(
                "nodes",
                OperationError(
                    "NODE_NOT_FOUND",
                    f"Node {node!r} is not visible in the target inventory",
                    {**details, "node": node},
                ),
            )
    ordered = sorted(items, key=lambda item: item.name)
    return OperationResult.success(
        "nodes",
        NodesValue(
            target_name,
            backend,
            observed_at,
            tuple(ordered[offset : offset + limit]),
            offset,
            limit,
            len(ordered),
        ),
    )
