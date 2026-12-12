from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from mcp.types import CallToolResult

import rundra.cli.node_operations as node_operations
import rundra.mcp_server as mcp
from rundra.adapters import node_inventory
from rundra.cli.main import main
from rundra.cli.render import render_human, result_document
from rundra.config.targets import builtin_targets_source
from rundra.domain.node_inventory import NodeCpuInfo, NodeGpuGroup, NodeGpuInventory
from rundra.ports import NodeInventoryQueryError, NodeInventoryUnavailable

_ROOT = Path(__file__).resolve().parents[2]


def test_nodes_cli_and_mcp_share_the_versioned_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            return datetime(2026, 11, 30, 12, tzinfo=UTC)

    monkeypatch.setattr(node_operations, "datetime", FixedClock)
    monkeypatch.setattr(node_inventory.socket, "gethostname", lambda: "workstation")
    monkeypatch.setattr(node_inventory.os, "cpu_count", lambda: 16)
    monkeypatch.setattr(
        node_inventory.os, "sched_getaffinity", lambda _: {0, 1, 4, 5}, raising=False
    )
    monkeypatch.setattr(
        node_inventory,
        "_local_memory_bytes",
        lambda name: 32 << 30 if name == "SC_PHYS_PAGES" else 8 << 30,
    )
    source = builtin_targets_source()
    assert (
        main(["nodes", "--target", "local", "--targets-file", str(source), "--json"])
        == 0
    )
    server = mcp.build_server(
        mcp.ServerSettings(tmp_path, tmp_path / "runs", source, (tmp_path,))
    )
    tool_result = asyncio.run(server.call_tool("list_nodes", {"target": "local"}))
    assert isinstance(tool_result, CallToolResult) and not tool_result.is_error
    expected = json.loads(
        (_ROOT / "docs/schemas/nodes-success-v1.json").read_text(encoding="utf-8")
    )
    assert (
        json.loads(capsys.readouterr().out)
        == tool_result.structured_content
        == expected
    )
    assert not (tmp_path / "runs").exists()


def test_nodes_pages_before_rendering_and_checks_exact_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Inventory:
        def node_inventory(self) -> tuple[NodeCpuInfo, ...]:
            return (
                NodeCpuInfo(
                    "node-b",
                    "node",
                    None,
                    "unavailable",
                    cpu_idle=0,
                    memory_total_bytes=128 << 30,
                    memory_allocated_bytes=16 << 30,
                    gpus=NodeGpuInventory((NodeGpuGroup("a6000", 2, 1),), 1),
                ),
                NodeCpuInfo("node-a", "node", None, "unknown"),
            )

    monkeypatch.setattr(node_operations, "scheduler_for_target", lambda *_: Inventory())
    source = builtin_targets_source()
    first = result_document(node_operations.nodes_operation(source, "local", limit=1))
    assert first["nodes"]["total"] == 2
    assert first["nodes"]["next_offset"] == 1
    assert first["nodes"]["items"][0]["name"] == "node-a"
    assert first["nodes"]["items"][0]["cpu_idle"] is None
    second = result_document(
        node_operations.nodes_operation(source, "local", limit=1, offset=1)
    )
    assert second["nodes"]["next_offset"] is None
    assert second["nodes"]["items"][0]["name"] == "node-b"
    assert second["nodes"]["items"][0]["cpu_idle"] == 0
    matched = node_operations.nodes_operation(source, "local", node="node-b")
    match = result_document(matched)
    assert match["nodes"]["total"] == 1
    item = match["nodes"]["items"][0]
    assert item["name"] == "node-b"
    assert item["memory_total_bytes"] == 128 << 30
    assert item["memory_allocated_bytes"] == 16 << 30
    assert item["gpus"] == {
        "total": 2,
        "allocated": 1,
        "models": [{"model": "a6000", "total": 2, "allocated": 1}],
    }
    assert "RAM total=128.0 GiB" in render_human(matched)
    assert "GPUs 2 x a6000 (allocated=1)" in render_human(matched)
    missing = result_document(
        node_operations.nodes_operation(source, "local", node="node")
    )
    assert missing["error"]["code"] == "NODE_NOT_FOUND"
    invalid = result_document(
        node_operations.nodes_operation(source, "local", limit=201)
    )
    assert invalid["error"]["code"] == "CLI_USAGE_ERROR"


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (NodeInventoryUnavailable, "NODE_INVENTORY_UNAVAILABLE"),
        (NodeInventoryQueryError, "NODE_INVENTORY_QUERY_FAILED"),
    ],
)
def test_nodes_returns_safe_query_errors(
    failure: type[Exception], code: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Inventory:
        def node_inventory(self) -> tuple[NodeCpuInfo, ...]:
            raise failure("private scheduler diagnostic")

    monkeypatch.setattr(node_operations, "scheduler_for_target", lambda *_: Inventory())
    document = result_document(
        node_operations.nodes_operation(builtin_targets_source(), "local")
    )
    assert document["error"]["code"] == code
    assert "private scheduler diagnostic" not in json.dumps(document)
