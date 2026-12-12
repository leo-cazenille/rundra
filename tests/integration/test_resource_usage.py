from __future__ import annotations

import asyncio
import json
import shutil
import tarfile
from pathlib import Path

import pytest
from mcp.types import CallToolResult

from rundra.adapters.local import LocalTransport
from rundra.cli.export_operations import export_operation
from rundra.cli.main import main
from rundra.config.targets import builtin_targets_source
from rundra.domain.models import Command, TaskId
from rundra.mcp_server import ServerSettings, build_server
from rundra.orchestration.task_usage import measure_task_command, read_task_usage

_EXAMPLE = Path(__file__).resolve().parents[2] / "examples/minimal"


@pytest.mark.skipif(not Path("/usr/bin/time").is_file(), reason="GNU Time is optional")
def test_local_opt_in_records_usage_and_preserves_cli_mcp_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    project = tmp_path / "project"
    project.mkdir()
    for name in ("config.yaml", "main.py"):
        shutil.copy2(_EXAMPLE / name, project / name)
    experiment = project / "experiment.yaml"
    experiment.write_text(
        (_EXAMPLE / "experiment.yaml")
        .read_text(encoding="utf-8")
        .replace("version: 1", "version: 2", 1)
        + "\nmeasure_tasks: true\n",
        encoding="utf-8",
    )
    records = tmp_path / "records"
    targets = builtin_targets_source()
    common = [
        str(experiment),
        "--config",
        str(project / "config.yaml"),
        "--target",
        "local",
        "--targets-file",
        str(targets),
        "--seed",
        "17",
        "--source-root",
        str(project),
        "--json",
    ]
    assert main(["plan", *common]) == 0
    assert json.loads(capsys.readouterr().out)["plan"]["measure_tasks"] is True
    assert (
        main(
            [
                "run",
                *common,
                "--data-dir",
                str(records),
                "--destination",
                str(tmp_path / "out"),
            ]
        )
        == 0
    )
    run = json.loads(capsys.readouterr().out)["run"]
    assert run["state"] == "SUCCEEDED"
    run_id = run["run_id"]
    record_path = records / f"{run_id}.json"
    before = record_path.read_bytes()
    assert main(["usage", run_id, "--tasks", "--data-dir", str(records), "--json"]) == 0
    document = json.loads(capsys.readouterr().out)
    sample = document["usage"]["items"][0]
    assert sample["id"] == "task_000000"
    assert sample["status"] == "available"
    assert sample["source"] == "gnu_time"
    assert sample["memory_scope"] == "max_process_rss"
    assert sample["memory_bytes"] > 0
    assert sample["cpu_seconds"] >= 0
    assert sample["elapsed_seconds"] >= 0
    server = build_server(ServerSettings(project, records, targets, (tmp_path,)))
    result = asyncio.run(
        server.call_tool("get_usage", {"run_id": run_id, "tasks": True})
    )
    assert isinstance(result, CallToolResult) and not result.is_error
    mcp_document = result.structured_content
    assert mcp_document is not None
    assert mcp_document["usage"]["items"] == document["usage"]["items"]
    assert record_path.read_bytes() == before
    assert (tmp_path / "out/results/result-17.json").is_file()
    assert (
        main(
            [
                "inspect",
                run_id,
                "--summary",
                "--hardware",
                "--data-dir",
                str(records),
                "--json",
            ]
        )
        == 0
    )
    hardware = json.loads(capsys.readouterr().out)["hardware"]
    assert hardware["status"] == "available"
    observed = hardware["items"][0]["observation"]
    assert observed["node"]
    assert observed["gpu_scope"] == "not_requested"
    assert observed["gpus"] == []
    archive = tmp_path / "usage.tar.gz"
    exported = export_operation(
        run_id,
        records,
        archive,
        include_results=False,
        include_usage=True,
        include_hardware=True,
    )
    assert exported.ok, exported.error
    with tarfile.open(archive) as evidence:
        stream = evidence.extractfile("usage/summary.json")
        assert stream is not None
        summary = json.load(stream)
        assert summary["scopes"]["task"][0]["measured"] == 1
        raw = evidence.extractfile(f"usage/{run_id}/task-0.json")
        assert raw is not None and json.load(raw)["items"][0] == sample
        raw_hardware = evidence.extractfile(f"runs/{run_id}/hardware/0.json")
        assert raw_hardware is not None and json.load(raw_hardware) == hardware


def test_measurement_setup_failure_never_restarts_or_masks_task_failure(
    tmp_path: Path,
) -> None:
    root = tmp_path / "not-a-directory"
    root.write_text("", encoding="utf-8")
    transport = LocalTransport()
    task = TaskId.from_ordinal(0)
    command = measure_task_command(
        Command(("sh", "-c", "printf once; exit 23")),
        metadata_root=root,
        task_id=str(task),
    )
    result = transport.run(command)
    assert result.exit_code == 23
    assert result.stdout == "once"
    assert read_task_usage(transport, tmp_path / "missing", (task,)) == {}
