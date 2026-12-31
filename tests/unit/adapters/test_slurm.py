from __future__ import annotations

import base64
import gzip
import os
import subprocess
import tarfile
from collections import deque
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath

import pytest

from rundra.adapters import (
    SlurmArrayRequest,
    SlurmCancellationError,
    SlurmQueryError,
    SlurmScheduler,
    SlurmScriptError,
    SlurmSubmissionError,
    render_sbatch_array_script,
    render_sbatch_script,
    render_slurm_array_manifest,
    render_slurm_compact_bundle_manifest,
)
from rundra.adapters.slurm import _portable_state
from rundra.domain.mappings import ArrayTaskMapping
from rundra.domain.models import Command, ResourceRequest, TaskId
from rundra.domain.scaling import SeedRange, TaskSpace
from rundra.domain.states import ExecutionState
from rundra.domain.storage import SlurmScratchPolicy
from rundra.ports import (
    AllocationScratch,
    CapabilityCheck,
    CommandResult,
    CompactSchedulerArrayRequest,
    Scheduler,
    SchedulerArrayRequest,
    SchedulerGroup,
    SchedulerReference,
    SchedulerSubmissionOutcome,
    SchedulerSubmissionRole,
    SchedulerUnit,
)

_MANIFEST_PATH = PurePosixPath("/remote/run/metadata/tasks.sh")


class ScriptedTransport:
    def __init__(self, results: deque[CommandResult | Exception]) -> None:
        self.results = results
        self.run_calls: list[Command] = []

    def check(self) -> CapabilityCheck:
        return CapabilityCheck("scripted")

    def run(self, command: Command) -> CommandResult:
        self.run_calls.append(command)
        outcome = self.results.popleft()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _group(
    *,
    command: Command | None = None,
    resources: ResourceRequest | None = None,
    ordinal: int = 0,
) -> SchedulerGroup:
    return SchedulerGroup(
        (
            SchedulerUnit(
                TaskId.from_ordinal(ordinal),
                command or Command(("python3", "experiment.py")),
                resources or ResourceRequest(),
            ),
        )
    )


def _array_request(
    *,
    count: int = 3,
    resources: ResourceRequest | None = None,
    manifest_path: PurePosixPath = _MANIFEST_PATH,
    max_array_size: int = 1001,
) -> SlurmArrayRequest:
    units = tuple(
        SchedulerUnit(
            TaskId.from_ordinal(index),
            Command(("python3", "experiment.py", "--seed", str(index + 7))),
            resources or ResourceRequest(),
        )
        for index in range(count)
    )
    return SlurmArrayRequest(
        SchedulerGroup(units),
        tuple(
            ArrayTaskMapping(unit.task_id, index + 7, index)
            for index, unit in enumerate(units)
        ),
        manifest_path,
        max_array_size,
    )


def test_preparation_script_disables_requeue_and_uses_distinct_name() -> None:
    group = SchedulerGroup(
        _group().units,
        role=SchedulerSubmissionRole.PREPARATION,
    )

    script = render_sbatch_script(group)

    assert "#SBATCH --job-name=rundra-prepare" in script
    assert "#SBATCH --no-requeue" in script
    assert "#SBATCH --requeue" not in script


def test_slurm_array_request_preserves_explicit_bounded_mapping() -> None:
    request = _array_request(count=3, max_array_size=3)

    assert [unit.task_id for unit in request.group.units] == [
        item.task_id for item in request.mapping
    ]
    assert [item.seed for item in request.mapping] == [7, 8, 9]
    assert [item.array_index for item in request.mapping] == [0, 1, 2]
    assert request.manifest_path == PurePosixPath("/remote/run/metadata/tasks.sh")
    assert request.max_array_size == 3


def test_slurm_inventory_parses_duration_partitions_without_submission() -> None:
    now = datetime.now(UTC)
    command = Command(("sinfo", "--noheader", "--format=%P|%l|%a|%G|%D|%C"))
    transport = ScriptedTransport(
        deque(
            (
                CommandResult(
                    command,
                    0,
                    "cpu-short*|01:00:00|up|(null)|2|4/12/0/16\n"
                    "cpu-short*|01:00:00|up|(null)|1|4/4/0/8\n"
                    "cpu-day|1-00:00:00|up|(null)|4|8/24/0/32\n"
                    "gpu-short|01:00:00|down|gpu:a6000:4|1|8/0/0/8\n"
                    "gpu-short|01:00:00|down|gpu:v100:2|2|0/16/0/16\n"
                    "gpu-short|01:00:00|down|gpu:a6000:4|1|0/0/8/8\n",
                    "",
                    now,
                    now,
                ),
            )
        )
    )

    inventory = SlurmScheduler(transport).inventory()

    assert [item.name for item in inventory] == ["cpu-day", "cpu-short", "gpu-short"]
    assert inventory[0].max_walltime_seconds == 86400
    assert inventory[1].default is True
    assert inventory[1].node_count == 3
    assert inventory[1].cpu_allocated == 8
    assert inventory[1].cpu_idle == 16
    assert inventory[1].cpu_total == 24
    assert inventory[1].utilization_percent == 33
    assert inventory[2].availability == "down"
    assert inventory[2].gres == "gpu:a6000:4"
    assert inventory[2].node_count == 4
    assert [(group.gres, group.node_count) for group in inventory[2].gres_groups] == [
        ("gpu:a6000:4", 2),
        ("gpu:v100:2", 2),
    ]
    assert inventory[2].gres_groups[1].gpus is not None
    assert inventory[2].gres_groups[1].gpus.models[0].model == "v100"
    assert transport.run_calls == [command]


def test_slurm_array_request_rejects_invalid_task_and_index_mappings() -> None:
    request = _array_request()
    first, second, third = request.mapping

    with pytest.raises(SlurmScriptError, match="Task order"):
        SlurmArrayRequest(
            request.group,
            (second, first, third),
            request.manifest_path,
            request.max_array_size,
        )
    with pytest.raises(SlurmScriptError, match="contiguous and zero-based"):
        SlurmArrayRequest(
            request.group,
            (first, second, ArrayTaskMapping(third.task_id, third.seed, 7)),
            request.manifest_path,
            request.max_array_size,
        )
    with pytest.raises(SlurmScriptError, match="seeds must be unique"):
        SlurmArrayRequest(
            request.group,
            (first, ArrayTaskMapping(second.task_id, first.seed, 1), third),
            request.manifest_path,
            request.max_array_size,
        )


def test_slurm_array_request_rejects_heterogeneous_resources() -> None:
    request = _array_request(count=2)
    first, second = request.group.units
    heterogeneous = SchedulerGroup(
        (
            first,
            SchedulerUnit(
                second.task_id,
                second.command,
                ResourceRequest(cpus_per_task=8),
            ),
        )
    )

    with pytest.raises(SlurmScriptError, match="uniform resources"):
        SlurmArrayRequest(
            heterogeneous,
            request.mapping,
            request.manifest_path,
            request.max_array_size,
        )


@pytest.mark.parametrize("max_array_size", [0, -1, True, 1.5])
def test_slurm_array_request_rejects_invalid_array_bounds(
    max_array_size: object,
) -> None:
    if type(max_array_size) is int and max_array_size <= 0:
        expected = ValueError
    else:
        expected = TypeError
    with pytest.raises(expected, match="max_array_size"):
        _array_request(max_array_size=max_array_size)  # type: ignore[arg-type]

    with pytest.raises(SlurmScriptError, match="exceeds.*MaxArraySize"):
        _array_request(count=4, max_array_size=3)


@pytest.mark.parametrize(
    "manifest_path",
    [PurePosixPath("relative/tasks.sh"), PurePosixPath("/remote/bad\x00path")],
)
def test_slurm_array_request_rejects_unsafe_manifest_paths(
    manifest_path: PurePosixPath,
) -> None:
    with pytest.raises(SlurmScriptError, match="absolute and safe"):
        _array_request(manifest_path=manifest_path)


def test_slurm_array_request_requires_multiple_tasks() -> None:
    with pytest.raises(SlurmScriptError, match="at least two Tasks"):
        _array_request(count=1)


def test_array_manifest_is_deterministic_and_maps_each_explicit_task() -> None:
    request = _array_request(count=3)

    first = render_slurm_array_manifest(request)
    second = render_slurm_array_manifest(request)

    assert first == second
    assert first.startswith("#!/bin/sh\nset -eu\n")
    assert 'case "$1" in' in first
    for item in request.mapping:
        assert f"  {item.array_index})" in first
        assert f"# task_id={item.task_id} seed={item.seed}" in first
    assert "eval" not in first
    assert "sh -c" not in first


def test_array_manifest_dispatches_only_the_selected_literal_command(
    tmp_path: PurePosixPath,
) -> None:
    units = tuple(
        SchedulerUnit(
            TaskId.from_ordinal(index),
            Command(("printf", "%s\n", f"task-{index}")),
            ResourceRequest(),
        )
        for index in range(2)
    )
    request = SlurmArrayRequest(
        SchedulerGroup(units),
        tuple(
            ArrayTaskMapping(unit.task_id, 10 + index, index)
            for index, unit in enumerate(units)
        ),
        tmp_path / "tasks.sh",
        2,
    )
    manifest = render_slurm_array_manifest(request)

    first = subprocess.run(
        ("/bin/sh", "-c", manifest, "rundra-array-manifest", "0"),
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )
    second = subprocess.run(
        ("/bin/sh", "-c", manifest, "rundra-array-manifest", "1"),
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )

    assert (first.returncode, first.stdout, first.stderr) == (0, "task-0\n", "")
    assert (second.returncode, second.stdout, second.stderr) == (0, "task-1\n", "")


def test_array_manifest_safely_preserves_hostile_task_literals(
    tmp_path: PurePosixPath,
) -> None:
    marker = tmp_path / "not-created"
    literal = f"spaces; $(touch {marker}); 'quotes' * and $HOME"
    units = tuple(
        SchedulerUnit(
            TaskId.from_ordinal(index),
            Command(
                ("printf", "%s\n", literal),
                environment={"RUNDRA_LITERAL": literal},
                working_directory=tmp_path,
            ),
            ResourceRequest(),
        )
        for index in range(2)
    )
    request = SlurmArrayRequest(
        SchedulerGroup(units),
        tuple(
            ArrayTaskMapping(unit.task_id, index, index)
            for index, unit in enumerate(units)
        ),
        tmp_path / "tasks.sh",
        2,
    )

    completed = subprocess.run(
        (
            "/bin/sh",
            "-c",
            render_slurm_array_manifest(request),
            "rundra-array-manifest",
            "1",
        ),
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )

    assert completed.returncode == 0
    assert completed.stdout == f"{literal}\n"
    assert completed.stderr == ""
    assert not marker.exists()


@pytest.mark.parametrize("arguments", [(), ("-1",), ("2",), ("text",), ("0", "1")])
def test_array_manifest_rejects_missing_or_unknown_indices(
    arguments: tuple[str, ...],
) -> None:
    completed = subprocess.run(
        (
            "/bin/sh",
            "-c",
            render_slurm_array_manifest(_array_request(count=2)),
            "rundra-array-manifest",
            *arguments,
        ),
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )

    assert completed.returncode == 64
    assert completed.stdout == ""
    assert completed.stderr == "invalid Rundra array index\n"


def test_array_manifest_rejects_non_array_requests() -> None:
    with pytest.raises(TypeError, match="SlurmArrayRequest"):
        render_slurm_array_manifest(object())  # type: ignore[arg-type]


def test_array_script_renders_bounded_resources_logs_and_manifest_dispatch() -> None:
    resources = ResourceRequest(
        nodes=2,
        tasks=4,
        cpus_per_task=8,
        gpus_per_task=1,
        memory_bytes=16 * 1024**3,
        walltime=timedelta(minutes=5),
        native={"slurm": {"partition": "gpu", "exclusive": True}},
    )
    request = _array_request(count=3, resources=resources, max_array_size=3)

    script = render_sbatch_array_script(
        request,
        stdout_path=PurePosixPath("/remote/logs/%A_%a.stdout"),
        stderr_path=PurePosixPath("/remote/logs/%A_%a.stderr"),
    )

    assert (
        script
        == """\
#!/bin/sh
#SBATCH --job-name=rundra-array
#SBATCH --array=0-2
#SBATCH --nodes=2
#SBATCH --ntasks=4
#SBATCH --cpus-per-task=8
#SBATCH --output=/remote/logs/%A_%a.stdout
#SBATCH --error=/remote/logs/%A_%a.stderr
#SBATCH --gpus-per-task=1
#SBATCH --mem=16384M
#SBATCH --time=00:05:00
#SBATCH --partition=gpu
#SBATCH --exclusive

set -eu
if [ "${SLURM_ARRAY_TASK_ID+x}" != x ]; then
  printf '%s\\n' 'missing SLURM_ARRAY_TASK_ID' >&2
  exit 64
fi
exec /bin/sh /remote/run/metadata/tasks.sh "$SLURM_ARRAY_TASK_ID"
"""
    )
    assert "experiment.py" not in script
    assert "--seed" not in script


def test_array_script_executes_selected_manifest_task_with_quoted_path(
    tmp_path: PurePosixPath,
) -> None:
    request = _array_request(
        count=2,
        manifest_path=tmp_path / "manifest with spaces.sh",
        max_array_size=2,
    )
    request.manifest_path.write_text(
        render_slurm_array_manifest(request),
        encoding="utf-8",
    )
    script = render_sbatch_array_script(
        request,
        stdout_path=PurePosixPath("/remote/logs/%A_%a.stdout"),
        stderr_path=PurePosixPath("/remote/logs/%A_%a.stderr"),
    )

    completed = subprocess.run(
        ("/bin/sh", "-c", script),
        env={"SLURM_ARRAY_TASK_ID": "1"},
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )

    assert completed.returncode == 2
    assert "experiment.py" in completed.stderr
    assert "manifest with spaces.sh" in script
    assert "'/tmp/" in script


def test_array_script_rejects_missing_index_at_runtime() -> None:
    script = render_sbatch_array_script(
        _array_request(count=2),
        stdout_path=PurePosixPath("/remote/logs/%A_%a.stdout"),
        stderr_path=PurePosixPath("/remote/logs/%A_%a.stderr"),
    )

    completed = subprocess.run(
        ("/bin/sh", "-c", script),
        env={},
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )

    assert completed.returncode == 64
    assert completed.stderr == "missing SLURM_ARRAY_TASK_ID\n"


@pytest.mark.parametrize(
    ("stdout_path", "stderr_path"),
    [
        (
            PurePosixPath("/remote/logs/%A.stdout"),
            PurePosixPath("/remote/logs/%A_%a.stderr"),
        ),
        (
            PurePosixPath("/remote/logs/%A_%a.stdout"),
            PurePosixPath("/remote/logs/%a.stderr"),
        ),
        (
            PurePosixPath("relative/%A_%a.stdout"),
            PurePosixPath("/remote/logs/%A_%a.stderr"),
        ),
    ],
)
def test_array_script_requires_safe_per_element_log_paths(
    stdout_path: PurePosixPath,
    stderr_path: PurePosixPath,
) -> None:
    with pytest.raises(SlurmScriptError, match="path|%A and %a"):
        render_sbatch_array_script(
            _array_request(count=2),
            stdout_path=stdout_path,
            stderr_path=stderr_path,
        )


def test_array_script_rejects_non_array_requests() -> None:
    with pytest.raises(TypeError, match="SlurmArrayRequest"):
        render_sbatch_array_script(
            object(),  # type: ignore[arg-type]
            stdout_path=PurePosixPath("/remote/logs/%A_%a.stdout"),
            stderr_path=PurePosixPath("/remote/logs/%A_%a.stderr"),
        )


def test_generic_scheduler_submit_still_rejects_ambiguous_multi_task_groups() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(transport)

    with pytest.raises(SlurmSubmissionError, match="array submission is not available"):
        scheduler.submit(_array_request(count=2).group)

    assert transport.run_calls == []


def test_slurm_scheduler_persists_manifest_and_submits_bounded_array() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport,
        sbatch="/opt/slurm/bin/sbatch",
        log_directory=PurePosixPath("/remote/run/logs"),
    )
    request = _array_request(count=3, max_array_size=3)
    transport.results.append(_command_result(Command(("unused",)), 0, "123;alpha\n"))

    submission = scheduler.submit_bounded_array(request)

    assert submission.reference == SchedulerReference("123")
    assert submission.task_native_ids == {
        TaskId.from_ordinal(0): "123_0",
        TaskId.from_ordinal(1): "123_1",
        TaskId.from_ordinal(2): "123_2",
    }
    command = transport.run_calls[0]
    assert command.argv[0:2] == ("/bin/sh", "-c")
    assert command.argv[4] == str(request.manifest_path)
    encoded_manifest = command.argv[5]
    assert gzip.decompress(base64.b64decode(encoded_manifest)).decode("utf-8") == (
        render_slurm_array_manifest(request)
    )
    assert len(encoded_manifest) < len(render_slurm_array_manifest(request))
    assert command.argv[6] == render_sbatch_array_script(
        request,
        stdout_path=PurePosixPath("/remote/run/logs/%A_%a.stdout"),
        stderr_path=PurePosixPath("/remote/run/logs/%A_%a.stderr"),
    )
    assert command.argv[7:] == ("/remote/run/logs", "/opt/slurm/bin/sbatch")
    assert "already exists" in command.argv[2]
    assert "base64 -d | gzip -d" in command.argv[2]
    assert 'chmod 500 "$manifest_tmp"' in command.argv[2]


def test_large_array_manifest_uses_a_bounded_compressed_argument() -> None:
    transport = ScriptedTransport(
        deque([_command_result(Command(("unused",)), 0, "126\n")])
    )
    scheduler = SlurmScheduler(
        transport,
        log_directory=PurePosixPath("/remote/run/logs"),
    )
    request = _array_request(count=200, max_array_size=200)

    submission = scheduler.submit_bounded_array(request)

    encoded_manifest = transport.run_calls[0].argv[5]
    decoded_manifest = gzip.decompress(base64.b64decode(encoded_manifest)).decode(
        "utf-8"
    )
    assert submission.reference == SchedulerReference("126")
    assert decoded_manifest == render_slurm_array_manifest(request)
    assert len(encoded_manifest) < 128 * 1024


def test_slurm_single_submission_uses_framework_owned_afterok_dependency() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport,
        sbatch="/opt/slurm/bin/sbatch",
        log_directory=PurePosixPath("/remote/run/logs"),
    )
    transport.results.append(_command_result(Command(("unused",)), 0, "124\n"))

    submission = scheduler.submit_afterok(_group(), SchedulerReference("123"))

    assert submission.reference == SchedulerReference("124")
    command = transport.run_calls[0]
    assert command.argv[-1] == "afterok:123"
    assert '--dependency="$4"' in command.argv[2]
    assert "#SBATCH --dependency" not in command.argv[4]


def test_slurm_array_submission_uses_framework_owned_afterok_dependency() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport,
        log_directory=PurePosixPath("/remote/run/logs"),
    )
    request = _array_request(count=2)
    portable = SchedulerArrayRequest(
        request.group,
        request.mapping,
        request.manifest_path,
    )
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 1001\n"),
            _command_result(Command(("unused",)), 0, "125\n"),
        )
    )

    submission = scheduler.submit_array_afterok(
        portable,
        SchedulerReference("123"),
    )

    assert submission.reference == SchedulerReference("125")
    command = transport.run_calls[1]
    assert command.argv[-1] == "afterok:123"
    assert '--dependency="$6"' in command.argv[2]
    assert "#SBATCH --dependency" not in command.argv[6]


@pytest.mark.parametrize("native_id", ["123_0", "afterok:123", "abc"])
def test_slurm_afterok_rejects_non_root_job_ids(native_id: str) -> None:
    scheduler = SlurmScheduler(ScriptedTransport(deque([])))

    with pytest.raises(SlurmSubmissionError, match="root numeric job ID"):
        scheduler.submit_afterok(_group(), SchedulerReference(native_id))


def test_slurm_array_submission_requires_durable_log_paths() -> None:
    transport = ScriptedTransport(deque([]))

    with pytest.raises(
        SlurmSubmissionError, match="configured log directory"
    ) as caught:
        SlurmScheduler(transport).submit_bounded_array(_array_request(count=2))

    assert caught.value.outcome is SchedulerSubmissionOutcome.REJECTED
    assert transport.run_calls == []


@pytest.mark.parametrize(
    ("exit_code", "stdout", "stderr", "message"),
    [
        (73, "", "manifest exists", "exit code 73"),
        (0, "Submitted batch job 123", "", "invalid parsable"),
    ],
)
def test_slurm_array_submission_normalizes_remote_failures(
    exit_code: int, stdout: str, stderr: str, message: str
) -> None:
    transport = ScriptedTransport(
        deque([_command_result(Command(("unused",)), exit_code, stdout, stderr)])
    )
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )

    with pytest.raises(SlurmSubmissionError, match=message) as caught:
        scheduler.submit_bounded_array(_array_request(count=2))

    expected = (
        SchedulerSubmissionOutcome.REJECTED
        if exit_code != 0
        else SchedulerSubmissionOutcome.UNCERTAIN
    )
    assert caught.value.outcome is expected


def test_slurm_scheduler_discovers_bound_for_portable_array_request() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )
    bounded = _array_request(count=2)
    portable = SchedulerArrayRequest(
        bounded.group, bounded.mapping, bounded.manifest_path
    )
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 1001\n"),
            _command_result(Command(("unused",)), 0, "456\n"),
        )
    )

    submission = scheduler.submit_array(portable)

    assert submission.reference == SchedulerReference("456")
    assert submission.task_native_ids == {
        TaskId.from_ordinal(0): "456_0",
        TaskId.from_ordinal(1): "456_1",
    }


def test_slurm_scheduler_splits_portable_arrays_at_controller_bound() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )
    source = _array_request(count=5)
    portable = SchedulerArrayRequest(source.group, source.mapping, source.manifest_path)
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 2\n"),
            _command_result(Command(("unused",)), 0, "501\n"),
            _command_result(Command(("unused",)), 0, "502\n"),
            _command_result(Command(("unused",)), 0, "503\n"),
        )
    )

    submission = scheduler.submit_array(portable)

    assert submission.references == (
        SchedulerReference("501"),
        SchedulerReference("502"),
        SchedulerReference("503"),
    )
    assert submission.task_native_ids == {
        TaskId.from_ordinal(0): "501_0",
        TaskId.from_ordinal(1): "501_1",
        TaskId.from_ordinal(2): "502_0",
        TaskId.from_ordinal(3): "502_1",
        TaskId.from_ordinal(4): "503",
    }
    assert [call.argv[4] for call in transport.run_calls[1:3]] == [
        "/remote/run/metadata/tasks.part-000000.sh",
        "/remote/run/metadata/tasks.part-000001.sh",
    ]
    assert transport.run_calls[3].argv[0:2] == ("/bin/sh", "-c")


def test_slurm_scheduler_cancels_submitted_roots_after_partial_chunk_failure() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )
    source = _array_request(count=3)
    portable = SchedulerArrayRequest(source.group, source.mapping, source.manifest_path)
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 2\n"),
            _command_result(Command(("unused",)), 0, "601\n"),
            _command_result(Command(("unused",)), 1, "", "rejected"),
            _command_result(Command(("unused",)), 0, ""),
        )
    )

    with pytest.raises(SlurmSubmissionError, match="partial Slurm") as caught:
        scheduler.submit_array(portable)

    assert caught.value.outcome is SchedulerSubmissionOutcome.UNCERTAIN
    assert transport.run_calls[-1] == Command(("scancel", "--", "601"))


def test_slurm_scheduler_bundles_tasks_at_concurrent_job_limit() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )
    source = _array_request(
        count=5,
        resources=ResourceRequest(walltime=timedelta(minutes=2)),
    )
    portable = SchedulerArrayRequest(
        source.group,
        source.mapping,
        source.manifest_path,
        max_concurrent_jobs=2,
    )
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 1001\n"),
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, "777\n"),
        )
    )

    submission = scheduler.submit_array(portable)

    assert submission.references == (SchedulerReference("777"),)
    assert submission.task_native_ids == {
        TaskId.from_ordinal(0): "777_0",
        TaskId.from_ordinal(1): "777_1",
        TaskId.from_ordinal(2): "777_0",
        TaskId.from_ordinal(3): "777_1",
        TaskId.from_ordinal(4): "777_0",
    }
    command = transport.run_calls[-1]
    encoded = "".join(call.argv[4] for call in transport.run_calls[2:-1])
    manifest = gzip.decompress(base64.b64decode(encoded)).decode("utf-8")
    assert "bundle-status" in manifest
    assert "timeout --signal=TERM --kill-after=30s 120s env --" in manifest
    assert "120s exec env --" not in manifest
    assert "exec timeout" not in manifest
    assert manifest.count("# task_id=") == 5
    assert "#SBATCH --array=0-1" in command.argv[6]
    assert "#SBATCH --time=00:06:00" in command.argv[6]


def test_slurm_scheduler_runs_concurrent_lanes_in_bounded_workers() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )
    source = _array_request(
        count=8,
        resources=ResourceRequest(
            cpus_per_task=1,
            memory_bytes=1024**3,
            walltime=timedelta(minutes=2),
        ),
    )
    portable = SchedulerArrayRequest(
        source.group,
        source.mapping,
        source.manifest_path,
        max_concurrent_jobs=8,
        max_workers=2,
        task_slots_per_worker=2,
        output_root=PurePosixPath("/remote/run/output"),
        shard_root=PurePosixPath("/remote/run/output/.rundra-shards"),
    )
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 1001\n"),
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, "888\n"),
        )
    )

    submission = scheduler.submit_array(portable)

    assert submission.task_native_ids == {
        TaskId.from_ordinal(index): f"888_{index % 2}" for index in range(8)
    }
    command = transport.run_calls[-1]
    encoded = "".join(call.argv[4] for call in transport.run_calls[2:-1])
    manifest = gzip.decompress(base64.b64decode(encoded)).decode("utf-8")
    script = command.argv[6]
    assert manifest.count("# task_id=") == 8
    assert 'case "$SLURM_PROCID" in' in manifest
    assert ".lane-${SLURM_PROCID}.tsv" in manifest
    assert "RUNDRA_SHARD\\t2" in manifest
    assert "sha256sum" in manifest
    assert ".rundra-shards" in manifest
    assert "tar --sort=name" in manifest
    assert "#SBATCH --array=0-1" in script
    assert "#SBATCH --ntasks=2" in script
    assert "#SBATCH --mem=2048M" in script
    assert "#SBATCH --time=00:04:00" in script
    assert "srun --nodes=1 --ntasks=2 --ntasks-per-node=2" in script
    assert script.count("srun ") == 1


def test_compact_slurm_manifest_is_independent_of_logical_task_count() -> None:
    commands = (
        Command(
            (
                "simulate",
                "--seed",
                "__RUNDRA_SEED__",
                "--out",
                "__RUNDRA_TASK_ID__",
            )
        ),
        Command(("simulate", "--mode", "long tumble", "--seed=__RUNDRA_SEED__")),
    )
    resources = ResourceRequest(walltime=timedelta(minutes=2))

    def request(stop: int) -> CompactSchedulerArrayRequest:
        return CompactSchedulerArrayRequest(
            TaskSpace(2, SeedRange(0, stop)),
            commands,
            resources,
            ResourceRequest(walltime=timedelta(minutes=20)),
            _MANIFEST_PATH,
            2,
            2,
        )

    small = render_slurm_compact_bundle_manifest(
        request(499), status_root=PurePosixPath("/remote/run/metadata/bundle-status")
    )
    large = render_slurm_compact_bundle_manifest(
        request(499_999),
        status_root=PurePosixPath("/remote/run/metadata/bundle-status"),
    )

    assert len(small) < 10_000
    assert len(large) - len(small) < 20
    assert "task_000000" not in large
    assert 'task_id=$(printf "task_%06d" "$ordinal")' in large
    assert '"$seed"' in large
    assert "'long tumble'" in large


def test_slurm_scheduler_returns_bounded_compact_worker_identities() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport, log_directory=PurePosixPath("/remote/run/logs")
    )
    request = CompactSchedulerArrayRequest(
        TaskSpace(1, SeedRange(0, 999_999)),
        (Command(("simulate", "--seed", "__RUNDRA_SEED__")),),
        ResourceRequest(walltime=timedelta(minutes=1)),
        ResourceRequest(walltime=timedelta(hours=2)),
        _MANIFEST_PATH,
        8,
        4,
        requeue_limit=2,
    )
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, "MaxArraySize = 1001\n"),
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, "901\n"),
        )
    )

    submission = scheduler.submit_compact_array(request)

    assert submission.references == (SchedulerReference("901"),)
    assert submission.worker_native_ids == tuple(f"901_{index}" for index in range(8))
    encoded = "".join(call.argv[4] for call in transport.run_calls[2:-1])
    manifest = gzip.decompress(base64.b64decode(encoded)).decode("utf-8")
    assert len(manifest) < 15_000
    assert "1000000" in manifest
    assert "task_999999" not in manifest
    assert any(
        "#SBATCH --requeue" in argument
        for call in transport.run_calls
        for argument in call.argv
    )


def test_compact_manifest_executes_dynamic_tasks_and_seals_a_shard(
    tmp_path: PurePosixPath,
) -> None:
    run_root = tmp_path / "run"
    metadata = run_root / "metadata"
    output = run_root / "output"
    runtime = run_root / "runtime"
    shards = output / ".rundra-shards"
    shards = output / ".rundra-shards"
    for path in (metadata, output, runtime):
        path.mkdir(parents=True, exist_ok=True)
    result = output / "__RUNDRA_TASK_ID__" / "seed.txt"
    request = CompactSchedulerArrayRequest(
        TaskSpace(1, SeedRange(7, 9)),
        (
            Command(
                (
                    "python3",
                    "-c",
                    (
                        "import pathlib,sys; "
                        "pathlib.Path(sys.argv[1]).write_text(sys.argv[2])"
                    ),
                    str(result),
                    "__RUNDRA_SEED__",
                )
            ),
        ),
        ResourceRequest(),
        ResourceRequest(),
        metadata / "tasks.sh",
        1,
        1,
        output,
        shards,
        infrastructure_retry_limit=1,
        requeue_limit=2,
    )
    manifest = render_slurm_compact_bundle_manifest(
        request, status_root=metadata / "bundle-status"
    )

    completed = subprocess.run(
        ("/bin/sh", "-c", manifest, "rundra-compact-worker", "0"),
        env={
            **os.environ,
            "SLURM_ARRAY_JOB_ID": "91",
            "SLURM_ARRAY_TASK_ID": "0",
            "SLURM_PROCID": "0",
            "SLURM_RESTART_COUNT": "0",
        },
        capture_output=True,
        check=False,
        encoding="utf-8",
    )

    assert completed.returncode == 0, completed.stderr
    shard = shards / "91_0.lane-0.attempt-0.tar"
    assert shard.is_file()
    assert (shards / "91_0.lane-0.attempt-0.tar.sha256").is_file()
    with tarfile.open(shard) as archive:
        assert archive.extractfile("task_000000/seed.txt").read() == b"7"
        assert archive.extractfile("task_000001/seed.txt").read() == b"8"
        assert archive.extractfile("task_000002/seed.txt").read() == b"9"
        assert archive.getmember("index.tsv").isfile()
    assert not (output / "task_000000").exists()

    restarted = subprocess.run(
        ("/bin/sh", "-c", manifest, "rundra-compact-worker", "0"),
        env={
            **os.environ,
            "SLURM_ARRAY_JOB_ID": "91",
            "SLURM_ARRAY_TASK_ID": "0",
            "SLURM_PROCID": "0",
            "SLURM_RESTART_COUNT": "1",
        },
        capture_output=True,
        check=False,
        encoding="utf-8",
    )

    assert restarted.returncode == 0, restarted.stderr
    with tarfile.open(shards / "91_0.lane-0.attempt-1.tar") as archive:
        assert archive.getnames() == ["index.tsv"]


def test_compact_manifest_bounds_interrupted_task_retries(
    tmp_path: PurePosixPath,
) -> None:
    run_root = tmp_path / "run"
    metadata = run_root / "metadata"
    output = run_root / "output"
    runtime = run_root / "runtime"
    status = metadata / "bundle-status"
    shards = output / ".rundra-shards"
    for path in (metadata, output, runtime, status):
        path.mkdir(parents=True, exist_ok=True)
    marker = run_root / "executed.txt"
    request = CompactSchedulerArrayRequest(
        TaskSpace(1, SeedRange(7, 7)),
        (Command(("touch", str(marker))),),
        ResourceRequest(),
        ResourceRequest(),
        metadata / "tasks.sh",
        1,
        output_root=output,
        shard_root=shards,
        infrastructure_retry_limit=0,
        requeue_limit=2,
    )
    manifest = render_slurm_compact_bundle_manifest(request, status_root=status)
    (status / "91_0.lane-0.attempt-0.tsv").write_text(
        "RUNDRA_TASK_EVENTS\t2\nSTART\ttask_000000\t0\t1\tnode01\n",
        encoding="utf-8",
    )

    completed = subprocess.run(
        ("/bin/sh", "-c", manifest, "rundra-compact-worker", "0"),
        env={
            **os.environ,
            "SLURM_ARRAY_JOB_ID": "91",
            "SLURM_ARRAY_TASK_ID": "0",
            "SLURM_PROCID": "0",
            "SLURM_RESTART_COUNT": "1",
        },
        capture_output=True,
        check=False,
        encoding="utf-8",
    )

    assert completed.returncode == 0, completed.stderr
    assert not marker.exists()
    journal = (status / "91_0.lane-0.attempt-1.tsv").read_text(encoding="utf-8")
    assert "FINISH\ttask_000000\t1\t125\t" in journal
    with tarfile.open(shards / "91_0.lane-0.attempt-1.tar") as archive:
        index = archive.extractfile("index.tsv").read().decode("utf-8")
    assert "TASK\ttask_000000\t125" in index


def test_render_sbatch_script_translates_portable_and_allowed_native_resources() -> (
    None
):
    script = render_sbatch_script(
        _group(
            resources=ResourceRequest(
                nodes=2,
                tasks=4,
                cpus_per_task=8,
                gpus_per_task=1,
                memory_bytes=16 * 1024**3,
                walltime=timedelta(days=1, hours=2, minutes=3, seconds=4),
                native={
                    "slurm": {
                        "partition": "gpu",
                        "account": "science",
                        "qos": "normal",
                        "constraint": "a100",
                        "exclusive": True,
                    }
                },
            )
        )
    )

    assert (
        script
        == """\
#!/bin/sh
#SBATCH --job-name=rundra-task_000000
#SBATCH --nodes=2
#SBATCH --ntasks=4
#SBATCH --cpus-per-task=8
#SBATCH --gpus-per-task=1
#SBATCH --mem=16384M
#SBATCH --time=1-02:03:04
#SBATCH --account=science
#SBATCH --constraint=a100
#SBATCH --partition=gpu
#SBATCH --qos=normal
#SBATCH --exclusive

set -eu
exec env -- python3 experiment.py
"""
    )


def test_slurm_scratch_script_stages_maps_copies_back_and_cleans() -> None:
    scratch = AllocationScratch(
        PurePosixPath("/remote/run"),
        SlurmScratchPolicy(),
        image_path=PurePosixPath("/remote/cache/image.sif"),
        task_directories=False,
    )
    command = Command(
        (
            "apptainer",
            "exec",
            "--bind",
            "/remote/run/source:/workspace/source:ro",
            "--bind",
            "/remote/run/output:/workspace/output:rw",
            "/remote/cache/image.sif",
            "simulate",
        )
    )
    group = SchedulerGroup(
        (SchedulerUnit(TaskId.from_ordinal(0), command, ResourceRequest()),),
        scratch=scratch,
    )

    script = render_sbatch_script(group)

    assert "SLURM_TMPDIR is required by target policy" in script
    assert 'RUNDRA_SCRATCH_IMAGE="$RUNDRA_SCRATCH_ROOT/image.sif"' in script
    assert '"$RUNDRA_SCRATCH_ROOT"/source:/workspace/source:ro' in script
    assert '"$RUNDRA_SCRATCH_IMAGE"' in script
    assert "rundra_copy_back task_000000" in script
    assert "rundra_scratch_cleanup" in script
    assert "staged image digest mismatch" in script


def test_slurm_scratch_gpu_job_uses_gpu_scratch_variable() -> None:
    scratch = AllocationScratch(
        PurePosixPath("/remote/run"),
        SlurmScratchPolicy(),
        image_path=PurePosixPath("/remote/cache/image.sif"),
        task_directories=False,
    )
    group = SchedulerGroup(
        (
            SchedulerUnit(
                TaskId.from_ordinal(0),
                Command(("true",)),
                ResourceRequest(gpus_per_task=1),
            ),
        ),
        scratch=scratch,
    )

    script = render_sbatch_script(group)

    assert "SLURM_GPUTMPDIR is required by target policy" in script
    assert "SLURM_TMPDIR is required by target policy" not in script


def test_slurm_scratch_array_manifest_copies_each_task_back() -> None:
    base = _array_request(count=2)
    scratch = AllocationScratch(
        PurePosixPath("/remote/run"),
        SlurmScratchPolicy(),
        task_directories=True,
    )
    request = SlurmArrayRequest(
        SchedulerGroup(base.group.units, scratch=scratch),
        base.mapping,
        base.manifest_path,
        base.max_array_size,
        base.allow_duplicate_seeds,
    )

    manifest = render_slurm_array_manifest(request)
    script = render_sbatch_array_script(
        request,
        stdout_path=PurePosixPath("/logs/%A_%a.out"),
        stderr_path=PurePosixPath("/logs/%A_%a.err"),
    )

    assert manifest.count("rundra_copy_back task_") == 2
    assert '"$RUNDRA_SCRATCH_ROOT/output"/task_000000' in manifest
    assert "SLURM_TMPDIR is required by target policy" in script
    assert "exec /bin/sh" not in script


def test_rendered_script_preserves_hostile_command_literals_without_execution(
    tmp_path: PurePosixPath,
) -> None:
    marker = tmp_path / "not-created"
    literal = f"spaces; $(touch {marker}); 'quotes' and *"
    script = render_sbatch_script(
        _group(
            command=Command(
                ("printf", "%s\\n", literal),
                environment={"LITERAL": literal},
                working_directory=tmp_path,
            )
        )
    )

    completed = subprocess.run(
        ("/bin/sh", "-c", script),
        capture_output=True,
        check=False,
        encoding="utf-8",
        shell=False,
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout == f"{literal}\n"
    assert not marker.exists()


def test_resource_rounding_never_requests_less_than_the_portable_value() -> None:
    script = render_sbatch_script(
        _group(
            resources=ResourceRequest(
                memory_bytes=1024**2 + 1,
                walltime=timedelta(seconds=1, microseconds=1),
                native={"slurm": {"exclusive": False}},
            )
        )
    )

    assert "#SBATCH --mem=2M" in script
    assert "#SBATCH --time=00:00:02" in script
    assert "--exclusive" not in script


def test_sbatch_script_uses_explicit_normalized_log_paths() -> None:
    script = render_sbatch_script(
        _group(),
        stdout_path=PurePosixPath("/remote/logs/%j.stdout"),
        stderr_path=PurePosixPath("/remote/logs/%j.stderr"),
    )

    assert "#SBATCH --output=/remote/logs/%j.stdout" in script
    assert "#SBATCH --error=/remote/logs/%j.stderr" in script


@pytest.mark.parametrize(
    ("stdout", "stderr"),
    [
        (PurePosixPath("relative.out"), PurePosixPath("/logs/error")),
        (PurePosixPath("/logs/with space"), PurePosixPath("/logs/error")),
        (PurePosixPath("/logs/output"), None),
    ],
)
def test_sbatch_log_paths_must_be_complete_absolute_and_directive_safe(
    stdout: PurePosixPath, stderr: PurePosixPath | None
) -> None:
    with pytest.raises(SlurmScriptError, match="path|provided together"):
        render_sbatch_script(_group(), stdout_path=stdout, stderr_path=stderr)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"nodes": 4}, "Unsupported"),
        ({"output": "stolen"}, "Unsupported"),
        ({"reservation": "special"}, "Unsupported"),
        ({"partition": "gpu\n#SBATCH --nodes=99"}, "unsafe"),
        ({"partition": "gpu --nodes=99"}, "unsafe"),
        ({"partition": "gpu;danger"}, "unsafe"),
        ({"partition": "$(danger)"}, "unsafe"),
        ({"partition": "#comment"}, "unsafe"),
        ({"qos": True}, "string or integer"),
        ({"exclusive": "yes"}, "boolean"),
    ],
)
def test_native_slurm_options_are_explicitly_allowlisted(
    options: dict[str, object], message: str
) -> None:
    resources = ResourceRequest(native={"slurm": options})  # type: ignore[arg-type]

    with pytest.raises(SlurmScriptError, match=message):
        render_sbatch_script(_group(resources=resources))


def test_slurm_rejects_native_options_for_a_different_scheduler() -> None:
    resources = ResourceRequest(native={"pbs": {"queue": "batch"}})

    with pytest.raises(SlurmScriptError, match="backend namespaces.*pbs"):
        render_sbatch_script(_group(resources=resources))


def test_m3_renderer_rejects_multi_task_groups_and_non_groups() -> None:
    first = _group().units[0]
    second = _group(ordinal=1).units[0]

    with pytest.raises(SlurmScriptError, match="exactly one Task"):
        render_sbatch_script(SchedulerGroup((first, second)))
    with pytest.raises(TypeError, match="SchedulerGroup"):
        render_sbatch_script(object())  # type: ignore[arg-type]


def _command_result(
    command: Command, exit_code: int, stdout: str, stderr: str = ""
) -> CommandResult:
    now = datetime(2026, 8, 15, tzinfo=UTC)
    return CommandResult(command, exit_code, stdout, stderr, now, now)


def test_slurm_scheduler_submits_generated_script_with_parsable_output() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(transport, sbatch="/opt/slurm/bin/sbatch")
    group = _group()
    expected_script = render_sbatch_script(group)
    expected_command = Command(
        (
            "/bin/sh",
            "-c",
            "set -eu\n"
            'script=$(mktemp "${TMPDIR:-/tmp}/rundra-sbatch.XXXXXX")\n'
            "trap 'rm -f \"$script\"' EXIT HUP INT TERM\n"
            'printf \'%s\' "$1" > "$script"\n'
            '"$2" --parsable "$script"\n',
            "rundra-slurm-submit",
            expected_script,
            "/opt/slurm/bin/sbatch",
        )
    )
    transport.results.append(_command_result(expected_command, 0, "12345;alpha\n"))

    submission = scheduler.submit(group)

    assert isinstance(scheduler, Scheduler)
    assert submission.reference.native_id == "12345"
    assert submission.task_native_ids == {group.units[0].task_id: "12345"}
    assert transport.run_calls == [expected_command]


def test_slurm_submission_creates_and_uses_configured_log_directory() -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport,
        timezone=UTC,
        log_directory=PurePosixPath("/remote/work/.scheduler-logs"),
    )
    transport.results.append(_command_result(Command(("unused",)), 0, "12345\n"))

    scheduler.submit(_group())

    command = transport.run_calls[0]
    assert "mkdir -p" in command.argv[2]
    assert command.argv[-1] == "/remote/work/.scheduler-logs"
    assert "#SBATCH --output=/remote/work/.scheduler-logs/%j.stdout" in command.argv[4]
    assert "#SBATCH --error=/remote/work/.scheduler-logs/%j.stderr" in command.argv[4]


@pytest.mark.parametrize(
    ("exit_code", "stdout", "stderr", "message", "outcome"),
    [
        (1, "", "invalid account", "exit code 1", SchedulerSubmissionOutcome.REJECTED),
        (255, "", "", "exit code 255", SchedulerSubmissionOutcome.UNCERTAIN),
        (-9, "", "", "exit code -9", SchedulerSubmissionOutcome.UNCERTAIN),
        (
            0,
            "Submitted batch job 123",
            "",
            "invalid parsable",
            SchedulerSubmissionOutcome.UNCERTAIN,
        ),
        (0, "123\nextra", "", "invalid parsable", SchedulerSubmissionOutcome.UNCERTAIN),
        (
            0,
            "123;cluster;extra",
            "",
            "invalid parsable",
            SchedulerSubmissionOutcome.UNCERTAIN,
        ),
    ],
)
def test_slurm_submission_rejects_failures_and_nonparsable_output(
    exit_code: int,
    stdout: str,
    stderr: str,
    message: str,
    outcome: SchedulerSubmissionOutcome,
) -> None:
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(transport)
    group = _group()
    expected = Command(
        (
            "/bin/sh",
            "-c",
            "set -eu\n"
            'script=$(mktemp "${TMPDIR:-/tmp}/rundra-sbatch.XXXXXX")\n'
            "trap 'rm -f \"$script\"' EXIT HUP INT TERM\n"
            'printf \'%s\' "$1" > "$script"\n'
            '"$2" --parsable "$script"\n',
            "rundra-slurm-submit",
            render_sbatch_script(group),
            "sbatch",
        )
    )
    transport.results.append(_command_result(expected, exit_code, stdout, stderr))

    with pytest.raises(SlurmSubmissionError, match=message) as caught:
        scheduler.submit(group)

    assert caught.value.outcome is outcome
    assert caught.value.exit_code == (exit_code if exit_code else None)


def test_slurm_submission_normalizes_transport_start_failure() -> None:
    transport = ScriptedTransport(deque([RuntimeError("connection lost")]))

    with pytest.raises(SlurmSubmissionError, match="Could not start") as caught:
        SlurmScheduler(transport).submit(_group())

    assert caught.value.outcome is SchedulerSubmissionOutcome.UNCERTAIN


def test_slurm_query_combines_queue_and_accounting_in_request_order() -> None:
    first = SchedulerReference("123")
    second = SchedulerReference("456")
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport,
        timezone=UTC,
        log_directory=PurePosixPath("/remote/work/.scheduler-logs"),
    )
    squeue_command = Command(
        (
            "squeue",
            "--noheader",
            "--array",
            "--jobs",
            "123,456",
            "--format",
            "%i|%T|%S|%N|%R",
        )
    )
    sacct_command = Command(
        (
            "sacct",
            "--noheader",
            "--parsable2",
            "--jobs",
            "456",
            "--format",
            "JobID,State%32,ExitCode,Start,End,NodeList,Reason",
        )
    )
    transport.results.extend(
        (
            _command_result(
                squeue_command,
                0,
                "123|RUNNING|2026-08-15T10:01:02|node[01-02]\n",
            ),
            _command_result(
                sacct_command,
                0,
                "456|OUT_OF_MEMORY|137:0|2026-08-15T09:00:00|"
                "2026-08-15T09:01:00|node03|\n"
                "456.batch|FAILED|137:0|2026-08-15T09:00:00|"
                "2026-08-15T09:01:00|node03|\n",
            ),
        )
    )

    observations = scheduler.query((first, second))

    assert [item.reference for item in observations] == [first, second]
    assert observations[0].state is ExecutionState.RUNNING
    assert observations[0].native_state == "RUNNING"
    assert observations[0].started_at == datetime(2026, 8, 15, 10, 1, 2, tzinfo=UTC)
    assert observations[0].metadata == {
        "source": "squeue",
        "allocated_nodes": "node[01-02]",
        "native_start": "2026-08-15T10:01:02",
        "stdout_path": "/remote/work/.scheduler-logs/123.stdout",
        "stderr_path": "/remote/work/.scheduler-logs/123.stderr",
    }
    assert observations[1].state is ExecutionState.FAILED
    assert observations[1].native_state == "OUT_OF_MEMORY"
    assert observations[1].exit_code == 137
    assert observations[1].finished_at == datetime(2026, 8, 15, 9, 1, tzinfo=UTC)
    assert transport.run_calls == [squeue_command, sacct_command]


@pytest.mark.parametrize(
    ("native_state", "exit_code", "expected"),
    [
        ("COMPLETED", "0:0", ExecutionState.SUCCEEDED),
        ("FAILED", "127:0", ExecutionState.FAILED),
        ("CANCELLED", "0:0", ExecutionState.CANCELLED),
    ],
)
def test_slurm_query_uses_accounting_when_terminal_job_is_absent_from_queue(
    native_state: str,
    exit_code: str,
    expected: ExecutionState,
) -> None:
    reference = SchedulerReference("2774")
    transport = ScriptedTransport(
        deque(
            (
                _command_result(
                    Command(("unused",)),
                    1,
                    "",
                    "slurm_load_jobs error: Invalid job id specified",
                ),
                _command_result(
                    Command(("unused",)),
                    0,
                    f"2774|{native_state}|{exit_code}|2026-08-26T05:33:49|"
                    "2026-08-26T05:33:54|node04|\n",
                ),
            )
        )
    )

    observation = SlurmScheduler(transport, timezone=UTC).query((reference,))[0]

    assert observation.state is expected
    assert observation.native_state == native_state
    assert observation.metadata["source"] == "sacct"


def test_slurm_query_requires_authoritative_fallback_after_queue_failure() -> None:
    reference = SchedulerReference("2774")
    transport = ScriptedTransport(
        deque(
            (
                _command_result(Command(("unused",)), 1, "", "invalid job id"),
                _command_result(Command(("unused",)), 0, ""),
                _command_result(Command(("unused",)), 1, "", "invalid job id"),
            )
        )
    )

    with pytest.raises(SlurmQueryError, match="sacct did not resolve"):
        SlurmScheduler(transport).query((reference,))


def test_slurm_query_reconciles_array_elements_independently() -> None:
    first = SchedulerReference("123_0")
    second = SchedulerReference("123_1")
    third = SchedulerReference("123_2")
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(
        transport,
        timezone=UTC,
        log_directory=PurePosixPath("/remote/run/logs"),
    )
    transport.results.extend(
        (
            _command_result(
                Command(("unused",)),
                0,
                "123_1|RUNNING|2026-08-15T10:02:00|node02\n",
            ),
            _command_result(
                Command(("unused",)),
                0,
                "123_0|COMPLETED|0:0|2026-08-15T10:00:00|"
                "2026-08-15T10:01:00|node01|\n"
                "123_0.batch|COMPLETED|0:0|2026-08-15T10:00:00|"
                "2026-08-15T10:01:00|node01|\n"
                "123_2|FAILED|9:0|2026-08-15T10:00:00|"
                "2026-08-15T10:01:30|node03|\n",
            ),
        )
    )

    observations = scheduler.query((first, second, third))

    assert [observation.reference for observation in observations] == [
        first,
        second,
        third,
    ]
    assert [observation.state for observation in observations] == [
        ExecutionState.SUCCEEDED,
        ExecutionState.RUNNING,
        ExecutionState.FAILED,
    ]
    assert [observation.exit_code for observation in observations] == [0, None, 9]
    assert observations[0].metadata["stdout_path"] == "/remote/run/logs/123_0.stdout"
    assert observations[1].metadata["stderr_path"] == "/remote/run/logs/123_1.stderr"
    assert observations[2].metadata["stdout_path"] == "/remote/run/logs/123_2.stdout"


def test_slurm_query_batches_large_reference_sets() -> None:
    references = tuple(SchedulerReference(str(index)) for index in range(1, 502))
    first, second = references[:500], references[500:]
    transport = ScriptedTransport(
        deque(
            (
                _command_result(
                    Command(("unused",)),
                    0,
                    "".join(
                        f"{item.native_id}|RUNNING|Unknown|node01\n" for item in first
                    ),
                ),
                _command_result(
                    Command(("unused",)),
                    0,
                    "".join(
                        f"{item.native_id}|RUNNING|Unknown|node01\n" for item in second
                    ),
                ),
            )
        )
    )

    observations = SlurmScheduler(transport).query(references)

    assert tuple(item.reference for item in observations) == references
    assert len(transport.run_calls) == 2
    assert transport.run_calls[0].argv[4].count(",") == 499
    assert transport.run_calls[1].argv[4] == "501"


def test_slurm_controller_array_limit_is_explicitly_discovered() -> None:
    transport = ScriptedTransport(
        deque(
            [
                _command_result(
                    Command(("scontrol", "show", "config")),
                    0,
                    "ClusterName = shoal\nMaxArraySize = 1001\nSlurmctldPort = 6817\n",
                )
            ]
        )
    )

    assert SlurmScheduler(transport).array_limit() == 1001


@pytest.mark.parametrize("output", ["ClusterName = shoal\n", "MaxArraySize = 0\n"])
def test_slurm_controller_rejects_missing_or_invalid_array_limit(output: str) -> None:
    transport = ScriptedTransport(
        deque([_command_result(Command(("unused",)), 0, output)])
    )

    with pytest.raises(SlurmQueryError, match="MaxArraySize"):
        SlurmScheduler(transport).array_limit()


@pytest.mark.parametrize("native_id", ["123_", "123_1.batch", "123-1", "text"])
def test_slurm_query_rejects_non_element_scheduler_references(native_id: str) -> None:
    scheduler = SlurmScheduler(ScriptedTransport(deque([])))

    with pytest.raises(ValueError, match="job or job_array-index"):
        scheduler.query((SchedulerReference(native_id),))


def test_naive_slurm_timestamps_are_not_fabricated_without_site_timezone() -> None:
    reference = SchedulerReference("123")
    transport = ScriptedTransport(
        deque(
            [
                _command_result(
                    Command(("unused",)),
                    0,
                    "123|RUNNING|2026-08-15T10:01:02|node01\n",
                )
            ]
        )
    )

    observation = SlurmScheduler(transport).query((reference,))[0]

    assert observation.started_at is None
    assert observation.metadata["native_start"] == "2026-08-15T10:01:02"


def test_slurm_query_marks_accounting_lag_explicitly() -> None:
    reference = SchedulerReference("789")
    transport = ScriptedTransport(deque([]))
    scheduler = SlurmScheduler(transport)
    transport.results.extend(
        (
            _command_result(Command(("unused",)), 0, ""),
            _command_result(Command(("unused",)), 0, ""),
        )
    )

    observation = scheduler.query((reference,))[0]

    assert observation.state is ExecutionState.UNKNOWN
    assert observation.native_state == "ACCOUNTING_PENDING"
    assert observation.metadata == {"accounting_pending": True}


@pytest.mark.parametrize(
    ("reason", "expected_state", "held"),
    [
        ("Resources", ExecutionState.QUEUED, False),
        ("JobHeldUser", ExecutionState.QUEUED, True),
        ("launch failed requeued held", ExecutionState.FAILED, True),
    ],
)
def test_slurm_query_preserves_pending_reasons_and_fails_launch_holds(
    reason: str,
    expected_state: ExecutionState,
    held: bool,
) -> None:
    reference = SchedulerReference("789")
    transport = ScriptedTransport(
        deque(
            [
                _command_result(
                    Command(("unused",)),
                    0,
                    f"789|PENDING|Unknown|(null)|{reason}\n",
                )
            ]
        )
    )

    observation = SlurmScheduler(transport).query((reference,))[0]

    normalized_reason = reason.replace(" ", "_")
    assert observation.state is expected_state
    assert observation.native_state == f"PENDING ({normalized_reason})"
    assert observation.metadata["pending_reason"] == normalized_reason
    assert observation.metadata.get("scheduler_held", False) is held


def test_slurm_termination_signal_is_not_lost() -> None:
    transport = ScriptedTransport(
        deque(
            (
                _command_result(Command(("unused",)), 0, ""),
                _command_result(
                    Command(("unused",)), 0, "18|FAILED|0:9|Unknown|Unknown|node01|\n"
                ),
            )
        )
    )
    result = SlurmScheduler(transport).query((SchedulerReference("18"),))[0]
    assert result.state is ExecutionState.FAILED
    assert result.exit_code == 0
    assert result.metadata["termination_signal"] == 9
    assert result.metadata["native_exit"] == "0:9"


def test_slurm_query_falls_back_to_scontrol_when_accounting_is_disabled() -> None:
    reference = SchedulerReference("18")
    transport = ScriptedTransport(
        deque(
            (
                _command_result(Command(("unused",)), 0, ""),
                _command_result(
                    Command(("unused",)),
                    1,
                    "",
                    "Slurm accounting storage is disabled",
                ),
                _command_result(
                    Command(("unused",)),
                    0,
                    "JobId=18 JobState=COMPLETED ExitCode=0:0 "
                    "StartTime=2026-08-15T21:13:48 "
                    "EndTime=2026-08-15T21:13:49 NodeList=shoal1\n",
                ),
            )
        )
    )

    observation = SlurmScheduler(transport).query((reference,))[0]

    assert observation.state is ExecutionState.SUCCEEDED
    assert observation.native_state == "COMPLETED"
    assert observation.exit_code == 0
    assert observation.started_at is None
    assert observation.finished_at is None
    assert observation.metadata == {
        "source": "scontrol",
        "native_start": "2026-08-15T21:13:48",
        "native_end": "2026-08-15T21:13:49",
        "allocated_nodes": "shoal1",
    }
    assert transport.run_calls[-1] == Command(("scontrol", "show", "job", "-o", "18"))


def test_slurm_scontrol_fallback_aggregates_root_array_elements() -> None:
    reference = SchedulerReference("18")
    transport = ScriptedTransport(
        deque(
            (
                _command_result(Command(("unused",)), 0, ""),
                _command_result(Command(("unused",)), 1, "", "accounting disabled"),
                _command_result(
                    Command(("unused",)),
                    0,
                    "JobId=19 ArrayJobId=18 ArrayTaskId=0 "
                    "JobState=COMPLETED ExitCode=0:0 "
                    "StartTime=2026-08-15T21:13:48 "
                    "EndTime=2026-08-15T21:13:49 NodeList=node01\n"
                    "JobId=20 ArrayJobId=18 ArrayTaskId=1 "
                    "JobState=COMPLETED ExitCode=0:0 "
                    "StartTime=2026-08-15T21:13:48 "
                    "EndTime=2026-08-15T21:13:50 NodeList=node02\n",
                ),
            )
        )
    )

    observation = SlurmScheduler(transport).query((reference,))[0]

    assert observation.state is ExecutionState.SUCCEEDED
    assert observation.native_state == "COMPLETED"
    assert observation.exit_code == 0
    assert observation.metadata == {
        "source": "scontrol",
        "array_elements": 2,
        "native_start": "2026-08-15T21:13:48",
        "native_end": "2026-08-15T21:13:50",
        "allocated_nodes": "node01,node02",
    }


def test_slurm_scontrol_fallback_accepts_internal_array_element_job_id() -> None:
    reference = SchedulerReference("18_0")
    transport = ScriptedTransport(
        deque(
            (
                _command_result(Command(("unused",)), 0, ""),
                _command_result(Command(("unused",)), 1, "", "accounting disabled"),
                _command_result(
                    Command(("unused",)),
                    0,
                    "JobId=19 ArrayJobId=18 ArrayTaskId=0 "
                    "JobState=COMPLETED ExitCode=0:0 "
                    "StartTime=2026-08-15T21:13:48 "
                    "EndTime=2026-08-15T21:13:49 NodeList=node01\n",
                ),
            )
        )
    )

    observation = SlurmScheduler(transport).query((reference,))[0]

    assert observation.state is ExecutionState.SUCCEEDED
    assert observation.exit_code == 0


def test_slurm_query_reports_failed_scontrol_fallback() -> None:
    transport = ScriptedTransport(
        deque(
            (
                _command_result(Command(("unused",)), 0, ""),
                _command_result(Command(("unused",)), 1, "", "accounting disabled"),
                _command_result(Command(("unused",)), 1, "", "invalid job id"),
            )
        )
    )

    with pytest.raises(SlurmQueryError, match="scontrol fallback failed"):
        SlurmScheduler(transport).query((SchedulerReference("18"),))


def test_slurm_query_classifies_ssh_exit_255_as_transient() -> None:
    transport = ScriptedTransport(
        deque(
            _command_result(Command(("unused",)), 255, "", "transport unavailable")
            for _ in range(3)
        )
    )

    with pytest.raises(SlurmQueryError) as failure:
        SlurmScheduler(transport).query((SchedulerReference("18"),))

    assert failure.value.transient
    assert "squeue failed with exit code 255" in str(failure.value)
    assert "sacct failed with exit code 255" in str(failure.value)
    assert "scontrol fallback failed" in str(failure.value)


@pytest.mark.parametrize(
    ("native", "exit_code", "expected"),
    [
        ("PENDING", None, ExecutionState.QUEUED),
        ("CONFIGURING", None, ExecutionState.QUEUED),
        ("RUNNING", None, ExecutionState.RUNNING),
        ("COMPLETING", None, ExecutionState.RUNNING),
        ("COMPLETED", 0, ExecutionState.SUCCEEDED),
        ("COMPLETED", 1, ExecutionState.FAILED),
        ("FAILED", 1, ExecutionState.FAILED),
        ("OUT_OF_MEMORY", 137, ExecutionState.FAILED),
        ("TIMEOUT", 0, ExecutionState.FAILED),
        ("PREEMPTED", 0, ExecutionState.FAILED),
        ("CANCELLED by 42", 0, ExecutionState.CANCELLED),
        ("FUTURE_STATE", None, ExecutionState.UNKNOWN),
    ],
)
def test_slurm_native_states_have_comprehensive_portable_mapping(
    native: str, exit_code: int | None, expected: ExecutionState
) -> None:
    assert _portable_state(native, exit_code) is expected


@pytest.mark.parametrize(
    ("results", "message"),
    [
        ((1, "", "permission denied"), "squeue failed"),
        ((0, "malformed", ""), "malformed row"),
    ],
)
def test_slurm_query_rejects_command_and_parse_failures(
    results: tuple[int, str, str], message: str
) -> None:
    exit_code, stdout, stderr = results
    transport = ScriptedTransport(
        deque([_command_result(Command(("unused",)), exit_code, stdout, stderr)])
    )

    with pytest.raises(SlurmQueryError, match=message) as failure:
        SlurmScheduler(transport).query((SchedulerReference("123"),))

    assert not failure.value.transient


def test_slurm_query_validates_reference_collection() -> None:
    scheduler = SlurmScheduler(ScriptedTransport(deque([])))
    reference = SchedulerReference("123")

    assert scheduler.query(()) == ()
    with pytest.raises(ValueError, match="unique"):
        scheduler.query((reference, reference))
    with pytest.raises(ValueError, match="numeric"):
        scheduler.query((SchedulerReference("local-1"),))


def test_slurm_cancel_requests_then_reconciles_state() -> None:
    reference = SchedulerReference("123")
    transport = ScriptedTransport(
        deque(
            [
                _command_result(Command(("unused",)), 0, ""),
                _command_result(Command(("unused",)), 0, "123|CANCELLED|N/A|(null)\n"),
            ]
        )
    )

    observation = SlurmScheduler(transport).cancel((reference,))[0]

    assert observation.state is ExecutionState.CANCELLED
    assert transport.run_calls[0] == Command(("scancel", "--", "123"))


def test_slurm_cancel_treats_terminal_invalid_job_race_as_success() -> None:
    reference = SchedulerReference("123")
    transport = ScriptedTransport(
        deque(
            [
                _command_result(Command(("unused",)), 1, "", "invalid job id"),
                _command_result(Command(("unused",)), 0, ""),
                _command_result(
                    Command(("unused",)),
                    0,
                    "123|COMPLETED|0:0|2026-08-15T10:00:00|"
                    "2026-08-15T10:01:00|node01|\n",
                ),
            ]
        )
    )

    observation = SlurmScheduler(transport).cancel((reference,))[0]

    assert observation.state is ExecutionState.SUCCEEDED


def test_slurm_cancel_reports_nonzero_when_job_remains_active() -> None:
    reference = SchedulerReference("123")
    transport = ScriptedTransport(
        deque(
            [
                _command_result(Command(("unused",)), 1, "", "permission denied"),
                _command_result(
                    Command(("unused",)),
                    0,
                    "123|RUNNING|2026-08-15T10:00:00|node01\n",
                ),
            ]
        )
    )

    with pytest.raises(SlurmCancellationError) as caught:
        SlurmScheduler(transport).cancel((reference,))
    assert "permission denied" not in str(caught.value)
    assert "diagnostic redacted" in str(caught.value)


def test_slurm_errors_do_not_expose_scheduler_stderr() -> None:
    secret = "API_TOKEN=must-not-leak"
    transport = ScriptedTransport(
        deque([_command_result(Command(("unused",)), 1, "", secret)])
    )

    with pytest.raises(SlurmSubmissionError) as caught:
        SlurmScheduler(transport).submit(_group())

    assert secret not in str(caught.value)
    assert "exit code 1" in str(caught.value)
    assert "diagnostic redacted" in str(caught.value)
