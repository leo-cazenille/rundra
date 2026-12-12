from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import PurePath

from rundra.domain.models import Command, TaskId
from rundra.ports import Transport

HARDWARE_PAGE_SIZE = 64
_DIRECTORY = "task-hardware"
_SAMPLE_LIMIT = 8192
_UUID = re.compile(r"GPU-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
_NODE = re.compile(r"[A-Za-z0-9_.-]{1,253}")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._+()/:-]{0,119}")
_DRIVER = re.compile(r"[0-9]+(?:\.[0-9]+){1,4}")

# The prefix is empty for the host, or an argument-vector container invocation.
# Do not infer identity from numeric CUDA indices or read unbounded tool output.
SNAPSHOT_FUNCTION = r"""
rundra_hardware_snapshot() {
  (
    destination=$1
    gpu_requested=$2
    shift 2
    export LC_ALL=C
    {
      printf 'RUNDRA_HARDWARE 1\n%s\n%s\n%s\n' \
        "$(hostname)" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$gpu_requested"
      if [ "$gpu_requested" = 1 ]; then
        printf '%s\n' "${CUDA_VISIBLE_DEVICES:-${SLURM_JOB_GPUS:-}}"
        timeout -k 2 5 "$@" nvidia-smi \
          --query-gpu=uuid,name,memory.total,driver_version \
          --format=csv,noheader,nounits 2>/dev/null | head -c 7168
      else
        printf '\n'
      fi
    } > "$destination"
  )
}
"""

_RECORD = (
    SNAPSHOT_FUNCTION
    + r"""
directory=${1#shared:}
task=$2
gpu_requested=$3
shift 3
case "$task" in task_[0-9]*) ;; *) exec "$@" ;; esac
case "$task" in *[!a-z_0-9]*) exec "$@" ;; esac
if (umask 077; mkdir -p -- "$directory") 2>/dev/null && [ ! -L "$directory" ]; then
  if pending=$(mktemp "$directory/.hardware.XXXXXX" 2>/dev/null); then
    if rundra_hardware_snapshot "$pending" "$gpu_requested" 2>/dev/null; then
      mv -fT -- "$pending" "$directory/$task.txt" 2>/dev/null || :
    fi
    rm -f -- "$pending" 2>/dev/null || :
  fi
fi
exec "$@"
"""
)

_READ = r"""
set -eu
directory=$1
shift
test ! -L "$directory"
[ -e "$directory" ] || exit 0
test -d "$directory" && test -r "$directory" && test -x "$directory"
for task do
  file=$directory/$task.txt
  [ -f "$file" ] && [ ! -L "$file" ] || continue
  data=$(head -c 8193 -- "$file")
  printf '%s\n' "$data" | awk -v task="$task" '{printf "%s\t%s\n",task,$0}'
done
"""


class HardwareReadError(RuntimeError):
    """Hardware observations could not be read from the recorded workspace."""


@dataclass(frozen=True, slots=True)
class GpuDevice:
    uuid: str
    model: str
    memory_total_bytes: int | None
    driver_version: str | None

    def document(self) -> dict[str, object]:
        return {
            "model": self.model,
            "memory_total_bytes": self.memory_total_bytes,
            "driver_version": self.driver_version,
        }


@dataclass(frozen=True, slots=True)
class HardwareSnapshot:
    node: str
    observed_at: datetime
    gpu_scope: str
    gpus: tuple[GpuDevice, ...]

    def document(self) -> dict[str, object]:
        return {
            "node": self.node,
            "observed_at": self.observed_at.isoformat(),
            "gpu_scope": self.gpu_scope,
            "gpus": [device.document() for device in self.gpus],
        }


@dataclass(frozen=True, slots=True)
class RunHardwarePage:
    status: str
    total: int
    offset: int
    items: tuple[tuple[TaskId, HardwareSnapshot | None], ...] = ()

    @property
    def next_offset(self) -> int | None:
        end = self.offset + len(self.items)
        return end if self.items and end < self.total else None

    def document(self) -> dict[str, object]:
        return {
            "format_version": 1,
            "status": self.status,
            "total": self.total,
            "offset": self.offset,
            "limit": HARDWARE_PAGE_SIZE,
            "next_offset": self.next_offset,
            "items": [
                {
                    "task_id": str(task),
                    "status": "available" if sample is not None else "not_recorded",
                    "observation": None if sample is None else sample.document(),
                }
                for task, sample in self.items
            ],
        }


def parse_hardware_snapshot(output: str) -> HardwareSnapshot | None:
    rows = output.splitlines()
    if len(output) > _SAMPLE_LIMIT or len(rows) < 4:
        return None
    header, node, clock, requested = rows[:4]
    if (
        header != "RUNDRA_HARDWARE 1"
        or _NODE.fullmatch(node) is None
        or requested not in {"0", "1"}
    ):
        return None
    try:
        observed_at = datetime.fromisoformat(clock)
    except ValueError:
        return None
    if observed_at.utcoffset() is None:
        return None
    if requested == "0":
        return HardwareSnapshot(node, observed_at, "not_requested", ())
    devices: dict[str, GpuDevice] = {}
    for row in rows[5:]:
        try:
            columns = next(csv.reader([row], skipinitialspace=True, strict=True))
        except csv.Error:
            continue
        if len(columns) != 4:
            continue
        identifier, model, memory, driver = (item.strip() for item in columns)
        if _UUID.fullmatch(identifier) is None or _MODEL.fullmatch(model) is None:
            continue
        devices[identifier.lower()] = GpuDevice(
            identifier.lower(),
            model,
            int(memory) << 20 if re.fullmatch(r"[0-9]{1,10}", memory) else None,
            driver if _DRIVER.fullmatch(driver) else None,
        )
    if not devices:
        return HardwareSnapshot(node, observed_at, "unavailable", ())
    mask = rows[4].split(",") if len(rows) >= 5 else []
    if mask and all(_UUID.fullmatch(value) for value in mask):
        selected = {value.lower() for value in mask}
        matched = devices.keys() & selected
        scope = (
            "uuid_mask"
            if matched == selected
            else "partial_uuid_mask"
            if matched
            else "unavailable"
        )
        return HardwareSnapshot(
            node, observed_at, scope, tuple(devices[key] for key in sorted(matched))
        )
    return HardwareSnapshot(
        node,
        observed_at,
        "visible_only",
        tuple(devices[key] for key in sorted(devices)),
    )


def record_task_hardware_command(
    command: Command,
    *,
    metadata_root: PurePath,
    task_id: str,
    gpu_requested: bool,
) -> Command:
    """Capture bounded best-effort evidence before executing the Task once."""
    return Command(
        (
            "sh",
            "-c",
            _RECORD,
            "rundra-task-hardware",
            f"shared:{metadata_root / _DIRECTORY}",
            task_id,
            "1" if gpu_requested else "0",
            *command.argv,
        ),
        environment=command.environment,
        working_directory=command.working_directory,
    )


def _read(transport: Transport, command: Command) -> str:
    try:
        result = transport.run(command)
    except (OSError, RuntimeError, ValueError):
        raise HardwareReadError("Could not read Run hardware evidence") from None
    if result.exit_code != 0:
        raise HardwareReadError("Could not read Run hardware evidence")
    return result.stdout


def read_hardware_snapshot(
    transport: Transport, path: PurePath
) -> HardwareSnapshot | None:
    output = _read(
        transport,
        Command(
            (
                "sh",
                "-c",
                'if [ -f "$1" ] && [ ! -L "$1" ]; then head -c 8193 -- "$1"; fi',
                "rundra-hardware",
                str(path),
            )
        ),
    )
    return parse_hardware_snapshot(output)


def read_task_hardware(
    transport: Transport, metadata: PurePath, tasks: tuple[TaskId, ...]
) -> dict[TaskId, HardwareSnapshot]:
    if not tasks:
        return {}
    expected = {str(task): task for task in tasks}
    output = _read(
        transport,
        Command(
            (
                "sh",
                "-c",
                _READ,
                "rundra-task-hardware",
                str(metadata / _DIRECTORY),
                *expected,
            )
        ),
    )
    lines: dict[TaskId, list[str]] = {}
    for row in output.splitlines():
        name, separator, content = row.partition("\t")
        if separator and name in expected:
            lines.setdefault(expected[name], []).append(content)
    return {
        task: snapshot
        for task, rows in lines.items()
        if (snapshot := parse_hardware_snapshot("\n".join(rows))) is not None
    }
