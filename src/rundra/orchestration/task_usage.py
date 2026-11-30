from __future__ import annotations

import re
from math import isfinite
from pathlib import PurePath

from rundra.domain.models import Command, TaskId
from rundra.domain.usage import ResourceUsage
from rundra.ports import Transport, UsageQueryError

_DIRECTORY = "task-usage"
_SAMPLE = re.compile(
    r"1 ([0-9]+[.,]?[0-9]*) ([0-9]+[.,]?[0-9]*) ([0-9]+[.,]?[0-9]*) ([0-9]+)"
)

_MEASURE = """\
root=${1#shared:}
task=$2
shift 2
case "$task" in task_[0-9]*) ;; *) exec "$@" ;; esac
case "$task" in *[!a-z_0-9]*) exec "$@" ;; esac
meter=/usr/bin/time
if [ ! -x "$meter" ]; then exec "$@"; fi
case "$("$meter" --version 2>/dev/null)" in *GNU*) ;; *) exec "$@" ;; esac
if ! (umask 077; mkdir -p -- "$root") 2>/dev/null || [ -L "$root" ]; then
  exec "$@"
fi
pending=$(mktemp "$root/.measurement.XXXXXX" 2>/dev/null) || exec "$@"
"$meter" -q -f '1 %e %U %S %M' -o "$pending" -- "$@"
status=$?
if [ -s "$pending" ]; then
  mv -f -- "$pending" "$root/$task.txt" 2>/dev/null || rm -f -- "$pending" 2>/dev/null
else
  rm -f -- "$pending" 2>/dev/null
fi
exit "$status"
"""

_READ = """\
set -eu
root=$1
shift
test ! -L "$root"
if [ ! -e "$root" ]; then exit 0; fi
test -d "$root" && test -r "$root" && test -x "$root"
for task do
  file=$root/$task.txt
  [ -f "$file" ] && [ ! -L "$file" ] || continue
  sample=$(head -c 256 -- "$file") || exit 1
  case "$sample" in *'
'*) continue ;; esac
  printf '%s\\t%s\\n' "$task" "$sample"
done
"""


def measure_task_command(
    command: Command, *, metadata_root: PurePath, task_id: str
) -> Command:
    """Wrap only opted-in tasks; shared metadata survives allocation scratch."""
    return Command(
        (
            "sh",
            "-c",
            _MEASURE,
            "rundra-task-usage",
            f"shared:{metadata_root / _DIRECTORY}",
            task_id,
            *command.argv,
        ),
        environment=command.environment,
        working_directory=command.working_directory,
    )


def read_task_usage(
    transport: Transport, metadata_root: PurePath, tasks: tuple[TaskId, ...]
) -> dict[str, ResourceUsage]:
    """Read explicitly selected small samples; unfinished tasks have no row."""
    roots = tuple(str(task) for task in tasks)
    if not roots:
        return {}
    try:
        result = transport.run(
            Command(
                (
                    "sh",
                    "-c",
                    _READ,
                    "rundra-usage",
                    str(metadata_root / _DIRECTORY),
                    *roots,
                )
            )
        )
    except (OSError, RuntimeError, ValueError):
        raise UsageQueryError("Could not read Task measurements") from None
    if result.exit_code != 0:
        raise UsageQueryError("Could not read Task measurements")
    samples: dict[str, ResourceUsage] = {}
    expected = set(roots)
    for row in result.stdout.splitlines():
        task, separator, line = row.partition("\t")
        match = _SAMPLE.fullmatch(line)
        if not separator or task not in expected or match is None or len(line) > 128:
            continue
        elapsed, user, system = (float(match[i].replace(",", ".")) for i in (1, 2, 3))
        if not isfinite(elapsed) or not isfinite(user + system):
            continue
        samples[task] = ResourceUsage(
            "gnu_time",
            cpu_seconds=user + system,
            elapsed_seconds=elapsed,
            memory_bytes=int(match[4]) * 1024,
            memory_scope="max_process_rss",
        )
    return samples
