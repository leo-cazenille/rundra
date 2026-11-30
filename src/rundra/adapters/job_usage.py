from __future__ import annotations

import json
import re
from dataclasses import replace
from math import isfinite

from rundra.domain.models import Command
from rundra.domain.usage import ResourceUsage
from rundra.ports import Transport, UsageQueryError

_SLURM_JOB = re.compile(r"[0-9]+(?:_[0-9]+)?")
_PBS_JOB = re.compile(r"[0-9]+(?:\[[0-9]*\])?(?:\.[A-Za-z0-9._-]+)?")
_CONDOR_JOB = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_DURATION = re.compile(r"(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+(?:\.\d+)?)")
_SIZE = re.compile(r"(\d+(?:\.\d+)?)([KMGTPE])?(?:i?B)?", re.IGNORECASE)
_UNITS = "KMGTPE"
_LIVE_SLURM_STATES = {"RUNNING", "COMPLETING", "CONFIGURING", "RESIZING", "SUSPENDED"}
_CONDOR_FIELDS = (
    "ClusterId,ProcId,CumulativeRemoteUserCpu,CumulativeRemoteSysCpu,"
    "RemoteUserCpu,RemoteSysCpu,RemoteWallClockTime,MemoryUsage,CpusProvisioned"
)


def _query(transport: Transport, argv: tuple[str, ...]) -> str | None:
    try:
        result = transport.run(Command(argv, environment={"LC_ALL": "C"}))
    except (OSError, RuntimeError, ValueError):
        return None
    # Some schedulers return partial stdout when not every requested job exists.
    if result.exit_code == 0 or result.stdout.strip():
        return result.stdout
    return None


def _validate_refs(references: tuple[str, ...], pattern: re.Pattern[str]) -> None:
    if not references or any(
        len(ref) > 128 or not pattern.fullmatch(ref) for ref in references
    ):
        raise UsageQueryError("Invalid scheduler accounting reference")


def _number(value: object) -> float | None:
    if type(value) not in {int, float, str} or len(str(value)) > 40:
        return None
    try:
        result = float(str(value))
    except ValueError:
        return None
    return result if result >= 0 and isfinite(result) else None


def _integer(value: object) -> int | None:
    parsed = _number(value)
    return int(parsed) if parsed is not None and parsed.is_integer() else None


def _add(left: float | None, right: float | None) -> float | None:
    if left is None or right is None:
        return None
    return _number(left + right)


def _seconds(value: object) -> float | None:
    if isinstance(value, str) and len(value) <= 40:
        match = _DURATION.fullmatch(value.strip())
        if match is not None:
            day, hours, minutes, seconds = match.groups()
            return (
                86400 * int(day or 0)
                + 3600 * int(hours or 0)
                + 60 * int(minutes)
                + float(seconds)
            )
    return _number(value)


def _bytes(value: object) -> int | None:
    if not isinstance(value, str) or len(value) > 40:
        return None
    match = _SIZE.fullmatch(value.strip())
    if match is None:
        return None
    magnitude, unit = match.groups()
    power = 0 if unit is None else _UNITS.index(unit.upper()) + 1
    return int(float(magnitude) * 1024**power)


def _json_document(output: str | None) -> object:
    if output is None:
        return None
    try:
        return json.loads(output)
    except (ValueError, RecursionError):
        return None


def _pipe_rows(output: str | None, width: int) -> list[list[str]] | None:
    if output is None:
        return None
    rows = [
        [part.strip() for part in line.split("|")]
        for line in output.splitlines()
        if line.strip()
    ]
    return rows if all(len(row) == width for row in rows) else None


def _max_rss(*values: int | None) -> int | None:
    # Slurm accounting reports zero when RSS is not collected.
    return max(
        (value for value in values if value is not None and value > 0), default=None
    )


def _slurm_step(identifier: str) -> tuple[str, bool]:
    root, separator, step = identifier.partition(".")
    return root, not separator or step == "batch" or step.isdecimal()


def slurm_job_usage(
    transport: Transport,
    references: tuple[str, ...],
    *,
    accounting: str,
    live: bool,
) -> dict[str, ResourceUsage]:
    """Read one page of Slurm allocation accounting and optional live steps."""
    _validate_refs(references, _SLURM_JOB)
    requested = set(references)
    finished = _pipe_rows(
        _query(
            transport,
            (
                accounting,
                "--noheader",
                "--parsable2",
                "--jobs",
                ",".join(references),
                "--format=JobID%128,JobIDRaw%128,State%32,ElapsedRaw,AllocCPUS,TotalCPU,MaxRSS",
            ),
        ),
        7,
    )
    samples: dict[str, ResourceUsage] = {}
    before: dict[str, tuple[str, str]] = {}
    memory: dict[str, int | None] = {}
    for job_id, raw_id, state, elapsed, allocated, cpu, accounting_rss in (
        finished or ()
    ):
        ref, scientific = _slurm_step(job_id)
        if ref not in requested or not scientific:
            continue
        memory[ref] = _max_rss(memory.get(ref), _bytes(accounting_rss))
        if job_id == ref:
            before[ref] = (state.split(maxsplit=1)[0] if state else "", raw_id)
            samples[ref] = ResourceUsage(
                "sacct",
                cpu_seconds=_seconds(cpu),
                elapsed_seconds=_seconds(elapsed),
                allocated_cpus=_integer(allocated),
            )
    for ref, peak_bytes in memory.items():
        if peak_bytes is not None:
            samples[ref] = replace(
                samples.get(ref, ResourceUsage("sacct")),
                memory_bytes=peak_bytes,
                memory_scope="max_task_rss",
            )
    active_by_raw: dict[str, str] = {}
    if live:
        for ref in references:
            state, raw_id = before.get(ref, ("", ""))
            if not state or state in _LIVE_SLURM_STATES:
                active_by_raw[raw_id if _SLURM_JOB.fullmatch(raw_id) else ref] = ref
    running = None
    if active_by_raw:
        running = _pipe_rows(
            _query(
                transport,
                (
                    "sstat",
                    "--noheader",
                    "--parsable2",
                    "--allsteps",
                    "--jobs",
                    ",".join(active_by_raw),
                    "--format=JobID%128,AveCPU,MaxRSS",
                ),
            ),
            3,
        )
    live_steps: dict[str, dict[str, tuple[float | None, int | None]]] = {}
    for step_id, average_cpu, step_rss in running or ():
        root, scientific = _slurm_step(step_id)
        ref = active_by_raw.get(root, root)
        if scientific and ref in requested:
            live_steps.setdefault(ref, {})[step_id] = (
                _seconds(average_cpu),
                _bytes(step_rss),
            )
    for ref, steps in live_steps.items():
        history = samples.get(ref)
        sample = history or ResourceUsage("sstat")
        average = next(iter(steps.values()))[0] if len(steps) == 1 else None
        live_peak_bytes = _max_rss(
            sample.memory_bytes, *(values[1] for values in steps.values())
        )
        samples[ref] = replace(
            sample,
            source="sstat+sacct" if history is not None else "sstat",
            average_task_cpu_seconds=average,
            memory_bytes=live_peak_bytes,
            memory_scope="max_task_rss" if live_peak_bytes is not None else None,
        )
    if finished is None and running is None:
        raise UsageQueryError("Slurm accounting is unavailable")
    return samples


def pbs_job_usage(
    transport: Transport, references: tuple[str, ...], *, executable: str
) -> dict[str, ResourceUsage]:
    _validate_refs(references, _PBS_JOB)
    document = _json_document(
        _query(transport, (executable, "-x", "-f", "-F", "json", *references))
    )
    if not isinstance(document, dict) or not isinstance(document.get("Jobs"), dict):
        raise UsageQueryError("OpenPBS accounting is unavailable")
    samples: dict[str, ResourceUsage] = {}
    for ref in references:
        row = document["Jobs"].get(ref)
        used = row.get("resources_used") if isinstance(row, dict) else None
        if not isinstance(used, dict):
            continue
        memory = _bytes(used.get("mem"))
        samples[ref] = ResourceUsage(
            "qstat",
            cpu_seconds=_seconds(used.get("cput")),
            elapsed_seconds=_seconds(used.get("walltime")),
            memory_bytes=memory,
            memory_scope="job_reported" if memory is not None else None,
            allocated_cpus=_integer(used.get("ncpus")),
            native_cpu_percent=_number(used.get("cpupercent")),
        )
    return samples


def htcondor_job_usage(
    transport: Transport,
    references: tuple[str, ...],
    *,
    active_command: str,
    history_command: str,
    live: bool,
) -> dict[str, ResourceUsage]:
    _validate_refs(references, _CONDOR_JOB)
    samples: dict[str, ResourceUsage] = {}
    successful = False
    queries = (
        ((active_command, "condor_q"), (history_command, "condor_history"))
        if live
        else ((history_command, "condor_history"), (active_command, "condor_q"))
    )
    for program, source in queries:
        pending = tuple(ref for ref in references if ref not in samples)
        if not pending:
            break
        ads = _json_document(
            _query(
                transport, (program, *pending, "-json", "-attributes", _CONDOR_FIELDS)
            )
        )
        if not isinstance(ads, list) or any(not isinstance(row, dict) for row in ads):
            continue
        successful = True
        selected = set(pending)
        for row in ads:
            cluster = _integer(row.get("ClusterId"))
            proc = _integer(row.get("ProcId"))
            if cluster is None or proc is None:
                continue
            ref = f"{cluster}.{proc}"
            if ref not in selected:
                continue
            cpu = _add(
                _number(row.get("CumulativeRemoteUserCpu")),
                _number(row.get("CumulativeRemoteSysCpu")),
            )
            if cpu is None:
                cpu = _add(
                    _number(row.get("RemoteUserCpu")), _number(row.get("RemoteSysCpu"))
                )
            memory = _number(row.get("MemoryUsage"))
            sample = ResourceUsage(
                source,
                cpu_seconds=cpu,
                elapsed_seconds=_seconds(row.get("RemoteWallClockTime")),
                memory_bytes=None if memory is None else int(memory * 1024**2),
                memory_scope="job_peak" if memory is not None else None,
                allocated_cpus=_integer(row.get("CpusProvisioned")),
            )
            if sample.has_measurements:
                samples[ref] = sample
    if not successful:
        raise UsageQueryError("HTCondor accounting is unavailable")
    return samples
