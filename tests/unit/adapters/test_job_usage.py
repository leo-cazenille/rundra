from __future__ import annotations

import json
from collections import deque
from datetime import UTC, datetime

import pytest

from rundra.adapters.htcondor import HTCondorScheduler
from rundra.adapters.pbs import OpenPBSScheduler
from rundra.adapters.slurm import SlurmScheduler
from rundra.domain.models import Command
from rundra.ports import CapabilityCheck, CommandResult, UsageQueryError


class _Replies:
    def __init__(self, *rows: str) -> None:
        self.rows = deque(rows)
        self.commands: list[Command] = []

    def check(self) -> CapabilityCheck:
        return CapabilityCheck("test")

    def run(self, command: Command) -> CommandResult:
        self.commands.append(command)
        at = datetime.now(UTC)
        return CommandResult(command, 0, self.rows.popleft(), "", at, at)


def test_slurm_reads_live_array_member_and_never_sums_duplicate_steps() -> None:
    transport = _Replies(
        "42_3|81|RUNNING|12|4|00:00:03|\n"
        "42_3.batch|81.batch|RUNNING|12|4|00:00:03|50M\n"
        "42_3.extern|81.extern|RUNNING|12|4|00:00:03|200M\n",
        "81.batch|00:00:04|80M\n",
    )
    rows = SlurmScheduler(transport).job_usage(("42_3",), live=True)
    assert transport.commands[0].argv[0] == "sacct"
    assert "42_3" in transport.commands[0].argv
    assert transport.commands[1].argv[0] == "sstat"
    assert "81" in transport.commands[1].argv
    sample = rows["42_3"]
    assert sample.source == "sstat+sacct"
    assert sample.cpu_seconds == 3
    assert sample.elapsed_seconds == 12
    assert sample.allocated_cpus == 4
    assert sample.average_task_cpu_seconds == 4
    assert sample.memory_scope == "max_task_rss"
    assert sample.memory_bytes == 80 * 1024**2


def test_slurm_finished_allocations_keep_elapsed_and_cpu_times_separate() -> None:
    transport = _Replies(
        "12|12|COMPLETED|86409|2|1-00:00:00.125|\n"
        "12.batch|12.batch|COMPLETED|86409|2|1-00:00:00.125|64000K\n"
        "99|99|COMPLETED|3|1|00:00:02|1G\n"
    )
    rows = SlurmScheduler(transport).job_usage(("12",), live=False)
    assert len(transport.commands) == 1
    assert set(rows) == {"12"}
    assert rows["12"].elapsed_seconds == 86409
    assert rows["12"].cpu_seconds == 86400.125
    assert rows["12"].memory_bytes == 64000 * 1024


def test_pbs_uses_actual_resources_not_the_request() -> None:
    transport = _Replies(
        json.dumps(
            {
                "Jobs": {
                    "9[3].pbs": {
                        "Resource_List": {"mem": "2gb"},
                        "resources_used": {
                            "cput": "00:01:12",
                            "walltime": "00:00:30",
                            "cpupercent": 240,
                            "mem": "800kb",
                        },
                    }
                }
            }
        )
    )
    result = OpenPBSScheduler(transport).job_usage(("9[3].pbs", "9[4].pbs"), live=True)
    assert transport.commands[0].argv == (
        "qstat",
        "-x",
        "-f",
        "-F",
        "json",
        "9[3].pbs",
        "9[4].pbs",
    )
    assert set(result) == {"9[3].pbs"}
    sample = result["9[3].pbs"]
    assert sample.cpu_seconds == 72
    assert sample.native_cpu_percent == 240
    assert sample.memory_bytes == 800 * 1024
    assert sample.memory_scope == "job_reported"
    assert sample.allocated_cpus is None


def test_htcondor_uses_history_for_missing_jobs_and_preserves_attempt_scope() -> None:
    transport = _Replies(
        json.dumps([{"ClusterId": 14, "ProcId": 0, "MemoryUsage": 30}]),
        json.dumps(
            [
                {
                    "ClusterId": 14,
                    "ProcId": 1,
                    "CumulativeRemoteUserCpu": 2,
                    "CumulativeRemoteSysCpu": 3,
                    "RemoteUserCpu": 1,
                    "RemoteSysCpu": 1,
                    "RemoteWallClockTime": 30,
                    "MemoryUsage": 40,
                }
            ]
        ),
    )
    rows = HTCondorScheduler(transport).job_usage(("14.0", "14.1"), live=True)
    assert transport.commands[0].argv[:3] == ("condor_q", "14.0", "14.1")
    assert transport.commands[1].argv[:2] == ("condor_history", "14.1")
    assert rows["14.0"].cpu_seconds is None
    assert rows["14.1"].cpu_seconds == 5
    assert rows["14.1"].memory_scope == "job_peak"
    assert rows["14.1"].memory_bytes == 40 * 1024**2


def test_malformed_usage_and_argument_like_ids_are_rejected() -> None:
    transport = _Replies("bad|row\n")
    scheduler = SlurmScheduler(transport)
    with pytest.raises(UsageQueryError, match="reference"):
        scheduler.job_usage(("--help",), live=False)
    assert not transport.commands
    with pytest.raises(UsageQueryError, match="unavailable"):
        scheduler.job_usage(("123",), live=False)
    assert len(transport.commands) == 1
