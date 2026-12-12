"""Bounded explanations from durable Run evidence; no target queries."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime

from rundra.domain.records import LAST_SCHEDULER_OBSERVATION_AT, RunRecord
from rundra.domain.states import ExecutionState


@dataclass(frozen=True, slots=True)
class RunExplanation:
    stage: str
    message: str
    evidence_at: str
    evidence_source: str
    next_command: str | None

    def line(self) -> str:
        return f"{self.message} ({self.evidence_source}: {self.evidence_at})"

    def stale(self, run_id: str, state: ExecutionState) -> RunExplanation:
        return replace(
            self,
            stage="observation_unavailable",
            message=(
                f"Last recorded state: {state.value}. No fresh observation; "
                "the Run may still be active. Do not resubmit."
            ),
            next_command=f"rundr status {run_id} --diagnostics",
        )


def last_scheduler_observation_at(record: RunRecord) -> str | None:
    """Return only a recorded, timezone-aware scheduler observation time."""
    value = record.scheduler_metadata.get(LAST_SCHEDULER_OBSERVATION_AT)
    if not isinstance(value, str):
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return timestamp.isoformat() if timestamp.utcoffset() is not None else None


def explain_record(record: RunRecord) -> RunExplanation:
    run = record.run
    updated = last_scheduler_observation_at(record)
    if record.completed_at is not None:
        at, source = record.completed_at.isoformat(), "completion"
    elif updated is not None:
        at, source = updated, "scheduler observation"
    elif record.started_at is not None:
        at, source = record.started_at.isoformat(), "start"
    elif record.submitted_at is not None:
        at, source = record.submitted_at.isoformat(), "submission"
    else:
        at, source = run.created_at.isoformat(), "record creation"
    next_command: str | None = f"rundr status {run.id} --diagnostics"
    prep = record.preparation
    if prep is not None and prep.builder_status in {"FAILED", "CANCELLED"}:
        stage = "preparation_failed"
        message = (
            f"Preparation job {prep.builder_scheduler_id or '(unknown ID)'} "
            f"ended with {prep.builder_state or prep.builder_status}; "
            "dependent scientific work could not start."
        )
        next_command = f"rundr logs {run.id} --preparation"
    elif run.state in {ExecutionState.FAILED, ExecutionState.CANCELLED}:
        stage, message = "terminal", f"Run ended with {run.state.value}."
        next_command = f"rundr inspect {run.id} --diagnostics"
    elif run.state is ExecutionState.SUCCEEDED:
        stage, message, next_command = "complete", "Scientific work finished.", None
    elif prep is not None and prep.builder_status in {"SUBMITTED", "QUEUED", "RUNNING"}:
        stage = "preparation"
        message = (
            f"Scientific work is waiting for preparation job "
            f"{prep.builder_scheduler_id or '(unknown ID)'} "
            f"({prep.builder_state or prep.builder_status})."
        )
        next_command = f"rundr logs {run.id} --preparation"
    elif run.state in {ExecutionState.SUBMITTED, ExecutionState.QUEUED}:
        stage = "scheduler_queue"
        message = f"Waiting for execution; scheduler state: {record.native_state or 'not reported'}."
        next_command = f"rundr await {run.id}"
    elif run.state is ExecutionState.RUNNING:
        stage, message = "execution", "Scientific work was observed running."
        next_command = f"rundr await {run.id}"
    else:
        stage, message = "submission", f"Recorded submission state: {run.state.value}."
    return RunExplanation(stage, message, at, source, next_command)
