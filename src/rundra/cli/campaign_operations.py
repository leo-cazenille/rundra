from __future__ import annotations

import hashlib
import json
import math
import os
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from time import monotonic, sleep

from rundra.cli.capability_doctor import (
    DoctorValue,
    doctor_operation,
)
from rundra.cli.operations import (
    ArtifactsValue,
    LogsValue,
    PlanValue,
    PreparationLogsValue,
    PurgeValue,
    ResolvedRunInputs,
    RunValue,
    StatusValue,
    TasksValue,
    ValidationValue,
    _config_error,
    artifacts_operation,
    cancel_operation,
    fetch_operation,
    logs_operation,
    plan_operation,
    purge_operation,
    resolve_run_inputs_operation,
    resume_operation,
    status_operation,
    submit_operation,
    tasks_operation,
    validate_operation,
)
from rundra.config.campaigns import (
    CampaignDefinition,
    CampaignLaunchConfig,
    load_campaign,
)
from rundra.config.errors import ConfigError
from rundra.config.launch import discover_project_launch
from rundra.config.sweeps import load_sweep_config
from rundra.deadlines import command_deadline, deadline_after
from rundra.domain.campaigns import (
    CampaignFailurePolicy,
    CampaignId,
    CampaignLaunchRecord,
    CampaignRecord,
    CampaignSubmissionState,
)
from rundra.domain.models import Artifact, RunId, TaskId
from rundra.domain.placement import PlacementDecision
from rundra.domain.preparation import PreparationStorageConfig
from rundra.domain.scaling import SeedRange
from rundra.domain.states import ExecutionState
from rundra.orchestration.polling import PollCadence, observe_many
from rundra.orchestration.service import _DEFAULT_QUERY_FAILURE_LIMIT
from rundra.persistence.campaign_store import JsonCampaignStore
from rundra.persistence.errors import RunNotFoundError, RunStoreError
from rundra.persistence.json_store import JsonRunStore
from rundra.persistence.purge_store import PurgeReceiptStore
from rundra.persistence.submission_store import SubmissionReceiptStore
from rundra.persistence.task_store import SqliteTaskStore
from rundra.results import OperationError, OperationResult
from rundra.scheduler_registry import scheduler_capabilities


@dataclass(frozen=True, slots=True)
class CampaignLaunchPlanValue:
    name: str
    inputs: ResolvedRunInputs
    plan: PlanValue

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name:
            raise ValueError("Campaign launch plan name must be nonblank")
        if type(self.inputs) is not ResolvedRunInputs:
            raise TypeError("Campaign launch plan inputs are invalid")
        if type(self.plan) is not PlanValue:
            raise TypeError("Campaign launch plan is invalid")

    @property
    def target(self) -> str:
        return self.inputs.target

    @property
    def destination(self) -> Path:
        return self.inputs.destination

    @property
    def task_count(self) -> int:
        task_space = self.plan.plan.task_space
        return (
            task_space.task_count
            if task_space is not None
            else len(self.plan.plan.units)
        )

    @property
    def concurrent_task_capacity(self) -> int:
        capacity = self.plan.plan.concurrent_task_capacity
        return self.task_count if capacity is None else capacity


@dataclass(frozen=True, slots=True)
class CampaignPlanValue:
    definition: CampaignDefinition
    experiment_source: Path
    project_file: Path | None
    launches: tuple[CampaignLaunchPlanValue, ...]
    warnings: tuple[str, ...] = ()
    format_version: int = 1
    placement: PlacementDecision | None = None

    def __post_init__(self) -> None:
        if type(self.definition) is not CampaignDefinition:
            raise TypeError("Campaign plan definition is invalid")
        if not isinstance(self.experiment_source, Path):
            raise TypeError("Campaign experiment source must be a Path")
        if self.project_file is not None and not isinstance(self.project_file, Path):
            raise TypeError("Campaign project file must be a Path or None")
        launches = tuple(self.launches)
        if not launches or any(
            type(item) is not CampaignLaunchPlanValue for item in launches
        ):
            raise ValueError("Campaign plan launches are invalid")
        if tuple(item.name for item in launches) != tuple(
            item.name for item in self.definition.launches
        ):
            raise ValueError("Campaign plan launch order differs from its definition")
        if any(type(warning) is not str or not warning for warning in self.warnings):
            raise ValueError("Campaign plan warnings are invalid")
        if self.format_version != 1:
            raise ValueError("Campaign plan format version must be 1")
        if self.placement is not None and type(self.placement) is not PlacementDecision:
            raise TypeError("Campaign plan placement decision is invalid")
        object.__setattr__(self, "launches", launches)
        object.__setattr__(self, "warnings", tuple(self.warnings))

    @property
    def name(self) -> str:
        return self.definition.name

    @property
    def on_submit_failure(self) -> CampaignFailurePolicy:
        return self.definition.on_submit_failure

    @property
    def total_tasks(self) -> int:
        return sum(item.task_count for item in self.launches)

    @property
    def total_concurrent_task_capacity(self) -> int:
        return sum(item.concurrent_task_capacity for item in self.launches)


@dataclass(frozen=True, slots=True)
class CampaignLaunchDoctorValue:
    name: str
    doctor: DoctorValue


@dataclass(frozen=True, slots=True)
class CampaignDoctorValue:
    plan: CampaignPlanValue
    launches: tuple[CampaignLaunchDoctorValue, ...]
    format_version: int = 1

    @property
    def ready(self) -> bool:
        return all(item.doctor.ready for item in self.launches)

    @property
    def complete(self) -> bool:
        return all(item.doctor.complete for item in self.launches)


@dataclass(frozen=True, slots=True)
class CampaignSubmitValue:
    record: CampaignRecord
    format_version: int = 1

    @property
    def campaign_id(self) -> CampaignId:
        return self.record.id


@dataclass(frozen=True, slots=True)
class CampaignChildRecovery:
    run_id: RunId
    submitted: bool
    action: str

    def __post_init__(self) -> None:
        if type(self.run_id) is not RunId:
            raise TypeError("Campaign recovery run_id must be a RunId")
        if type(self.submitted) is not bool:
            raise TypeError("Campaign recovery submitted must be a boolean")
        if type(self.action) is not str or not self.action:
            raise ValueError("Campaign recovery action must be nonblank")


@dataclass(frozen=True, slots=True)
class CampaignLaunchStatusValue:
    name: str
    run_id: RunId
    submission_state: CampaignSubmissionState
    status: StatusValue | None = None


@dataclass(frozen=True, slots=True)
class CampaignStatusValue:
    record: CampaignRecord
    launches: tuple[CampaignLaunchStatusValue, ...]
    format_version: int = 1

    @property
    def state(self) -> str:
        submission_states = {item.submission_state for item in self.launches}
        runtime_states = {
            item.status.state for item in self.launches if item.status is not None
        }
        if submission_states & {
            CampaignSubmissionState.UNKNOWN,
            CampaignSubmissionState.SUBMITTING,
        }:
            return "UNKNOWN"
        if runtime_states - {
            ExecutionState.SUCCEEDED,
            ExecutionState.FAILED,
            ExecutionState.CANCELLED,
        }:
            return "RUNNING"
        if CampaignSubmissionState.PENDING in submission_states:
            return "PENDING"
        if CampaignSubmissionState.NOT_ATTEMPTED in submission_states:
            return "FAILED"
            return "PENDING"
        if CampaignSubmissionState.FAILED in submission_states or (
            ExecutionState.FAILED in runtime_states
        ):
            return "FAILED"
        if runtime_states and runtime_states == {ExecutionState.SUCCEEDED}:
            return "SUCCEEDED"
        if (
            submission_states <= {CampaignSubmissionState.CANCELLED}
            or runtime_states
            and runtime_states <= {ExecutionState.CANCELLED}
        ):
            return "CANCELLED"
        return "PARTIAL"

    @property
    def terminal(self) -> bool:
        return self.state in {"SUCCEEDED", "FAILED", "CANCELLED", "PARTIAL"}

    @property
    def task_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for launch in self.launches:
            if launch.status is None:
                key = launch.submission_state.value.lower()
                counts[key] = counts.get(key, 0) + next(
                    item.task_count
                    for item in self.record.launches
                    if item.name == launch.name
                )
                continue
            for state, count in launch.status.task_counts.items():
                counts[state.lower()] = counts.get(state.lower(), 0) + count
        return counts


@dataclass(frozen=True, slots=True)
class CampaignWaitValue:
    status: CampaignStatusValue
    timed_out: bool
    elapsed_seconds: float
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignLaunchFetchValue:
    name: str
    value: object


@dataclass(frozen=True, slots=True)
class CampaignFetchValue:
    record: CampaignRecord
    launches: tuple[CampaignLaunchFetchValue, ...]
    destination: Path | None
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignCancelValue:
    record: CampaignRecord
    cancelled_run_ids: tuple[RunId, ...]
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignInspectValue:
    record: CampaignRecord
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignValidationValue:
    definition: CampaignDefinition
    experiment: ValidationValue
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignRunValue:
    submission: CampaignSubmitValue
    wait: CampaignWaitValue
    fetch: CampaignFetchValue
    format_version: int = 1

    @property
    def exit_code(self) -> int:
        return 2 if self.wait.status.state in {"FAILED", "CANCELLED", "PARTIAL"} else 0


@dataclass(frozen=True, slots=True)
class CampaignTaskValue:
    selector: str
    launch: str
    run_id: RunId
    value: object


@dataclass(frozen=True, slots=True)
class CampaignTasksValue:
    campaign_id: CampaignId
    total: int
    offset: int
    limit: int
    tasks: tuple[CampaignTaskValue, ...]
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignArtifactValue:
    launch: str
    run_id: RunId
    artifact: Artifact


@dataclass(frozen=True, slots=True)
class CampaignArtifactsValue:
    campaign_id: CampaignId
    total: int
    offset: int
    limit: int
    artifacts: tuple[CampaignArtifactValue, ...]
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignLogsValue:
    campaign_id: CampaignId
    launch: str
    value: LogsValue | PreparationLogsValue
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignPurgeValue:
    record: CampaignRecord
    children: tuple[tuple[str, PurgeValue], ...]
    dry_run: bool
    deleted: bool
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignListValue:
    campaigns: tuple[CampaignRecord, ...]
    offset: int
    limit: int
    total: int
    format_version: int = 1


@dataclass(frozen=True, slots=True)
class CampaignAndRunListValue:
    runs: object
    campaigns: CampaignListValue
    format_version: int = 1


type CampaignChildSubmitter = Callable[
    [CampaignLaunchPlanValue, RunId, int | None], OperationResult[RunId]
]
type CampaignChildCanceller = Callable[[RunId, Path], OperationResult[object]]
type CampaignChildResumer = Callable[
    [RunId, Path], OperationResult[CampaignChildRecovery]
]


def campaign_validate_operation(
    source: Path,
    *,
    campaign_name: str | None = None,
    project_file: Path | None = None,
) -> OperationResult[CampaignValidationValue]:
    try:
        definition, experiment_source, _ = _campaign_request(
            source, campaign_name, project_file
        )
    except ConfigError as error:
        return OperationResult.failure("validate", _config_error(error))
    except CampaignResolutionError as error:
        return OperationResult.failure("validate", error.operation_error)
    validated = validate_operation(experiment_source)
    if not validated.ok:
        assert validated.error is not None
        return OperationResult.failure("validate", validated.error)
    assert validated.value is not None
    return OperationResult.success(
        "validate", CampaignValidationValue(definition, validated.value)
    )


def campaign_plan_operation(
    source: Path,
    *,
    campaign_name: str | None = None,
    project_file: Path | None = None,
    targets_file: Path | None = None,
    data_dir: Path | None = None,
    destination: Path | None = None,
    source_root: Path | None = None,
    user_config_source: Path | None = None,
    prepare_location: str = "auto",
    rebuild: bool = False,
    rebuild_image: bool = False,
    offline: bool = False,
    execution_strategy: str = "auto",
    retrieval_policy: str = "manifest",
) -> OperationResult[CampaignPlanValue]:
    """Resolve and plan every launch in one static single-experiment campaign."""
    try:
        definition, experiment_source, resolved_project = _campaign_request(
            source, campaign_name, project_file
        )
    except ConfigError as error:
        return OperationResult.failure("plan", _config_error(error))
    except CampaignResolutionError as error:
        return OperationResult.failure("plan", error.operation_error)

    launches: list[CampaignLaunchPlanValue] = []
    default_root = (definition.source.parent / "retrieved" / definition.name).resolve()
    for launch in definition.launches:
        launch_destination = _campaign_destination(
            launch,
            campaign_root=destination,
            default_root=default_root,
        )
        resolved = resolve_run_inputs_operation(
            experiment_source,
            config=launch.config,
            seed=launch.seeds.start if launch.seeds.count == 1 else None,
            seeds=(
                None
                if launch.seeds.count == 1
                else f"{launch.seeds.start}:{launch.seeds.stop}"
            ),
            target=launch.target,
            targets_file=targets_file,
            source_root=source_root or launch.source_root,
            destination=launch_destination,
            data_dir=data_dir,
            project_file=resolved_project,
            profile=launch.profile,
            user_config_source=user_config_source,
            operation="plan",
            prepare_location=prepare_location,
            rebuild=rebuild,
            rebuild_image=rebuild_image,
            offline=offline,
            workers=launch.workers,
            task_slots_per_worker=launch.task_slots_per_worker,
            fetch_mode=launch.fetch_mode,
        )
        if not resolved.ok:
            assert resolved.error is not None
            return OperationResult.failure(
                "plan", _launch_error(launch.name, resolved.error)
            )
        assert resolved.value is not None
        inputs = resolved.value
        planned = plan_operation(
            experiment_source,
            inputs.config,
            inputs.targets_file,
            inputs.target,
            seed=inputs.seed,
            seeds=(
                None
                if inputs.seed is not None
                else f"{inputs.seeds.start}:{inputs.seeds.stop}"
                if isinstance(inputs.seeds, SeedRange)
                else f"{inputs.seeds[0]}:{inputs.seeds[-1]}"
            ),
            launch=inputs.launch,
            preparation=inputs.preparation_plan,
            sweep=inputs.sweep,
            execution_strategy=execution_strategy,
            retrieval_policy=retrieval_policy,
            workers=inputs.workers,
            task_slots_per_worker=inputs.task_slots_per_worker,
            source_root=inputs.source_root,
            data_dir=inputs.data_dir,
        )
        if not planned.ok:
            assert planned.error is not None
            return OperationResult.failure(
                "plan", _launch_error(launch.name, planned.error)
            )
        assert planned.value is not None
        scheduler = planned.value.plan.target.scheduler.kind
        if not scheduler_capabilities(scheduler).detached_submission:
            return OperationResult.failure(
                "plan",
                OperationError(
                    "CAMPAIGN_TARGET_NOT_DETACHED",
                    f"Campaign launch '{launch.name}' selects a synchronous target",
                    {
                        "launch": launch.name,
                        "target": inputs.target,
                        "scheduler": scheduler,
                    },
                ),
            )
        launches.append(CampaignLaunchPlanValue(launch.name, inputs, planned.value))

    duplicate_overlaps = _duplicate_overlaps(tuple(launches))
    data_directories = {item.inputs.data_dir for item in launches}
    if len(data_directories) != 1:
        return OperationResult.failure(
            "plan",
            OperationError(
                "CAMPAIGN_DATA_DIR_MISMATCH",
                "All campaign launches must use one Run store",
                {"data_dirs": tuple(sorted(str(path) for path in data_directories))},
            ),
        )
    destinations = {item.destination for item in launches}
    if len(destinations) != len(launches):
        return OperationResult.failure(
            "plan",
            OperationError(
                "DUPLICATE_CAMPAIGN_DESTINATION",
                "Resolved campaign destinations must be unique",
            ),
        )
    if duplicate_overlaps and not definition.allow_duplicate_tasks:
        left, right, count = duplicate_overlaps[0]
        return OperationResult.failure(
            "plan",
            OperationError(
                "DUPLICATE_CAMPAIGN_TASKS",
                f"Campaign launches '{left}' and '{right}' overlap by {count} logical Tasks",
                {"launches": (left, right), "task_count": count},
            ),
        )
    warnings = tuple(
        f"duplicate logical Tasks allowed between {left} and {right}: {count}"
        for left, right, count in duplicate_overlaps
    )
    return OperationResult.success(
        "plan",
        CampaignPlanValue(
            definition,
            experiment_source,
            resolved_project,
            tuple(launches),
            warnings,
        ),
    )


def campaign_doctor_operation(
    source: Path,
    *,
    campaign_name: str | None = None,
    project_file: Path | None = None,
    targets_file: Path | None = None,
    data_dir: Path | None = None,
    destination: Path | None = None,
    source_root: Path | None = None,
    user_config_source: Path | None = None,
    prepare_location: str = "auto",
    rebuild: bool = False,
    rebuild_image: bool = False,
    offline: bool = False,
    execution_strategy: str = "auto",
    retrieval_policy: str = "manifest",
    connect: bool = False,
    scheduler_probe: bool = False,
    scheduler_inventory: bool = False,
    probe_timeout: int = 120,
    write_probe: bool = True,
    local_target_access: bool = False,
    agent: str = "generic",
) -> OperationResult[CampaignDoctorValue]:
    planned = campaign_plan_operation(
        source,
        campaign_name=campaign_name,
        project_file=project_file,
        targets_file=targets_file,
        data_dir=data_dir,
        destination=destination,
        source_root=source_root,
        user_config_source=user_config_source,
        prepare_location=prepare_location,
        rebuild=rebuild,
        rebuild_image=rebuild_image,
        offline=offline,
        execution_strategy=execution_strategy,
        retrieval_policy=retrieval_policy,
    )
    if not planned.ok:
        assert planned.error is not None
        return OperationResult.failure("doctor", planned.error)
    assert planned.value is not None
    campaign_plan = planned.value
    results: list[CampaignLaunchDoctorValue] = []
    probed_targets: set[str] = set()
    for launch in campaign_plan.launches:
        inputs = launch.inputs
        storage = inputs.preparation_storage
        result = doctor_operation(
            inputs.targets_file,
            inputs.target,
            connect=connect,
            scheduler_probe=scheduler_probe and inputs.target not in probed_targets,
            scheduler_inventory=(
                scheduler_inventory and inputs.target not in probed_targets
            ),
            probe_timeout=probe_timeout,
            write_probe=write_probe,
            data_dir=inputs.data_dir,
            destination=inputs.destination,
            source_root=inputs.source_root,
            experiment_source=campaign_plan.experiment_source,
            config_source=inputs.config,
            cache_root=_cache_root(storage),
            preparation=inputs.preparation_plan,
            preparation_storage=storage,
            offline=offline,
            local_target_access=local_target_access,
            agent=agent,
        )
        if not result.ok:
            assert result.error is not None
            return OperationResult.failure(
                "doctor", _launch_error(launch.name, result.error)
            )
        assert result.value is not None
        results.append(CampaignLaunchDoctorValue(launch.name, result.value))
        probed_targets.add(inputs.target)
    return OperationResult.success(
        "doctor", CampaignDoctorValue(campaign_plan, tuple(results))
    )


def _confirmation_error(
    plan: CampaignPlanValue, confirmed: int | None
) -> OperationError | None:
    if confirmed is not None:
        if type(confirmed) is int and confirmed == plan.total_tasks:
            return None
        return OperationError(
            "CAMPAIGN_TASK_CONFIRMATION_MISMATCH",
            f"Campaign requires --confirm-tasks {plan.total_tasks}",
            {"expected": plan.total_tasks, "actual": confirmed},
        )
    for launch in plan.launches:
        policy = launch.plan.plan.execution_policy
        if policy is not None and launch.task_count >= policy.confirmation_threshold:
            return OperationError(
                "TASK_CONFIRMATION_REQUIRED",
                f"Review the campaign and pass --confirm-tasks {plan.total_tasks}",
                {"task_count": plan.total_tasks, "launch": launch.name},
            )
    return None


def campaign_recovery_error(record: CampaignRecord) -> OperationError | None:
    for child in record.launches:
        if child.submission_state in {
            CampaignSubmissionState.UNKNOWN,
            CampaignSubmissionState.SUBMITTING,
            CampaignSubmissionState.PENDING,
        }:
            return OperationError(
                "CAMPAIGN_RECOVERY_REQUIRED",
                f"Campaign {record.id} has an unresolved launch; use rundr resume {record.id}",
                {
                    "campaign_id": str(record.id),
                    "launch": child.name,
                    "run_id": str(child.run_id),
                    "state": child.submission_state.value,
                },
            )
    return None


def campaign_await_error(record: CampaignRecord) -> OperationError | None:
    recovery = campaign_recovery_error(record)
    if recovery is not None:
        return recovery
    if any(
        item.submission_state
        in {CampaignSubmissionState.FAILED, CampaignSubmissionState.NOT_ATTEMPTED}
        for item in record.launches
    ):
        return OperationError(
            "CAMPAIGN_SUBMISSION_FAILED",
            f"Some launches did not submit; use rundr wait {record.id} to observe the campaign",
            {"campaign_id": str(record.id)},
        )
    return None


def campaign_submit_operation(
    plan: CampaignPlanValue,
    *,
    confirm_tasks: int | None = None,
    submitter: CampaignChildSubmitter | None = None,
    canceller: CampaignChildCanceller | None = None,
    campaign_id_factory: Callable[[], CampaignId] = CampaignId.new,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    framework_version: str | None = None,
) -> OperationResult[CampaignSubmitValue]:
    """Durably submit every child Run according to the campaign failure policy."""
    if type(plan) is not CampaignPlanValue:
        raise TypeError("campaign_submit_operation plan must be a CampaignPlanValue")
    confirmation_error = _confirmation_error(plan, confirm_tasks)
    if confirmation_error is not None:
        return OperationResult.failure("submit", confirmation_error)
    campaign_id = campaign_id_factory()
    if type(campaign_id) is not CampaignId:
        raise TypeError("Campaign ID factory must return a CampaignId")
    created_at = clock()
    if not isinstance(created_at, datetime) or created_at.utcoffset() is None:
        raise TypeError("Campaign clock must return a timezone-aware datetime")
    data_dir = plan.launches[0].inputs.data_dir
    store = JsonCampaignStore(data_dir)
    try:
        with store.lifecycle_lock(campaign_id):
            resolved_source = (
                _persist_resolved_campaign(plan, campaign_id, data_dir)
                if plan.placement is not None
                else plan.definition.source
            )
            record = CampaignRecord(
                2 if plan.placement is not None else 1,
                framework_version or version("rundra"),
                campaign_id,
                plan.name,
                resolved_source,
                plan.experiment_source,
                created_at,
                plan.on_submit_failure,
                plan.definition.allow_duplicate_tasks,
                tuple(
                    CampaignLaunchRecord(
                        launch.name,
                        RunId.new(),
                        launch.target,
                        launch.task_count,
                        launch.destination,
                    )
                    for launch in plan.launches
                ),
                placement=plan.placement,
            )
            active_submitter = submitter or (
                lambda launch, run_id, confirmed: _submit_campaign_child(
                    plan.experiment_source, launch, run_id, confirmed
                )
            )
            active_canceller = canceller or _cancel_campaign_child
            _save_campaign_identity(plan, campaign_id, data_dir)
            store.create(record)
            failures: list[tuple[str, OperationError]] = []
            cancellation_failures: list[str] = []
            for index, launch in enumerate(plan.launches):
                child = record.launches[index]
                if submitter is None:
                    SubmissionReceiptStore(data_dir).reserve_child(child.run_id)
                record = _update_campaign_launch(
                    store, record, index, CampaignSubmissionState.SUBMITTING
                )
                result = active_submitter(
                    launch,
                    child.run_id,
                    launch.task_count if confirm_tasks is not None else None,
                )
                if result.ok:
                    assert result.value is not None
                    if result.value != child.run_id:
                        raise RunStoreError(
                            f"Campaign child {launch.name} returned Run {result.value}, "
                            f"expected {child.run_id}"
                        )
                    record = _update_campaign_launch(
                        store, record, index, CampaignSubmissionState.SUBMITTED
                    )
                    continue
                assert result.error is not None
                unknown = result.error.code in {
                    "SUBMISSION_OUTCOME_UNKNOWN",
                    "TASK_STATE_PERSISTENCE_FAILED",
                    "RUN_STORE_ERROR",
                }
                state = (
                    CampaignSubmissionState.UNKNOWN
                    if unknown
                    else CampaignSubmissionState.FAILED
                )
                record = _update_campaign_launch(store, record, index, state)
                failures.append((launch.name, result.error))
                if unknown:
                    return OperationResult.failure(
                        "submit",
                        _campaign_submission_error(
                            "CAMPAIGN_SUBMISSION_OUTCOME_UNKNOWN",
                            record,
                            launch.name,
                            child.run_id,
                            result.error,
                        ),
                    )
                if plan.on_submit_failure is CampaignFailurePolicy.CONTINUE:
                    continue
                if plan.on_submit_failure is CampaignFailurePolicy.CANCEL:
                    for prior_index in range(index):
                        prior = record.launches[prior_index]
                        if (
                            prior.submission_state
                            is not CampaignSubmissionState.SUBMITTED
                        ):
                            continue
                        cancelled = active_canceller(prior.run_id, data_dir)
                        if cancelled.ok:
                            record = _update_campaign_launch(
                                store,
                                record,
                                prior_index,
                                CampaignSubmissionState.CANCELLED,
                            )
                        else:
                            cancellation_failures.append(str(prior.run_id))
                record = _mark_unattempted(store, record, index + 1)
                break
            finished_at = clock()
            updated = replace(record, submitted_at=finished_at)
            store.update(updated, expected=record)
            record = updated
            if failures:
                launch_name, error = failures[0]
                details: dict[str, str | int | bool | tuple[str | int, ...]] = {
                    "campaign_id": str(record.id),
                    "launch": launch_name,
                    "failed_launches": tuple(name for name, _ in failures),
                }
                if cancellation_failures:
                    details["cancellation_failures"] = tuple(cancellation_failures)
                return OperationResult.failure(
                    "submit",
                    OperationError(
                        "CAMPAIGN_SUBMISSION_FAILED",
                        f"Campaign {record.id} submission failed at launch '{launch_name}': {error.message}",
                        details,
                    ),
                )
            return OperationResult.success("submit", CampaignSubmitValue(record))
    except (OSError, RunStoreError) as error:
        return OperationResult.failure(
            "submit", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )


def campaign_resume_operation(
    plan: CampaignPlanValue,
    campaign_id: CampaignId,
    *,
    confirm_tasks: int | None = None,
    submitter: CampaignChildSubmitter | None = None,
    canceller: CampaignChildCanceller | None = None,
    resumer: CampaignChildResumer | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> OperationResult[CampaignSubmitValue]:
    """Recover one uncertain child, then continue an interrupted campaign."""
    if type(plan) is not CampaignPlanValue or type(campaign_id) is not CampaignId:
        raise TypeError("campaign_resume_operation requires a plan and CampaignId")
    confirmation_error = _confirmation_error(plan, confirm_tasks)
    if confirmation_error is not None:
        return OperationResult.failure("resume", confirmation_error)
    data_dir = plan.launches[0].inputs.data_dir
    store = JsonCampaignStore(data_dir)
    active_submitter = submitter or (
        lambda launch, run_id, confirmed: _submit_campaign_child(
            plan.experiment_source, launch, run_id, confirmed
        )
    )
    active_canceller = canceller or _cancel_campaign_child
    active_resumer = resumer or _resume_campaign_child
    try:
        with store.lifecycle_lock(campaign_id):
            record = store.load(campaign_id)
            mismatch = _campaign_plan_mismatch(record, plan, data_dir)
            if mismatch is not None:
                return OperationResult.failure("resume", mismatch)
            uncertain = tuple(
                index
                for index, launch in enumerate(record.launches)
                if launch.submission_state
                in {CampaignSubmissionState.SUBMITTING, CampaignSubmissionState.UNKNOWN}
            )
            if len(uncertain) > 1:
                raise RunStoreError(
                    f"Campaign {record.id} has multiple uncertain child submissions"
                )
            if uncertain:
                index = uncertain[0]
                child = record.launches[index]
                receipts = SubmissionReceiptStore(data_dir)
                if (
                    child.submission_state is CampaignSubmissionState.SUBMITTING
                    and receipts.undispatched(child.run_id)
                ):
                    # The campaign lifecycle lock excludes another submitter.
                    # Older campaigns without a reservation remain fail-closed.
                    runs = JsonRunStore(data_dir)
                    try:
                        partial = runs.load(child.run_id)
                    except RunNotFoundError:
                        sidecar = SqliteTaskStore(data_dir)
                        if sidecar.path(
                            child.run_id
                        ).exists() and sidecar.has_submission_evidence(child.run_id):
                            raise RunStoreError(
                                "Reserved child already has scheduler identities"
                            ) from None
                        record = _update_campaign_launch(
                            store, record, index, CampaignSubmissionState.PENDING
                        )
                        uncertain = ()
                    else:
                        if partial.run.state in {
                            ExecutionState.CREATED,
                            ExecutionState.STAGING,
                        }:
                            # Do not reuse a workspace whose staging was interrupted.
                            if (
                                partial.scheduler_job_ids
                                or partial.task_scheduler_ids
                                or (
                                    partial.preparation
                                    and partial.preparation.builder_scheduler_id
                                )
                            ):
                                raise RunStoreError(
                                    "Reserved child already has scheduler identities"
                                )
                            failed = replace(
                                partial,
                                run=replace(
                                    partial.run,
                                    state=ExecutionState.FAILED,
                                    tasks=tuple(
                                        replace(task, state=ExecutionState.FAILED)
                                        for task in partial.run.tasks
                                    ),
                                ),
                                native_state="INTERRUPTED_BEFORE_DISPATCH",
                                completed_at=clock(),
                            )
                            runs.update(failed, expected=partial)
                            receipts.release_child(child.run_id)
            if uncertain:
                index = uncertain[0]
                child = record.launches[index]
                recovered = active_resumer(child.run_id, data_dir)
                if not recovered.ok:
                    assert recovered.error is not None
                    return OperationResult.failure(
                        "resume",
                        _campaign_submission_error(
                            "CAMPAIGN_SUBMISSION_OUTCOME_UNKNOWN",
                            record,
                            child.name,
                            child.run_id,
                            recovered.error,
                        ),
                    )
                assert recovered.value is not None
                if recovered.value.run_id != child.run_id:
                    raise RunStoreError(
                        f"Campaign recovery returned Run {recovered.value.run_id}, "
                        f"expected {child.run_id}"
                    )
                recovered_state = (
                    CampaignSubmissionState.SUBMITTED
                    if recovered.value.submitted
                    else CampaignSubmissionState.FAILED
                )
                record = _update_campaign_launch(store, record, index, recovered_state)
                if not recovered.value.submitted:
                    record, recovery_cancellation_failures = (
                        _apply_campaign_failure_policy(
                            plan,
                            store,
                            record,
                            index,
                            data_dir,
                            active_canceller,
                        )
                    )
                    if plan.on_submit_failure is not CampaignFailurePolicy.CONTINUE:
                        return OperationResult.failure(
                            "resume",
                            OperationError(
                                "CAMPAIGN_SUBMISSION_FAILED",
                                f"Campaign {record.id} child Run {child.run_id} was not submitted",
                                {
                                    "campaign_id": str(record.id),
                                    "launch": child.name,
                                    "run_id": str(child.run_id),
                                    "cancellation_failures": tuple(
                                        recovery_cancellation_failures
                                    ),
                                },
                            ),
                        )
            prior_failures = [
                index
                for index, item in enumerate(record.launches)
                if item.submission_state is CampaignSubmissionState.FAILED
            ]
            if (
                prior_failures
                and record.on_submit_failure is not CampaignFailurePolicy.CONTINUE
            ):
                index = prior_failures[0]
                record, failed_cancellations = _apply_campaign_failure_policy(
                    plan, store, record, index, data_dir, active_canceller
                )
                return OperationResult.failure(
                    "resume",
                    OperationError(
                        "CAMPAIGN_SUBMISSION_FAILED",
                        f"Campaign {record.id} stopped at launch '{record.launches[index].name}'",
                        {
                            "campaign_id": str(record.id),
                            "cancellation_failures": failed_cancellations,
                        },
                    ),
                )
            failures: list[tuple[str, OperationError]] = [
                (
                    record.launches[i].name,
                    OperationError("SUBMISSION_FAILED", "Previously rejected"),
                )
                for i in prior_failures
            ]
            cancellation_failures: list[str] = []
            for index, launch in enumerate(plan.launches):
                child = record.launches[index]
                if child.submission_state is not CampaignSubmissionState.PENDING:
                    continue
                if submitter is None:
                    SubmissionReceiptStore(data_dir).reserve_child(child.run_id)
                record = _update_campaign_launch(
                    store, record, index, CampaignSubmissionState.SUBMITTING
                )
                result = active_submitter(
                    launch,
                    child.run_id,
                    launch.task_count if confirm_tasks is not None else None,
                )
                if result.ok:
                    if result.value != child.run_id:
                        raise RunStoreError(
                            f"Unexpected child ID for launch {child.name}"
                        )
                    record = _update_campaign_launch(
                        store, record, index, CampaignSubmissionState.SUBMITTED
                    )
                    continue
                assert result.error is not None
                unknown = result.error.code in {
                    "SUBMISSION_OUTCOME_UNKNOWN",
                    "TASK_STATE_PERSISTENCE_FAILED",
                    "RUN_STORE_ERROR",
                }
                record = _update_campaign_launch(
                    store,
                    record,
                    index,
                    (
                        CampaignSubmissionState.UNKNOWN
                        if unknown
                        else CampaignSubmissionState.FAILED
                    ),
                )
                if unknown:
                    return OperationResult.failure(
                        "resume",
                        _campaign_submission_error(
                            "CAMPAIGN_SUBMISSION_OUTCOME_UNKNOWN",
                            record,
                            launch.name,
                            child.run_id,
                            result.error,
                        ),
                    )
                failures.append((launch.name, result.error))
                record, policy_cancellation_failures = _apply_campaign_failure_policy(
                    plan,
                    store,
                    record,
                    index,
                    data_dir,
                    active_canceller,
                )
                cancellation_failures.extend(policy_cancellation_failures)
                if plan.on_submit_failure is not CampaignFailurePolicy.CONTINUE:
                    break
            updated = replace(record, submitted_at=record.submitted_at or clock())
            store.update(updated, expected=record)
            record = updated
            if failures:
                launch_name, error = failures[0]
                return OperationResult.failure(
                    "resume",
                    OperationError(
                        "CAMPAIGN_SUBMISSION_FAILED",
                        f"Campaign {record.id} submission failed at launch '{launch_name}': {error.message}",
                        {
                            "campaign_id": str(record.id),
                            "launch": launch_name,
                            "failed_launches": tuple(name for name, _ in failures),
                            "cancellation_failures": tuple(cancellation_failures),
                        },
                    ),
                )
            return OperationResult.success("resume", CampaignSubmitValue(record))
    except (OSError, RunStoreError) as error:
        return OperationResult.failure(
            "resume", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )


def campaign_inspect_operation(
    campaign_id: CampaignId, data_dir: Path
) -> OperationResult[CampaignInspectValue]:
    try:
        return OperationResult.success(
            "inspect",
            CampaignInspectValue(JsonCampaignStore(data_dir).load(campaign_id)),
        )
    except RunStoreError as error:
        return OperationResult.failure(
            "inspect", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )


def campaign_status_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    *,
    summary: bool = False,
) -> OperationResult[CampaignStatusValue]:
    campaign_store = JsonCampaignStore(data_dir)
    run_store = JsonRunStore(data_dir)
    task_store = SqliteTaskStore(data_dir)
    try:
        record = campaign_store.load(campaign_id)
    except RunStoreError as error:
        return OperationResult.failure(
            "status", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )
    launches: list[CampaignLaunchStatusValue] = []
    observable = {
        CampaignSubmissionState.SUBMITTED,
        CampaignSubmissionState.CANCELLED,
    }

    def observe(launch: CampaignLaunchRecord) -> OperationResult[StatusValue] | None:
        if launch.submission_state not in observable:
            return None
        return status_operation(
            str(launch.run_id), run_store, task_store=task_store, summary=summary
        )

    observations = observe_many(record.launches, observe)
    for launch, result in zip(record.launches, observations, strict=True):
        status = None
        if result is not None:
            if not result.ok:
                assert result.error is not None
                return OperationResult.failure(
                    "status", _launch_error(launch.name, result.error)
                )
            status = result.value
        launches.append(
            CampaignLaunchStatusValue(
                launch.name, launch.run_id, launch.submission_state, status
            )
        )
    value = CampaignStatusValue(record, tuple(launches))
    if value.terminal and record.completed_at is None:
        updated = replace(record, completed_at=datetime.now(UTC))
        try:
            campaign_store.update(updated, expected=record)
            value = replace(value, record=updated)
        except RunStoreError as error:
            return OperationResult.failure(
                "status", OperationError("CAMPAIGN_STORE_ERROR", str(error))
            )
    return OperationResult.success("status", value)


def campaign_wait_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    *,
    timeout: float | None = None,
    poll_interval: float = 2.0,
    adaptive: bool = False,
    sleeper: Callable[[float], None] = sleep,
    monotonic_clock: Callable[[], float] = monotonic,
    query_failure_limit: int = _DEFAULT_QUERY_FAILURE_LIMIT,
) -> OperationResult[CampaignWaitValue]:
    if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
        return OperationResult.failure(
            "wait",
            OperationError(
                "INVALID_TIMEOUT", "Timeout must be finite and non-negative"
            ),
        )
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        return OperationResult.failure(
            "wait",
            OperationError("INVALID_POLL_INTERVAL", "Poll interval must be positive"),
        )
    if type(query_failure_limit) is not int or query_failure_limit < 1:
        return OperationResult.failure(
            "wait",
            OperationError(
                "INVALID_QUERY_FAILURE_LIMIT", "Query failure limit must be positive"
            ),
        )
    started = monotonic_clock()
    query_deadline = deadline_after(timeout)
    failures = 0
    cadence = PollCadence(poll_interval, adaptive)
    while True:
        with command_deadline(query_deadline):
            result = campaign_status_operation(campaign_id, data_dir, summary=True)
        elapsed = max(0.0, float(monotonic_clock() - started))
        if not result.ok:
            assert result.error is not None
            error = result.error
            if (
                error.details.get("retryable") is not True
                and error.code != "RUN_STORE_CONFLICT"
            ):
                return OperationResult.failure("wait", error)
            failures += 1
            if failures >= query_failure_limit or (
                timeout is not None and elapsed >= timeout
            ):
                return OperationResult.failure(
                    "wait",
                    OperationError(
                        error.code,
                        f"Campaign {campaign_id} refresh failed {failures} consecutive times; "
                        f"no Runs were cancelled. Last failure: {error.message}",
                        {
                            **error.details,
                            "campaign_id": str(campaign_id),
                            "consecutive_failures": failures,
                            "query_failure_limit": query_failure_limit,
                        },
                    ),
                )
            delay = cadence.retry_delay(failures)
            sleeper(delay if timeout is None else min(delay, timeout - elapsed))
            continue
        failures = 0
        assert result.value is not None
        recovery = campaign_recovery_error(result.value.record)
        if recovery is not None:
            return OperationResult.failure("wait", recovery)
        if result.value.terminal:
            return OperationResult.success(
                "wait", CampaignWaitValue(result.value, False, elapsed)
            )
        if timeout is not None and elapsed >= timeout:
            return OperationResult.success(
                "wait", CampaignWaitValue(result.value, True, elapsed)
            )
        delay = cadence.next_delay(
            (
                result.value.state,
                result.value.task_counts,
                tuple(
                    (item.status.native_state, item.status.preparation)
                    for item in result.value.launches
                    if item.status is not None
                ),
            )
        )
        if timeout is not None:
            delay = min(delay, max(0.0, timeout - elapsed))
        sleeper(delay)


def campaign_fetch_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    destination: Path | None = None,
    *,
    tasks: Sequence[str] | None = None,
    mode: str | None = None,
    extract: bool = False,
    summary: bool = False,
) -> OperationResult[CampaignFetchValue]:
    try:
        record = JsonCampaignStore(data_dir).load(campaign_id)
    except RunStoreError as error:
        return OperationResult.failure(
            "fetch", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )
    values: list[CampaignLaunchFetchValue] = []
    run_store = JsonRunStore(data_dir)
    task_store = SqliteTaskStore(data_dir)
    selected_tasks: dict[str, list[str]] = {}
    observable = {
        launch.name: launch
        for launch in record.launches
        if launch.submission_state
        in {CampaignSubmissionState.SUBMITTED, CampaignSubmissionState.CANCELLED}
    }
    if tasks is not None and not tasks:
        return OperationResult.failure(
            "fetch",
            OperationError("TASK_REQUIRED", "Select at least one campaign Task"),
        )
    for selector in tasks or ():
        launch_name, separator, task = selector.partition("/")
        if not separator or not launch_name or not task:
            return OperationResult.failure(
                "fetch",
                OperationError(
                    "CAMPAIGN_TASK_SELECTOR_REQUIRED",
                    "Campaign Task selectors must use launch-name/task_NNNNNN",
                    {"selector": selector},
                ),
            )
        child = observable.get(launch_name)
        if child is None:
            return OperationResult.failure(
                "fetch",
                OperationError(
                    "CAMPAIGN_LAUNCH_NOT_FOUND",
                    "Select a submitted campaign launch",
                    {"launch": launch_name},
                ),
            )
        try:
            task_id = TaskId.from_ordinal(int(task)) if task.isdigit() else TaskId(task)
        except (TypeError, ValueError) as error:
            return OperationResult.failure(
                "fetch", OperationError("INVALID_TASK_ID", str(error))
            )
        if int(task_id.value.removeprefix("task_")) >= child.task_count:
            return OperationResult.failure(
                "fetch",
                OperationError(
                    "TASK_NOT_FOUND",
                    f"Task {task_id} is outside launch '{launch_name}'",
                ),
            )
        selected = selected_tasks.setdefault(launch_name, [])
        if str(task_id) in selected:
            return OperationResult.failure(
                "fetch",
                OperationError(
                    "DUPLICATE_TASK", f"Duplicate campaign Task {launch_name}/{task_id}"
                ),
            )
        selected.append(str(task_id))
    for launch in observable.values():
        if selected_tasks and launch.name not in selected_tasks:
            continue
        child_destination = (
            None if destination is None else (destination / launch.name).resolve()
        )
        result = fetch_operation(
            str(launch.run_id),
            run_store,
            child_destination,
            tasks=selected_tasks.get(launch.name),
            mode=mode,
            extract=extract,
            task_store=task_store,
            summary=summary,
        )
        if not result.ok:
            assert result.error is not None
            return OperationResult.failure(
                "fetch", _launch_error(launch.name, result.error)
            )
        values.append(CampaignLaunchFetchValue(launch.name, result.value))
    return OperationResult.success(
        "fetch",
        CampaignFetchValue(
            record,
            tuple(values),
            None if destination is None else destination.resolve(),
        ),
    )


def campaign_cancel_operation(
    campaign_id: CampaignId, data_dir: Path
) -> OperationResult[CampaignCancelValue]:
    campaign_store = JsonCampaignStore(data_dir)
    try:
        with campaign_store.lifecycle_lock(campaign_id):
            record = campaign_store.load(campaign_id)
            recovery = campaign_recovery_error(record)
            if recovery is not None:
                return OperationResult.failure("cancel", recovery)
            cancelled: list[RunId] = []
            failures: list[str] = []
            current = record
            for index, launch in enumerate(record.launches):
                if launch.submission_state is not CampaignSubmissionState.SUBMITTED:
                    continue
                result = _cancel_campaign_child(launch.run_id, data_dir)
                if not result.ok:
                    failures.append(str(launch.run_id))
                    continue
                current = _update_campaign_launch(
                    campaign_store, current, index, CampaignSubmissionState.CANCELLED
                )
                cancelled.append(launch.run_id)
            if failures:
                return OperationResult.failure(
                    "cancel",
                    OperationError(
                        "CAMPAIGN_CANCELLATION_FAILED",
                        "Could not cancel all campaign children",
                        {
                            "campaign_id": str(campaign_id),
                            "failed_run_ids": tuple(failures),
                        },
                    ),
                )
            return OperationResult.success(
                "cancel", CampaignCancelValue(current, tuple(cancelled))
            )
    except (OSError, RunStoreError) as error:
        return OperationResult.failure(
            "cancel", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )


def campaign_tasks_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    *,
    offset: int = 0,
    limit: int = 100,
) -> OperationResult[CampaignTasksValue]:
    if offset < 0 or not 1 <= limit <= 1000:
        return OperationResult.failure(
            "tasks", OperationError("INVALID_TASK_PAGE", "Invalid Task page")
        )
    try:
        record = JsonCampaignStore(data_dir).load(campaign_id)
    except RunStoreError as error:
        return OperationResult.failure(
            "tasks", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )
    observable = {CampaignSubmissionState.SUBMITTED, CampaignSubmissionState.CANCELLED}
    total = sum(
        item.task_count
        for item in record.launches
        if item.submission_state in observable
    )
    stop = min(total, offset + limit)
    cursor = 0
    items: list[CampaignTaskValue] = []
    for launch in record.launches:
        if launch.submission_state not in observable:
            continue
        launch_stop = cursor + launch.task_count
        child_start = max(0, offset - cursor)
        child_stop = min(launch.task_count, stop - cursor)
        cursor = launch_stop
        if child_start >= child_stop:
            continue
        result = tasks_operation(
            str(launch.run_id),
            JsonRunStore(data_dir),
            SqliteTaskStore(data_dir),
            offset=child_start,
            limit=child_stop - child_start,
        )
        if not result.ok:
            assert result.error is not None
            return OperationResult.failure(
                "tasks", _launch_error(launch.name, result.error)
            )
        assert isinstance(result.value, TasksValue)
        items.extend(
            CampaignTaskValue(
                f"{launch.name}/{task.coordinate.task_id}",
                launch.name,
                launch.run_id,
                task,
            )
            for task in result.value.tasks
        )
    return OperationResult.success(
        "tasks", CampaignTasksValue(campaign_id, total, offset, limit, tuple(items))
    )


def campaign_artifacts_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    *,
    offset: int = 0,
    limit: int = 100,
) -> OperationResult[CampaignArtifactsValue]:
    if offset < 0 or not 1 <= limit <= 1000:
        return OperationResult.failure(
            "artifacts",
            OperationError("INVALID_ARTIFACT_PAGE", "Invalid artifact page"),
        )
    try:
        record = JsonCampaignStore(data_dir).load(campaign_id)
    except RunStoreError as error:
        return OperationResult.failure(
            "artifacts", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )
    run_store = JsonRunStore(data_dir)
    totals: list[tuple[CampaignLaunchRecord, int]] = []
    for launch in record.launches:
        if launch.submission_state not in {
            CampaignSubmissionState.SUBMITTED,
            CampaignSubmissionState.CANCELLED,
        }:
            totals.append((launch, 0))
            continue
        result = artifacts_operation(str(launch.run_id), run_store, offset=0, limit=1)
        if not result.ok:
            assert result.error is not None
            return OperationResult.failure(
                "artifacts", _launch_error(launch.name, result.error)
            )
        assert isinstance(result.value, ArtifactsValue)
        totals.append((launch, result.value.total))
    total = sum(count for _, count in totals)
    stop = min(total, offset + limit)
    cursor = 0
    items: list[CampaignArtifactValue] = []
    for launch, count in totals:
        child_start = max(0, offset - cursor)
        child_stop = min(count, stop - cursor)
        cursor += count
        if child_start >= child_stop:
            continue
        result = artifacts_operation(
            str(launch.run_id),
            run_store,
            offset=child_start,
            limit=child_stop - child_start,
        )
        if not result.ok:
            assert result.error is not None
            return OperationResult.failure(
                "artifacts", _launch_error(launch.name, result.error)
            )
        assert isinstance(result.value, ArtifactsValue)
        items.extend(
            CampaignArtifactValue(launch.name, launch.run_id, artifact)
            for artifact in result.value.artifacts
        )
    return OperationResult.success(
        "artifacts",
        CampaignArtifactsValue(campaign_id, total, offset, limit, tuple(items)),
    )


def campaign_logs_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    *,
    task: str | None = None,
    preparation: bool = False,
    launch_name: str | None = None,
) -> OperationResult[CampaignLogsValue]:
    try:
        record = JsonCampaignStore(data_dir).load(campaign_id)
    except RunStoreError as error:
        return OperationResult.failure(
            "logs", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )
    child_task = task
    if task is not None and "/" in task:
        selected_launch, child_task = task.split("/", 1)
        if launch_name is not None and launch_name != selected_launch:
            return OperationResult.failure(
                "logs",
                OperationError(
                    "CAMPAIGN_LAUNCH_CONFLICT", "Conflicting launch selectors"
                ),
            )
        launch_name = selected_launch
    if launch_name is None and len(record.launches) == 1:
        launch_name = record.launches[0].name
    launch = next((item for item in record.launches if item.name == launch_name), None)
    if launch is None:
        return OperationResult.failure(
            "logs",
            OperationError(
                "CAMPAIGN_LAUNCH_REQUIRED",
                "Select a campaign launch with --launch or launch-name/task_NNNNNN",
            ),
        )
    result = logs_operation(
        str(launch.run_id),
        JsonRunStore(data_dir),
        task=child_task,
        preparation=preparation,
    )
    if not result.ok:
        assert result.error is not None
        return OperationResult.failure("logs", _launch_error(launch.name, result.error))
    assert isinstance(result.value, (LogsValue, PreparationLogsValue))
    return OperationResult.success(
        "logs", CampaignLogsValue(campaign_id, launch.name, result.value)
    )


def campaign_purge_operation(
    campaign_id: CampaignId,
    data_dir: Path,
    *,
    workspace: bool = False,
    confirm: str | None = None,
    dry_run: bool = False,
) -> OperationResult[CampaignPurgeValue]:
    if not dry_run and confirm != str(campaign_id):
        return OperationResult.failure(
            "purge",
            OperationError(
                "PURGE_CONFIRMATION_REQUIRED",
                f"Repeat --confirm {campaign_id} to purge this campaign",
                {"campaign_id": str(campaign_id)},
            ),
        )
    campaign_store = JsonCampaignStore(data_dir)
    try:
        with campaign_store.lifecycle_lock(campaign_id):
            record = campaign_store.load(campaign_id)
            recovery = campaign_recovery_error(record)
            if recovery is not None:
                return OperationResult.failure("purge", recovery)
            children: list[tuple[str, PurgeValue]] = []
            # Do not delete the first child's outputs before checking the last.
            for preview in (True,) if dry_run else (True, False):
                children.clear()
                for launch in record.launches:
                    if launch.submission_state not in {
                        CampaignSubmissionState.SUBMITTED,
                        CampaignSubmissionState.CANCELLED,
                    }:
                        continue
                    result = purge_operation(
                        str(launch.run_id),
                        JsonRunStore(data_dir),
                        PurgeReceiptStore(data_dir),
                        workspace=workspace,
                        confirm=str(launch.run_id),
                        dry_run=preview,
                    )
                    if not result.ok:
                        assert result.error is not None
                        return OperationResult.failure(
                            "purge", _launch_error(launch.name, result.error)
                        )
                    assert isinstance(result.value, PurgeValue)
                    children.append((launch.name, result.value))
            if not dry_run:
                campaign_store.delete(campaign_id)
            return OperationResult.success(
                "purge",
                CampaignPurgeValue(record, tuple(children), dry_run, not dry_run),
            )
    except (OSError, RunStoreError) as error:
        return OperationResult.failure(
            "purge", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )


def campaign_list_operation(
    data_dir: Path, *, offset: int = 0, limit: int = 100
) -> OperationResult[CampaignListValue]:
    if offset < 0 or not 1 <= limit <= 1000:
        return OperationResult.failure(
            "list", OperationError("INVALID_CAMPAIGN_PAGE", "Invalid campaign page")
        )
    try:
        records = JsonCampaignStore(data_dir).list()
    except RunStoreError as error:
        return OperationResult.failure(
            "list", OperationError("CAMPAIGN_STORE_ERROR", str(error))
        )
    return OperationResult.success(
        "list",
        CampaignListValue(
            records[offset : offset + limit], offset, limit, len(records)
        ),
    )


def campaign_run_operation(
    plan: CampaignPlanValue,
    *,
    confirm_tasks: int | None = None,
) -> OperationResult[CampaignRunValue]:
    submitted = campaign_submit_operation(plan, confirm_tasks=confirm_tasks)
    if not submitted.ok:
        assert submitted.error is not None
        return OperationResult.failure("run", submitted.error)
    assert submitted.value is not None
    data_dir = plan.launches[0].inputs.data_dir
    waited = campaign_wait_operation(submitted.value.campaign_id, data_dir)
    if not waited.ok:
        assert waited.error is not None
        return OperationResult.failure("run", waited.error)
    assert waited.value is not None
    fetched = campaign_fetch_operation(submitted.value.campaign_id, data_dir)
    if not fetched.ok:
        assert fetched.error is not None
        return OperationResult.failure("run", fetched.error)
    assert fetched.value is not None
    return OperationResult.success(
        "run", CampaignRunValue(submitted.value, waited.value, fetched.value)
    )


@dataclass(frozen=True, slots=True)
class CampaignResolutionError(Exception):
    operation_error: OperationError


def _campaign_request(
    source: Path,
    campaign_name: str | None,
    project_file: Path | None,
) -> tuple[CampaignDefinition, Path, Path | None]:
    if campaign_name is None:
        definition = load_campaign(source)
        assert definition.experiment is not None
        selected_project = project_file or definition.project_file
        return (
            definition,
            definition.experiment,
            selected_project.expanduser().resolve() if selected_project else None,
        )
    experiment = source.expanduser().resolve()
    project = discover_project_launch(experiment, project_file=project_file)
    if project is None:
        raise CampaignResolutionError(
            OperationError(
                "CAMPAIGN_PROJECT_REQUIRED",
                "A named campaign requires rundra.yaml or --project-file",
                {"campaign": campaign_name},
            )
        )
    if campaign_name not in project.campaigns:
        raise CampaignResolutionError(
            OperationError(
                "CAMPAIGN_NOT_FOUND",
                f"Campaign '{campaign_name}' is not defined",
                {"campaign": campaign_name, "source": str(project.source)},
            )
        )
    return project.campaigns[campaign_name], experiment, project.source


def _campaign_destination(
    launch: CampaignLaunchConfig,
    *,
    campaign_root: Path | None,
    default_root: Path,
) -> Path:
    root = campaign_root.expanduser().resolve() if campaign_root else default_root
    if campaign_root is not None or launch.destination is None:
        return (root / launch.name).resolve()
    return launch.destination


def _duplicate_overlaps(
    launches: tuple[CampaignLaunchPlanValue, ...],
) -> tuple[tuple[str, str, int], ...]:
    overlaps: list[tuple[str, str, int]] = []
    fingerprints = [
        (
            item,
            {
                config.sha256
                for config in (
                    item.inputs.sweep or load_sweep_config(item.inputs.config)
                ).configs
            },
            _seed_bounds(item.inputs),
        )
        for item in launches
    ]
    for index, (left, left_configs, left_seeds) in enumerate(fingerprints):
        for right, right_configs, right_seeds in fingerprints[index + 1 :]:
            config_count = len(left_configs & right_configs)
            seed_count = _range_overlap(left_seeds, right_seeds)
            if config_count and seed_count:
                overlaps.append((left.name, right.name, config_count * seed_count))
    return tuple(overlaps)


def _seed_bounds(inputs: ResolvedRunInputs) -> tuple[int, int]:
    seeds = inputs.seeds
    if isinstance(seeds, SeedRange):
        return seeds.start, seeds.stop
    return seeds[0], seeds[-1]


def _range_overlap(left: tuple[int, int], right: tuple[int, int]) -> int:
    start = max(left[0], right[0])
    stop = min(left[1], right[1])
    return max(0, stop - start + 1)


def _launch_error(name: str, error: OperationError) -> OperationError:
    return OperationError(
        error.code,
        f"Campaign launch '{name}': {error.message}",
        {**error.details, "launch": name},
    )


def _cache_root(storage: PreparationStorageConfig) -> Path | None:
    return None if storage.cache_root is None else Path(str(storage.cache_root))


def _campaign_identity(plan: CampaignPlanValue) -> str:
    """Bind the resolved assignments, not just child names and Task counts."""
    launches = []
    for item in plan.launches:
        inputs = item.inputs
        target = item.plan.plan.target
        sweep = inputs.sweep or load_sweep_config(inputs.config)
        launches.append(
            {
                "name": item.name,
                "seeds": _seed_bounds(inputs),
                "config": str(inputs.config),
                "configs": [row.sha256 for row in sweep.configs],
                "source_root": str(inputs.source_root),
                "destination": str(inputs.destination),
                "target": item.target,
                "workspace": str(target.workspace),
                "transport": target.transport.kind,
                "host": target.transport.options.get("host"),
                "scheduler": target.scheduler.kind,
                "workers": inputs.workers,
                "slots": inputs.task_slots_per_worker,
                "fetch_mode": inputs.resolution.values.fetch_mode,
            }
        )
    identity = {
        "experiment": hashlib.sha256(plan.experiment_source.read_bytes()).hexdigest(),
        "launches": launches,
    }
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def _save_campaign_identity(
    plan: CampaignPlanValue, campaign_id: CampaignId, data_dir: Path
) -> None:
    root = data_dir / "campaign-plans"
    root.mkdir(parents=True, exist_ok=True)
    identity = _campaign_identity(plan)
    with (root / f"{campaign_id}.sha256").open("x", encoding="ascii") as stream:
        stream.write(identity + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _persist_resolved_campaign(
    plan: CampaignPlanValue, campaign_id: CampaignId, data_dir: Path
) -> Path:
    root = data_dir / "campaign-plans"
    root.mkdir(parents=True, exist_ok=True)
    destination = root / f"{campaign_id}.yaml"
    launches: list[dict[str, object]] = []
    for launch in plan.launches:
        inputs = launch.inputs
        start, stop = _seed_bounds(inputs)
        item: dict[str, object] = {
            "name": launch.name,
            "target": launch.target,
            "config": str(inputs.config),
            "source_root": str(inputs.source_root),
            "destination": str(inputs.destination),
            "seeds": f"{start}:{stop}",
        }
        if inputs.resolution.profile is not None:
            item["profile"] = inputs.resolution.profile
        if inputs.workers is not None:
            item["workers"] = inputs.workers
        if inputs.task_slots_per_worker is not None:
            item["task_slots_per_worker"] = inputs.task_slots_per_worker
        fetch_mode = inputs.resolution.values.fetch_mode
        if fetch_mode is not None:
            item["fetch_mode"] = fetch_mode
        launches.append(item)
    document: dict[str, object] = {
        "kind": "campaign",
        "version": 1,
        "name": plan.name,
        "experiment": str(plan.experiment_source),
        "on_submit_failure": plan.on_submit_failure.value,
        "allow_duplicate_tasks": plan.definition.allow_duplicate_tasks,
        "launches": launches,
    }
    if plan.project_file is not None:
        document["project_file"] = str(plan.project_file)
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        prefix=f".{campaign_id}.",
        suffix=".tmp",
        dir=root,
        delete=False,
    ) as stream:
        temporary = Path(stream.name)
        json.dump(document, stream, allow_nan=False, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.link(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)
    descriptor = os.open(root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return destination.resolve()


def _submit_campaign_child(
    experiment_source: Path,
    launch: CampaignLaunchPlanValue,
    run_id: RunId,
    confirm_tasks: int | None,
) -> OperationResult[RunId]:
    inputs = launch.inputs
    result = submit_operation(
        experiment_source,
        inputs.config,
        inputs.targets_file,
        inputs.target,
        inputs.source_root,
        inputs.destination,
        JsonRunStore(inputs.data_dir),
        seed=inputs.seed,
        seeds=inputs.seeds if inputs.seed is None else None,
        launch=inputs.launch,
        preparation=inputs.preparation_plan,
        preparation_storage=inputs.preparation_storage,
        sweep=inputs.sweep,
        confirm_tasks=confirm_tasks,
        workers=inputs.workers,
        task_slots_per_worker=inputs.task_slots_per_worker,
        submission_receipts=SubmissionReceiptStore(inputs.data_dir),
        task_store=SqliteTaskStore(inputs.data_dir),
        run_id=run_id,
    )
    if not result.ok:
        assert result.error is not None
        return OperationResult.failure("submit", result.error)
    assert isinstance(result.value, RunValue)
    return OperationResult.success("submit", result.value.run_id)


def _cancel_campaign_child(run_id: RunId, data_dir: Path) -> OperationResult[object]:
    result = cancel_operation(
        str(run_id),
        JsonRunStore(data_dir),
        task_store=SqliteTaskStore(data_dir),
    )
    if not result.ok:
        assert result.error is not None
        return OperationResult.failure("cancel", result.error)
    return OperationResult.success("cancel", object())


def _resume_campaign_child(
    run_id: RunId, data_dir: Path
) -> OperationResult[CampaignChildRecovery]:
    run_store = JsonRunStore(data_dir)
    try:
        current = run_store.load(run_id)
    except RunStoreError as error:
        return OperationResult.failure(
            "resume", OperationError("RUN_STORE_ERROR", str(error))
        )
    if (
        current.run.state in {ExecutionState.FAILED, ExecutionState.CANCELLED}
        and not current.scheduler_job_ids
    ):
        return OperationResult.success(
            "resume", CampaignChildRecovery(run_id, False, "not_submitted")
        )
    result = resume_operation(str(run_id), run_store, SubmissionReceiptStore(data_dir))
    if not result.ok:
        assert result.error is not None
        return OperationResult.failure("resume", result.error)
    assert result.value is not None
    submitted = bool(
        result.value.record.scheduler_job_ids
    ) or result.value.record.run.state not in {
        ExecutionState.FAILED,
        ExecutionState.CANCELLED,
    }
    return OperationResult.success(
        "resume", CampaignChildRecovery(run_id, submitted, result.value.action)
    )


def _update_campaign_launch(
    store: JsonCampaignStore,
    record: CampaignRecord,
    index: int,
    state: CampaignSubmissionState,
) -> CampaignRecord:
    launches = list(record.launches)
    launches[index] = replace(launches[index], submission_state=state)
    updated = replace(record, launches=tuple(launches))
    store.update(updated, expected=record)
    return updated


def _mark_unattempted(
    store: JsonCampaignStore, record: CampaignRecord, start: int
) -> CampaignRecord:
    current = record
    for index in range(start, len(current.launches)):
        if current.launches[index].submission_state is CampaignSubmissionState.PENDING:
            current = _update_campaign_launch(
                store, current, index, CampaignSubmissionState.NOT_ATTEMPTED
            )
    return current


def _apply_campaign_failure_policy(
    plan: CampaignPlanValue,
    store: JsonCampaignStore,
    record: CampaignRecord,
    failed_index: int,
    data_dir: Path,
    canceller: CampaignChildCanceller,
) -> tuple[CampaignRecord, tuple[str, ...]]:
    cancellation_failures: list[str] = []
    current = record
    if plan.on_submit_failure is CampaignFailurePolicy.CANCEL:
        for index in range(failed_index):
            child = current.launches[index]
            if child.submission_state is not CampaignSubmissionState.SUBMITTED:
                continue
            cancelled = canceller(child.run_id, data_dir)
            if cancelled.ok:
                current = _update_campaign_launch(
                    store, current, index, CampaignSubmissionState.CANCELLED
                )
            else:
                cancellation_failures.append(str(child.run_id))
    if plan.on_submit_failure is not CampaignFailurePolicy.CONTINUE:
        current = _mark_unattempted(store, current, failed_index + 1)
    return current, tuple(cancellation_failures)


def _campaign_plan_mismatch(
    record: CampaignRecord, plan: CampaignPlanValue, data_dir: Path
) -> OperationError | None:
    expected = tuple(
        (item.name, item.target, item.task_count, str(item.destination))
        for item in record.launches
    )
    actual = tuple(
        (item.name, item.target, item.task_count, str(item.destination))
        for item in plan.launches
    )
    identity_file = data_dir / "campaign-plans" / f"{record.id}.sha256"
    # Historical records predate the sidecar. Retain their structural checks.
    identity_matches = not identity_file.exists() or identity_file.read_text(
        encoding="ascii"
    ).strip() == _campaign_identity(plan)
    if (
        identity_matches
        and record.name == plan.name
        and record.on_submit_failure == plan.on_submit_failure
        and record.allow_duplicate_tasks == plan.definition.allow_duplicate_tasks
        and (
            record.source == plan.definition.source
            or (record.placement is not None and record.placement == plan.placement)
        )
        and record.experiment_source == plan.experiment_source
        and expected == actual
        and all(item.inputs.data_dir == data_dir for item in plan.launches)
    ):
        return None
    return OperationError(
        "CAMPAIGN_PLAN_MISMATCH",
        f"Campaign {record.id} no longer matches the resolved campaign plan",
        {"campaign_id": str(record.id)},
    )


def _campaign_submission_error(
    code: str,
    record: CampaignRecord,
    launch: str,
    run_id: RunId,
    child_error: OperationError,
) -> OperationError:
    return OperationError(
        code,
        f"Campaign {record.id} launch '{launch}' has an unknown scheduler outcome; resume child Run {run_id}",
        {
            "campaign_id": str(record.id),
            "launch": launch,
            "run_id": str(run_id),
            "child_error": child_error.code,
        },
    )
