from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from rundra.adapters.placement_capacity import slurm_placement_inventory
from rundra.cli.campaign_operations import (
    CampaignDoctorValue,
    CampaignLaunchDoctorValue,
    CampaignLaunchPlanValue,
    CampaignPlanValue,
)
from rundra.cli.capability_doctor import (
    _scheduler_inventory,
    _transport,
)
from rundra.cli.capability_doctor import (
    doctor_operation as capability_doctor_operation,
)
from rundra.cli.doctor import doctor_operation as target_doctor_operation
from rundra.cli.operations import (
    PlanValue,
    ResolvedRunInputs,
    plan_operation,
    resolve_run_inputs_operation,
)
from rundra.config.campaigns import (
    CampaignDefinition,
    CampaignLaunchConfig,
    CampaignSeedSelector,
)
from rundra.config.errors import ConfigError
from rundra.config.launch import (
    LaunchResolutionError,
    LaunchValues,
    ProjectLaunchConfig,
    discover_project_launch,
    discover_user_launch,
    resolve_launch,
)
from rundra.config.placement import (
    PlacementPolicy,
    automatic_placement_policy,
)
from rundra.config.targets import load_targets_config
from rundra.deadlines import command_deadline, deadline_after
from rundra.domain.campaigns import CampaignFailurePolicy, valid_campaign_launch_name
from rundra.domain.models import ResourceRequest
from rundra.domain.placement import PlacementDecision, PlacementTargetDecision
from rundra.domain.scaling import SeedRange
from rundra.orchestration.models import ExecutionPlan
from rundra.ports import (
    NodeInventoryQueryError,
    NodeInventoryUnavailable,
    PlacementCapacityUnknown,
    SchedulerPartition,
    SchedulerPlacementProvider,
)
from rundra.results import OperationError, OperationResult
from rundra.scheduler_registry import scheduler_capabilities, scheduler_for_target

type PlacementObserver = Callable[
    [Path, str], OperationResult[tuple[SchedulerPartition, ...]]
]


def placement_doctor_operation(
    experiment_source: Path,
    *,
    connect: bool = False,
    scheduler_probe: bool = False,
    scheduler_inventory: bool = False,
    probe_timeout: int = 120,
    write_probe: bool = True,
    local_target_access: bool = False,
    agent: str = "generic",
    **plan_options: Any,
) -> OperationResult[CampaignDoctorValue]:
    if not connect:
        return OperationResult.failure(
            "doctor",
            OperationError(
                "PLACEMENT_CONNECT_REQUIRED",
                "Automatic placement doctor requires --connect",
            ),
        )
    planned = placement_plan_operation(experiment_source, **plan_options)
    if not planned.ok:
        assert planned.error is not None
        return OperationResult.failure("doctor", planned.error)
    assert planned.value is not None
    values: list[CampaignLaunchDoctorValue] = []
    probed: set[str] = set()
    for launch in planned.value.launches:
        inputs = launch.inputs
        storage = inputs.preparation_storage
        result = capability_doctor_operation(
            inputs.targets_file,
            inputs.target,
            connect=True,
            scheduler_probe=scheduler_probe and inputs.target not in probed,
            scheduler_inventory=scheduler_inventory and inputs.target not in probed,
            probe_timeout=probe_timeout,
            write_probe=write_probe,
            data_dir=inputs.data_dir,
            destination=inputs.destination,
            source_root=inputs.source_root,
            experiment_source=planned.value.experiment_source,
            config_source=inputs.config,
            cache_root=(
                None if storage.cache_root is None else Path(str(storage.cache_root))
            ),
            preparation=inputs.preparation_plan,
            preparation_storage=storage,
            offline=inputs.offline,
            local_target_access=local_target_access,
            agent=agent,
        )
        if not result.ok:
            assert result.error is not None
            return OperationResult.failure("doctor", result.error)
        assert result.value is not None
        values.append(CampaignLaunchDoctorValue(launch.name, result.value))
        probed.add(inputs.target)
    return OperationResult.success(
        "doctor", CampaignDoctorValue(planned.value, tuple(values))
    )


def placement_requested(
    experiment_source: Path,
    *,
    placement: str | None,
    project_file: Path | None,
    profile: str | None,
) -> bool:
    if placement is not None:
        return True
    try:
        project = discover_project_launch(experiment_source, project_file=project_file)
        if project is None:
            return False
        selected = profile or project.default_profile
        if selected is not None and selected in project.profiles:
            if project.profiles[selected].placement is not None:
                return True
        return project.defaults.placement is not None
    except ConfigError:
        return False


def placement_plan_operation(
    experiment_source: Path,
    *,
    placement: str | None = None,
    candidate_targets: Sequence[str] = (),
    config: Path | None = None,
    seed: int | None = None,
    seeds: str | None = None,
    target: str | None = None,
    targets_file: Path | None = None,
    source_root: Path | None = None,
    destination: Path | None = None,
    data_dir: Path | None = None,
    project_file: Path | None = None,
    profile: str | None = None,
    user_config_source: Path | None = None,
    random_seed: bool = False,
    prepare_location: str = "auto",
    rebuild: bool = False,
    rebuild_image: bool = False,
    offline: bool = False,
    workers: int | None = None,
    task_slots_per_worker: int | None = None,
    fetch_mode: str | None = None,
    execution_strategy: str = "auto",
    retrieval_policy: str = "manifest",
    observer: PlacementObserver | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> OperationResult[CampaignPlanValue]:
    """Resolve one read-only placement snapshot into an explicit campaign plan."""
    if target is not None:
        return _failure(
            "PLACEMENT_TARGET_CONFLICT",
            "--placement and --target are mutually exclusive",
        )
    candidates_override = tuple(candidate_targets)
    if len(set(candidates_override)) != len(candidates_override):
        return _failure(
            "DUPLICATE_PLACEMENT_TARGET",
            "--candidate-target values must be unique",
        )
    try:
        project = discover_project_launch(experiment_source, project_file=project_file)
        user = discover_user_launch(user_config_source)
        launch = resolve_launch(
            cli=LaunchValues(
                config=config,
                placement=placement,
                source_root=source_root,
                destination=destination,
                targets_file=targets_file,
                data_dir=data_dir,
                workers=workers,
                task_slots_per_worker=task_slots_per_worker,
                fetch_mode=fetch_mode,
            ),
            project=project,
            user=user,
            builtins=LaunchValues(
                config=experiment_source.expanduser().resolve().parent / "config.yaml",
                target="local",
                source_root=experiment_source.expanduser().resolve().parent,
                targets_file=Path("~/.config/rundra/targets.yaml").expanduser(),
                data_dir=Path("~/.local/share/rundra/runs").expanduser(),
            ),
            profile=profile,
        )
        policy_name = launch.values.placement
        if policy_name is None:
            return _failure(
                "PLACEMENT_NOT_REQUESTED", "No automatic placement policy resolved"
            )
        policy = _policy(policy_name, project)
        resolved_targets_file = launch.values.targets_file
        assert resolved_targets_file is not None
        target_config = load_targets_config(resolved_targets_file)
    except ConfigError as error:
        return OperationResult.failure(
            "plan",
            OperationError(
                error.code,
                error.message,
                {"source": str(error.source), "path": error.path},
            ),
        )
    except (LaunchResolutionError, ValueError) as error:
        code = (
            error.code
            if isinstance(error, LaunchResolutionError)
            else "INVALID_PLACEMENT"
        )
        message = (
            error.message if isinstance(error, LaunchResolutionError) else str(error)
        )
        return _failure(code, message)

    candidate_names = (
        candidates_override
        or policy.candidates
        or tuple(
            name
            for name, configured in target_config.targets.items()
            if configured.transport.kind != "local"
        )
    )
    if not candidate_names:
        return _failure(
            "PLACEMENT_NO_CANDIDATES", "No remote candidate targets are configured"
        )
    unknown = tuple(
        name for name in candidate_names if name not in target_config.targets
    )
    if unknown:
        return OperationResult.failure(
            "plan",
            OperationError(
                "TARGET_NOT_FOUND",
                "Placement candidate targets are not configured",
                {"targets": unknown},
            ),
        )

    # Resolve a generated seed only once. A candidate-specific failure must
    # not prevent a later, healthy candidate from establishing the Task space.
    first_error = None
    for initial in candidate_names:
        if target_config.targets[
            initial
        ].transport.kind == "local" or not valid_campaign_launch_name(initial):
            continue
        first = resolve_run_inputs_operation(
            experiment_source,
            config=config,
            seed=seed,
            seeds=seeds,
            target=initial,
            targets_file=resolved_targets_file,
            source_root=source_root,
            destination=destination,
            data_dir=data_dir,
            project_file=project_file,
            profile=profile,
            user_config_source=user_config_source,
            random_seed=random_seed,
            operation="plan",
            prepare_location=prepare_location,
            rebuild=rebuild,
            rebuild_image=rebuild_image,
            offline=offline,
            workers=workers,
            task_slots_per_worker=task_slots_per_worker,
            fetch_mode=fetch_mode,
        )
        if first.ok:
            break
        if first_error is None:
            first_error = first.error
    else:
        if first_error is not None:
            return OperationResult.failure("plan", first_error)
        return _failure(
            "PLACEMENT_NO_ELIGIBLE_TARGETS", "No usable remote candidate names"
        )
    assert first.value is not None
    bounds = _contiguous_seed_bounds(first.value)
    if bounds is None:
        return _failure(
            "PLACEMENT_SEED_RANGE_REQUIRED",
            "Automatic placement requires one contiguous seed range",
        )
    seed_start, seed_stop = bounds
    seed_count = seed_stop - seed_start + 1
    normalized_seeds = f"{seed_start}:{seed_stop}"
    observed_at = clock()
    if not isinstance(observed_at, datetime) or observed_at.utcoffset() is None:
        raise TypeError("Placement clock must return a timezone-aware datetime")

    accepted: list[tuple[str, int, ResolvedRunInputs]] = []
    decisions: list[PlacementTargetDecision] = []
    task_multiplier: int | None = None
    evidence: dict[str, tuple[ResourceRequest, tuple[SchedulerPartition, ...]]] = {}
    candidates: list[tuple[str, ResolvedRunInputs, ExecutionPlan]] = []
    for candidate in candidate_names:
        configured = target_config.targets[candidate]
        if not valid_campaign_launch_name(candidate):
            decisions.append(
                PlacementTargetDecision(
                    candidate, False, "target name is not a valid campaign launch name"
                )
            )
            continue
        if configured.transport.kind == "local":
            decisions.append(
                PlacementTargetDecision(candidate, False, "local target is not remote")
            )
            continue
        resolved = resolve_run_inputs_operation(
            experiment_source,
            config=config,
            seeds=normalized_seeds,
            target=candidate,
            targets_file=resolved_targets_file,
            source_root=source_root,
            destination=destination,
            data_dir=data_dir,
            project_file=project_file,
            profile=profile,
            user_config_source=user_config_source,
            operation="plan",
            prepare_location=prepare_location,
            rebuild=rebuild,
            rebuild_image=rebuild_image,
            offline=offline,
            workers=workers,
            task_slots_per_worker=task_slots_per_worker,
            fetch_mode=fetch_mode,
        )
        if not resolved.ok:
            assert resolved.error is not None
            decisions.append(
                PlacementTargetDecision(candidate, False, resolved.error.code.lower())
            )
            continue
        assert resolved.value is not None
        planned = _plan_child(
            experiment_source,
            resolved.value,
            execution_strategy=execution_strategy,
            retrieval_policy=retrieval_policy,
        )
        if not planned.ok:
            assert planned.error is not None
            decisions.append(
                PlacementTargetDecision(candidate, False, planned.error.code.lower())
            )
            continue
        assert planned.value is not None
        execution_plan = planned.value.plan
        scheduler = execution_plan.target.scheduler.kind
        if not scheduler_capabilities(scheduler).detached_submission:
            decisions.append(
                PlacementTargetDecision(candidate, False, "scheduler is synchronous")
            )
            continue
        candidates.append((candidate, resolved.value, execution_plan))

    def observe(
        item: tuple[str, ResolvedRunInputs, ExecutionPlan],
    ) -> OperationResult[tuple[SchedulerPartition, ...]]:
        name, _, child_plan = item
        resources = child_plan.worker_resources or child_plan.units[0].resources
        try:
            with command_deadline(deadline_after(45.0)):
                return (
                    observer(resolved_targets_file, name)
                    if observer is not None
                    else _observe_target(resolved_targets_file, name, resources)
                )
        except (OSError, RuntimeError, ValueError):
            return _failure("PLACEMENT_TARGET_UNREACHABLE", "Target probe failed")

    with ThreadPoolExecutor(
        max_workers=4, thread_name_prefix="rundra-placement"
    ) as pool:
        observations = tuple(pool.map(observe, candidates))
    for (candidate, child_inputs, execution_plan), observation in zip(
        candidates, observations, strict=True
    ):
        allocation = (
            execution_plan.worker_resources or execution_plan.units[0].resources
        )
        if not observation.ok:
            reason = (
                observation.error.message
                if observation.error
                and observation.error.code == "PLACEMENT_CAPACITY_UNKNOWN"
                else observation.error.code.lower()
                if observation.error
                else "unreachable"
            )
            decisions.append(PlacementTargetDecision(candidate, False, reason))
            continue
        assert observation.value is not None
        partition = _selected_partition(execution_plan)
        inventory_item = _inventory_partition(observation.value, partition)
        if inventory_item is None:
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    "scheduler partition was not discovered",
                    partition=partition,
                )
            )
            continue
        if inventory_item.availability.lower() not in {"up", "yes"}:
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    f"partition is {inventory_item.availability}",
                    partition=inventory_item.name,
                    utilization_percent=inventory_item.utilization_percent,
                    idle_cpus=inventory_item.cpu_idle,
                )
            )
            continue
        if not _walltime_fits(allocation, inventory_item):
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    "requested walltime exceeds partition limit",
                    partition=inventory_item.name,
                )
            )
            continue
        utilization = inventory_item.utilization_percent
        idle_cpus = inventory_item.cpu_idle
        if utilization is None or idle_cpus is None:
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    "scheduler capacity is unavailable",
                    partition=inventory_item.name,
                )
            )
            continue
        if utilization >= policy.max_utilization_percent:
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    "utilization threshold reached",
                    partition=inventory_item.name,
                    utilization_percent=utilization,
                    idle_cpus=idle_cpus,
                )
            )
            continue
        if idle_cpus < policy.minimum_idle_cpus:
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    "insufficient idle CPUs",
                    partition=inventory_item.name,
                    utilization_percent=utilization,
                    idle_cpus=idle_cpus,
                )
            )
            continue
        task_count = (
            len(execution_plan.units)
            if execution_plan.task_space is None
            else execution_plan.task_space.task_count
        )
        planned_capacity = _planned_capacity(execution_plan, task_count)
        width = allocation.tasks * allocation.cpus_per_task
        slots = execution_plan.task_slots_per_worker or 1
        usable_capacity = min(planned_capacity, idle_cpus // width * slots)
        if usable_capacity < 1:
            decisions.append(
                PlacementTargetDecision(
                    candidate,
                    False,
                    "insufficient idle CPUs for one whole allocation",
                    partition=inventory_item.name,
                    utilization_percent=utilization,
                    idle_cpus=idle_cpus,
                    planned_capacity=planned_capacity,
                    usable_capacity=0,
                )
            )
            continue
        multiplier = task_count // seed_count
        task_multiplier = multiplier if task_multiplier is None else task_multiplier
        if multiplier != task_multiplier:
            return _failure(
                "PLACEMENT_TASK_SPACE_MISMATCH",
                "Candidate targets resolved different logical Task spaces",
            )
        evidence[candidate] = allocation, observation.value
        accepted.append((candidate, usable_capacity, child_inputs))
        decisions.append(
            PlacementTargetDecision(
                candidate,
                True,
                "eligible",
                partition=inventory_item.name,
                utilization_percent=utilization,
                idle_cpus=idle_cpus,
                planned_capacity=planned_capacity,
                usable_capacity=usable_capacity,
            )
        )

    position = {name: index for index, name in enumerate(candidate_names)}
    decisions.sort(key=lambda decision: position[decision.target])
    if not accepted:
        return OperationResult.failure(
            "plan",
            OperationError(
                "PLACEMENT_NO_ELIGIBLE_TARGETS",
                "No candidate target passed automatic placement checks",
                {
                    "rejections": tuple(
                        f"{item.target}:{item.reason}" for item in decisions
                    )
                },
            ),
        )
    assert task_multiplier is not None
    total_tasks = seed_count * task_multiplier
    ranked = sorted(accepted, key=lambda item: (-item[1], item[0]))
    limit = min(policy.max_targets or len(ranked), seed_count)
    selected: list[tuple[str, int, ResolvedRunInputs]] = []
    for item in ranked[:limit]:
        selected.append(item)
        if sum(capacity for _, capacity, _ in selected) >= total_tasks:
            break
    assignments = _allocate_seeds(seed_count, tuple(item[1] for item in selected))
    campaign_name = _campaign_name(policy.name, experiment_source)
    destination_root = (
        destination.expanduser().resolve()
        if destination is not None
        else (
            (project.project_root if project is not None else experiment_source.parent)
            / "retrieved"
            / campaign_name
        ).resolve()
    )
    explicit_launches: list[CampaignLaunchConfig] = []
    launch_plans: list[CampaignLaunchPlanValue] = []
    assigned_start = seed_start
    assigned_by_target: dict[str, tuple[int, int]] = {}
    for (candidate, _, template), count in zip(selected, assignments, strict=True):
        assigned_stop = assigned_start + count - 1
        assigned_by_target[candidate] = (assigned_start, assigned_stop)
        child_destination = destination_root / candidate
        child = resolve_run_inputs_operation(
            experiment_source,
            config=template.config,
            seeds=f"{assigned_start}:{assigned_stop}",
            target=candidate,
            targets_file=template.targets_file,
            source_root=template.source_root,
            destination=child_destination,
            data_dir=template.data_dir,
            project_file=project_file,
            profile=profile,
            user_config_source=user_config_source,
            operation="plan",
            prepare_location=prepare_location,
            rebuild=rebuild,
            rebuild_image=rebuild_image,
            offline=offline,
            workers=template.workers,
            task_slots_per_worker=template.task_slots_per_worker,
            fetch_mode=fetch_mode,
        )
        if not child.ok:
            assert child.error is not None
            return OperationResult.failure("plan", child.error)
        assert child.value is not None
        child_plan = _plan_child(
            experiment_source,
            child.value,
            execution_strategy=execution_strategy,
            retrieval_policy=retrieval_policy,
        )
        if not child_plan.ok:
            assert child_plan.error is not None
            return OperationResult.failure("plan", child_plan.error)
        assert child_plan.value is not None
        final_plan = child_plan.value.plan
        final_count = (
            final_plan.task_space.task_count
            if final_plan.task_space is not None
            else len(final_plan.units)
        )
        if final_count != count * task_multiplier:
            return _failure(
                "PLACEMENT_TASK_SPACE_MISMATCH",
                f"Task count changed while splitting target '{candidate}'",
            )
        measured, inventory = evidence[candidate]
        final_request = final_plan.worker_resources or final_plan.units[0].resources
        final_partition = _inventory_partition(
            inventory, _selected_partition(final_plan)
        )
        if (
            final_partition is None
            or final_partition.availability.lower() not in {"up", "yes"}
            or final_partition.utilization_percent is None
            or final_partition.utilization_percent >= policy.max_utilization_percent
            or (final_partition.cpu_idle or 0)
            < max(
                policy.minimum_idle_cpus,
                final_request.tasks * final_request.cpus_per_task,
            )
            or not _walltime_fits(final_request, final_partition)
            or not _covered_by_observation(final_request, measured)
        ):
            return _failure(
                "PLACEMENT_ALLOCATION_CHANGED",
                f"Final allocation for '{candidate}' is not covered by the observed capacity",
            )
        decisions = [
            replace(
                item,
                partition=final_partition.name,
                idle_cpus=final_partition.cpu_idle,
                utilization_percent=final_partition.utilization_percent,
            )
            if item.target == candidate
            else item
            for item in decisions
        ]
        explicit_launches.append(
            CampaignLaunchConfig(
                name=candidate,
                seeds=CampaignSeedSelector(assigned_start, assigned_stop),
                target=candidate,
                config=child.value.config,
                source_root=child.value.source_root,
                destination=child.value.destination,
                workers=child.value.workers,
                task_slots_per_worker=child.value.task_slots_per_worker,
                fetch_mode=fetch_mode,
            )
        )
        launch_plans.append(
            CampaignLaunchPlanValue(candidate, child.value, child_plan.value)
        )
        assigned_start = assigned_stop + 1
    resolved_decisions = tuple(
        replace(
            item,
            assigned_seed_start=assigned_by_target[item.target][0],
            assigned_seed_stop=assigned_by_target[item.target][1],
            reason="selected",
        )
        if item.target in assigned_by_target
        else item
        for item in decisions
    )
    definition = CampaignDefinition(
        1,
        campaign_name,
        (project.source if project is not None else experiment_source.resolve()),
        experiment_source.resolve(),
        project.source if project is not None else None,
        CampaignFailurePolicy.CANCEL,
        False,
        tuple(explicit_launches),
    )
    return OperationResult.success(
        "plan",
        CampaignPlanValue(
            definition,
            experiment_source.resolve(),
            project.source if project is not None else None,
            tuple(launch_plans),
            (),
            placement=PlacementDecision(
                policy.name,
                policy.strategy,
                observed_at,
                resolved_decisions,
            ),
        ),
    )


def _policy(name: str, project: ProjectLaunchConfig | None) -> PlacementPolicy:
    if name == "auto":
        return automatic_placement_policy()
    if project is None or name not in project.placements:
        raise ValueError(f"Placement policy '{name}' is not defined")
    return project.placements[name]


def _planned_capacity(plan: ExecutionPlan, task_count: int) -> int:
    if plan.worker_count is not None:
        return min(task_count, plan.worker_count * (plan.task_slots_per_worker or 1))
    policy = plan.execution_policy
    if policy is not None:
        return min(task_count, policy.max_active_tasks, policy.max_concurrent_jobs)
    return task_count


def _walltime_fits(request: ResourceRequest, partition: SchedulerPartition) -> bool:
    return (
        request.walltime is None
        or partition.max_walltime_seconds is None
        or request.walltime.total_seconds() <= partition.max_walltime_seconds
    )


def _covered_by_observation(
    request: ResourceRequest, measured: ResourceRequest
) -> bool:
    return (
        request.nodes == measured.nodes
        and request.tasks * request.cpus_per_task
        <= measured.tasks * measured.cpus_per_task
        and request.tasks * request.gpus_per_task
        <= measured.tasks * measured.gpus_per_task
        and (request.memory_bytes or 0) <= (measured.memory_bytes or 0)
        and (
            request.walltime is None
            or measured.walltime is None
            or request.walltime <= measured.walltime
        )
    )


def _observe_target(
    targets_file: Path, target_name: str, request: ResourceRequest
) -> OperationResult[tuple[SchedulerPartition, ...]]:
    checked = target_doctor_operation(targets_file, target_name, connect=True)
    if not checked.ok or checked.value is None:
        return _failure(
            "PLACEMENT_TARGET_UNREACHABLE", "Target capability check failed"
        )
    if any(item.status == "fail" for item in checked.value.checks):
        return _failure(
            "PLACEMENT_TARGET_UNREACHABLE", "Target capability check failed"
        )
    target = checked.value.target
    if target.scheduler.kind != "slurm":
        try:
            scheduler = scheduler_for_target(target, _transport(target))
            if not isinstance(scheduler, SchedulerPlacementProvider):
                raise PlacementCapacityUnknown(
                    "scheduler does not report eligibility for the requested allocation"
                )
            return OperationResult.success(
                "plan", scheduler.placement_inventory(request)
            )
        except PlacementCapacityUnknown as error:
            return _failure("PLACEMENT_CAPACITY_UNKNOWN", str(error))
        except (NodeInventoryQueryError, NodeInventoryUnavailable, OSError, ValueError):
            return _failure(
                "PLACEMENT_CAPACITY_UNKNOWN",
                "scheduler capacity evidence is unreadable",
            )
    inventory, checks = _scheduler_inventory(target)
    if any(item.status == "fail" for item in checks):
        return _failure(
            "PLACEMENT_INVENTORY_FAILED", "Scheduler inventory query failed"
        )
    try:
        fitted = slurm_placement_inventory(_transport(target), request, inventory)
    except PlacementCapacityUnknown as error:
        return _failure("PLACEMENT_CAPACITY_UNKNOWN", str(error))
    except (NodeInventoryQueryError, NodeInventoryUnavailable, OSError, ValueError):
        return _failure(
            "PLACEMENT_CAPACITY_UNKNOWN", "Slurm per-node capacity is unavailable"
        )
    return OperationResult.success("plan", fitted)


def _plan_child(
    experiment_source: Path,
    inputs: ResolvedRunInputs,
    *,
    execution_strategy: str,
    retrieval_policy: str,
) -> OperationResult[PlanValue]:
    return plan_operation(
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


def _contiguous_seed_bounds(inputs: ResolvedRunInputs) -> tuple[int, int] | None:
    if isinstance(inputs.seeds, SeedRange):
        return inputs.seeds.start, inputs.seeds.stop
    values = inputs.seeds
    if tuple(values) != tuple(range(values[0], values[-1] + 1)):
        return None
    return values[0], values[-1]


def _selected_partition(plan: Any) -> str | None:
    worker = plan.worker_resources
    resources = worker if worker is not None else plan.units[0].resources
    if plan.target.scheduler.kind == "pbs":
        queue = resources.native.get("pbs", {}).get("queue")
        return queue if isinstance(queue, str) else None
    slurm = resources.native.get("slurm", {})
    partition = slurm.get("partition")
    return partition if isinstance(partition, str) else None


def _inventory_partition(
    inventory: tuple[SchedulerPartition, ...], selected: str | None
) -> SchedulerPartition | None:
    if selected is not None:
        return next((item for item in inventory if item.name == selected), None)
    return next((item for item in inventory if item.default), None)


def _allocate_seeds(seed_count: int, capacities: tuple[int, ...]) -> tuple[int, ...]:
    if not capacities or len(capacities) > seed_count:
        raise ValueError("Seed allocation inputs are invalid")
    if any(capacity < 1 for capacity in capacities):
        raise ValueError("Placement capacities must be positive")
    total = sum(capacities)
    shares = [divmod(seed_count * capacity, total) for capacity in capacities]
    assignments = [max(1, count) for count, _ in shares]
    # Honouring the one-seed floor can consume more than the rounding budget.
    # Take the excess from the most overrepresented eligible assignment.
    while sum(assignments) > seed_count:
        index = max(
            (i for i, count in enumerate(assignments) if count > 1),
            key=lambda i: (assignments[i] * total - seed_count * capacities[i], i),
        )
        assignments[index] -= 1
    shortfall = seed_count - sum(assignments)
    ranked = sorted(
        range(len(shares)),
        key=lambda i: (assignments[i] * total - seed_count * capacities[i], i),
    )
    for index in ranked[:shortfall]:
        assignments[index] += 1
    return tuple(assignments)


def _campaign_name(policy: str, source: Path) -> str:
    raw = re.sub(r"[^a-z0-9_-]+", "-", f"auto-{policy}-{source.stem.lower()}")
    name = raw.strip("-_")[:64]
    if not valid_campaign_launch_name(name):
        return "automatic-placement"
    return name


def _failure(code: str, message: str) -> OperationResult[Any]:
    return OperationResult.failure("plan", OperationError(code, message))
