from __future__ import annotations

import json
import os
import re
import secrets
import shlex
import stat
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path, PurePath

from rundra.adapters.local import LocalTransport
from rundra.adapters.ssh import SSHTransport
from rundra.cli.doctor import DoctorCheck
from rundra.cli.doctor import doctor_operation as target_doctor_operation
from rundra.config.errors import ConfigError
from rundra.config.experiments import load_experiment
from rundra.config.targets import TargetsConfig, load_targets_config
from rundra.domain.models import (
    Command,
    ResourceRequest,
    Target,
    TaskId,
)
from rundra.domain.preparation import (
    PreparationImage,
    PreparationPlan,
    PreparationStorageConfig,
)
from rundra.domain.states import ExecutionState
from rundra.orchestration.hardware import (
    SNAPSHOT_FUNCTION,
    HardwareReadError,
    HardwareSnapshot,
    read_hardware_snapshot,
)
from rundra.orchestration.models import PlanningError
from rundra.orchestration.preparation import (
    inspect_prebuilt_selection,
    probe_local_offline_preparation,
    probe_remote_offline_preparation,
    select_remote_preparation_location,
)
from rundra.orchestration.routing import route_scheduler_resources
from rundra.ports import (
    Scheduler,
    SchedulerGroup,
    SchedulerInventoryProvider,
    SchedulerPartition,
    SchedulerReference,
    SchedulerUnit,
)
from rundra.results import OperationError, OperationResult
from rundra.scheduler_registry import scheduler_for_target
from rundra.sync import SyncExclusionError, source_excludes

_TERMINAL = frozenset(
    {ExecutionState.SUCCEEDED, ExecutionState.FAILED, ExecutionState.CANCELLED}
)
_DURABILITY_CHALLENGE = ".rundra-doctor-durability-challenge.json"
_DURABILITY_RECEIPT = ".rundra-doctor-durability-verified.json"
_DURABILITY_DOCUMENT_LIMIT = 4096


@dataclass(frozen=True, slots=True)
class DoctorRequirement:
    kind: str
    value: str
    access: str
    purpose: str
    location: str
    status: str


@dataclass(frozen=True, slots=True)
class DoctorAction:
    code: str
    message: str


@dataclass(frozen=True, slots=True)
class DoctorDurability:
    status: str
    data_dir: Path
    verification_argv: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ContainerProbeObservation:
    partition: str | None
    node: str | None
    stage: str
    gpu_host: HardwareSnapshot | None = None
    gpu_container: HardwareSnapshot | None = None
    gpu_container_requested: bool = False

    @property
    def matching_container_devices(self) -> bool | None:
        if not self.gpu_container_requested or self.gpu_host is None:
            return None
        if not self.gpu_host.gpus:
            return None
        if self.gpu_container is None:
            return False
        host_ids = {item.uuid for item in self.gpu_host.gpus}
        container_ids = {item.uuid for item in self.gpu_container.gpus}
        if self.gpu_host.gpu_scope == "uuid_mask":
            return host_ids <= container_ids
        return bool(host_ids & container_ids)


@dataclass(frozen=True, slots=True)
class DoctorValue:
    source: Path
    target: Target | None
    mode: str
    checks: tuple[DoctorCheck, ...]
    requirements: tuple[DoctorRequirement, ...]
    actions: tuple[DoctorAction, ...]
    connected: bool
    scheduler_probed: bool
    agent: str
    agent_config: str | None
    scheduler_inventory: tuple[SchedulerPartition, ...] = ()
    durability: DoctorDurability | None = None
    format_version: int = 4
    container_probe: ContainerProbeObservation | None = None
    gpu_probe: ContainerProbeObservation | None = None

    @property
    def ready(self) -> bool:
        return all(check.status != "fail" for check in self.checks)

    @property
    def complete(self) -> bool:
        return self.ready and all(check.status == "pass" for check in self.checks)


def doctor_operation(
    targets_file: Path,
    target_name: str | None,
    *,
    connect: bool = False,
    scheduler_probe: bool = False,
    probe_container: Path | None = None,
    probe_gpu: bool = False,
    scheduler_inventory: bool = False,
    probe_timeout: int = 120,
    write_probe: bool = True,
    data_dir: Path | None = None,
    destination: Path | None = None,
    source_root: Path | None = None,
    experiment_source: Path | None = None,
    config_source: Path | None = None,
    cache_root: Path | None = None,
    preparation: PreparationPlan | None = None,
    preparation_storage: PreparationStorageConfig | None = None,
    offline: bool = False,
    local_target_access: bool = False,
    agent: str = "generic",
    verify_run_store: str | None = None,
) -> OperationResult[DoctorValue]:
    """Audit effective client, target, staging, and optional scheduler access."""
    if probe_timeout < 1 or probe_timeout > 600:
        return _usage("--probe-timeout must be from 1 to 600")
    if scheduler_probe and not write_probe:
        return _usage("--scheduler-probe requires local write probes")
    if probe_gpu and (not scheduler_probe or target_name is None):
        return _usage("--probe-gpu requires --scheduler-probe and a selected target")
    if probe_container is not None and (
        not scheduler_probe or target_name is None or not probe_container.is_absolute()
    ):
        return _usage(
            "--probe-container requires --scheduler-probe, a selected target, "
            "and an absolute target image path"
        )
    if scheduler_inventory and not connect:
        return _usage("--scheduler-inventory requires --connect")
    if local_target_access and target_name is None:
        return _usage("--local-target-access requires a selected target")
    if offline and experiment_source is None:
        return _usage("--offline requires an experiment")
    if verify_run_store is not None and not write_probe:
        return _usage("--verify-run-store requires local write probes")
    connect = connect or scheduler_probe
    preparation_storage = preparation_storage or PreparationStorageConfig()
    source = targets_file.expanduser().resolve()
    mode = (
        "experiment" if experiment_source else "target" if target_name else "bootstrap"
    )
    checks = [_package_check()]
    requirements: list[DoctorRequirement] = []

    target_config = _file_check(source, "targets_config")
    checks.append(target_config)
    requirements.append(
        _path_requirement(source, "read", "target definitions", target_config)
    )
    targets_config: TargetsConfig | None = None
    if target_config.status == "pass":
        try:
            targets_config = load_targets_config(source)
            checks.append(
                DoctorCheck("target_config", "pass", "target configuration is valid")
            )
        except ConfigError as error:
            checks.append(DoctorCheck("target_config", "fail", error.message))

    user_config = Path("~/.config/rundra/config.yaml").expanduser().resolve()
    if user_config.exists():
        check = _file_check(user_config, "user_config")
        checks.append(check)
        requirements.append(
            _path_requirement(user_config, "read", "user defaults", check)
        )

    run_store = data_dir or Path("~/.local/share/rundra/runs")
    run_store_check = _directory_check(run_store, "run_store", write_probe)
    checks.append(run_store_check)
    durability: DoctorDurability | None = None
    run_store_requirement_check = run_store_check
    if agent == "codex" or verify_run_store is not None:
        durability, durability_check = _run_store_durability_check(
            run_store,
            source,
            verify_token=verify_run_store,
            write_probe=write_probe,
        )
        checks.append(durability_check)
        run_store_requirement_check = durability_check
    requirements.append(
        _path_requirement(
            run_store,
            "write",
            "persist Runs across commands",
            run_store_requirement_check,
        )
    )

    preparation_cache = cache_root or Path("~/.cache/rundra")
    cache_check = _directory_check(preparation_cache, "preparation_cache", write_probe)
    checks.append(cache_check)
    requirements.append(
        _path_requirement(preparation_cache, "write", "cache preparation", cache_check)
    )

    for name, candidate_path, purpose in (
        ("experiment", experiment_source, "read the experiment"),
        ("config", config_source, "read the effective config"),
        ("source_root", source_root, "snapshot source inputs"),
    ):
        if candidate_path is not None:
            check = _read_path_check(candidate_path, name)
            checks.append(check)
            requirements.append(
                _path_requirement(candidate_path, "read", purpose, check)
            )
    if destination is not None:
        check = _directory_check(destination, "destination", write_probe)
        checks.append(check)
        requirements.append(
            _path_requirement(destination, "write", "retrieve outputs", check)
        )
    checks.append(_guide_check(Path.cwd() / "AGENTS.md"))

    target: Target | None = None
    connected = False
    inventory: tuple[SchedulerPartition, ...] = ()
    container_probe = (
        ContainerProbeObservation(None, None, "not_started")
        if probe_container is not None
        else None
    )
    gpu_probe = (
        ContainerProbeObservation(
            None,
            None,
            "not_started",
            gpu_container_requested=probe_container is not None,
        )
        if probe_gpu
        else None
    )
    if target_name:
        legacy = target_doctor_operation(source, target_name, connect=connect)
        if legacy.ok and legacy.value is not None:
            target = legacy.value.target
            assert targets_config is not None
            checks.extend(legacy.value.checks)
            connected = connect and any(
                item.name == "connect" and item.status == "pass"
                for item in legacy.value.checks
            )
            target_requirements = _target_requirements(target, connected)
            requirements.extend(target_requirements)
            if local_target_access or target.staging.kind == "shared":
                local_checks, local_requirements = _local_target_access_checks(
                    target,
                    targets_config.preparation.get(
                        target_name, PreparationStorageConfig()
                    ),
                    write_probe,
                )
                checks.extend(local_checks)
                requirements.extend(local_requirements)
            if target.transport.kind == "local":
                workspace = _directory_check(
                    Path(target.workspace), "workspace", write_probe
                )
                checks.append(workspace)
                requirements.append(
                    _path_requirement(
                        Path(target.workspace), "write", "stage local Runs", workspace
                    )
                )
                connected = True
            elif connected:
                staging = _staging_roundtrip(target)
                checks.append(staging)
                requirements[-1] = _remote_workspace_requirement(target, staging)
            elif not connect:
                checks.append(
                    DoctorCheck(
                        "remote_access",
                        "warning",
                        "remote access was not exercised; rerun with --connect",
                    )
                )
            if scheduler_probe and connected:
                try:
                    if probe_gpu and target.scheduler.kind != "slurm":
                        raise ValueError("unsupported GPU probe scheduler")
                    if probe_container is not None and (
                        target.scheduler.kind != "slurm"
                        or target.container.kind != "apptainer"
                    ):
                        raise ValueError("unsupported scheduler or runtime")
                    resources = _scheduler_probe_resources(
                        target,
                        experiment_source=(
                            experiment_source
                            if probe_container is not None or probe_gpu
                            else None
                        ),
                        probe_gpu=probe_gpu,
                    )
                except (ConfigError, PlanningError, ValueError):
                    checks.append(
                        DoctorCheck(
                            "scheduler_probe",
                            "fail",
                            "GPU probe requires a Slurm target and valid GPU resources"
                            if probe_gpu
                            else "scheduler submission probe failed"
                            if probe_container is None
                            else "container probe requires a supported Slurm container target and valid resources",
                        )
                    )
                else:
                    check, observation = _scheduler_probe(
                        target,
                        probe_timeout,
                        resources,
                        image=probe_container,
                        probe_gpu=probe_gpu,
                    )
                    checks.append(check)
                    if observation is not None and probe_container is not None:
                        container_probe = observation
                    if observation is not None and probe_gpu:
                        gpu_probe = observation
            if scheduler_inventory and connected:
                inventory, inventory_checks = _scheduler_inventory(target)
                checks.extend(inventory_checks)
            if (
                preparation is not None
                and isinstance(preparation.recipe.image, PreparationImage)
                and not offline
            ):
                target_storage = targets_config.preparation.get(
                    target_name, PreparationStorageConfig()
                )
                local_target = target.scheduler.kind == "local"
                use_client = (
                    local_target
                    or select_remote_preparation_location(
                        preparation, target_storage.definition_build
                    )
                    == "local"
                )
                if (connected or use_client) and experiment_source is not None:
                    if use_client:
                        root = (
                            (target_storage.cache_root if local_target else None)
                            or preparation_storage.cache_root
                            or cache_root
                            or Path.home() / ".cache/rundra"
                        )
                        roots = (
                            (
                                *target_storage.image_search_paths,
                                *preparation_storage.image_search_paths,
                            )
                            if local_target
                            else preparation_storage.image_search_paths
                        )
                    else:
                        root = target_storage.cache_root or target.workspace / "cache"
                        roots = target_storage.image_search_paths
                    check_status, message = inspect_prebuilt_selection(
                        preparation.recipe.image,
                        cache_root=root,
                        project_root=experiment_source.resolve().parent
                        if use_client
                        else None,
                        search_paths=roots,
                        transport=None if use_client else _transport(target),
                    )
                    checks.append(DoctorCheck("image_selection", check_status, message))
                else:
                    checks.append(
                        DoctorCheck(
                            "image_selection",
                            "warning",
                            "Target image selection is unverified; use doctor --connect",
                        )
                    )
            if (
                preparation is not None
                and type(preparation.recipe.image) is PreparationImage
                and preparation.recipe.image.sha256 is None
            ):
                checks.append(
                    DoctorCheck(
                        "unpinned_image",
                        "warning",
                        "prebuilt image is unpinned; Rundra will trust an existing "
                        "file, measure its SHA-256, and preserve that digest in Run "
                        "provenance; registry pulls are disabled",
                    )
                )
            if offline and preparation is not None and experiment_source is not None:
                location = (
                    "local"
                    if target.transport.kind == "local"
                    else select_remote_preparation_location(
                        preparation, preparation_storage.definition_build
                    )
                )
                use_local = location == "local"
                if use_local:
                    try:
                        experiment = load_experiment(experiment_source)
                        experiment = replace(
                            experiment,
                            sync_excludes=source_excludes(
                                experiment.sync_excludes,
                                source_root or experiment_source.parent,
                                run_store,
                            ),
                        )
                        local_cache = (
                            Path(preparation_storage.cache_root)
                            if preparation_storage.cache_root is not None
                            else (cache_root or Path("~/.cache/rundra")).expanduser()
                        )
                        probe = probe_local_offline_preparation(
                            preparation,
                            experiment,
                            target,
                            source_root=source_root or experiment_source.parent,
                            project_root=experiment_source.resolve().parent,
                            cache_root=local_cache.resolve(),
                            image_search_paths=preparation_storage.image_search_paths,
                            definition_build=preparation_storage.definition_build,
                        )
                        checks.extend(
                            (
                                DoctorCheck(
                                    "offline_source_cache",
                                    "pass" if probe.source_ready else "fail",
                                    probe.source_message,
                                ),
                                DoctorCheck(
                                    "offline_image_cache",
                                    (
                                        "warning"
                                        if probe.image_ready is None
                                        else "pass"
                                        if probe.image_ready
                                        else "fail"
                                    ),
                                    probe.image_message,
                                ),
                            )
                        )
                    except SyncExclusionError as error:
                        checks.append(
                            DoctorCheck("offline_preparation_cache", "fail", str(error))
                        )
                    except ConfigError as error:
                        checks.append(
                            DoctorCheck(
                                "offline_preparation_cache", "fail", error.message
                            )
                        )
                elif connected:
                    target_storage = targets_config.preparation.get(
                        target_name, PreparationStorageConfig()
                    )
                    probe = probe_remote_offline_preparation(
                        preparation,
                        target,
                        _transport(target),
                        cache_root=target_storage.cache_root,
                        image_search_paths=target_storage.image_search_paths,
                    )
                    checks.extend(
                        (
                            DoctorCheck(
                                "offline_source_cache",
                                "pass" if probe.source_ready else "fail",
                                probe.source_message,
                            ),
                            DoctorCheck(
                                "offline_image_cache",
                                (
                                    "warning"
                                    if probe.image_ready is None
                                    else "pass"
                                    if probe.image_ready
                                    else "fail"
                                ),
                                probe.image_message,
                            ),
                        )
                    )
                else:
                    checks.append(
                        DoctorCheck(
                            "offline_target_cache",
                            "fail",
                            "target cache was not checked; rerun with --connect",
                        )
                    )
        else:
            assert legacy.error is not None
            checks.append(DoctorCheck("selected_target", "fail", legacy.error.message))
    elif mode != "bootstrap":
        checks.append(DoctorCheck("selected_target", "fail", "no target was selected"))

    actions = list(_actions(checks, connected, scheduler_probe))
    statuses = {check.name: check.status for check in checks}
    if statuses.get("offline_source_cache") == "fail":
        actions.append(
            DoctorAction(
                "OFFLINE_SOURCE_CACHE_MISS",
                "rerun the preparation once without --offline to cache the pinned Git source",
            )
        )
    if statuses.get("offline_image_cache") == "fail":
        actions.append(
            DoctorAction(
                "OFFLINE_IMAGE_CACHE_MISS",
                "rerun the preparation once without --offline to cache the verified image",
            )
        )
    if statuses.get("offline_target_cache") == "fail":
        actions.append(
            DoctorAction(
                "OFFLINE_TARGET_CACHE_UNVERIFIED",
                "rerun doctor with --offline --connect to verify target cache inputs",
            )
        )
    if durability is not None and durability.status == "challenge_created":
        actions.append(
            DoctorAction(
                "VERIFY_RUN_STORE_DURABILITY",
                shlex.join(durability.verification_argv),
            )
        )
    if durability is not None and durability.status == "failed":
        actions.append(
            DoctorAction(
                "SELECT_PERSISTENT_RUN_STORE",
                "grant persistent sandbox write access to the Run store or rerun "
                "doctor with --data-dir inside a persistent writable workspace",
            )
        )
    config = _codex_config(requirements) if agent == "codex" else None
    return OperationResult.success(
        "doctor",
        DoctorValue(
            source,
            target,
            mode,
            tuple(checks),
            tuple(requirements),
            tuple(actions),
            connected,
            scheduler_probe,
            agent,
            config,
            inventory,
            durability,
            container_probe=container_probe,
            gpu_probe=gpu_probe,
        ),
    )


def _usage(message: str) -> OperationResult[DoctorValue]:
    return OperationResult.failure("doctor", OperationError("CLI_USAGE_ERROR", message))


def _package_check() -> DoctorCheck:
    try:
        installed = version("rundra")
    except PackageNotFoundError:
        return DoctorCheck("package", "fail", "Rundra metadata is unavailable")
    return DoctorCheck("package", "pass", f"rundra {installed} is installed")


def _file_check(path: Path, name: str) -> DoctorCheck:
    try:
        with path.open("rb") as stream:
            stream.read(1)
    except FileNotFoundError:
        return DoctorCheck(name, "fail", f"{path} does not exist")
    except OSError:
        return DoctorCheck(name, "fail", f"{path} is not readable")
    return DoctorCheck(name, "pass", f"{path} is readable")


def _read_path_check(path: Path, name: str) -> DoctorCheck:
    candidate = path.expanduser().resolve()
    if candidate.is_file():
        return _file_check(candidate, name)
    try:
        with os.scandir(candidate) as entries:
            next(entries, None)
    except OSError:
        return DoctorCheck(name, "fail", f"{candidate} is not readable")
    return DoctorCheck(name, "pass", f"{candidate} is readable")


def _directory_check(path: Path, name: str, write_probe: bool) -> DoctorCheck:
    directory = path.expanduser().resolve()
    if not write_probe:
        candidate = directory
        while not candidate.exists() and candidate != candidate.parent:
            candidate = candidate.parent
        status = (
            "warning"
            if candidate.is_dir() and os.access(candidate, os.W_OK)
            else "fail"
        )
        return DoctorCheck(name, status, f"{directory} write access was not exercised")
    created: list[Path] = []
    probe: Path | None = None
    try:
        missing: list[Path] = []
        candidate = directory
        while not candidate.exists() and candidate != candidate.parent:
            missing.append(candidate)
            candidate = candidate.parent
        for item in reversed(missing):
            item.mkdir(mode=0o700)
            created.append(item)
        descriptor, raw = tempfile.mkstemp(prefix=".rundra-doctor-", dir=directory)
        probe = Path(raw)
        token = uuid.uuid4().hex.encode("ascii")
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(token)
            stream.flush()
            os.fsync(stream.fileno())
        if probe.read_bytes() != token:
            raise OSError("readback mismatch")
        return DoctorCheck(name, "pass", f"{directory} passed a reversible write probe")
    except OSError:
        return DoctorCheck(name, "fail", f"{directory} failed a reversible write probe")
    finally:
        if probe is not None:
            probe.unlink(missing_ok=True)
        for item in reversed(created):
            try:
                item.rmdir()
            except OSError:
                break


def _run_store_durability_check(
    path: Path,
    targets_file: Path,
    *,
    verify_token: str | None,
    write_probe: bool,
) -> tuple[DoctorDurability, DoctorCheck]:
    directory = path.expanduser().resolve()
    if not write_probe:
        return (
            DoctorDurability("unverified", directory),
            DoctorCheck(
                "run_store_durability",
                "fail",
                f"{directory} cross-command persistence was not verified",
            ),
        )
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if verify_token is not None:
            if not _valid_durability_token(verify_token):
                raise OSError("invalid durability token")
            challenge = _read_private_json(directory / _DURABILITY_CHALLENGE)
            expected = challenge.get("token_sha256")
            challenge_directory = challenge.get("data_dir")
            if not isinstance(expected, str) or not secrets.compare_digest(
                expected, sha256(verify_token.encode("ascii")).hexdigest()
            ):
                raise OSError("durability challenge mismatch")
            if challenge_directory != str(directory):
                raise OSError("durability challenge path mismatch")
            _write_private_json(
                directory / _DURABILITY_RECEIPT,
                {
                    "format_version": 1,
                    "data_dir": str(directory),
                    "verified_at": datetime.now(UTC).isoformat(),
                },
            )
            (directory / _DURABILITY_CHALLENGE).unlink()
            _fsync_directory(directory)
            return (
                DoctorDurability("verified", directory),
                DoctorCheck(
                    "run_store_durability",
                    "pass",
                    f"{directory} persisted a Run-store challenge across commands",
                ),
            )
        receipt_path = directory / _DURABILITY_RECEIPT
        if receipt_path.exists():
            receipt = _read_private_json(receipt_path)
            if (
                receipt.get("format_version") == 1
                and receipt.get("data_dir") == str(directory)
                and isinstance(receipt.get("verified_at"), str)
            ):
                return (
                    DoctorDurability("verified", directory),
                    DoctorCheck(
                        "run_store_durability",
                        "pass",
                        f"{directory} has a cross-command durability receipt",
                    ),
                )
            raise OSError("invalid durability receipt")
        token = secrets.token_hex(32)
        _write_private_json(
            directory / _DURABILITY_CHALLENGE,
            {
                "format_version": 1,
                "data_dir": str(directory),
                "token_sha256": sha256(token.encode("ascii")).hexdigest(),
            },
        )
        argv = (
            "rundr",
            "doctor",
            "--targets-file",
            str(targets_file),
            "--data-dir",
            str(directory),
            "--agent",
            "codex",
            "--verify-run-store",
            token,
            "--json",
        )
        return (
            DoctorDurability("challenge_created", directory, argv),
            DoctorCheck(
                "run_store_durability",
                "fail",
                f"{directory} passed same-process writes but cross-command "
                "persistence is not yet verified",
            ),
        )
    except (OSError, ValueError, json.JSONDecodeError):
        return (
            DoctorDurability("failed", directory),
            DoctorCheck(
                "run_store_durability",
                "fail",
                f"{directory} failed the cross-command persistence verification",
            ),
        )


def _valid_durability_token(value: str) -> bool:
    return len(value) == 64 and all(
        character in "0123456789abcdef" for character in value
    )


def _read_private_json(path: Path) -> dict[str, object]:
    metadata = path.lstat()
    if (
        not stat.S_ISREG(metadata.st_mode)
        or metadata.st_size > _DURABILITY_DOCUMENT_LIMIT
    ):
        raise OSError("invalid durability document")
    if hasattr(os, "getuid") and metadata.st_uid != os.getuid():
        raise OSError("durability document has another owner")
    if stat.S_IMODE(metadata.st_mode) & 0o077:
        raise OSError("durability document is not private")
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise OSError("invalid durability document")
    return document


def _write_private_json(path: Path, document: dict[str, object]) -> None:
    if path.exists() or path.is_symlink():
        metadata = path.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            raise OSError("durability document path is unsafe")
        if hasattr(os, "getuid") and metadata.st_uid != os.getuid():
            raise OSError("durability document has another owner")
    descriptor, raw = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(raw)
    try:
        os.fchmod(descriptor, 0o600)
        payload = json.dumps(document, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
        with os.fdopen(descriptor, "wb") as stream:
            descriptor = -1
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        temporary.unlink(missing_ok=True)


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _guide_check(path: Path) -> DoctorCheck:
    try:
        content = path.read_text(encoding="utf-8")
    except OSError:
        return DoctorCheck(
            "agent_guide",
            "warning",
            "Rundra guidance is absent; run rundr agent-guide --write AGENTS.md",
        )
    installed = (
        content.count("<!-- rundra-agent:start -->") == 1
        and content.count("<!-- rundra-agent:end -->") == 1
    )
    return DoctorCheck(
        "agent_guide",
        "pass" if installed else "warning",
        "Rundra agent guidance is installed"
        if installed
        else "Rundra agent guidance is missing or malformed",
    )


def _target_requirements(target: Target, connected: bool) -> list[DoctorRequirement]:
    if target.transport.kind == "local":
        return []
    host = str(target.transport.options["host"])
    requirements = [
        DoctorRequirement(
            "network",
            host,
            "connect",
            "reach the execution target",
            "local",
            "satisfied" if connected else "untested",
        )
    ]
    config = target.transport.options.get("config_file")
    if isinstance(config, str):
        requirements.append(
            DoctorRequirement(
                "filesystem", config, "read", "configure OpenSSH", "local", "satisfied"
            )
        )
    socket = os.environ.get("SSH_AUTH_SOCK")
    if socket:
        requirements.append(
            DoctorRequirement(
                "unix_socket",
                socket,
                "connect",
                "use SSH-agent authentication",
                "local",
                "satisfied" if connected else "untested",
            )
        )
    requirements.append(
        DoctorRequirement(
            "filesystem",
            str(target.workspace),
            "write",
            "stage remote Runs",
            "target",
            "untested",
        )
    )
    return requirements


def _local_target_access_checks(
    target: Target,
    storage: PreparationStorageConfig,
    write_probe: bool,
) -> tuple[list[DoctorCheck], list[DoctorRequirement]]:
    workspace = Path(target.workspace)
    cache = Path(
        storage.cache_root
        if storage.cache_root is not None
        else PurePath(target.workspace) / "cache"
    )
    checks: list[DoctorCheck] = []
    requirements: list[DoctorRequirement] = []
    for name, path, purpose in (
        (
            "local_target_workspace",
            workspace,
            "access the target workspace from this client",
        ),
        (
            "local_target_preparation_cache",
            cache,
            "reuse target preparation artifacts from this client",
        ),
    ):
        check = _directory_check(path, name, write_probe)
        checks.append(check)
        requirements.append(_path_requirement(path, "write", purpose, check))
    for index, raw_path in enumerate(storage.image_search_paths):
        path = Path(raw_path)
        check = _read_path_check(path, f"local_target_image_search_path_{index}")
        checks.append(check)
        requirements.append(
            _path_requirement(
                path,
                "read",
                "reuse target-visible images from this client",
                check,
            )
        )
    return checks, requirements


def _transport(target: Target) -> SSHTransport:
    config = target.transport.options.get("config_file")
    return SSHTransport(
        str(target.transport.options["host"]),
        executable=str(target.transport.options.get("executable", "ssh")),
        config_file=None if config is None else PurePath(str(config)),
    )


def _staging_roundtrip(target: Target) -> DoctorCheck:
    if target.staging.kind == "shared":
        return _shared_staging_roundtrip(target)
    transport = _transport(target)
    token = uuid.uuid4().hex
    root = PurePath(target.workspace) / f".rundra-doctor-{token}"
    remote_file = root / "token"
    if transport.run(Command(("mkdir", "-m", "700", "--", str(root)))).exit_code != 0:
        return DoctorCheck(
            "staging_roundtrip", "fail", "remote workspace is not writable"
        )
    try:
        with tempfile.TemporaryDirectory(prefix="rundra-doctor-") as temporary:
            local = Path(temporary) / "token"
            retrieved = Path(temporary) / "retrieved"
            local.write_text(token, encoding="ascii")
            ssh = [str(target.transport.options.get("executable", "ssh"))]
            config = target.transport.options.get("config_file")
            if config is not None:
                ssh.extend(("-F", str(config)))
            common = ("rsync", "-a", "--protect-args", "-e", shlex.join(ssh), "--")
            host = str(target.transport.options["host"])
            upload = subprocess.run(
                (*common, str(local), f"{host}:{remote_file}"),
                check=False,
                capture_output=True,
                timeout=30,
                shell=False,
            )
            download = subprocess.run(
                (*common, f"{host}:{remote_file}", str(retrieved)),
                check=False,
                capture_output=True,
                timeout=30,
                shell=False,
            )
            if (
                upload.returncode != 0
                or download.returncode != 0
                or retrieved.read_text(encoding="ascii") != token
            ):
                raise OSError("round trip failed")
    except (OSError, subprocess.TimeoutExpired):
        return DoctorCheck("staging_roundtrip", "fail", "staging round trip failed")
    finally:
        script = 'rm -f -- "$1"; rmdir -- "$2"'
        transport.run(
            Command(("sh", "-c", script, "rundr-doctor", str(remote_file), str(root)))
        )
    return DoctorCheck("staging_roundtrip", "pass", "staging round trip succeeded")


def _shared_staging_roundtrip(target: Target) -> DoctorCheck:
    transport = _transport(target)
    token = uuid.uuid4().hex
    root = Path(target.workspace) / f".rundra-doctor-{token}"
    local_file = root / "token"
    try:
        root.mkdir(mode=0o700)
        local_file.write_text(token, encoding="ascii")
        result = transport.run(Command(("cat", "--", str(local_file))))
        if result.exit_code != 0 or result.stdout != token:
            raise OSError("shared readback failed")
    except OSError:
        return DoctorCheck(
            "staging_roundtrip",
            "fail",
            "shared staging is not visible from both client and target",
        )
    finally:
        local_file.unlink(missing_ok=True)
        try:
            root.rmdir()
        except OSError:
            pass
    return DoctorCheck(
        "staging_roundtrip",
        "pass",
        "shared client-to-target staging round trip succeeded",
    )


def _remote_workspace_requirement(
    target: Target, check: DoctorCheck
) -> DoctorRequirement:
    return DoctorRequirement(
        "filesystem",
        str(target.workspace),
        "write",
        "stage remote Runs",
        "target",
        "satisfied" if check.status == "pass" else "unsatisfied",
    )


def _scheduler_inventory(
    target: Target,
) -> tuple[tuple[SchedulerPartition, ...], tuple[DoctorCheck, ...]]:
    transport = (
        _transport(target) if target.transport.kind != "local" else LocalTransport()
    )
    scheduler = scheduler_for_target(target, transport)
    if not isinstance(scheduler, SchedulerInventoryProvider):
        return (), (
            DoctorCheck(
                "scheduler_inventory",
                "fail",
                "configured scheduler does not support partition inventory",
            ),
        )
    try:
        inventory = scheduler.inventory()
    except Exception:
        return (), (
            DoctorCheck(
                "scheduler_inventory", "fail", "scheduler inventory query failed"
            ),
        )
    checks = [
        DoctorCheck(
            "scheduler_inventory",
            "pass",
            f"discovered {len(inventory)} scheduler partition(s) without submission",
        )
    ]
    if target.partition_policy is not None:
        by_name = {item.name: item for item in inventory}
        for route in target.partition_policy.routes:
            discovered = by_name.get(route.partition)
            if discovered is None:
                checks.append(
                    DoctorCheck(
                        f"partition_route_{route.name}",
                        "fail",
                        f"configured partition {route.partition} was not discovered",
                    )
                )
            elif (
                discovered.max_walltime_seconds is not None
                and route.max_walltime.total_seconds() > discovered.max_walltime_seconds
            ):
                checks.append(
                    DoctorCheck(
                        f"partition_route_{route.name}",
                        "fail",
                        f"configured route {route.name} exceeds scheduler time limit",
                    )
                )
            else:
                status = (
                    "pass"
                    if discovered.availability.lower() in {"up", "yes"}
                    else "warning"
                )
                checks.append(
                    DoctorCheck(
                        f"partition_route_{route.name}",
                        status,
                        f"configured route {route.name} matches {route.partition}",
                    )
                )
    return inventory, tuple(checks)


def _scheduler_probe_resources(
    target: Target, *, experiment_source: Path | None, probe_gpu: bool = False
) -> ResourceRequest:
    native = {}
    gpus = int(probe_gpu)
    if experiment_source is not None:
        experiment = load_experiment(experiment_source)
        if probe_gpu and experiment.resources.gpus_per_task < 1:
            raise ValueError("GPU probe experiment does not request GPUs")
        routed, _ = route_scheduler_resources(experiment.resources, target)
        native = {
            "slurm": {
                key: value
                for key, value in routed.native.get("slurm", {}).items()
                if key in {"partition", "account", "qos", "constraint"}
            }
        }
        gpus = min(1, routed.gpus_per_task)
    resources, _ = route_scheduler_resources(
        ResourceRequest(
            cpus_per_task=1,
            gpus_per_task=gpus,
            memory_bytes=256 * 1024 * 1024,
            walltime=timedelta(seconds=60),
            native=native,
        ),
        target,
    )
    return resources


def _scheduler_probe(
    target: Target,
    timeout: int,
    resources: ResourceRequest,
    *,
    image: Path | None = None,
    probe_gpu: bool = False,
) -> tuple[DoctorCheck, ContainerProbeObservation | None]:
    if probe_gpu and (resources.nodes != 1 or resources.gpus_per_task != 1):
        raise ValueError("GPU probe requires a bounded allocation with one GPU")
    remote = target.transport.kind != "local"
    transport: LocalTransport | SSHTransport = (
        _transport(target) if remote else LocalTransport()
    )
    token = uuid.uuid4().hex
    root = (
        PurePath(target.workspace) / f".rundra-doctor-scheduler-{token}"
        if remote
        else PurePath(tempfile.mkdtemp(prefix="rundra-doctor-scheduler-"))
    )
    marker = root / "marker"
    hostname = root / "hostname"
    stage_path = root / "stage"
    host_hardware = root / "host-hardware"
    container_hardware = root / "container-hardware"
    extended = image is not None or probe_gpu
    partition = resources.native.get("slurm", {}).get("partition")
    probe = ContainerProbeObservation(
        partition if isinstance(partition, str) else None,
        None,
        "not_started",
        gpu_container_requested=probe_gpu and image is not None,
    )
    log_names: tuple[str, ...] = ()
    scheduler: Scheduler | None = None
    reference: SchedulerReference | None = None

    def read_evidence() -> ContainerProbeObservation:
        observed = _read_container_probe(transport, hostname, stage_path, probe)
        if not probe_gpu:
            return observed
        try:
            return replace(
                observed,
                gpu_host=read_hardware_snapshot(transport, host_hardware),
                gpu_container=(
                    read_hardware_snapshot(transport, container_hardware)
                    if image is not None
                    else None
                ),
            )
        except HardwareReadError:
            return observed

    try:
        if (
            remote
            and transport.run(
                Command(("mkdir", "-m", "700", "--", str(root)))
            ).exit_code
        ):
            raise RuntimeError("workspace unavailable")
        scheduler = scheduler_for_target(target, transport, log_directory=root)
        script = 'printf "%s" "$1" > "$2"; hostname > "$3"'
        command_arguments: tuple[str, ...] = (token, str(marker), str(hostname))
        scratch_environment = ""
        if target.execution_storage is not None:
            script = """\
set -eu
token=$1
marker=$2
hostname_path=$3
environment_name=$4
eval "scratch_base=\\${$environment_name-}"
case "$scratch_base" in
  /*) ;;
  *) exit 71 ;;
esac
[ "$scratch_base" != / ]
[ -d "$scratch_base" ]
[ -w "$scratch_base" ]
[ ! -L "$scratch_base" ]
scratch_directory=$scratch_base/rundra-doctor-$token
cleanup() {
  rm -f -- "$scratch_directory/marker"
  rmdir -- "$scratch_directory" 2>/dev/null || true
}
trap cleanup EXIT HUP INT TERM
mkdir -m 700 -- "$scratch_directory"
printf "%s" "$token" > "$scratch_directory/marker"
temporary_marker=$marker.tmp-$token
cp -- "$scratch_directory/marker" "$temporary_marker"
mv -f -- "$temporary_marker" "$marker"
hostname > "$hostname_path"
"""
            scratch_environment = (
                target.execution_storage.gpu_environment
                if resources.gpus_per_task
                else target.execution_storage.cpu_environment
            )
            command_arguments = (*command_arguments, scratch_environment)
        executable = "apptainer"
        if probe_gpu:
            script += (
                SNAPSHOT_FUNCTION
                + '\nprintf "%s\\n" gpu_host > "$5"\n'
                + 'rundra_hardware_snapshot "$9" 1\n'
            )
        if image is not None:
            configured_executable = target.container.options.get(
                "executable", "apptainer"
            )
            if not isinstance(configured_executable, str):
                raise ValueError("invalid container executable")
            executable = configured_executable
            script = (
                "set -eu\n"
                'hostname > "$3"\n'
                'printf "%s\\n" scratch > "$5"\n'
                + script
                + """
printf '%s\\n' account > "$5"
getent passwd "$(id -u)" >/dev/null
printf '%s\\n' image > "$5"
[ -f "$7" ] && [ -r "$7" ]
printf '%s\\n' container > "$5"
if [ "$8" = gpu ]; then
  "$6" exec --cleanenv --nv "$7" /bin/true >/dev/null 2>&1
else
  "$6" exec --cleanenv "$7" /bin/true >/dev/null 2>&1
fi
"""
            )
        if probe_gpu and image is not None:
            script += (
                'printf "%s\\n" gpu_container > "$5"\n'
                'rundra_hardware_snapshot "${10}" 1 "$6" exec --cleanenv --nv "$7"\n'
            )
        if extended:
            script += 'printf "%s\\n" complete > "$5"\n'
            # Keep positional arguments stable without passing empty argv
            # entries. The script only reads optional values when enabled.
            command_arguments = (
                token,
                str(marker),
                str(hostname),
                scratch_environment or "-",
                str(stage_path),
                executable,
                "-" if image is None else str(image),
                "gpu" if resources.gpus_per_task else "cpu",
                str(host_hardware),
                str(container_hardware),
            )
        unit = SchedulerUnit(
            TaskId("task_000000"),
            Command(("sh", "-c", script, "rundr-doctor", *command_arguments)),
            resources,
        )
        reference = scheduler.submit(SchedulerGroup((unit,))).reference
        if extended and re.fullmatch(r"[0-9]+", reference.native_id):
            log_names = tuple(
                str(root / f"{reference.native_id}.{suffix}")
                for suffix in ("stdout", "stderr")
            )
        deadline = time.monotonic() + timeout
        observation = scheduler.query((reference,))[0]
        while observation.state not in _TERMINAL and time.monotonic() < deadline:
            time.sleep(1)
            observation = scheduler.query((reference,))[0]
        if observation.state not in _TERMINAL:
            scheduler.cancel((reference,))
            reference = None
            if extended:
                probe = read_evidence()
            return (
                DoctorCheck(
                    "scheduler_probe",
                    "warning",
                    "scheduler accepted the probe but it did not finish before timeout",
                ),
                probe if extended else None,
            )
        reference = None
        if extended:
            probe = read_evidence()
        result = transport.run(Command(("cat", "--", str(marker))))
        if (
            observation.state != ExecutionState.SUCCEEDED
            or result.stdout != token
            or (extended and probe.stage != "complete")
        ):
            raise RuntimeError("marker unavailable")
        if probe_gpu and (
            probe.gpu_host is None
            or not probe.gpu_host.gpus
            or probe.matching_container_devices is False
        ):
            return (
                DoctorCheck(
                    "scheduler_probe",
                    "fail",
                    "GPU probe could not confirm NVIDIA device visibility"
                    if probe.gpu_host is None or not probe.gpu_host.gpus
                    else "container GPU probe did not see the matching host device",
                ),
                probe,
            )
        message = "scheduler submission and compute-side workspace access succeeded"
        if target.execution_storage is not None:
            message += (
                "; allocation-local scratch write, copy-back, and cleanup succeeded "
                f"via {scratch_environment}"
            )
        if image is not None:
            message += (
                f"; existing container executed on {probe.node or 'an unreported node'}"
            )
        if probe_gpu:
            message += "; NVIDIA GPU hardware was observed inside the allocation"
        return DoctorCheck(
            "scheduler_probe", "pass", message
        ), probe if extended else None
    except Exception:
        message = (
            f"GPU scheduler probe failed at {probe.stage} on {probe.node or 'an unreported node'}"
            if probe_gpu
            else "scheduler submission probe failed"
            if image is None
            else f"container scheduler probe failed at {probe.stage} on {probe.node or 'an unreported node'}"
        )
        return DoctorCheck(
            "scheduler_probe", "fail", message
        ), probe if extended else None
    finally:
        if reference is not None and scheduler is not None:
            try:
                scheduler.cancel((reference,))
            except Exception:
                pass
        try:
            transport.run(
                Command(
                    (
                        "sh",
                        "-c",
                        'root=$1; shift; rm -f -- "$@"; rmdir -- "$root"',
                        "rundr-doctor",
                        str(root),
                        str(marker),
                        str(hostname),
                        str(stage_path),
                        str(host_hardware),
                        str(container_hardware),
                        *log_names,
                    )
                )
            )
        except Exception:
            pass


def _read_container_probe(
    transport: LocalTransport | SSHTransport,
    hostname: PurePath,
    stage_path: PurePath,
    probe: ContainerProbeObservation,
) -> ContainerProbeObservation:
    result = transport.run(
        Command(
            (
                "sh",
                "-c",
                'for f in "$@"; do if [ -f "$f" ]; then head -c 128 -- "$f"; else printf "\\n"; fi; done',
                "rundr-doctor-probe",
                str(hostname),
                str(stage_path),
            )
        )
    )
    rows = result.stdout.splitlines()
    if result.exit_code != 0 or len(rows) != 2:
        return probe
    node, stage = rows
    return replace(
        probe,
        node=node if re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", node) else None,
        stage=stage
        if stage
        in {
            "scratch",
            "account",
            "image",
            "container",
            "gpu_host",
            "gpu_container",
            "complete",
        }
        else probe.stage,
    )


def _path_requirement(
    path: Path, access: str, purpose: str, check: DoctorCheck
) -> DoctorRequirement:
    status = (
        "satisfied"
        if check.status == "pass"
        else "unsatisfied"
        if check.status == "fail"
        else "untested"
    )
    return DoctorRequirement(
        "filesystem", str(path.expanduser().resolve()), access, purpose, "local", status
    )


def _actions(
    checks: list[DoctorCheck], connected: bool, scheduler_probed: bool
) -> tuple[DoctorAction, ...]:
    actions = [
        DoctorAction(f"FIX_{check.name.upper()}", check.message)
        for check in checks
        if check.status == "fail" and check.name != "run_store_durability"
    ]
    if not connected and any(check.name == "remote_access" for check in checks):
        actions.append(DoctorAction("RUN_CONNECT_PROBE", "rerun with --connect"))
    if connected and not scheduler_probed:
        actions.append(
            DoctorAction("OPTIONAL_SCHEDULER_PROBE", "use --scheduler-probe if wanted")
        )
    if any(
        check.name == "agent_guide" and check.status == "warning" for check in checks
    ):
        actions.append(
            DoctorAction(
                "INSTALL_AGENT_GUIDE",
                "run rundr agent-guide --write AGENTS.md, then rerun doctor",
            )
        )
    return tuple(actions)


def _codex_config(requirements: list[DoctorRequirement]) -> str:
    files: dict[str, str] = {}
    hosts: set[str] = set()
    sockets: set[str] = set()
    for item in requirements:
        if item.location != "local":
            continue
        if item.kind == "filesystem":
            current = files.get(item.value)
            files[item.value] = (
                "write" if item.access == "write" or current == "write" else "read"
            )
        elif item.kind == "network":
            hosts.add(item.value.rsplit("@", 1)[-1].split(":", 1)[0])
        elif item.kind == "unix_socket":
            sockets.add(item.value)
    lines = [
        "[permissions.rundra]",
        'description = "Run and retrieve Rundra experiments"',
        'extends = ":workspace"',
        "",
        "[permissions.rundra.filesystem]",
    ]
    lines.extend(
        f"{json.dumps(path)} = {json.dumps(access)}"
        for path, access in sorted(files.items())
    )
    if hosts or sockets:
        lines.extend(
            ("", "[permissions.rundra.network]", "enabled = true", 'mode = "limited"')
        )
    if hosts:
        lines.extend(
            ("allow_local_binding = true", "", "[permissions.rundra.network.domains]")
        )
        lines.extend(f'{json.dumps(host)} = "allow"' for host in sorted(hosts))
    if sockets:
        lines.extend(("", "[permissions.rundra.network.unix_sockets]"))
        lines.extend(f'{json.dumps(path)} = "allow"' for path in sorted(sockets))
    return "\n".join(lines) + "\n"
