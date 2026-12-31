from __future__ import annotations

import fcntl
import fnmatch
import hashlib
import json
import os
import platform
import shlex
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path, PurePath
from typing import BinaryIO

from rundra.domain.models import Command, ContainerSpec, ExperimentSpec, Target
from rundra.domain.preparation import (
    DefinitionBuildPolicy,
    PreparationImage,
    PreparationImageDefinition,
    PreparationOutput,
    PreparationPlan,
    PreparationRecord,
    PreparedOutput,
    build_cache_key,
    definition_image_recipe_key,
    source_recipe_identity,
)
from rundra.domain.storage import SlurmScratchPolicy
from rundra.orchestration.image_selection import prebuilt_candidates
from rundra.ports import StagedWorkspace, Transport
from rundra.sync import with_default_sync_excludes


class PreparationError(RuntimeError):
    """An actionable local preparation failure."""


def select_remote_preparation_location(
    plan: PreparationPlan,
    policy: DefinitionBuildPolicy | None,
) -> str:
    """Resolve local versus scheduled preparation without overriding target policy."""
    if plan.requested_location != "auto":
        return plan.requested_location
    if type(plan.recipe.image) is PreparationImage and plan.recipe.image.sha256 is None:
        return "local"
    if (
        type(plan.recipe.image) is PreparationImageDefinition
        and policy is not None
        and "local" in policy.allowed_locations
    ):
        return "local"
    return "target"


@dataclass(frozen=True, slots=True)
class PreparedApplication:
    """Effective immutable inputs produced by preparation."""

    source_root: Path
    experiment: ExperimentSpec
    record: PreparationRecord


@dataclass(frozen=True, slots=True)
class PreparedSource:
    """One immutable source snapshot ready for local or remote staging."""

    root: Path
    digest: str
    action: str
    identity: str


@dataclass(frozen=True, slots=True)
class ResolvedImage:
    """One verified immutable image and its measured identity."""

    path: Path
    sha256: str
    uri: str
    action: str
    logs: tuple[PurePath, ...] = ()


@dataclass(frozen=True, slots=True)
class RemotePreparationSpec:
    """Resolved inputs for one scheduled target preparation job."""

    plan: PreparationPlan
    source_digest: str
    source_action: str
    source_identity: str
    platform_fingerprint: str
    build_key: str | None
    apptainer_executable: str = "apptainer"
    index_key: str | None = None
    target_cache_root: PurePath | None = None
    image_search_paths: tuple[PurePath, ...] = ()
    definition_build: DefinitionBuildPolicy | None = None
    image_recipe_key: str | None = None
    build_key_prefix: str | None = None
    build_key_suffix: str | None = None


@dataclass(frozen=True, slots=True)
class RemotePreparationResult:
    outputs: tuple[PreparedOutput, ...]
    image_action: str
    build_action: str
    image_sha256: str | None = None
    image_path: PurePath | None = None
    build_key: str | None = None


@dataclass(frozen=True, slots=True)
class RemotePreparationCacheHit:
    source_root: PurePath
    experiment_image: PurePath
    record: PreparationRecord


@dataclass(frozen=True, slots=True)
class OfflinePreparationProbe:
    """Cache-only readiness of immutable local preparation inputs."""

    source_ready: bool
    image_ready: bool | None
    source_message: str
    image_message: str


def probe_local_offline_preparation(
    plan: PreparationPlan,
    experiment: ExperimentSpec,
    target: Target,
    *,
    source_root: Path,
    project_root: Path | None = None,
    cache_root: Path,
    image_search_paths: tuple[PurePath, ...] = (),
    definition_build: DefinitionBuildPolicy | None = None,
) -> OfflinePreparationProbe:
    """Resolve immutable inputs with acquisition and image builds prohibited."""
    if not plan.offline:
        raise ValueError("offline preparation probe requires an offline plan")
    try:
        snapshot, source_digest, _ = _resolve_source(
            plan,
            source_root=source_root,
            cache_root=cache_root,
            excludes=experiment.sync_excludes,
        )
    except PreparationError as error:
        return OfflinePreparationProbe(False, False, str(error), "source unavailable")
    source_message = f"pinned source is available as sha256:{source_digest}"
    try:
        image = _resolve_image(
            plan,
            snapshot=snapshot,
            source_digest=source_digest,
            project_root=project_root or source_root,
            cache_root=cache_root,
            target=target,
            apptainer_executable=str(
                target.container.options.get("executable", "apptainer")
            ),
            image_search_paths=tuple(Path(path) for path in image_search_paths),
            definition_build=definition_build,
        )
    except PreparationError as error:
        return OfflinePreparationProbe(True, False, source_message, str(error))
    unpinned = (
        type(plan.recipe.image) is PreparationImage and plan.recipe.image.sha256 is None
    )
    return OfflinePreparationProbe(
        True,
        None if unpinned else True,
        source_message,
        (
            "WARNING: prebuilt image is unpinned; Rundra will trust the existing "
            f"file and record its measured sha256:{image.sha256}"
            if unpinned
            else f"verified image is available as sha256:{image.sha256}"
        ),
    )


def probe_remote_offline_preparation(
    plan: PreparationPlan,
    target: Target,
    transport: Transport,
    *,
    cache_root: PurePath | None = None,
    image_search_paths: tuple[PurePath, ...] = (),
) -> OfflinePreparationProbe:
    """Check immutable target cache inputs without acquisition or mutation."""
    if not plan.offline:
        raise ValueError("offline preparation probe requires an offline plan")
    root = target.workspace / "cache" if cache_root is None else cache_root
    source = plan.recipe.source
    if plan.source_mode == "git":
        repository = root / "git" / source_recipe_identity(source)
        revision = getattr(source, "revision", "")
        source_result = transport.run(
            Command(
                (
                    "git",
                    "--git-dir",
                    str(repository),
                    "cat-file",
                    "-e",
                    f"{revision}^{{commit}}",
                )
            )
        )
        if source_result.exit_code != 0:
            return OfflinePreparationProbe(
                False,
                False,
                "Pinned Git source is absent from the target offline cache",
                "source unavailable",
            )
        source_message = f"pinned Git commit {revision} is available on target"
    else:
        source_message = "working-tree source is available from the client snapshot"
    image = plan.recipe.image
    if type(image) is PreparationImageDefinition:
        return OfflinePreparationProbe(
            True,
            None,
            source_message,
            "Definition image target-cache readiness cannot be verified without "
            "an exact recipe identity",
        )
    assert type(image) is PreparationImage
    expected_digest = image.sha256
    if expected_digest is None:
        candidates = prebuilt_candidates(
            image, cache_root=None, project_root=None, search_paths=image_search_paths
        )
        unpinned_observations: list[str] = []
        for candidate in candidates:
            result = transport.run(
                _remote_image_digest_command(candidate, cache_entry=False)
            )
            fields = result.stdout.split(maxsplit=1)
            observed = fields[0] if fields and _is_sha256(fields[0]) else None
            if result.exit_code == 0 and observed is not None:
                return OfflinePreparationProbe(
                    True,
                    None,
                    source_message,
                    "WARNING: prebuilt image is unpinned; Rundra will trust "
                    f"{candidate} and record its measured sha256:{observed}",
                )
            unpinned_observations.append(f"{candidate} (exit {result.exit_code})")
        checked = ", ".join(unpinned_observations) or "no configured image search paths"
        return OfflinePreparationProbe(
            True,
            False,
            source_message,
            "Unpinned prebuilt image requires an existing target candidate; "
            f"checked: {checked}",
        )
    candidates = prebuilt_candidates(
        image, cache_root=root, project_root=None, search_paths=image_search_paths
    )
    observations: list[str] = []
    for candidate in candidates:
        result = transport.run(
            _remote_image_digest_command(
                candidate, cache_entry=candidate == candidates[0]
            )
        )
        fields = result.stdout.split(maxsplit=1)
        observed_digest = (
            fields[0]
            if fields
            and len(fields[0]) == 64
            and all(character in "0123456789abcdef" for character in fields[0])
            else None
        )
        if result.exit_code == 0 and observed_digest == expected_digest:
            return OfflinePreparationProbe(
                True,
                True,
                source_message,
                f"verified target image is available as sha256:{expected_digest}",
            )
        observed = (
            f"sha256:{observed_digest}"
            if observed_digest is not None
            else "no valid digest"
        )
        observations.append(
            f"{candidate} (exit {result.exit_code}, observed {observed})"
        )
    return OfflinePreparationProbe(
        True,
        False,
        source_message,
        f"Verified image sha256:{expected_digest} is unavailable on the target; "
        f"checked: {', '.join(observations)}",
    )


def prepare_source_snapshot(
    plan: PreparationPlan,
    *,
    source_root: Path,
    excludes: tuple[str, ...],
    cache_root: Path | None = None,
) -> PreparedSource:
    """Acquire and cache only source, without resolving an image or building."""
    root = (
        Path("~/.cache/rundra").expanduser().resolve()
        if cache_root is None
        else cache_root.expanduser().resolve()
    )
    root.mkdir(parents=True, exist_ok=True)
    snapshot, digest, action = _resolve_source(
        plan,
        source_root=source_root.expanduser().resolve(),
        cache_root=root,
        excludes=excludes,
    )
    identity = (
        source_recipe_identity(plan.recipe.source)
        if plan.source_mode == "git"
        else f"working-tree:{digest}"
    )
    return PreparedSource(snapshot, digest, action, identity)


def remote_platform_fingerprint(transport: Transport) -> str:
    """Read a target platform identity without running application compilation."""
    if not isinstance(transport, Transport):
        raise TypeError("remote_platform_fingerprint requires a Transport")
    result = transport.run(Command(("uname", "-srm")))
    if result.exit_code != 0 or not result.stdout.strip():
        raise PreparationError("Could not fingerprint target preparation platform")
    return hashlib.sha256(result.stdout.strip().encode("utf-8")).hexdigest()


def remote_builder_version(
    transport: Transport, apptainer_executable: str = "apptainer"
) -> str:
    """Read the target Apptainer version without performing a build."""
    result = transport.run(Command((apptainer_executable, "--version")))
    value = result.stdout.strip() or result.stderr.strip()
    if result.exit_code != 0 or not value:
        raise PreparationError("Could not determine target Apptainer builder version")
    return value


def remote_preparation_index_key(
    plan: PreparationPlan, target: Target, platform_fingerprint: str
) -> str:
    image = _prebuilt_image(plan)
    if image.sha256 is None:
        raise PreparationError("Remote preparation index requires a measured image")
    build = plan.recipe.build
    if build is None:
        raise PreparationError("Remote preparation index requires a build recipe")
    identity_digest = hashlib.sha256(
        json.dumps(
            {
                "source": source_recipe_identity(plan.recipe.source),
                "version": 1,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    scope = target.name if build.cache_scope == "target" else platform_fingerprint
    return build_cache_key(
        source_digest=identity_digest,
        image_digest=image.sha256,
        build=build,
        builder_scope=scope,
        platform_fingerprint=platform_fingerprint,
    )


def probe_remote_preparation_cache(
    plan: PreparationPlan,
    experiment: ExperimentSpec,
    target: Target,
    transport: Transport,
    *,
    cache_root: PurePath | None = None,
) -> RemotePreparationCacheHit | None:
    """Validate one exact pinned-source target cache entry without local source."""
    if plan.source_mode != "git" or plan.rebuild or plan.recipe.build is None:
        return None
    image_recipe = _prebuilt_image(plan)
    if image_recipe.sha256 is None:
        return None
    fingerprint = remote_platform_fingerprint(transport)
    root = target.workspace / "cache" if cache_root is None else cache_root
    index_key = remote_preparation_index_key(plan, target, fingerprint)
    index = root / "indexes" / f"{index_key}.tsv"
    result = transport.run(Command(("cat", "--", str(index))))
    if result.exit_code != 0:
        return None
    fields: dict[str, str] = {}
    outputs: list[PreparedOutput] = []
    for line in result.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 2 and parts[0] not in fields:
            fields[parts[0]] = parts[1]
        elif len(parts) == 4 and parts[0] == "output" and parts[2] in {"0", "1"}:
            outputs.append(
                PreparedOutput(
                    path=PurePath(parts[3]),
                    sha256=parts[1],
                    executable=parts[2] == "1",
                )
            )
        else:
            raise PreparationError("Target preparation index is invalid")
    if set(fields) != {"version", "source_digest", "platform", "build_key"}:
        raise PreparationError("Target preparation index is incomplete")
    if fields["version"] != "1" or fields["platform"] != fingerprint:
        raise PreparationError("Target preparation index identity mismatch")
    source_digest = fields["source_digest"]
    build_key = fields["build_key"]
    if not _is_sha256(source_digest) or not _is_sha256(build_key):
        raise PreparationError("Target preparation index digest is invalid")
    build = plan.recipe.build
    scope = target.name if build.cache_scope == "target" else fingerprint
    expected_key = build_cache_key(
        source_digest=source_digest,
        image_digest=image_recipe.sha256,
        build=build,
        builder_scope=scope,
        platform_fingerprint=fingerprint,
    )
    if build_key != expected_key:
        raise PreparationError("Target preparation index build key mismatch")
    entry = root / "builds" / build_key
    prepared_source = entry / "source"
    image = root / "images" / f"{image_recipe.sha256}.sif"
    for command, message in (
        (Command(("test", "-f", str(entry / ".complete"))), "build cache incomplete"),
        (Command(("test", "-d", str(prepared_source))), "prepared source missing"),
        (
            Command(("test", "!", "-L", str(prepared_source))),
            "prepared source is a symlink",
        ),
    ):
        if transport.run(command).exit_code != 0:
            raise PreparationError(f"Target {message}")
    indexed_outputs = {output.path: output for output in outputs}
    declared_outputs = {output.path: output for output in build.outputs}
    if set(indexed_outputs) != set(declared_outputs):
        raise PreparationError("Target preparation index outputs do not match recipe")
    for path, declared in declared_outputs.items():
        indexed = indexed_outputs[path]
        if indexed.executable != declared.executable:
            raise PreparationError(
                "Target preparation output mode does not match recipe"
            )
        cached_output = prepared_source / path
        digest_result = transport.run(Command(("sha256sum", "--", str(cached_output))))
        digest_fields = digest_result.stdout.split(maxsplit=1)
        if (
            digest_result.exit_code != 0
            or not digest_fields
            or digest_fields[0] != indexed.sha256
        ):
            raise PreparationError(f"Target prepared output digest mismatch: {path}")
        if (
            declared.executable
            and transport.run(Command(("test", "-x", str(cached_output)))).exit_code
            != 0
        ):
            raise PreparationError(f"Target prepared output is not executable: {path}")
    image_result = transport.run(_remote_image_digest_command(image, cache_entry=True))
    image_fields = image_result.stdout.split(maxsplit=1)
    if (
        image_result.exit_code != 0
        or not image_fields
        or image_fields[0] != image_recipe.sha256
    ):
        raise PreparationError("Target cached image digest mismatch")
    if experiment.container is None:
        raise PreparationError("Prepared execution requires a container")
    record = PreparationRecord(
        source_identity=source_recipe_identity(plan.recipe.source),
        source_digest=source_digest,
        source_action="reuse_target_source_cache",
        image_uri=image_recipe.uri,
        image_sha256=image_recipe.sha256,
        image_path=image,
        image_action="reuse_image_cache",
        resolution_location="target",
        build_cache_key=build_key,
        builder_location="target",
        build_action="reuse_build_cache",
        build_outputs=tuple(outputs),
    )
    return RemotePreparationCacheHit(prepared_source, image, record)


def _is_sha256(value: str) -> bool:
    return len(value) == 64 and all(
        character in "0123456789abcdef" for character in value
    )


def _prebuilt_image(plan: PreparationPlan) -> PreparationImage:
    image = plan.recipe.image
    if type(image) is not PreparationImage:
        raise PreparationError("Remote preparation requires a prebuilt image")
    return image


def inspect_prebuilt_selection(
    image: PreparationImage,
    *,
    cache_root: PurePath,
    project_root: PurePath | None,
    search_paths: tuple[PurePath, ...],
    transport: Transport | None,
) -> tuple[str, str]:
    """Read the selected host's existing files. Never stage, build or pull."""
    candidates = prebuilt_candidates(
        image,
        cache_root=cache_root,
        project_root=project_root,
        search_paths=search_paths,
    )
    host = (
        "client"
        if transport is None
        else "target login host (compute visibility unverified)"
    )
    observations: list[str] = []
    for index, candidate in enumerate(candidates):
        cache_entry = image.sha256 is not None and index == 0
        try:
            if transport is None:
                path = Path(candidate)
                if path.is_symlink() or not path.is_file():
                    continue
                digest = (
                    image.sha256
                    if cache_entry
                    and image.sha256
                    and _trusted_image_receipt(path, image.sha256)
                    else _file_digest(path)
                )
            else:
                result = transport.run(
                    _remote_image_digest_command(candidate, cache_entry=cache_entry)
                )
                if result.exit_code == 1:
                    continue
                fields = result.stdout.split(maxsplit=1)
                if result.exit_code or not fields or not _is_sha256(fields[0]):
                    return (
                        "fail",
                        f"Could not verify {candidate} on {host}; registry need is unknown",
                    )
                digest = fields[0]
        except (OSError, RuntimeError, ValueError):
            return (
                "fail",
                f"Could not read {candidate} on {host}; registry need is unknown",
            )
        if image.sha256 is None:
            return (
                "warning",
                f"Trust existing unpinned {candidate} on {host}; measured sha256:{digest}; no pull",
            )
        if digest == image.sha256:
            return (
                "pass",
                f"Verified {candidate} on {host} against sha256:{digest}; no pull if still visible at execution",
            )
        mismatch = (
            f"{candidate}: expected sha256:{image.sha256}, observed sha256:{digest}"
        )
        if cache_entry:
            return "fail", f"Image cache mismatch on {host}: {mismatch}"
        observations.append(mismatch)
    checked = (
        "; ".join(observations)
        or ", ".join(str(path) for path in candidates)
        or "(none configured)"
    )
    if observations:
        return "fail", f"Image digest mismatch on {host}: {checked}"
    if image.sha256 is None:
        return (
            "fail",
            f"No existing unpinned image on {host}; cannot pull. Checked: {checked}",
        )
    return (
        "warning",
        f"No matching SIF on {host}; a pinned registry pull may be required. Checked: {checked}",
    )


def resolve_remote_unpinned_prebuilt(
    plan: PreparationPlan,
    transport: Transport,
    *,
    image_search_paths: tuple[PurePath, ...],
) -> PreparationPlan:
    """Measure one existing target candidate before deriving cache identities."""
    image = plan.recipe.image
    if type(image) is not PreparationImage:
        return plan
    if image.sha256 is not None:
        return plan
    observations: list[str] = []
    for candidate in prebuilt_candidates(
        image, cache_root=None, project_root=None, search_paths=image_search_paths
    ):
        result = transport.run(
            _remote_image_digest_command(candidate, cache_entry=False)
        )
        fields = result.stdout.split(maxsplit=1)
        observed = fields[0] if fields and _is_sha256(fields[0]) else None
        if result.exit_code == 0 and observed is not None:
            measured = replace(image, sha256=observed)
            return replace(
                plan,
                recipe=replace(plan.recipe, image=measured),
                possible_actions=tuple(
                    dict.fromkeys(
                        (*plan.possible_actions, "trust_unpinned_existing_image")
                    )
                ),
            )
        observations.append(f"{candidate} (exit {result.exit_code})")
    checked = ", ".join(observations) or "no configured image search paths"
    raise PreparationError(
        "Unpinned prebuilt image requires an existing target candidate; "
        f"checked: {checked}. Rundra will not pull an unpinned registry image"
    )


def _strict_image_verification() -> bool:
    return os.environ.get("RUNDRA_VERIFY_IMAGES") == "always"


def _receipt_shell() -> str:
    """Match the local v2 identity without rounding the change timestamp."""
    return (
        "strict_image_check="
        + ("true" if _strict_image_verification() else "false")
        + r"""
image_identity() {
  # uutils stat converts %Z through a float, even at nine decimal places.
  case "$(LC_ALL=C stat --version 2>/dev/null)" in
    "stat (GNU coreutils) "*)
      LC_ALL=C stat -c '%d:%i:%s:%.9Z' -- "$image"
      return
      ;;
  esac
  # An empty identity disables receipt reuse and publication, not hashing.
  command -v python3 >/dev/null 2>&1 || return 0
  python3 -I -S -c '
import os, sys
info = os.stat(sys.argv[1])
seconds, nanos = divmod(info.st_ctime_ns, 1000000000)
print("%d:%d:%d:%d.%09d" % (info.st_dev, info.st_ino, info.st_size, seconds, nanos))
' "$image"
}
read_image_receipt() {
  [ "$strict_image_check" = false ] || return 1
  [ -f "$image" ] && [ ! -L "$image" ] && [ ! -w "$image" ] || return 1
  [ -f "$receipt" ] && [ ! -L "$receipt" ] && [ ! -w "$receipt" ] || return 1
  IFS="$(printf '\t')" read -r version receipt_digest identity extra < "$receipt" || return 1
  [ "$version" = 2 ] && [ -n "$receipt_digest" ] && [ -z "$extra" ] || return 1
  current=$(image_identity) || return 1
  case "$current" in *.?????????) ;; *) return 1 ;; esac
  [ "$current" = "$identity" ]
}
write_image_receipt() {
  identity=$(image_identity) || return 1
  [ -n "$identity" ] || return 0
  receipt_tmp=$(mktemp "$receipt.XXXXXX") || return 1
  printf '2\t%s\t%s\n' "$1" "$identity" > "$receipt_tmp"
  chmod a-w -- "$receipt_tmp"
  mv -f -- "$receipt_tmp" "$receipt"
}
"""
    )


def _remote_image_digest_command(
    image: PurePath, *, cache_entry: bool = True
) -> Command:
    """Read a trusted cache receipt or measure a remote image once."""
    if not cache_entry:
        return Command(
            (
                "sh",
                "-c",
                'image=$1; test -f "$image" && test ! -L "$image" || exit 1; sha256sum -- "$image"',
                "rundra-image-candidate",
                str(image),
            )
        )
    return Command(
        (
            "sh",
            "-c",
            _receipt_shell()
            + r"""
image=$1
receipt=$image.receipt
test -f "$image" && test ! -L "$image" || exit 1
if read_image_receipt; then
  printf '%s  %s\n' "$receipt_digest" "$image"
else
  sha256sum -- "$image"
fi
""",
            "rundra-image-digest",
            str(image),
        )
    )


def create_remote_preparation_spec(
    plan: PreparationPlan,
    source: PreparedSource,
    target: Target,
    platform_fingerprint: str,
    *,
    cache_root: PurePath | None = None,
    image_search_paths: tuple[PurePath, ...] = (),
    definition_build: DefinitionBuildPolicy | None = None,
    builder_version: str | None = None,
) -> RemotePreparationSpec:
    """Create deterministic target preparation identities before submission."""
    build = plan.recipe.build
    image = plan.recipe.image
    image_recipe_key = None
    if type(image) is PreparationImageDefinition:
        if (
            definition_build is None
            or "target" not in definition_build.allowed_locations
        ):
            raise PreparationError(
                "Target policy does not allow target definition builds"
            )
        _validate_definition_resources(image, definition_build)
        if builder_version is None:
            raise PreparationError("Target definition build requires a builder version")
        image_recipe_key = definition_image_recipe_key(
            source_digest=(
                source.digest
                if image.context is None
                else _definition_context_digest(source.root, image)
            ),
            image=image,
            target_name=target.name,
            mode=definition_build.mode,
            platform_fingerprint=platform_fingerprint,
            builder_version=builder_version,
        )
    elif type(image) is not PreparationImage:
        raise PreparationError("Unsupported remote image recipe")
    elif image.sha256 is None:
        raise PreparationError(
            "Target preparation requires an existing unpinned image to be measured first"
        )
    key = None
    build_key_prefix = None
    build_key_suffix = None
    if build is not None:
        scope = target.name if build.cache_scope == "target" else platform_fingerprint
        if type(image) is PreparationImage:
            assert image.sha256 is not None
            key = build_cache_key(
                source_digest=source.digest,
                image_digest=image.sha256,
                build=build,
                builder_scope=scope,
                platform_fingerprint=platform_fingerprint,
            )
        else:
            marker = "RUNDRA_IMAGE_DIGEST"
            canonical = json.dumps(
                {
                    "build": {
                        "argv": list(build.argv),
                        "cache_scope": build.cache_scope,
                        "outputs": [
                            {"executable": item.executable, "path": str(item.path)}
                            for item in build.outputs
                        ],
                    },
                    "builder_scope": scope,
                    "image_digest": marker,
                    "platform_fingerprint": platform_fingerprint,
                    "source_digest": source.digest,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            build_key_prefix, build_key_suffix = canonical.split(marker)
    return RemotePreparationSpec(
        plan=plan,
        source_digest=source.digest,
        source_action=source.action,
        source_identity=source.identity,
        platform_fingerprint=platform_fingerprint,
        build_key=key,
        apptainer_executable=str(
            target.container.options.get("executable", "apptainer")
        ),
        index_key=(
            None
            if build is None or type(image) is PreparationImageDefinition
            else remote_preparation_index_key(plan, target, platform_fingerprint)
        ),
        target_cache_root=(
            PurePath(str(target.workspace)) / "cache"
            if cache_root is None
            else cache_root
        ),
        image_search_paths=image_search_paths,
        definition_build=definition_build,
        image_recipe_key=image_recipe_key,
        build_key_prefix=build_key_prefix,
        build_key_suffix=build_key_suffix,
    )


def remote_preparation_record(
    spec: RemotePreparationSpec,
    target: Target,
) -> PreparationRecord:
    """Create pre-submission target preparation provenance."""
    recipe = spec.plan.recipe.image
    if type(recipe) is PreparationImageDefinition:
        assert spec.image_recipe_key is not None
        image = (
            (spec.target_cache_root or PurePath(str(target.workspace)) / "cache")
            / "image-definitions"
            / f"{spec.image_recipe_key}.sif"
        )
        return PreparationRecord(
            source_identity=spec.source_identity,
            source_digest=spec.source_digest,
            source_action=spec.source_action,
            image_uri=f"definition:{recipe.path}",
            image_sha256=None,
            image_path=image,
            image_action="build_definition_on_target",
            resolution_location="target",
            image_recipe_key=spec.image_recipe_key,
            builder_location="target",
        )
    if type(recipe) is not PreparationImage:
        raise PreparationError("Unsupported remote image recipe")
    if recipe.sha256 is None:
        raise PreparationError("Remote preparation record requires a measured image")
    image = (
        (spec.target_cache_root or PurePath(str(target.workspace)) / "cache")
        / "images"
        / (f"{recipe.sha256}.sif")
    )
    return PreparationRecord(
        source_identity=spec.source_identity,
        source_digest=spec.source_digest,
        source_action=spec.source_action,
        image_uri=recipe.uri,
        image_sha256=recipe.sha256,
        image_path=image,
        image_action=(
            "resolve_unpinned_in_preparation_job"
            if "trust_unpinned_existing_image" in spec.plan.possible_actions
            else "resolve_in_preparation_job"
        ),
        resolution_location="target",
        build_cache_key=spec.build_key,
        builder_location="target",
    )


def build_remote_preparation_command(
    spec: RemotePreparationSpec,
    workspace: StagedWorkspace,
    *,
    scratch_policy: SlurmScratchPolicy | None = None,
) -> Command:
    """Render one bounded target job that verifies, builds, and publishes caches."""
    plan = spec.plan
    recipe = plan.recipe
    if type(recipe.image) is PreparationImageDefinition:
        return _scratch_preparation_command(
            _build_remote_definition_command(spec, workspace),
            workspace,
            scratch_policy,
        )
    image_recipe = _prebuilt_image(plan)
    if image_recipe.sha256 is None:
        raise PreparationError("Remote preparation requires a measured image digest")
    target_cache = spec.target_cache_root or workspace.root.parent.parent / "cache"
    image = target_cache / "images" / f"{image_recipe.sha256}.sif"
    image_receipt = PurePath(f"{image}.receipt")
    image_lock = target_cache / "locks" / f"image-{image_recipe.sha256}.lock"
    runtime = shlex.quote(spec.apptainer_executable)
    lines = [
        "set -eu",
        "umask 077",
        f"cache={shlex.quote(str(target_cache))}",
        f"image={shlex.quote(str(image))}",
        f"image_receipt={shlex.quote(str(image_receipt))}",
        f"expected_image_digest={shlex.quote(image_recipe.sha256)}",
        f"image_lock={shlex.quote(str(image_lock))}",
        "image_action=reuse_image_cache",
        "build_action=not_requested",
        'mkdir -p -- "$cache/images" "$cache/builds" "$cache/indexes" "$cache/locks"',
        _receipt_shell(),
        "receipt=$image_receipt",
        'image_receipt_valid() { read_image_receipt && [ "$receipt_digest" = "$expected_image_digest" ]; }',
        'publish_image_receipt() { write_image_receipt "$expected_image_digest"; }',
        "attempt=0",
        'while ! mkdir -- "$image_lock" 2>/dev/null; do',
        "  attempt=$((attempt + 1))",
        "  [ \"$attempt\" -lt 900 ] || { printf '%s\\n' 'image cache lock timeout' >&2; exit 75; }",
        "  sleep 1",
        "done",
        "trap 'rmdir -- \"$image_lock\" 2>/dev/null || :' EXIT HUP INT TERM",
        'if [ -f "$image" ]; then',
        "  [ ! -L \"$image\" ] || { printf '%s\\n' 'cached image is a symlink' >&2; exit 65; }",
        "  if ! image_receipt_valid; then",
        "    actual=$(sha256sum -- \"$image\" | cut -d' ' -f1)",
        '    [ "$actual" = "$expected_image_digest" ] || { printf \'cached image digest mismatch: expected sha256:%s, observed sha256:%s at %s\\n\' "$expected_image_digest" "$actual" "$image" >&2; exit 65; }',
        '    chmod a-w -- "$image"',
        "    publish_image_receipt",
        "  fi",
        "else",
    ]
    for candidate in prebuilt_candidates(
        image_recipe,
        cache_root=None,
        project_root=None,
        search_paths=spec.image_search_paths,
    ):
        lines.extend(
            (
                f"  candidate={shlex.quote(str(candidate))}",
                '  if [ ! -f "$image" ] && [ -f "$candidate" ] && [ ! -L "$candidate" ]; then',
                "    actual=$(sha256sum -- \"$candidate\" | cut -d' ' -f1)",
                f'    if [ "$actual" = {shlex.quote(image_recipe.sha256)} ]; then',
                '      image_tmp=$(mktemp "$cache/images/.candidate.XXXXXX")',
                '      cp -- "$candidate" "$image_tmp"',
                "      copied=$(sha256sum -- \"$image_tmp\" | cut -d' ' -f1)",
                '      if [ "$copied" != "$expected_image_digest" ]; then rm -f -- "$image_tmp"; printf "candidate changed during copy: expected sha256:%s, observed sha256:%s\\n" "$expected_image_digest" "$copied" >&2; exit 65; fi',
                '      chmod a-w -- "$image_tmp"',
                '      mv -- "$image_tmp" "$image"',
                "      publish_image_receipt",
                (
                    "      image_action=trust_unpinned_existing_image"
                    if "trust_unpinned_existing_image" in plan.possible_actions
                    else "      image_action=cache_verified_candidate"
                ),
                "    else",
                "      candidate_mismatch=true",
                f'      printf \'candidate image digest mismatch: expected sha256:%s, observed sha256:%s at %s\\n\' {shlex.quote(image_recipe.sha256)} "$actual" "$candidate" >&2',
                "    fi",
                "  fi",
            )
        )
    lines.append('  if [ ! -f "$image" ]; then')
    lines.append('  if [ "${candidate_mismatch:-false}" = true ]; then exit 65; fi')
    if plan.offline or "trust_unpinned_existing_image" in plan.possible_actions:
        unavailable = (
            "unpinned image candidate changed or became unavailable"
            if "trust_unpinned_existing_image" in plan.possible_actions
            else "verified image unavailable in offline mode"
        )
        lines.append(f"  printf '%s\\n' {shlex.quote(unavailable)} >&2; exit 69")
    else:
        lines.extend(
            (
                '  image_tmp_dir=$(mktemp -d "$cache/images/.pull.XXXXXX")',
                '  image_tmp="$image_tmp_dir/image.sif"',
                '  trap \'rm -rf -- "$image_tmp_dir"; rmdir -- "$image_lock" 2>/dev/null || :\' EXIT HUP INT TERM',
                f'  {runtime} pull --disable-cache "$image_tmp" {shlex.quote(image_recipe.uri)}',
                "  actual=$(sha256sum -- \"$image_tmp\" | cut -d' ' -f1)",
                f'  [ "$actual" = {shlex.quote(image_recipe.sha256)} ] || {{ printf \'pulled image digest mismatch: expected sha256:%s, observed sha256:%s from %s\\n\' {shlex.quote(image_recipe.sha256)} "$actual" {shlex.quote(image_recipe.uri)} >&2; exit 65; }}',
                '  chmod a-w -- "$image_tmp"',
                '  mv -- "$image_tmp" "$image"',
                "  publish_image_receipt",
                '  rmdir -- "$image_tmp_dir"',
                "  image_action=pull_image",
            )
        )
    lines.extend(("  fi", "fi", 'rmdir -- "$image_lock"', "trap - EXIT HUP INT TERM"))
    build = recipe.build
    if build is not None:
        assert spec.build_key is not None
        entry = target_cache / "builds" / spec.build_key
        lock = target_cache / "locks" / f"build-{spec.build_key}.lock"
        lines.extend(
            (
                f"entry={shlex.quote(str(entry))}",
                f"build_lock={shlex.quote(str(lock))}",
                "attempt=0",
                'while ! mkdir -- "$build_lock" 2>/dev/null; do',
                "  attempt=$((attempt + 1))",
                "  [ \"$attempt\" -lt 900 ] || { printf '%s\\n' 'build cache lock timeout' >&2; exit 75; }",
                "  sleep 1",
                "done",
                "trap 'rmdir -- \"$build_lock\" 2>/dev/null || :' EXIT HUP INT TERM",
                f'if [ ! -f "$entry/.complete" ] || {"true" if plan.rebuild else "false"}; then',
                "  build_action=build_and_publish",
                '  work=$(mktemp -d "$cache/builds/.work.XXXXXX")',
                '  publish=$(mktemp -d "$cache/builds/.publish.XXXXXX")',
                '  trap \'rm -rf -- "$work" "$publish"; rmdir -- "$build_lock" 2>/dev/null || :\' EXIT HUP INT TERM',
                f'  cp -a -- {shlex.quote(str(workspace.source))}/. "$work"/',
                '  chmod -R u+w -- "$work"',
                '  mkdir -m 700 -- "$work/.rundra-tmp"',
                "  export APPTAINERENV_TMPDIR=/workspace/.rundra-tmp APPTAINERENV_TMP=/workspace/.rundra-tmp APPTAINERENV_TEMP=/workspace/.rundra-tmp",
                "  export SINGULARITYENV_TMPDIR=/workspace/.rundra-tmp SINGULARITYENV_TMP=/workspace/.rundra-tmp SINGULARITYENV_TEMP=/workspace/.rundra-tmp",
                "  "
                + shlex.join(
                    _container_exec_argv(
                        spec.apptainer_executable,
                        "$work:/workspace:rw",
                        "/workspace",
                        "$image",
                        build.argv,
                    )
                )
                .replace("'$work:/workspace:rw'", '"$work:/workspace:rw"')
                .replace("'$image'", '"$image"'),
            )
        )
        for output in build.outputs:
            rendered = shlex.quote(str(output.path))
            lines.append(f'  output="$work"/{rendered}')
            lines.append(
                "  [ -f \"$output\" ] || { printf '%s\\n' 'declared output missing' >&2; exit 66; }"
            )
            if output.executable:
                lines.append(
                    "  [ -x \"$output\" ] || { printf '%s\\n' 'declared output not executable' >&2; exit 66; }"
                )
        lines.extend(
            (
                '  mkdir -p -- "$publish/source"',
                '  cp -a -- "$work"/. "$publish"/source/',
                '  : > "$publish/.complete"',
                '  chmod -R a-w -- "$publish"',
                '  chmod a-w -- "$publish/.complete"',
                '  rm -rf -- "$entry"',
                '  mv -- "$publish" "$entry"',
                '  rm -rf -- "$work"',
                "else",
                "  build_action=reuse_build_cache",
                "fi",
                f"run_source_tmp={shlex.quote(str(workspace.root / '.prepared-source'))}",
                'if [ -e "$run_source_tmp" ]; then chmod -R u+w -- "$run_source_tmp"; fi',
                'rm -rf -- "$run_source_tmp"',
                'cp -a -- "$entry/source" "$run_source_tmp"',
                'chmod -R a-w -- "$run_source_tmp"',
                f"chmod -R u+w -- {shlex.quote(str(workspace.source))}",
                f"rm -rf -- {shlex.quote(str(workspace.source))}",
                f'mv -- "$run_source_tmp" {shlex.quote(str(workspace.source))}',
                'rmdir -- "$build_lock"',
                "trap - EXIT HUP INT TERM",
            )
        )
        lines.extend(
            (
                f"manifest_tmp={shlex.quote(str(workspace.metadata / '.preparation-outputs.tmp'))}",
                f"manifest={shlex.quote(str(workspace.metadata / 'preparation-outputs.tsv'))}",
                'rm -f -- "$manifest_tmp"',
            )
        )
        for output in build.outputs:
            rendered = shlex.quote(str(output.path))
            executable = "1" if output.executable else "0"
            lines.extend(
                (
                    f"output={shlex.quote(str(workspace.source))}/{rendered}",
                    "digest=$(sha256sum -- \"$output\" | cut -d' ' -f1)",
                    f'printf \'%s\\t%s\\t%s\\n\' "$digest" {executable} {rendered} >> "$manifest_tmp"',
                )
            )
        lines.extend(
            (
                'chmod a-w -- "$manifest_tmp"',
                'mv -- "$manifest_tmp" "$manifest"',
            )
        )
        if plan.source_mode == "git":
            assert spec.index_key is not None
            lines.extend(
                (
                    f"index={shlex.quote(str(target_cache / 'indexes' / f'{spec.index_key}.tsv'))}",
                    'index_tmp=$(mktemp "$cache/indexes/.index.XXXXXX")',
                    f"printf 'version\\t1\\nsource_digest\\t%s\\nplatform\\t%s\\nbuild_key\\t%s\\n' {shlex.quote(spec.source_digest)} {shlex.quote(spec.platform_fingerprint)} {shlex.quote(spec.build_key)} > \"$index_tmp\"",
                )
            )
            for output in build.outputs:
                rendered = shlex.quote(str(output.path))
                executable = "1" if output.executable else "0"
                lines.extend(
                    (
                        f"output={shlex.quote(str(workspace.source))}/{rendered}",
                        "digest=$(sha256sum -- \"$output\" | cut -d' ' -f1)",
                        f'printf \'output\\t%s\\t{executable}\\t%s\\n\' "$digest" {rendered} >> "$index_tmp"',
                    )
                )
            lines.extend(
                (
                    'chmod a-w -- "$index_tmp"',
                    'mv -f -- "$index_tmp" "$index"',
                )
            )
    lines.extend(
        (
            f"actions_tmp={shlex.quote(str(workspace.metadata / '.preparation-actions.tmp'))}",
            f"actions={shlex.quote(str(workspace.metadata / 'preparation-actions.tsv'))}",
            'printf \'image_action\\t%s\\nbuild_action\\t%s\\n\' "$image_action" "$build_action" > "$actions_tmp"',
            'chmod a-w -- "$actions_tmp"',
            'mv -- "$actions_tmp" "$actions"',
        )
    )
    return _scratch_preparation_command(
        Command(("/bin/sh", "-c", "\n".join(lines))),
        workspace,
        scratch_policy,
    )


def _scratch_preparation_command(
    command: Command,
    workspace: StagedWorkspace,
    policy: SlurmScratchPolicy | None,
) -> Command:
    if policy is None:
        return command
    shared = str(workspace.root)
    if any(character.isspace() for character in shared):
        raise PreparationError(
            "Slurm scratch workspace paths cannot contain whitespace"
        )
    script = command.argv[2].replace(shared, "$rundra_run_root")
    script = script.replace(
        'mktemp -d "$cache/images/.pull.XXXXXX"',
        'mktemp -d "$rundra_scratch/pull.XXXXXX"',
    )
    script = script.replace(
        'mktemp -d "$cache/builds/.work.XXXXXX"',
        'mktemp -d "$rundra_scratch/build.XXXXXX"',
    )
    script = script.replace(
        'mktemp -d "$index_root/.build.XXXXXX"',
        'mktemp -d "$rundra_scratch/definition.XXXXXX"',
    )
    wrapper = """\
set -eu
umask 077
rundra_base=${SLURM_TMPDIR:?SLURM_TMPDIR is required by target policy}
case "$rundra_base" in /*) ;; *) printf '%s\n' 'scratch path is not absolute' >&2; exit 72 ;; esac
[ "$rundra_base" != / ] && [ -d "$rundra_base" ] && [ ! -L "$rundra_base" ] && [ -w "$rundra_base" ] || { printf '%s\n' 'scratch path is unsafe or not writable' >&2; exit 72; }
rundra_scratch="$rundra_base/rundra-preparation-${SLURM_JOB_ID:?missing SLURM_JOB_ID}"
case "$rundra_scratch" in "$rundra_base"/rundra-preparation-*) ;; *) exit 72 ;; esac
rm -rf -- "$rundra_scratch"
mkdir -m 700 -- "$rundra_scratch"
rundra_tmp="$rundra_scratch/tmp"
mkdir -m 700 -- "$rundra_tmp"
export TMPDIR="$rundra_tmp" TMP="$rundra_tmp" TEMP="$rundra_tmp"
trap 'chmod -R u+w -- "$rundra_scratch" 2>/dev/null || :; rm -rf -- "$rundra_scratch"' EXIT HUP INT TERM
cp -a -- "$2"/. "$rundra_scratch"/
rundra_run_root="$rundra_scratch"
export rundra_run_root rundra_scratch
set +e
/bin/sh -c "$1"
rundra_status=$?
set -e
if [ "$rundra_status" -eq 0 ]; then
  rundra_source_tmp="$2/.scratch-source-${SLURM_JOB_ID}"
  rm -rf -- "$rundra_source_tmp"
  cp -a -- "$rundra_run_root/source" "$rundra_source_tmp"
  chmod -R u+w -- "$2/source"
  rm -rf -- "$2/source"
  mv -- "$rundra_source_tmp" "$2/source"
  for rundra_metadata_name in preparation-actions.tsv preparation-image.tsv preparation-build.txt preparation-outputs.tsv; do
    rundra_metadata="$rundra_run_root/metadata/$rundra_metadata_name"
    [ ! -e "$rundra_metadata" ] || { [ -f "$rundra_metadata" ] && [ ! -L "$rundra_metadata" ]; } || { printf '%s\n' 'unsafe preparation metadata' >&2; exit 72; }
    if [ -f "$rundra_metadata" ]; then
      rundra_metadata_tmp="$2/metadata/.$rundra_metadata_name.scratch-${SLURM_JOB_ID}"
      rm -f -- "$rundra_metadata_tmp"
      cp -- "$rundra_metadata" "$rundra_metadata_tmp"
      chmod a-w -- "$rundra_metadata_tmp"
      mv -- "$rundra_metadata_tmp" "$2/metadata/$rundra_metadata_name"
    fi
  done
fi
exit "$rundra_status"
"""
    return Command(
        ("/bin/sh", "-c", wrapper, "rundra-scratch-preparation", script, shared)
    )


def _build_remote_definition_command(
    spec: RemotePreparationSpec,
    workspace: StagedWorkspace,
) -> Command:
    recipe = spec.plan.recipe.image
    policy = spec.definition_build
    if type(recipe) is not PreparationImageDefinition or policy is None:
        raise PreparationError("Remote definition preparation is incomplete")
    assert spec.image_recipe_key is not None
    cache = spec.target_cache_root or workspace.root.parent.parent / "cache"
    index_root = cache / "image-definitions"
    index = index_root / f"{spec.image_recipe_key}.sha256"
    stable_image = index_root / f"{spec.image_recipe_key}.sif"
    stable_receipt = PurePath(f"{stable_image}.receipt")
    lock = cache / "locks" / f"definition-{spec.image_recipe_key}.lock"
    definition = workspace.source / recipe.path
    lines = [
        "set -eu",
        "umask 077",
        f"cache={shlex.quote(str(cache))}",
        f"index_root={shlex.quote(str(index_root))}",
        f"index={shlex.quote(str(index))}",
        f"image={shlex.quote(str(stable_image))}",
        f"image_receipt={shlex.quote(str(stable_receipt))}",
        f"lock={shlex.quote(str(lock))}",
        f"definition={shlex.quote(str(definition))}",
        'mkdir -p -- "$cache/images" "$index_root" "$cache/locks"',
        "test -f \"$definition\" && test ! -L \"$definition\" || { printf '%s\\n' 'definition missing or symlinked' >&2; exit 66; }",
        "attempt=0",
        'while ! mkdir -- "$lock" 2>/dev/null; do',
        "  attempt=$((attempt + 1))",
        "  [ \"$attempt\" -lt 900 ] || { printf '%s\\n' 'definition cache lock timeout' >&2; exit 75; }",
        "  sleep 1",
        "done",
        "trap 'rmdir -- \"$lock\" 2>/dev/null || :' EXIT HUP INT TERM",
        "image_action=reuse_definition_image_cache",
        "build_action=not_requested",
        f'if [ -f "$index" ] && [ -f "$image" ] && [ {"false" if spec.plan.rebuild_image else "true"} = true ]; then',
        '  digest=$(cat -- "$index")',
        _receipt_shell(),
        "  receipt=$image_receipt",
        '  [ ! -L "$image" ] || exit 65',
        '  if ! read_image_receipt || [ "$receipt_digest" != "$digest" ]; then',
        "    actual=$(sha256sum -- \"$image\" | cut -d' ' -f1)",
        "    [ \"$actual\" = \"$digest\" ] || { printf '%s\\n' 'definition image cache mismatch' >&2; exit 65; }",
        '    chmod a-w -- "$image"',
        '    write_image_receipt "$digest"',
        "  fi",
        "else",
    ]
    if spec.plan.offline:
        lines.append(
            "  printf '%s\\n' 'definition image unavailable in offline mode' >&2; exit 69"
        )
    else:
        build_args = [spec.apptainer_executable, "build", "--disable-cache"]
        if policy.mode == "fakeroot":
            build_args.append("--fakeroot")
        else:
            build_args.append("--ignore-subuid")
        lines.extend(
            (
                '  work=$(mktemp -d "$index_root/.build.XXXXXX")',
                '  built="$work/image.sif"',
                "  "
                + shlex.join((*build_args, "$built", "$definition"))
                .replace("'$built'", '"$built"')
                .replace("'$definition'", '"$definition"'),
                "  digest=$(sha256sum -- \"$built\" | cut -d' ' -f1)",
                '  content="$cache/images/$digest.sif"',
                '  if [ ! -f "$content" ]; then chmod a-w -- "$built"; mv -- "$built" "$content"; else rm -f -- "$built"; fi',
                '  image_tmp="$work/stable.sif"',
                '  cp -- "$content" "$image_tmp"',
                "  copied=$(sha256sum -- \"$image_tmp\" | cut -d' ' -f1)",
                '  [ "$copied" = "$digest" ] || exit 65',
                '  chmod a-w -- "$image_tmp"',
                '  mv -f -- "$image_tmp" "$image"',
                _receipt_shell(),
                "  receipt=$image_receipt",
                '  write_image_receipt "$digest"',
                '  index_tmp="$work/index"',
                '  printf \'%s\\n\' "$digest" > "$index_tmp"',
                '  chmod a-w -- "$index_tmp"',
                '  mv -f -- "$index_tmp" "$index"',
                '  rmdir -- "$work"',
                "  image_action=build_definition_image",
            )
        )
    lines.extend(
        (
            "  actual=$(sha256sum -- \"$image\" | cut -d' ' -f1)",
            "  [ \"$actual\" = \"$digest\" ] || { printf '%s\\n' 'published image digest mismatch' >&2; exit 65; }",
            "fi",
            'rmdir -- "$lock"',
            "trap - EXIT HUP INT TERM",
        )
    )
    if spec.plan.recipe.build is not None:
        lines.extend(_remote_definition_application_lines(spec, workspace))
    lines.extend(
        (
            f"actions_tmp={shlex.quote(str(workspace.metadata / '.preparation-actions.tmp'))}",
            f"actions={shlex.quote(str(workspace.metadata / 'preparation-actions.tsv'))}",
            'printf \'image_action\\t%s\\nbuild_action\\t%s\\n\' "$image_action" "$build_action" > "$actions_tmp"',
            'chmod a-w -- "$actions_tmp"',
            'mv -- "$actions_tmp" "$actions"',
            f"image_manifest_tmp={shlex.quote(str(workspace.metadata / '.preparation-image.tmp'))}",
            f"image_manifest={shlex.quote(str(workspace.metadata / 'preparation-image.tsv'))}",
            'printf \'%s\\t%s\\n\' "$digest" "$image" > "$image_manifest_tmp"',
            'chmod a-w -- "$image_manifest_tmp"',
            'mv -- "$image_manifest_tmp" "$image_manifest"',
        )
    )
    return Command(("/bin/sh", "-c", "\n".join(lines)))


def _remote_definition_application_lines(
    spec: RemotePreparationSpec,
    workspace: StagedWorkspace,
) -> tuple[str, ...]:
    build = spec.plan.recipe.build
    if build is None or spec.build_key_prefix is None or spec.build_key_suffix is None:
        raise PreparationError("Remote definition application key is incomplete")
    lines = [
        f"build_prefix={shlex.quote(spec.build_key_prefix)}",
        f"build_suffix={shlex.quote(spec.build_key_suffix)}",
        'build_key=$(printf \'%s%s%s\' "$build_prefix" "$digest" "$build_suffix" | sha256sum | cut -d\' \' -f1)',
        'entry="$cache/builds/$build_key"',
        'build_lock="$cache/locks/build-$build_key.lock"',
        'mkdir -p -- "$cache/builds"',
        "attempt=0",
        'while ! mkdir -- "$build_lock" 2>/dev/null; do',
        "  attempt=$((attempt + 1))",
        "  [ \"$attempt\" -lt 900 ] || { printf '%s\\n' 'build cache lock timeout' >&2; exit 75; }",
        "  sleep 1",
        "done",
        "trap 'rmdir -- \"$build_lock\" 2>/dev/null || :' EXIT HUP INT TERM",
        f'if [ ! -f "$entry/.complete" ] || {"true" if spec.plan.rebuild else "false"}; then',
        "  build_action=build_and_publish",
        '  work=$(mktemp -d "$cache/builds/.work.XXXXXX")',
        '  publish=$(mktemp -d "$cache/builds/.publish.XXXXXX")',
        f'  cp -a -- {shlex.quote(str(workspace.source))}/. "$work"/',
        '  chmod -R u+w -- "$work"',
        "  "
        + shlex.join(
            _container_exec_argv(
                spec.apptainer_executable,
                "$work:/workspace:rw",
                "/workspace",
                "$image",
                build.argv,
            )
        )
        .replace("'$work:/workspace:rw'", '"$work:/workspace:rw"')
        .replace("'$image'", '"$image"'),
    ]
    for output in build.outputs:
        rendered = shlex.quote(str(output.path))
        lines.extend(
            (
                f'  output="$work"/{rendered}',
                "  [ -f \"$output\" ] || { printf '%s\\n' 'declared output missing' >&2; exit 66; }",
            )
        )
        if output.executable:
            lines.append(
                "  [ -x \"$output\" ] || { printf '%s\\n' 'declared output not executable' >&2; exit 66; }"
            )
    lines.extend(
        (
            '  mkdir -p -- "$publish/source"',
            '  cp -a -- "$work"/. "$publish/source"/',
            '  : > "$publish/.complete"',
            '  chmod -R a-w -- "$publish"',
            '  rm -rf -- "$entry"',
            '  mv -- "$publish" "$entry"',
            '  rm -rf -- "$work"',
            "else",
            "  build_action=reuse_build_cache",
            "fi",
            f"run_source_tmp={shlex.quote(str(workspace.root / '.prepared-source'))}",
            'rm -rf -- "$run_source_tmp"',
            'cp -a -- "$entry/source" "$run_source_tmp"',
            'chmod -R a-w -- "$run_source_tmp"',
            f"chmod -R u+w -- {shlex.quote(str(workspace.source))}",
            f"rm -rf -- {shlex.quote(str(workspace.source))}",
            f'mv -- "$run_source_tmp" {shlex.quote(str(workspace.source))}',
            'rmdir -- "$build_lock"',
            "trap - EXIT HUP INT TERM",
            f"manifest_tmp={shlex.quote(str(workspace.metadata / '.preparation-outputs.tmp'))}",
            f"manifest={shlex.quote(str(workspace.metadata / 'preparation-outputs.tsv'))}",
            'rm -f -- "$manifest_tmp"',
        )
    )
    for output in build.outputs:
        rendered = shlex.quote(str(output.path))
        executable = "1" if output.executable else "0"
        lines.extend(
            (
                f"output={shlex.quote(str(workspace.source))}/{rendered}",
                "output_digest=$(sha256sum -- \"$output\" | cut -d' ' -f1)",
                f'printf \'%s\\t%s\\t%s\\n\' "$output_digest" {executable} {rendered} >> "$manifest_tmp"',
            )
        )
    lines.extend(
        (
            'chmod a-w -- "$manifest_tmp"',
            'mv -- "$manifest_tmp" "$manifest"',
            f"build_manifest_tmp={shlex.quote(str(workspace.metadata / '.preparation-build.tmp'))}",
            f"build_manifest={shlex.quote(str(workspace.metadata / 'preparation-build.txt'))}",
            'printf \'%s\\n\' "$build_key" > "$build_manifest_tmp"',
            'chmod a-w -- "$build_manifest_tmp"',
            'mv -- "$build_manifest_tmp" "$build_manifest"',
        )
    )
    return tuple(lines)


def read_remote_preparation_result(
    transport: Transport,
    workspace: StagedWorkspace,
) -> RemotePreparationResult | None:
    """Read verified preparation outcomes produced by the target job."""
    action_result = transport.run(
        Command(("cat", "--", str(workspace.metadata / "preparation-actions.tsv")))
    )
    if action_result.exit_code != 0:
        return None
    actions: dict[str, str] = {}
    for line in action_result.stdout.splitlines():
        fields = line.split("\t")
        if len(fields) != 2 or fields[0] in actions or not fields[1]:
            raise PreparationError("Target preparation action manifest is invalid")
        actions[fields[0]] = fields[1]
    if set(actions) != {"image_action", "build_action"}:
        raise PreparationError("Target preparation action manifest is incomplete")
    outputs = read_remote_prepared_outputs(transport, workspace) or ()
    image_sha256 = None
    image_path = None
    image_result = transport.run(
        Command(("cat", "--", str(workspace.metadata / "preparation-image.tsv")))
    )
    if image_result.exit_code == 0:
        fields = image_result.stdout.strip().split("\t")
        if len(fields) == 2 and _is_sha256(fields[0]):
            image_sha256 = fields[0]
            image_path = PurePath(fields[1])
    build_key = None
    build_result = transport.run(
        Command(("cat", "--", str(workspace.metadata / "preparation-build.txt")))
    )
    if build_result.exit_code == 0 and _is_sha256(build_result.stdout.strip()):
        build_key = build_result.stdout.strip()
    return RemotePreparationResult(
        outputs,
        actions["image_action"],
        actions["build_action"],
        image_sha256,
        image_path,
        build_key,
    )


def read_remote_prepared_outputs(
    transport: Transport,
    workspace: StagedWorkspace,
) -> tuple[PreparedOutput, ...] | None:
    """Read a completed target preparation manifest without scheduler parsing."""
    result = transport.run(
        Command(("cat", "--", str(workspace.metadata / "preparation-outputs.tsv")))
    )
    if result.exit_code != 0:
        return None
    outputs: list[PreparedOutput] = []
    for index, line in enumerate(result.stdout.splitlines()):
        fields = line.split("\t")
        if len(fields) != 3 or fields[1] not in {"0", "1"}:
            raise PreparationError(
                f"Target preparation output manifest line {index + 1} is invalid"
            )
        outputs.append(
            PreparedOutput(
                path=PurePath(fields[2]),
                sha256=fields[0],
                executable=fields[1] == "1",
            )
        )
    return tuple(outputs)


def prepare_local(
    plan: PreparationPlan,
    experiment: ExperimentSpec,
    target: Target,
    *,
    project_root: Path,
    source_root: Path,
    cache_root: Path | None = None,
    image_search_paths: tuple[Path, ...] = (),
    definition_build: DefinitionBuildPolicy | None = None,
    apptainer_executable: str = "apptainer",
) -> PreparedApplication:
    """Resolve and build one project recipe in local immutable caches."""
    if type(plan) is not PreparationPlan:
        raise TypeError("prepare_local plan must be PreparationPlan")
    if type(experiment) is not ExperimentSpec or type(target) is not Target:
        raise TypeError("prepare_local requires experiment and target domain values")
    root = (
        Path("~/.cache/rundra").expanduser().resolve()
        if cache_root is None
        else cache_root.expanduser().resolve()
    )
    try:
        root.mkdir(parents=True, exist_ok=True)
    except OSError as error:
        raise PreparationError(
            f"Could not create preparation cache {root}: {error}"
        ) from error

    snapshot, source_digest, source_action = _resolve_source(
        plan,
        source_root=source_root.expanduser().resolve(),
        cache_root=root,
        excludes=experiment.sync_excludes,
    )
    image = _resolve_image(
        plan,
        snapshot=snapshot,
        source_digest=source_digest,
        project_root=project_root.expanduser().resolve(),
        cache_root=root,
        target=target,
        apptainer_executable=apptainer_executable,
        image_search_paths=image_search_paths,
        definition_build=definition_build,
    )
    prepared_source = snapshot
    key: str | None = None
    outputs: tuple[PreparedOutput, ...] = ()
    logs: tuple[PurePath, ...] = ()
    build_action: str | None = None
    if plan.recipe.build is not None:
        prepared_source, key, outputs, logs, build_action = _resolve_build(
            plan,
            snapshot=snapshot,
            source_digest=source_digest,
            image=image.path,
            image_digest=image.sha256,
            cache_root=root,
            target=target,
            apptainer_executable=apptainer_executable,
        )
    if experiment.container is None:
        raise PreparationError("Prepared execution requires a container")
    effective_experiment = ExperimentSpec(
        version=experiment.version,
        name=experiment.name,
        command=Command(
            experiment.command.argv,
            environment=experiment.command.environment,
            working_directory=experiment.command.working_directory,
        ),
        resources=experiment.resources,
        container=ContainerSpec(image=image.path, gpu=experiment.container.gpu),
        outputs=experiment.outputs,
        sync_excludes=experiment.sync_excludes,
        required_outputs=experiment.required_outputs,
    )
    record = PreparationRecord(
        source_identity=(
            source_recipe_identity(plan.recipe.source)
            if plan.source_mode == "git"
            else f"working-tree:{source_digest}"
        ),
        source_digest=source_digest,
        source_action=source_action,
        image_uri=image.uri,
        image_sha256=image.sha256,
        image_path=image.path,
        image_action=image.action,
        resolution_location="local",
        build_cache_key=key,
        builder_location="local" if key is not None else None,
        build_action=build_action,
        build_outputs=outputs,
        logs=(*image.logs, *logs),
    )
    return PreparedApplication(prepared_source, effective_experiment, record)


def _resolve_source(
    plan: PreparationPlan,
    *,
    source_root: Path,
    cache_root: Path,
    excludes: tuple[str, ...],
) -> tuple[Path, str, str]:
    sources = cache_root / "sources"
    sources.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="rundra-source-", dir=cache_root) as raw:
        temporary = Path(raw) / "snapshot"
        if plan.source_mode == "working_tree":
            _copy_snapshot(
                source_root,
                temporary,
                with_default_sync_excludes(excludes),
            )
            action = "snapshot_working_tree"
        else:
            _checkout_git(plan, temporary, cache_root)
            action = "checkout_git_cache"
        digest = _tree_digest(temporary)
        destination = sources / digest
        with _lock(cache_root / "locks" / f"source-{digest}.lock"):
            if destination.is_dir():
                return destination, digest, "reuse_source_cache"
            _publish_directory(temporary, destination)
        return destination, digest, action


def _checkout_git(plan: PreparationPlan, destination: Path, cache_root: Path) -> None:
    recipe = plan.recipe.source
    if not hasattr(recipe, "revision") or not hasattr(recipe, "url"):
        raise PreparationError("Working-tree source cannot be acquired through Git")
    repositories = cache_root / "git"
    repositories.mkdir(parents=True, exist_ok=True)
    repository = repositories / source_recipe_identity(recipe)
    with _lock(cache_root / "locks" / f"git-{repository.name}.lock"):
        if not repository.exists():
            if plan.offline:
                raise PreparationError(
                    "Pinned Git source is absent from the offline cache"
                )
            _run(("git", "init", "--bare", str(repository)), cwd=cache_root)
        if not _git_has_commit(repository, recipe.revision):
            if plan.offline:
                raise PreparationError(
                    "Pinned Git commit is absent from the offline cache"
                )
            _run(
                (
                    "git",
                    "--git-dir",
                    str(repository),
                    "fetch",
                    "--no-tags",
                    "--depth=1",
                    recipe.url,
                    recipe.revision,
                ),
                cwd=cache_root,
            )
        checkout = destination.parent / "checkout"
        _run(
            (
                "git",
                "--git-dir",
                str(repository),
                "worktree",
                "add",
                "--detach",
                str(checkout),
                recipe.revision,
            ),
            cwd=cache_root,
        )
        try:
            _copy_snapshot(checkout, destination, (".git",))
        finally:
            _run(
                (
                    "git",
                    "--git-dir",
                    str(repository),
                    "worktree",
                    "remove",
                    "--force",
                    str(checkout),
                ),
                cwd=cache_root,
            )


def _git_has_commit(repository: Path, revision: str) -> bool:
    completed = subprocess.run(
        (
            "git",
            "--git-dir",
            str(repository),
            "cat-file",
            "-e",
            f"{revision}^{{commit}}",
        ),
        check=False,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        shell=False,
    )
    return completed.returncode == 0


def _resolve_image(
    plan: PreparationPlan,
    *,
    snapshot: Path,
    source_digest: str,
    project_root: Path,
    cache_root: Path,
    target: Target,
    apptainer_executable: str,
    image_search_paths: tuple[Path, ...],
    definition_build: DefinitionBuildPolicy | None,
) -> ResolvedImage:
    recipe = plan.recipe.image
    if type(recipe) is PreparationImageDefinition:
        return _resolve_definition_image(
            plan,
            recipe=recipe,
            snapshot=snapshot,
            source_digest=source_digest,
            cache_root=cache_root,
            target=target,
            apptainer_executable=apptainer_executable,
            policy=definition_build,
        )
    if type(recipe) is not PreparationImage:
        raise PreparationError("Unsupported preparation image recipe")
    images = cache_root / "images"
    images.mkdir(parents=True, exist_ok=True)
    requested = str(recipe.name)
    candidates = prebuilt_candidates(
        recipe,
        cache_root=cache_root,
        project_root=project_root,
        search_paths=tuple(path.expanduser().resolve() for path in image_search_paths),
    )
    if recipe.sha256 is None:
        unpinned_candidates = candidates
        for candidate in unpinned_candidates:
            if candidate.is_symlink() or not candidate.is_file():
                continue
            measured = _file_digest(candidate)
            cached = images / f"{measured}.sif"
            with _lock(cache_root / "locks" / f"image-{measured}.lock"):
                if not cached.exists():
                    _publish_file(candidate, cached, measured)
                elif cached.is_symlink() or _file_digest(cached) != measured:
                    raise PreparationError(
                        "Image cache digest mismatch: "
                        f"expected sha256:{measured} at {cached}"
                    )
                _publish_image_receipt(cached, measured)
            return ResolvedImage(
                cached,
                measured,
                recipe.uri,
                "trust_unpinned_existing_image",
            )
        raise PreparationError(
            "Unpinned prebuilt image requires an existing file; checked: "
            + ", ".join(str(candidate) for candidate in unpinned_candidates)
            + ". Rundra will not pull an unpinned registry image"
        )
    cached = images / f"{recipe.sha256}.sif"
    mismatches: list[str] = []
    for candidate in candidates:
        if candidate.is_symlink() or not candidate.is_file():
            continue
        if candidate == cached and _trusted_image_receipt(candidate, recipe.sha256):
            actual = recipe.sha256
            candidate_verified = True
        else:
            actual = _file_digest(candidate)
            candidate_verified = actual == recipe.sha256
            if candidate_verified and candidate == cached:
                _publish_image_receipt(candidate, recipe.sha256)
        if candidate_verified:
            if candidate != cached:
                with _lock(cache_root / "locks" / f"image-{recipe.sha256}.lock"):
                    if not cached.exists():
                        _publish_file(candidate, cached, recipe.sha256)
                    elif cached.is_symlink() or _file_digest(cached) != recipe.sha256:
                        raise PreparationError(f"Image cache digest mismatch: {cached}")
                    _publish_image_receipt(cached, recipe.sha256)
            return ResolvedImage(
                cached,
                recipe.sha256,
                recipe.uri,
                "reuse_image_cache"
                if candidate == cached
                else "cache_verified_candidate",
            )
        mismatches.append(
            f"{candidate}: expected sha256:{recipe.sha256}, observed sha256:{actual}"
        )
        if candidate == cached:
            raise PreparationError("Image cache digest mismatch; " + mismatches[-1])
    if mismatches:
        raise PreparationError("Image digest mismatch; " + "; ".join(mismatches))
    if plan.offline:
        raise PreparationError(
            f"Verified image sha256:{recipe.sha256} is unavailable in offline mode"
        )
    with _lock(cache_root / "locks" / f"image-{recipe.sha256}.lock"):
        if cached.is_file():
            if cached.is_symlink() or _file_digest(cached) != recipe.sha256:
                raise PreparationError(f"Image cache entry has wrong digest: {cached}")
            _publish_image_receipt(cached, recipe.sha256)
            return ResolvedImage(cached, recipe.sha256, recipe.uri, "reuse_image_cache")
        with tempfile.TemporaryDirectory(prefix="rundra-image-", dir=cache_root) as raw:
            pulled = Path(raw) / requested
            _run(
                (
                    apptainer_executable,
                    "pull",
                    "--disable-cache",
                    str(pulled),
                    recipe.uri,
                ),
                cwd=Path(raw),
            )
            actual = _file_digest(pulled)
            if actual != recipe.sha256:
                raise PreparationError(
                    f"Pulled image digest mismatch: expected {recipe.sha256}, got {actual}"
                )
            _publish_file(pulled, cached, recipe.sha256)
            _publish_image_receipt(cached, recipe.sha256)
    return ResolvedImage(cached, recipe.sha256, recipe.uri, "pull_image")


def _resolve_definition_image(
    plan: PreparationPlan,
    *,
    recipe: PreparationImageDefinition,
    snapshot: Path,
    source_digest: str,
    cache_root: Path,
    target: Target,
    apptainer_executable: str,
    policy: DefinitionBuildPolicy | None,
) -> ResolvedImage:
    if policy is None:
        raise PreparationError(
            "Definition image builds require target preparation.definition_build policy"
        )
    if "local" not in policy.allowed_locations:
        raise PreparationError("Target policy does not allow local definition builds")
    _validate_definition_resources(recipe, policy)
    definition = snapshot / recipe.path
    if definition.is_symlink() or not definition.is_file():
        raise PreparationError(f"Definition file is missing: {recipe.path}")
    builder_version = _builder_version(apptainer_executable)
    fingerprint = _platform_fingerprint()
    key = definition_image_recipe_key(
        source_digest=(
            source_digest
            if recipe.context is None
            else _definition_context_digest(snapshot, recipe)
        ),
        image=recipe,
        target_name=target.name,
        mode=policy.mode,
        platform_fingerprint=fingerprint,
        builder_version=builder_version,
    )
    indexes = cache_root / "image-definitions"
    images = cache_root / "images"
    indexes.mkdir(parents=True, exist_ok=True)
    images.mkdir(parents=True, exist_ok=True)
    index = indexes / f"{key}.json"
    stdout_path = indexes / f"{key}.stdout"
    stderr_path = indexes / f"{key}.stderr"
    with _lock(cache_root / "locks" / f"definition-{key}.lock"):
        if index.is_file() and not plan.rebuild_image:
            try:
                document = json.loads(index.read_text(encoding="utf-8"))
                digest = document["sha256"]
            except (OSError, KeyError, TypeError, json.JSONDecodeError) as error:
                raise PreparationError(
                    f"Definition image cache index is invalid: {index}"
                ) from error
            cached = images / f"{digest}.sif"
            if (
                cached.is_file()
                and not cached.is_symlink()
                and (
                    _trusted_image_receipt(cached, digest)
                    or _measure_and_receipt_image(cached, digest)
                )
            ):
                return ResolvedImage(
                    cached,
                    digest,
                    f"definition:{recipe.path}",
                    "reuse_definition_image_cache",
                    (stdout_path, stderr_path),
                )
        if plan.offline:
            raise PreparationError(
                "Definition image is absent from the cache in offline mode"
            )
        with tempfile.TemporaryDirectory(
            prefix="rundra-definition-", dir=cache_root
        ) as raw:
            built = Path(raw) / str(recipe.name)
            argv = [apptainer_executable, "build", "--disable-cache"]
            if policy.mode == "fakeroot":
                argv.append("--fakeroot")
            else:
                argv.append("--ignore-subuid")
            argv.extend((str(built), str(definition)))
            completed = subprocess.run(
                tuple(argv),
                cwd=snapshot,
                check=False,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                shell=False,
            )
            stdout_path.write_text(completed.stdout, encoding="utf-8")
            stderr_path.write_text(completed.stderr, encoding="utf-8")
            if completed.returncode != 0:
                raise PreparationError(
                    "Definition image build failed with exit code "
                    f"{completed.returncode}; logs: {stdout_path}, {stderr_path}"
                )
            if built.is_symlink() or not built.is_file():
                raise PreparationError("Definition image build produced no SIF file")
            digest = _file_digest(built)
            cached = images / f"{digest}.sif"
            if not cached.exists():
                _publish_file(built, cached, digest)
            elif cached.is_symlink() or _file_digest(cached) != digest:
                raise PreparationError(
                    f"Definition image cache digest mismatch: {cached}"
                )
            _publish_image_receipt(cached, digest)
            temporary_index = indexes / f".{key}.{os.getpid()}.tmp"
            temporary_index.write_text(
                json.dumps(
                    {
                        "builder_version": builder_version,
                        "recipe_key": key,
                        "sha256": digest,
                        "version": 1,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n",
                encoding="utf-8",
            )
            temporary_index.chmod(0o444)
            os.replace(temporary_index, index)
    return ResolvedImage(
        cached,
        digest,
        f"definition:{recipe.path}",
        "build_definition_image",
        (stdout_path, stderr_path),
    )


def _definition_context_digest(
    snapshot: Path, recipe: PreparationImageDefinition
) -> str:
    if recipe.context is None:
        raise PreparationError("Definition context digest requires project version 4")
    selected_paths: list[PurePath] = [recipe.path, *recipe.context]
    expanded: list[PurePath] = []
    for relative in selected_paths:
        candidate = snapshot / relative
        if candidate.is_symlink() or not candidate.exists():
            raise PreparationError(f"Definition context path is missing: {relative}")
        if candidate.is_file():
            expanded.append(relative)
        elif candidate.is_dir():
            expanded.extend(
                path.relative_to(snapshot)
                for path in sorted(candidate.rglob("*"))
                if path.is_file()
            )
        else:
            raise PreparationError(
                f"Definition context path is unsupported: {relative}"
            )
    selected = tuple(dict.fromkeys(expanded))
    digest = hashlib.sha256()
    for relative in sorted(selected, key=str):
        path = snapshot / relative
        encoded = str(relative).encode("utf-8")
        content = path.read_bytes()
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
        digest.update(len(content).to_bytes(8, "big"))
        digest.update(content)
    return digest.hexdigest()


def _validate_definition_resources(
    recipe: PreparationImageDefinition, policy: DefinitionBuildPolicy
) -> None:
    requested = recipe.resources
    maximum = policy.max_resources
    if requested.cpus_per_task > maximum.cpus_per_task:
        raise PreparationError("Definition build CPU request exceeds target policy")
    assert requested.memory_bytes is not None and maximum.memory_bytes is not None
    if requested.memory_bytes > maximum.memory_bytes:
        raise PreparationError("Definition build memory request exceeds target policy")
    assert requested.walltime is not None and maximum.walltime is not None
    if requested.walltime > maximum.walltime:
        raise PreparationError("Definition build walltime exceeds target policy")


def _builder_version(executable: str) -> str:
    completed = subprocess.run(
        (executable, "--version"),
        check=False,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        shell=False,
    )
    value = completed.stdout.strip() or completed.stderr.strip()
    if completed.returncode != 0 or not value:
        raise PreparationError(f"Could not determine {executable} builder version")
    return value


def _resolve_build(
    plan: PreparationPlan,
    *,
    snapshot: Path,
    source_digest: str,
    image: Path,
    image_digest: str,
    cache_root: Path,
    target: Target,
    apptainer_executable: str,
) -> tuple[
    Path,
    str,
    tuple[PreparedOutput, ...],
    tuple[PurePath, ...],
    str,
]:
    build = plan.recipe.build
    assert build is not None
    fingerprint = _platform_fingerprint()
    scope = target.name if build.cache_scope == "target" else fingerprint
    key = build_cache_key(
        source_digest=source_digest,
        image_digest=image_digest,
        build=build,
        builder_scope=scope,
        platform_fingerprint=fingerprint,
    )
    entry = cache_root / "builds" / key
    prepared = entry / "source"
    stdout_path = entry / "build.stdout"
    stderr_path = entry / "build.stderr"
    with _lock(cache_root / "locks" / f"build-{key}.lock"):
        if prepared.is_dir() and not plan.rebuild:
            outputs = _verify_outputs(prepared, build.outputs)
            return (
                prepared,
                key,
                outputs,
                (stdout_path, stderr_path),
                "reuse_build_cache",
            )
        with tempfile.TemporaryDirectory(prefix="rundra-build-", dir=cache_root) as raw:
            temporary_entry = Path(raw) / "entry"
            work = temporary_entry / "source"
            shutil.copytree(snapshot, work, symlinks=False)
            _make_writable(work)
            completed = subprocess.run(
                _container_exec_argv(
                    apptainer_executable,
                    f"{work}:/workspace:rw",
                    "/workspace",
                    str(image),
                    build.argv,
                ),
                check=False,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                shell=False,
            )
            temporary_entry.mkdir(exist_ok=True)
            (temporary_entry / "build.stdout").write_text(
                completed.stdout, encoding="utf-8"
            )
            (temporary_entry / "build.stderr").write_text(
                completed.stderr, encoding="utf-8"
            )
            if completed.returncode != 0:
                raise PreparationError(
                    f"Application build failed with exit code {completed.returncode}"
                )
            outputs = _verify_outputs(work, build.outputs)
            if entry.exists():
                _make_writable(entry)
                shutil.rmtree(entry)
            _publish_directory(temporary_entry, entry)
            return (
                prepared,
                key,
                outputs,
                (stdout_path, stderr_path),
                "build_and_publish",
            )


def _container_exec_argv(
    executable: str,
    bind: str,
    working_directory: str,
    image: str,
    payload: tuple[str, ...],
) -> tuple[str, ...]:
    singularity_compatible = PurePath(executable).name == "singularity"
    return (
        executable,
        "exec",
        "--cleanenv",
        *(() if singularity_compatible else ("--no-eval",)),
        "--bind",
        bind,
        "--pwd" if singularity_compatible else "--cwd",
        working_directory,
        image,
        *payload,
    )


def _verify_outputs(
    source: Path, declarations: tuple[PreparationOutput, ...]
) -> tuple[PreparedOutput, ...]:
    verified: list[PreparedOutput] = []
    for declaration in declarations:
        path = source / str(declaration.path)
        if path.is_symlink() or not path.is_file():
            raise PreparationError(
                f"Declared build output is missing: {declaration.path}"
            )
        executable = os.access(path, os.X_OK)
        if declaration.executable and not executable:
            raise PreparationError(
                f"Declared build output is not executable: {declaration.path}"
            )
        verified.append(
            PreparedOutput(
                PurePath(str(declaration.path)),
                _file_digest(path),
                executable,
            )
        )
    return tuple(verified)


def _copy_snapshot(source: Path, destination: Path, excludes: tuple[str, ...]) -> None:
    if not source.is_dir():
        raise PreparationError(f"Preparation source root is not a directory: {source}")

    def ignored(directory: str, names: list[str]) -> set[str]:
        current = Path(directory)
        ignored_names: set[str] = set()
        for name in names:
            relative = (current / name).relative_to(source).as_posix()
            if any(
                fnmatch.fnmatch(relative, pattern) or fnmatch.fnmatch(name, pattern)
                for pattern in excludes
            ):
                ignored_names.add(name)
        return ignored_names

    try:
        shutil.copytree(source, destination, ignore=ignored, symlinks=False)
    except OSError as error:
        raise PreparationError(
            f"Could not snapshot preparation source: {error}"
        ) from error


def _tree_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(
        root.rglob("*"), key=lambda item: item.relative_to(root).as_posix()
    ):
        relative = path.relative_to(root).as_posix().encode("utf-8")
        if path.is_symlink():
            raise PreparationError(f"Snapshot contains unresolved symlink: {path}")
        if path.is_dir():
            digest.update(b"d\0" + relative + b"\0")
            continue
        if not path.is_file():
            raise PreparationError(f"Snapshot contains unsupported file type: {path}")
        mode = b"x" if os.access(path, os.X_OK) else b"f"
        digest.update(mode + b"\0" + relative + b"\0")
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        digest.update(b"\0")
    return digest.hexdigest()


def _file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _image_receipt_path(image: Path) -> Path:
    return image.with_name(f"{image.name}.receipt")


def _image_identity(image: Path) -> str:
    info = image.stat()
    seconds, nanos = divmod(info.st_ctime_ns, 1_000_000_000)
    return f"{info.st_dev}:{info.st_ino}:{info.st_size}:{seconds}.{nanos:09d}"


def _trusted_image_receipt(image: Path, expected_digest: str) -> bool:
    if _strict_image_verification():
        return False
    receipt = _image_receipt_path(image)
    try:
        if any(
            path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o222
            for path in (image, receipt)
        ):
            return False
        return receipt.read_text(encoding="ascii") == (
            f"2\t{expected_digest}\t{_image_identity(image)}\n"
        )
    except (OSError, UnicodeError, ValueError):
        return False


def _measure_and_receipt_image(image: Path, expected_digest: str) -> bool:
    if _file_digest(image) != expected_digest:
        return False
    _publish_image_receipt(image, expected_digest)
    return True


def _publish_image_receipt(image: Path, digest: str) -> None:
    if image.is_symlink() or not image.is_file():
        raise PreparationError(f"Invalid cached image: {image}")
    if image.stat().st_mode & 0o222:
        image.chmod(stat.S_IMODE(image.stat().st_mode) & ~0o222)
    receipt = _image_receipt_path(image)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="ascii", dir=receipt.parent, delete=False
    ) as stream:
        stream.write(f"2\t{digest}\t{_image_identity(image)}\n")
        temporary = Path(stream.name)
    temporary.chmod(0o444)
    os.replace(temporary, receipt)


def _platform_fingerprint() -> str:
    value = f"{platform.system()}|{platform.machine()}|{platform.release()}"
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _publish_directory(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / f".{destination.name}.tmp-{os.getpid()}"
    if temporary.exists():
        _make_writable(temporary)
        shutil.rmtree(temporary)
    shutil.copytree(source, temporary, symlinks=False)
    _seal(temporary)
    os.replace(temporary, destination)


def _publish_file(source: Path, destination: Path, expected_digest: str) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
        temporary = Path(stream.name)
    try:
        shutil.copy2(source, temporary)
        temporary.chmod(stat.S_IMODE(temporary.stat().st_mode) & ~0o222)
        observed = _file_digest(temporary)
        if observed != expected_digest:
            raise PreparationError(
                f"Image changed during copy: expected sha256:{expected_digest}, observed sha256:{observed}"
            )
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


def _seal(root: Path) -> None:
    for path in sorted(root.rglob("*"), reverse=True):
        if not path.is_symlink():
            os.chmod(path, stat.S_IMODE(path.stat().st_mode) & ~0o222)
    os.chmod(root, stat.S_IMODE(root.stat().st_mode) & ~0o222)


def _make_writable(root: Path) -> None:
    for path in (root, *root.rglob("*")):
        if not path.is_symlink():
            os.chmod(path, stat.S_IMODE(path.stat().st_mode) | stat.S_IWUSR)


@contextmanager
def _lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as stream:
        _lock_stream(stream)
        try:
            yield
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def _lock_stream(stream: BinaryIO) -> None:
    fcntl.flock(stream.fileno(), fcntl.LOCK_EX)


def _run(argv: tuple[str, ...], *, cwd: Path) -> None:
    try:
        completed = subprocess.run(
            argv,
            cwd=cwd,
            check=False,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            shell=False,
        )
    except OSError as error:
        raise PreparationError(
            f"Could not start preparation command {argv[0]!r}: {error}"
        ) from error
    if completed.returncode != 0:
        detail = completed.stderr.strip().splitlines()
        suffix = f": {detail[-1]}" if detail else ""
        raise PreparationError(
            f"Preparation command {argv[0]!r} failed with exit code {completed.returncode}{suffix}"
        )
