from __future__ import annotations

import hashlib
import os
import re
import secrets
import shlex
import shutil
import subprocess
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import replace
from fnmatch import fnmatchcase
from pathlib import Path, PurePath, PurePosixPath

from rundra.adapters._local_paths import (
    UnsafeLocalPathError,
    reject_destination_tree_symlinks,
    resolve_write_destination,
)
from rundra.adapters.reference import write_reference_manifest
from rundra.adapters.remote import (
    RemoteWorkspaceAllocator,
    RemoteWorkspaceError,
    validate_remote_workspace,
)
from rundra.domain.models import (
    Artifact,
    ArtifactKind,
    Command,
    NativeValue,
    TaskId,
)
from rundra.ports import (
    CapabilityCheck,
    FetchRequest,
    FetchResult,
    StagedWorkspace,
    StageRequest,
    Transport,
)
from rundra.security import is_safe_ssh_destination
from rundra.sync import with_default_sync_excludes


class RsyncStagerError(RuntimeError):
    """Base class for actionable rsync staging failures."""


class RsyncUnavailableError(RsyncStagerError):
    """Raised when the configured rsync executable cannot be discovered."""


class RsyncUploadError(RsyncStagerError):
    """Raised when source or input upload does not complete."""


class RsyncRetrievalError(RsyncStagerError):
    """Raised when remote output retrieval does not complete safely."""


_SHARED_VISIBILITY_PROBE = """\
set -eu
umask 077
[ ! -e "$1" ] || exit 73
printf '%s' "$2" > "$1"
"""


class RsyncStager:
    """Upload a live source tree into one isolated remote workspace."""

    def __init__(
        self,
        transport: Transport,
        *,
        host: str | None = None,
        executable: str = "rsync",
        ssh_executable: str = "ssh",
        ssh_config_file: PurePath | None = None,
    ) -> None:
        if not isinstance(transport, Transport):
            raise TypeError("RsyncStager requires a Transport")
        if type(executable) is not str:
            raise TypeError("rsync executable must be a string")
        if not executable.strip():
            raise ValueError("rsync executable must not be blank")
        if "\x00" in executable:
            raise ValueError("rsync executable must not contain NUL")
        self._transport = transport
        self._host = None if host is None else _safe_host(host)
        self._executable = executable
        if (
            type(ssh_executable) is not str
            or not ssh_executable.strip()
            or "\x00" in ssh_executable
        ):
            raise ValueError("rsync SSH executable must be nonblank and safe")
        if ssh_config_file is not None and (
            not isinstance(ssh_config_file, PurePath)
            or not ssh_config_file.is_absolute()
            or ssh_config_file == PurePath("/")
            or "\x00" in str(ssh_config_file)
        ):
            raise ValueError("rsync SSH config file must be an absolute non-root path")
        ssh_argv = (
            ssh_executable,
            *(("-F", str(ssh_config_file)) if ssh_config_file is not None else ()),
        )
        self._rsync_prefix = (
            (self._executable,)
            if ssh_argv == ("ssh",)
            else (self._executable, "--rsh", shlex.join(ssh_argv))
        )
        self._allocator = RemoteWorkspaceAllocator(transport)

    def check(self) -> CapabilityCheck:
        """Confirm that the configured local rsync executable is discoverable."""
        try:
            resolved = shutil.which(self._executable)
        except OSError as error:
            raise RsyncUnavailableError(
                f"Could not search for rsync executable {self._executable!r}"
            ) from error

        if resolved is None:
            raise RsyncUnavailableError(
                f"rsync executable {self._executable!r} was not found on PATH"
            )
        return CapabilityCheck("rsync")

    def stage(self, request: StageRequest) -> StagedWorkspace:
        """Upload exact source/config content and seal the remote snapshot."""
        if type(request) is not StageRequest:
            raise TypeError("RsyncStager.stage requires a StageRequest")
        _validate_remote_target(request)
        self.check()
        exclusions = (
            ()
            if request.source_is_sealed
            else _validated_exclusions(request.experiment.sync_excludes)
        )
        source = (
            _source_directory(request.source_root)
            if request.remote_source_root is None
            else None
        )
        host = _target_host(request.target.transport.options)
        if self._host is not None and self._host != host:
            raise RsyncStagerError("Configured rsync host does not match target host")
        workspace = self._allocator.create(
            request.run_id,
            request.target.workspace,
            task_ids=request.task_ids,
        )

        if request.remote_source_root is None:
            assert source is not None
            source_argv: list[str] = [
                *self._rsync_prefix,
                "--archive",
                "--copy-links",
                "--delete",
                "--protect-args",
            ]
            for pattern in exclusions:
                source_argv.extend(("--exclude", pattern))
            source_argv.extend(
                (
                    "--",
                    f"{source}/",
                    _remote_destination(host, workspace.source, directory=True),
                )
            )
            self._upload(tuple(source_argv), kind="source", run_id=str(request.run_id))
        else:
            remote_source = request.remote_source_root
            for command, action in (
                (Command(("test", "-d", str(remote_source))), "validate remote source"),
                (
                    Command(("test", "!", "-L", str(remote_source))),
                    "reject remote source symlink",
                ),
                (
                    Command(
                        (
                            "cp",
                            "-a",
                            "--",
                            f"{remote_source}/.",
                            str(workspace.source),
                        )
                    ),
                    "copy cached remote source",
                ),
            ):
                _require_remote_success(self._transport, command, action)

        config_content = request.config.content.encode("utf-8")
        task_config_paths = {
            task_id: workspace.inputs / f"{task_id}.yaml"
            for task_id in request.task_configs
        }
        manifest_path = workspace.metadata / "tasks.json"
        try:
            with tempfile.TemporaryDirectory(prefix="rundra-inputs-") as temporary:
                batch_root = Path(temporary)
                batch_inputs = batch_root / "input"
                batch_inputs.mkdir()
                (batch_inputs / "config.yaml").write_bytes(config_content)
                for task_id, task_config in request.task_configs.items():
                    (batch_inputs / f"{task_id}.yaml").write_text(
                        task_config.content, encoding="utf-8"
                    )
                if request.task_manifest is not None:
                    batch_metadata = batch_root / "metadata"
                    batch_metadata.mkdir()
                    (batch_metadata / "tasks.json").write_text(
                        request.task_manifest + "\n", encoding="utf-8"
                    )
                self._upload(
                    (
                        *self._rsync_prefix,
                        "--archive",
                        "--protect-args",
                        "--",
                        f"{batch_root}/",
                        _remote_destination(host, workspace.root, directory=True),
                    ),
                    kind="effective inputs",
                    run_id=str(request.run_id),
                )
        except RsyncStagerError:
            raise
        except OSError as error:
            raise RsyncUploadError(
                f"Could not prepare effective inputs for Run {request.run_id}"
            ) from error

        try:
            seal = self._transport.run(
                _seal_command(workspace.source, workspace.inputs)
            )
        except Exception as error:
            raise RsyncUploadError(
                f"Could not seal remote snapshot for Run {request.run_id}"
            ) from error
        if seal.exit_code != 0:
            raise RsyncUploadError(
                f"Could not seal remote snapshot for Run {request.run_id}"
            )
        return StagedWorkspace(
            root=workspace.root,
            source=workspace.source,
            inputs=workspace.inputs,
            config=workspace.config,
            runtime=workspace.runtime,
            outputs=workspace.outputs,
            logs=workspace.logs,
            metadata=workspace.metadata,
            artifacts=(
                Artifact(ArtifactKind.SOURCE_SNAPSHOT, workspace.source),
                Artifact(
                    ArtifactKind.EFFECTIVE_CONFIG,
                    workspace.config,
                    size_bytes=len(config_content),
                ),
                *(
                    (
                        Artifact(
                            ArtifactKind.PROVENANCE_METADATA,
                            manifest_path,
                            size_bytes=len(request.task_manifest.encode("utf-8")) + 1,
                        ),
                    )
                    if request.task_manifest is not None
                    else ()
                ),
            ),
            task_configs=task_config_paths,
        )

    def publish_verified_file(
        self,
        source: Path,
        destination: PurePath,
        sha256: str,
    ) -> str:
        """Publish one verified immutable file into a remote content cache."""
        if self._host is None:
            raise RsyncUploadError("Verified file publication requires a host")
        if not isinstance(source, Path) or source.is_symlink() or not source.is_file():
            raise RsyncUploadError("Verified file source must be a regular file")
        if (
            not isinstance(destination, PurePath)
            or not destination.is_absolute()
            or destination == PurePath("/")
            or "\x00" in str(destination)
        ):
            raise RsyncUploadError(
                "Verified file destination must be absolute and safe"
            )
        if (
            type(sha256) is not str
            or len(sha256) != 64
            or any(character not in "0123456789abcdef" for character in sha256)
        ):
            raise RsyncUploadError("Verified file SHA-256 is invalid")
        if _file_sha256(source) != sha256:
            raise RsyncUploadError("Verified file source digest does not match")
        self.check()
        parent = destination.parent
        temporary = parent / f".{destination.name}.tmp-{secrets.token_hex(8)}"
        lock = parent / f".{destination.name}.lock"
        _require_remote_success(
            self._transport,
            Command(("mkdir", "-p", "--", str(parent))),
            "create remote cache directory",
        )
        existing = _remote_file_digest(self._transport, destination)
        if existing is not None:
            if existing != sha256:
                raise RsyncUploadError(
                    "Existing target cache entry has the wrong digest"
                )
            return "reuse_target_image_cache"
        self._upload(
            (
                *self._rsync_prefix,
                "--archive",
                "--protect-args",
                "--",
                str(source),
                _remote_destination(self._host, temporary, directory=False),
            ),
            kind="verified file",
            run_id="preparation",
        )
        acquired = False
        try:
            _require_remote_success(
                self._transport,
                Command(
                    (
                        "/bin/sh",
                        "-c",
                        'attempt=0; while ! mkdir -- "$1" 2>/dev/null; do '
                        'attempt=$((attempt + 1)); [ "$attempt" -lt 900 ] || '
                        "exit 75; sleep 1; done",
                        "rundra-cache-lock",
                        str(lock),
                    )
                ),
                "acquire remote cache lock",
            )
            acquired = True
            existing = _remote_file_digest(self._transport, destination)
            if existing is not None:
                if existing != sha256:
                    raise RsyncUploadError(
                        "Existing target cache entry has the wrong digest"
                    )
                _require_remote_success(
                    self._transport,
                    Command(("rm", "-f", "--", str(temporary))),
                    "remove redundant remote transfer",
                )
                return "reuse_target_image_cache"
            transferred = _remote_file_digest(self._transport, temporary)
            if transferred != sha256:
                raise RsyncUploadError("Transferred target file digest does not match")
            _require_remote_success(
                self._transport,
                Command(("chmod", "a-w", "--", str(temporary))),
                "seal remote cache file",
            )
            _require_remote_success(
                self._transport,
                Command(("mv", "--", str(temporary), str(destination))),
                "publish remote cache file",
            )
            return "transfer_image_to_target"
        finally:
            if acquired:
                try:
                    self._transport.run(Command(("rmdir", "--", str(lock))))
                except Exception:
                    pass

    def copy_sealed_source(self, workspace: StagedWorkspace, destination: Path) -> None:
        """Copy a retained remote source tree into a private client directory."""
        validate_remote_workspace(workspace)
        if self._host is None:
            raise RsyncRetrievalError("Source retrieval requires a configured host")
        self.check()
        _require_remote_success(
            self._transport,
            Command(
                (
                    "sh",
                    "-c",
                    'set -eu; [ -d "$1" ] && [ ! -L "$1" ]; '
                    'unexpected=$(find "$1" ! -type d ! -type f -print -quit); '
                    '[ -z "$unexpected" ]',
                    "rundra-retry-source",
                    str(workspace.source),
                )
            ),
            "check retained source tree",
        )
        self._retrieve_tree(
            self._host, workspace.source, destination, tree="sealed source"
        )

    def fetch(self, request: FetchRequest) -> FetchResult:
        """Idempotently retrieve remote output, logs, and metadata."""
        if type(request) is not FetchRequest:
            raise TypeError("RsyncStager.fetch requires a FetchRequest")
        if self._host is None:
            raise RsyncRetrievalError("Independent rsync retrieval requires a host")
        try:
            validate_remote_workspace(request.workspace)
        except RemoteWorkspaceError as error:
            raise RsyncRetrievalError(str(error)) from error
        if any(
            "\x00" in pattern or "\n" in pattern or "\r" in pattern
            for pattern in request.patterns
        ):
            raise RsyncRetrievalError("Fetch patterns must not contain NUL or newlines")
        destination = _fetch_destination(request.destination)
        try:
            reject_destination_tree_symlinks(destination)
        except UnsafeLocalPathError as error:
            raise RsyncRetrievalError(str(error)) from error
        if request.mode in {"auto", "reference"}:
            visible = self._workspace_is_locally_visible(request.workspace)
            if visible:
                workspace = Path(str(request.workspace.root)).resolve(strict=True)
                if destination == workspace or destination.is_relative_to(workspace):
                    raise RsyncRetrievalError(
                        "Fetch destination must remain outside the Run workspace"
                    )
                return write_reference_manifest(request, destination)
            if request.mode == "reference":
                raise RsyncRetrievalError(
                    "Run workspace is not jointly visible to client and target"
                )
        self.check()
        # A destination can hold results from other Runs or earlier partial
        # fetches. Enumerate only files supplied by this transfer. Never use
        # rsync --delete: unrelated local files must survive a selective fetch.
        trees = ("output", "logs", "metadata")
        if not any((destination / tree).exists() for tree in trees):
            return self._fetch_copy(request, destination)
        with tempfile.TemporaryDirectory(
            prefix=".rundra-fetch-", dir=destination
        ) as temporary:
            incoming = Path(temporary)
            fetched = self._fetch_copy(request, incoming, basis=destination)
            for source in _regular_files(incoming):
                target = destination / source.relative_to(incoming)
                target.parent.mkdir(parents=True, exist_ok=True)
                # --archive may have restored a read-only source directory.
                source.parent.chmod(source.parent.stat().st_mode | 0o200)
                source.replace(target)
            return FetchResult(
                tuple(
                    replace(
                        artifact, path=destination / artifact.path.relative_to(incoming)
                    )
                    for artifact in fetched.artifacts
                )
            )

    def _fetch_copy(
        self, request: FetchRequest, destination: Path, *, basis: Path | None = None
    ) -> FetchResult:
        assert self._host is not None
        output_destination = destination / "output"
        logs_destination = destination / "logs"
        metadata_destination = destination / "metadata"
        for path in (output_destination, logs_destination, metadata_destination):
            try:
                path.mkdir(parents=True, exist_ok=True)
            except OSError as error:
                raise RsyncRetrievalError(
                    "Could not create local retrieval destination"
                ) from error
            if not path.is_dir():
                raise RsyncRetrievalError(
                    "Local retrieval destination is not a directory"
                )

        output_options = _basis_options(basis, "output")
        # A flat shard directory has no basename collisions. A partial is a
        # transfer basis only, never an artifact or a retrieval receipt.
        partial: Path | None = None
        if request.patterns and all(
            re.fullmatch(
                r"\.rundra-shards/(?:\*|[A-Za-z0-9_-][A-Za-z0-9_.-]*)\.(?:tar|sha256)",
                pattern,
            )
            for pattern in request.patterns
        ):
            key = hashlib.sha256(
                f"{self._host}\0{request.workspace.outputs}".encode()
            ).hexdigest()
            partial = (basis or destination) / f".rundra-partial-{key}"
            partial.mkdir(mode=0o700, exist_ok=True)
            info = partial.lstat()
            if (
                partial.is_symlink()
                or not partial.is_dir()
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                raise RsyncRetrievalError("Unsafe partial shard directory")
            output_options += ("--no-whole-file", f"--partial-dir={partial}")
        with tempfile.TemporaryDirectory(prefix="rundra-rsync-filters-") as temporary:
            filters = Path(temporary) / "filters"
            filters.write_text(
                "".join((*_fetch_filter_rules(request.patterns), "- *\n")),
                encoding="utf-8",
            )
            output_argv = (
                *self._rsync_prefix,
                "--archive",
                "--no-links",
                "--protect-args",
                "--delay-updates",
                "--prune-empty-dirs",
                "--filter",
                f"merge {filters}",
                *output_options,
                "--",
                _remote_destination(
                    self._host, request.workspace.outputs, directory=True
                ),
                f"{output_destination}/",
            )
            self._retrieve(output_argv, tree="output")
        if partial is not None:
            try:
                partial.rmdir()
            except OSError:
                # A different selection can have unfinished shards here.
                pass
        self._retrieve_tree(
            self._host,
            request.workspace.logs,
            logs_destination,
            tree="logs",
            basis=basis,
        )
        self._retrieve_tree(
            self._host,
            request.workspace.metadata,
            metadata_destination,
            tree="metadata",
            basis=basis,
        )
        return FetchResult(
            _retrieved_artifacts(
                output_destination,
                logs_destination,
                metadata_destination,
                request.patterns,
            )
        )

    def _workspace_is_locally_visible(self, workspace: StagedWorkspace) -> bool:
        root = Path(str(workspace.root)).expanduser()
        paths = tuple(
            Path(str(path)).expanduser()
            for path in (
                workspace.root,
                workspace.outputs,
                workspace.logs,
                workspace.metadata,
            )
        )
        try:
            if root.is_symlink():
                return False
            resolved_root = root.resolve(strict=True)
            if not resolved_root.is_dir():
                return False
            resolved_paths = tuple(path.resolve(strict=True) for path in paths)
            if any(
                path.is_symlink()
                or not resolved.is_dir()
                or (
                    resolved != resolved_root
                    and not resolved.is_relative_to(resolved_root)
                )
                for path, resolved in zip(paths, resolved_paths, strict=True)
            ):
                return False
        except OSError:
            return False

        token = secrets.token_hex(16)
        probe = resolved_paths[3] / f".rundra-fetch-visibility-{token}"
        remote_probe = workspace.metadata / probe.name
        try:
            result = self._transport.run(
                Command(
                    (
                        "/bin/sh",
                        "-c",
                        _SHARED_VISIBILITY_PROBE,
                        "rundra-fetch-visibility",
                        str(remote_probe),
                        token,
                    )
                )
            )
            if result.exit_code != 0 or probe.is_symlink() or not probe.is_file():
                return False
            return probe.read_text(encoding="utf-8") == token
        except Exception:
            return False
        finally:
            try:
                self._transport.run(Command(("rm", "-f", "--", str(remote_probe))))
            except Exception:
                pass

    def _upload(self, argv: tuple[str, ...], *, kind: str, run_id: str) -> None:
        try:
            completed = subprocess.run(
                argv,
                capture_output=True,
                check=False,
                encoding="utf-8",
                errors="replace",
                shell=False,
            )
        except (OSError, ValueError):
            raise RsyncUploadError(
                f"Could not start rsync {kind} upload for Run {run_id}"
            ) from None
        if completed.returncode != 0:
            raise RsyncUploadError(
                f"rsync {kind} upload failed for Run {run_id} "
                f"with exit code {completed.returncode}"
            )

    def _retrieve_tree(
        self,
        host: str,
        source: PurePath,
        destination: Path,
        *,
        tree: str,
        basis: Path | None = None,
    ) -> None:
        self._retrieve(
            (
                *self._rsync_prefix,
                "--archive",
                "--no-links",
                "--protect-args",
                "--delay-updates",
                *_basis_options(basis, tree),
                "--",
                _remote_destination(host, source, directory=True),
                f"{destination}/",
            ),
            tree=tree,
        )

    def _retrieve(self, argv: tuple[str, ...], *, tree: str) -> None:
        try:
            completed = subprocess.run(
                argv,
                capture_output=True,
                check=False,
                encoding="utf-8",
                errors="replace",
                shell=False,
            )
        except (OSError, ValueError):
            raise RsyncRetrievalError(
                f"Could not start rsync {tree} retrieval"
            ) from None
        if completed.returncode != 0:
            raise RsyncRetrievalError(
                f"rsync {tree} retrieval failed with exit code {completed.returncode}"
            )


def _validate_remote_target(request: StageRequest) -> None:
    target = request.target
    if target.staging.kind != "rsync":
        raise RsyncStagerError(f"Target {target.name!r} staging backend is not rsync")
    if target.transport.kind != "ssh":
        raise RsyncStagerError(f"Target {target.name!r} transport backend is not SSH")


def _source_directory(value: object) -> Path:
    source = Path(str(value)).expanduser()
    try:
        resolved = source.resolve(strict=True)
    except OSError as error:
        raise RsyncStagerError(f"Source root does not exist: {source}") from error
    if not resolved.is_dir():
        raise RsyncStagerError(f"Source root is not a directory: {resolved}")
    return resolved


def _validated_exclusions(patterns: tuple[str, ...]) -> tuple[str, ...]:
    normalized: list[str] = []
    for pattern in patterns:
        value = pattern.removeprefix("./").rstrip("/")
        path = PurePosixPath(value)
        if not value or path.is_absolute() or ".." in path.parts or "\x00" in value:
            raise RsyncStagerError(
                "Sync exclusion must be a nonempty safe relative exclusion"
            )
        normalized.append(value)
    return with_default_sync_excludes(normalized)


def _basis_options(basis: Path | None, tree: str) -> tuple[str, ...]:
    if basis is None or not (basis / tree).is_dir():
        return ()
    # Copy, never hardlink. Rsync checks the sender's current contents even
    # when size and mtime match. Stale local-only paths stay out of incoming.
    return ("--checksum", f"--copy-dest={basis / tree}")


def _fetch_filter_rules(patterns: tuple[str, ...]) -> tuple[str, ...]:
    """Include requested paths and only the directories needed to reach them."""
    rules: list[str] = []
    seen: set[str] = set()
    for pattern in patterns:
        parts = PurePosixPath(pattern).parts
        for length in range(1, len(parts)):
            ancestor = "/".join(parts[:length]) + "/"
            rule = f"+ {ancestor}\n"
            if rule not in seen:
                seen.add(rule)
                rules.append(rule)
        rule = f"+ {pattern}\n"
        if rule not in seen:
            seen.add(rule)
            rules.append(rule)
    return tuple(rules)


def _target_host(options: Mapping[str, NativeValue]) -> str:
    value = options.get("host")
    if type(value) is not str:
        raise RsyncStagerError("SSH target requires a host alias for rsync")
    return _safe_host(value)


def _safe_host(value: str) -> str:
    if not is_safe_ssh_destination(value):
        raise RsyncStagerError("SSH target host cannot be represented safely for rsync")
    return value


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _remote_file_digest(transport: Transport, path: PurePath) -> str | None:
    try:
        link = transport.run(Command(("test", "-L", str(path))))
        if link.exit_code == 0:
            raise RsyncUploadError("Target cache path is a symbolic link")
        regular = transport.run(Command(("test", "-f", str(path))))
        if regular.exit_code != 0:
            return None
        result = transport.run(Command(("sha256sum", "--", str(path))))
    except Exception as error:
        raise RsyncUploadError("Could not inspect target cache file") from error
    if result.exit_code != 0:
        raise RsyncUploadError("Could not hash target cache file")
    digest = result.stdout.strip().split(maxsplit=1)[0]
    if len(digest) != 64:
        raise RsyncUploadError("Target cache file returned an invalid digest")
    return digest


def _require_remote_success(
    transport: Transport,
    command: Command,
    operation: str,
) -> None:
    try:
        result = transport.run(command)
    except Exception as error:
        raise RsyncUploadError(f"Could not {operation}") from error
    if result.exit_code != 0:
        raise RsyncUploadError(f"Could not {operation}")


def _remote_destination(host: str, path: PurePath, *, directory: bool) -> str:
    value = str(path)
    suffix = "/" if directory else ""
    return f"{host}:{value}{suffix}"


def _seal_command(source: PurePath, inputs: PurePath) -> Command:
    return Command(("chmod", "-R", "a-w", "--", str(source), str(inputs)))


def _fetch_destination(value: PurePath) -> Path:
    try:
        destination = resolve_write_destination(value)
    except UnsafeLocalPathError as error:
        raise RsyncRetrievalError(str(error)) from error
    if destination == Path(destination.anchor):
        raise RsyncRetrievalError(
            "Local retrieval destination must not be filesystem root"
        )
    if destination.exists() and not destination.is_dir():
        raise RsyncRetrievalError(
            "Local retrieval destination exists and is not a directory"
        )
    return destination


def _retrieved_artifacts(
    outputs: Path,
    logs: Path,
    metadata: Path,
    patterns: tuple[str, ...],
) -> tuple[Artifact, ...]:
    artifacts: list[Artifact] = []
    for path in _regular_files(outputs):
        relative = path.relative_to(outputs).as_posix()
        if any(fnmatchcase(relative, pattern) for pattern in patterns):
            artifacts.append(
                Artifact(
                    ArtifactKind.RAW_RESULT,
                    path,
                    size_bytes=path.stat().st_size,
                )
            )
    for path in _regular_files(logs):
        task_id = _log_task_id(path)
        if task_id is None:
            continue
        kind = ArtifactKind.STDOUT if path.suffix == ".stdout" else ArtifactKind.STDERR
        artifacts.append(
            Artifact(kind, path, task_id=task_id, size_bytes=path.stat().st_size)
        )
    for path in _regular_files(metadata):
        artifacts.append(
            Artifact(
                ArtifactKind.SCHEDULER_METADATA,
                path,
                size_bytes=path.stat().st_size,
            )
        )
    return tuple(sorted(artifacts, key=lambda artifact: str(artifact.path)))


def _regular_files(root: Path) -> Iterator[Path]:
    for path in root.rglob("*"):
        if path.is_symlink():
            raise RsyncRetrievalError("Retrieved trees must not contain symbolic links")
        if path.is_file():
            yield path


def _log_task_id(path: Path) -> TaskId | None:
    if path.suffix not in {".stdout", ".stderr"}:
        return None
    try:
        return TaskId(path.stem)
    except (TypeError, ValueError):
        return None
