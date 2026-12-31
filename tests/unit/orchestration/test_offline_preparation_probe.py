from __future__ import annotations

import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath

from rundra.domain.models import BackendConfig, Command, ResourceRequest, Target
from rundra.domain.preparation import (
    PreparationConfig,
    PreparationImage,
    PreparationImageDefinition,
    PreparationPlan,
    PreparationSourceGit,
)
from rundra.orchestration.preparation import (
    _publish_image_receipt,
    _receipt_shell,
    _remote_image_digest_command,
    _trusted_image_receipt,
    probe_remote_offline_preparation,
    remote_builder_version,
    resolve_remote_unpinned_prebuilt,
)
from rundra.ports import CapabilityCheck, CommandResult


class ProbeTransport:
    def __init__(self, outputs: list[tuple[int, str]]) -> None:
        self.outputs = outputs
        self.commands: list[Command] = []

    def check(self) -> CapabilityCheck:
        return CapabilityCheck("probe")

    def run(self, command: Command) -> CommandResult:
        self.commands.append(command)
        exit_code, stdout = self.outputs.pop(0)
        now = datetime.now(UTC)
        return CommandResult(command, exit_code, stdout, "", now, now)


def test_remote_builder_version_uses_portable_version_flag() -> None:
    transport = ProbeTransport([(0, "singularity version 3.8.7\n")])

    version = remote_builder_version(transport, "singularity")

    assert version == "singularity version 3.8.7"
    assert transport.commands == [Command(("singularity", "--version"))]


def _target() -> Target:
    return Target(
        "cluster",
        BackendConfig("ssh", {"host": "cluster"}),
        BackendConfig("slurm"),
        BackendConfig("rsync"),
        BackendConfig("apptainer"),
        PurePosixPath("/work"),
    )


def _plan() -> PreparationPlan:
    source = PreparationSourceGit("https://example.invalid/source.git", "a" * 40)
    image = PreparationImage(
        PurePosixPath("image.sif"), "library://example/image:1", "b" * 64
    )
    return PreparationPlan(
        PreparationConfig(source, image, None), "git", None, offline=True
    )


def test_remote_offline_probe_verifies_commit_and_image_digest() -> None:
    transport = ProbeTransport([(0, ""), (0, f"{'b' * 64}  image.sif\n")])

    probe = probe_remote_offline_preparation(_plan(), _target(), transport)

    assert probe.source_ready and probe.image_ready
    assert transport.commands[0].argv[-2:] == ("-e", f"{'a' * 40}^{{commit}}")
    assert transport.commands[1].argv[0] == "sh"
    assert 'test ! -L "$image"' in transport.commands[1].argv[2]
    assert "receipt=$image.receipt" in transport.commands[1].argv[2]


def test_remote_offline_probe_requires_regular_non_symlink_image() -> None:
    transport = ProbeTransport([(0, ""), (1, "")])

    probe = probe_remote_offline_preparation(_plan(), _target(), transport)

    assert probe.source_ready
    assert not probe.image_ready
    assert 'test -f "$image"' in transport.commands[1].argv[2]
    assert 'test ! -L "$image"' in transport.commands[1].argv[2]


def test_remote_offline_probe_reports_observed_digest_mismatch() -> None:
    observed = "c" * 64
    transport = ProbeTransport([(0, ""), (0, f"{observed}  image.sif\n")])

    probe = probe_remote_offline_preparation(_plan(), _target(), transport)

    assert not probe.image_ready
    assert f"sha256:{observed}" in probe.image_message
    assert "exit 0" in probe.image_message


def test_remote_offline_probe_reports_cold_source_without_image_probe() -> None:
    transport = ProbeTransport([(1, "")])

    probe = probe_remote_offline_preparation(_plan(), _target(), transport)

    assert not probe.source_ready
    assert not probe.image_ready
    assert len(transport.commands) == 1


def test_remote_image_digest_command_uses_tab_delimited_receipt(
    tmp_path: Path,
) -> None:
    image = tmp_path / "image.sif"
    image.write_bytes(b"immutable image")
    image.chmod(0o444)
    digest = "b" * 64
    _publish_image_receipt(image, digest)
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_sha256sum = fake_bin / "sha256sum"
    fake_sha256sum.write_text("#!/bin/sh\nexit 91\n", encoding="ascii")
    fake_sha256sum.chmod(0o755)

    completed = subprocess.run(
        _remote_image_digest_command(image).argv,
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "PATH": f"{fake_bin}:{os.environ['PATH']}"},
    )

    assert completed.returncode == 0
    assert completed.stdout.split(maxsplit=1)[0] == digest

    candidate = subprocess.run(
        _remote_image_digest_command(image, cache_entry=False).argv,
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, "PATH": f"{fake_bin}:{os.environ['PATH']}"},
    )
    assert candidate.returncode == 91


def test_remote_receipt_preserves_nanoseconds_with_rounding_stat(
    tmp_path: Path,
) -> None:
    image = tmp_path / "cached image.sif"
    image.write_bytes(b"immutable image")
    digest = "b" * 64
    _publish_image_receipt(image, digest)
    receipt = image.with_name(f"{image.name}.receipt")
    original = receipt.read_text(encoding="ascii")
    # Simulate a stat implementation that loses a single nanosecond.
    prefix, fraction = original.rstrip().rsplit(".", 1)
    rounded = f"{prefix}.{int(fraction) ^ 1:09d}\n"
    fake_stat = tmp_path / "stat"
    fake_stat.write_text(
        "#!/bin/sh\n"
        'case "$1" in\n'
        "  --version) printf '%s\\n' 'stat (uutils coreutils) 0.10.0' ;;\n"
        "  *) printf '%s\\n' \"$ROUNDED_IDENTITY\" ;;\n"
        "esac\n",
        encoding="ascii",
    )
    fake_stat.chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "ROUNDED_IDENTITY": rounded.split("\t")[2].strip(),
    }
    command = _remote_image_digest_command(image)

    def remote_digest() -> str:
        return subprocess.check_output(command.argv, env=env, text=True).split()[0]

    assert remote_digest() == digest
    receipt.chmod(0o644)
    receipt.write_text(rounded, encoding="ascii")
    receipt.chmod(0o444)
    assert remote_digest() != digest

    publish = (
        _receipt_shell() + 'image=$1; receipt=$image.receipt; write_image_receipt "$2"'
    )
    subprocess.run(
        ("sh", "-c", publish, "publish", str(image), digest), env=env, check=True
    )
    assert _trusted_image_receipt(image, digest)


def test_remote_receipt_without_exact_stat_requires_hashing(tmp_path: Path) -> None:
    image = tmp_path / "image.sif"
    image.write_bytes(b"immutable image")
    _publish_image_receipt(image, "b" * 64)
    fake_hash = tmp_path / "sha256sum"
    fake_hash.write_text("#!/bin/sh\nexit 91\n", encoding="ascii")
    fake_hash.chmod(0o755)
    command = _remote_image_digest_command(image)
    completed = subprocess.run(
        ("/bin/sh", *command.argv[1:]), env={"PATH": str(tmp_path)}, check=False
    )
    assert completed.returncode == 91


def test_remote_unpinned_image_is_measured_before_cache_identity() -> None:
    digest = "c" * 64
    source = PreparationSourceGit("https://example.invalid/source.git", "a" * 40)
    image = PreparationImage(
        PurePosixPath("image.sif"),
        "library://example/image:latest",
        None,
    )
    plan = PreparationPlan(
        PreparationConfig(source, image, None),
        "git",
        None,
        offline=True,
    )
    transport = ProbeTransport([(0, f"{digest}  image.sif\n")])

    resolved = resolve_remote_unpinned_prebuilt(
        plan,
        transport,
        image_search_paths=(PurePosixPath("/shared/images"),),
    )

    assert resolved.recipe.image.sha256 == digest
    assert "trust_unpinned_existing_image" in resolved.possible_actions


def test_remote_unpinned_resolver_leaves_definition_builds_unchanged() -> None:
    source = PreparationSourceGit("https://example.invalid/source.git", "a" * 40)
    image = PreparationImageDefinition(
        PurePosixPath("image.sif"),
        PurePosixPath("image.def"),
        ResourceRequest(
            cpus_per_task=1,
            memory_bytes=1024**3,
            walltime=timedelta(minutes=5),
        ),
    )
    plan = PreparationPlan(
        PreparationConfig(source, image, None),
        "git",
        None,
        offline=False,
    )
    transport = ProbeTransport([])

    resolved = resolve_remote_unpinned_prebuilt(
        plan,
        transport,
        image_search_paths=(PurePosixPath("/shared/images"),),
    )

    assert resolved is plan
    assert transport.commands == []
