import hashlib
import io
import json
import tarfile
from pathlib import Path

import pytest

from rundra.adapters.rsync import _basis_options
from rundra.cli.shard_coverage import collect_coverage
from rundra.domain.models import TaskId


def test_shard_coverage_uses_current_attempt_and_checks_duplicates() -> None:
    first, second, third = map(TaskId.from_ordinal, range(3))
    rows = (("abc.tar", {first: 0, second: 1}), ("xyz.tar", {third: 0}))
    count, verified = collect_coverage(iter(rows), total=3, selected=(first, third))
    assert count == 2 and tuple(verified) == rows
    with pytest.raises(ValueError, match="duplicate"):
        collect_coverage((*rows, rows[0]), total=3, selected=(third,))
    with pytest.raises(ValueError, match="outside"):
        collect_coverage(rows, total=2, selected=None)
    count, verified = collect_coverage(rows[1:], total=3, selected=(first, third))
    assert count == 1 and tuple(verified) == rows[1:]


def test_only_existing_trees_are_checksum_bases(tmp_path: Path) -> None:
    assert not _basis_options(None, "output")
    assert not _basis_options(tmp_path, "logs")
    path = tmp_path / "output"
    path.mkdir()
    assert _basis_options(tmp_path, "output") == ("--checksum", f"--copy-dest={path}")


def test_archive_indexes_are_streamed_and_unique() -> None:
    import sqlite3
    from contextlib import closing

    from rundra.cli.export_operations import _Bundle

    stream = io.BytesIO()
    with (
        closing(sqlite3.connect("")) as db,
        tarfile.open(fileobj=stream, mode="w") as archive,
    ):
        bundle = _Bundle(archive, db)
        bundle.add_index("tasks.json", "tasks", ({"ordinal": n} for n in range(1500)))
        assert not archive.members
        with pytest.raises(ValueError, match="Duplicate"):
            bundle.add_bytes("tasks.json", b"bad")
        bundle.manifest({"format_version": 1})
    stream.seek(0)
    with tarfile.open(fileobj=stream, mode="r") as archive:
        data = archive.extractfile("tasks.json").read()
        assert json.loads(data)["tasks"][-1] == {"ordinal": 1499}
        assert json.load(archive.extractfile("manifest.json"))["files"] == {
            "tasks.json": {
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        }


def test_extract_reuses_only_verified_existing_members(tmp_path: Path) -> None:
    from rundra.orchestration.shards import extract_shard

    name = "task_000000/answer"
    shard = tmp_path / "a.tar"
    index = {
        "format_version": 1,
        "lease": {"ordinal": 0, "task_start": 0, "task_stop": 1},
        "tasks": [
            {"task_id": "task_000000", "ordinal": 0, "exit_code": 0, "timed_out": False}
        ],
        "members": [
            {"path": name, "size_bytes": 2, "sha256": hashlib.sha256(b"42").hexdigest()}
        ],
    }
    with tarfile.open(shard, "w") as archive:
        for path, data in ((name, b"42"), ("index.json", json.dumps(index).encode())):
            info = tarfile.TarInfo(path)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    root = tmp_path / "result"
    (target,) = extract_shard(shard, root)
    original = target.stat().st_ino
    assert extract_shard(shard, root) == (target,)
    assert target.stat().st_ino == original
    target.chmod(0o600)
    target.write_bytes(b"43")
    target.chmod(0o444)
    assert extract_shard(shard, root) == (target,)
    assert target.read_bytes() == b"42"
