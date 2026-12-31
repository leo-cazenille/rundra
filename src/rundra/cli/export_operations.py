from __future__ import annotations

import hashlib
import io
import json
import os
import sqlite3
import stat
import tarfile
import tempfile
from collections.abc import Iterable, Iterator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from rundra.adapters._local_paths import resolve_write_destination
from rundra.cli.campaign_usage import archive_usage
from rundra.cli.operations import _load_record, run_hardware_page
from rundra.cli.retained_inputs import RetainedInputError, RetainedInputs
from rundra.cli.retry_operations import LINEAGE_DIRECTORY
from rundra.domain.campaigns import CampaignId, CampaignSubmissionState
from rundra.domain.models import Artifact, ArtifactKind
from rundra.domain.parameters import ParameterSet
from rundra.domain.records import RunRecord
from rundra.domain.states import ExecutionState, RetrievalState
from rundra.persistence import JsonRunStore, record_to_dict
from rundra.persistence.campaign_store import JsonCampaignStore
from rundra.persistence.errors import RunStoreError
from rundra.results import OperationError, OperationResult


@dataclass(frozen=True, slots=True)
class ExportValue:
    selector: str
    destination: Path
    run_count: int
    result_count: int
    archive_sha256: str


class _DigestReader:
    def __init__(self, stream: BinaryIO) -> None:
        self.stream = stream
        self.digest = hashlib.sha256()

    def read(self, size: int = -1, /) -> bytes:
        block = self.stream.read(size)
        self.digest.update(block)
        return block


@dataclass(slots=True)
class _Bundle:
    archive: tarfile.TarFile
    catalog: sqlite3.Connection

    def __post_init__(self) -> None:
        self.catalog.execute(
            "CREATE TABLE member(name TEXT PRIMARY KEY, size INTEGER, digest TEXT) WITHOUT ROWID"
        )

    def contains(self, name: str) -> bool:
        return (
            self.catalog.execute(
                "SELECT 1 FROM member WHERE name=?", (name,)
            ).fetchone()
            is not None
        )

    def add(self, name: str, stream: BinaryIO, size: int) -> None:
        if self.contains(name):
            raise ValueError(f"Duplicate export member {name}")
        entry = tarfile.TarInfo(name)
        entry.mode = 0o600
        entry.size = size
        reader = _DigestReader(stream)
        self.archive.addfile(entry, reader)
        # A writer never needs to look up previous tar headers.
        self.archive.getmembers().clear()
        self.catalog.execute(
            "INSERT INTO member VALUES(?,?,?)", (name, size, reader.digest.hexdigest())
        )

    def add_bytes(self, name: str, content: bytes) -> None:
        self.add(name, io.BytesIO(content), len(content))

    def add_json(self, name: str, value: object) -> None:
        self.add_bytes(name, _json_bytes(value) + b"\n")

    def add_index(
        self,
        name: str,
        key: str,
        items: Iterable[object],
        fields: dict[str, object] | None = None,
    ) -> None:
        with tempfile.TemporaryFile() as document:
            document.write(b"{" + _json_bytes(key) + b":[")
            for number, item in enumerate(items):
                if number:
                    document.write(b",")
                document.write(_json_bytes(item))
            document.write(b"]")
            for label, value in sorted((fields or {}).items()):
                document.write(b"," + _json_bytes(label) + b":" + _json_bytes(value))
            document.write(b"}\n")
            size = document.tell()
            document.seek(0)
            self.add(name, document, size)

    def manifest(self, fields: dict[str, object]) -> None:
        with tempfile.TemporaryFile() as document:
            document.write(b'{"files":{')
            for number, (name, size, digest) in enumerate(
                self.catalog.execute("SELECT * FROM member ORDER BY name")
            ):
                if number:
                    document.write(b",")
                document.write(
                    _json_bytes(name)
                    + b":"
                    + _json_bytes({"size_bytes": size, "sha256": digest})
                )
            document.write(b"}," + _json_bytes(fields)[1:] + b"\n")
            length = document.tell()
            document.seek(0)
            self.add("manifest.json", document, length)


def _json_bytes(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def export_operation(
    selector: str,
    data_dir: Path,
    destination: Path,
    *,
    include_results: bool,
    include_usage: bool = False,
    include_hardware: bool = False,
) -> OperationResult[ExportValue]:
    """Publish a local, read-only Run or campaign evidence archive."""
    temporary_path: Path | None = None
    try:
        store = JsonRunStore(data_dir)
        campaign_summary: dict[str, object] | None = None
        optional_records: set[str] = set()
        missing_records: list[str] = []
        selectors: tuple[str, ...] = (selector,)
        if selector.startswith("campaign_"):
            campaign = JsonCampaignStore(data_dir).load(CampaignId(selector))
            selectors = tuple(str(item.run_id) for item in campaign.launches)
            optional_records = {
                str(item.run_id)
                for item in campaign.launches
                if item.submission_state
                in {
                    CampaignSubmissionState.PENDING,
                    CampaignSubmissionState.NOT_ATTEMPTED,
                    CampaignSubmissionState.FAILED,
                }
            }
            campaign_summary = {
                "campaign_id": str(campaign.id),
                "name": campaign.name,
                "launches": [
                    {
                        "name": item.name,
                        "run_id": str(item.run_id),
                        "target": item.target,
                        "task_count": item.task_count,
                        "submission_state": item.submission_state.value,
                    }
                    for item in campaign.launches
                ],
            }
        exported_ids: list[str] = []
        target = resolve_write_destination(destination)
        if target.exists() or target.is_symlink():
            raise FileExistsError("Export destination already exists")
        target.parent.mkdir(parents=True, exist_ok=True)
        result_count = 0
        with tempfile.NamedTemporaryFile(
            dir=target.parent, prefix=".rundra-export-", delete=False
        ) as stream:
            temporary_path = Path(stream.name)
            with (
                closing(sqlite3.connect("")) as catalog,
                tarfile.open(fileobj=stream, mode="w:gz") as archive,
            ):
                bundle = _Bundle(archive, catalog)
                if include_usage:
                    archive_usage(selector, data_dir, bundle.add_json)
                for run_id in selectors:
                    record, error = _load_record(run_id, store)
                    if error is not None:
                        if error.code == "RUN_NOT_FOUND" and run_id in optional_records:
                            missing_records.append(run_id)
                            continue
                        return OperationResult.failure("export", error)
                    assert record is not None
                    exported_ids.append(str(record.run.id))
                    result_count += _add_run(bundle, record, data_dir, include_results)
                    if include_hardware:
                        _add_hardware(bundle, record)
                    del record
                if campaign_summary is not None and missing_records:
                    campaign_summary["missing_run_records"] = missing_records
                bundle.manifest(
                    {
                        "format_version": 1,
                        "kind": "rundra_export",
                        "selector": selector,
                        "run_ids": exported_ids,
                        "campaign": campaign_summary,
                        "results_included": include_results,
                    }
                )
            stream.flush()
            os.fsync(stream.fileno())
        with temporary_path.open("rb") as payload:
            digest = hashlib.file_digest(payload, "sha256").hexdigest()
        os.link(temporary_path, target)
        return OperationResult.success(
            "export",
            ExportValue(selector, target, len(exported_ids), result_count, digest),
        )
    except FileExistsError as error:
        return OperationResult.failure(
            "export", OperationError("EXPORT_DESTINATION_EXISTS", str(error))
        )
    except RetainedInputError as error:
        return OperationResult.failure(
            "export", OperationError("EXPORT_INPUTS_UNAVAILABLE", str(error))
        )
    except (
        OSError,
        RuntimeError,
        sqlite3.Error,
        RunStoreError,
        ValueError,
        tarfile.TarError,
    ) as error:
        return OperationResult.failure(
            "export", OperationError("EXPORT_FAILED", str(error))
        )
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def _add_hardware(bundle: _Bundle, record: RunRecord) -> None:
    offset: int | None = 0
    while offset is not None:
        page = run_hardware_page(record, offset)
        bundle.add_json(f"runs/{record.run.id}/hardware/{offset}.json", page.document())
        offset = page.next_offset


def _add_run(
    bundle: _Bundle, record: RunRecord, data_dir: Path, include_results: bool
) -> int:
    prefix = f"runs/{record.run.id}"

    def add_config(content: str) -> str:
        data = content.encode("utf-8")
        name = f"configs/{hashlib.sha256(data).hexdigest()}.yaml"
        if not bundle.contains(f"{prefix}/{name}"):
            bundle.add_bytes(f"{prefix}/{name}", data)
        return name

    task_document = record_to_dict(record)
    bundle.add_json(f"{prefix}/experiment.json", task_document["experiment"])
    if record.is_compact:
        inputs = RetainedInputs(record)
        assert record.task_space is not None
        count = record.task_space.parameter_set_count

        def parameters() -> Iterator[dict[str, object]]:
            for index in range(count):
                config = inputs.compact_config(index)
                yield {
                    "ordinal": index,
                    "config": add_config(config.config.content),
                    "parameter_set": _parameter_document(config.parameter_set),
                }

        bundle.add_index(
            f"{prefix}/tasks.json",
            "parameters",
            parameters(),
            {"task_space": task_document["task_space"]},
        )
    else:
        bundle.add_index(
            f"{prefix}/tasks.json",
            "tasks",
            (
                {
                    "task_id": str(task.id),
                    "seed": task.seed,
                    "state": task.state.value,
                    "config": add_config(task.config.content),
                    "parameter_set": _parameter_document(task.parameter_set),
                }
                for task in record.run.tasks
            ),
        )
    del task_document
    preparation = record.preparation
    parent_id = record.scheduler_metadata.get("retry_parent_run_id")
    bundle.add_json(
        f"{prefix}/provenance.json",
        {
            "run_id": str(record.run.id),
            "target": record.run.target.name,
            "scheduler": record.run.target.scheduler.kind,
            "scheduler_job_ids": list(record.scheduler_job_ids),
            "framework_version": record.framework_version,
            "run_record_version": record.format_version,
            "state": record.run.state.value,
            "retrieval_state": record.run.retrieval_state.value,
            "created_at": record.run.created_at.isoformat(),
            "git_commit": record.git_commit,
            "git_dirty": record.git_dirty,
            "container_digest": record.container_digest,
            "container_runtime": record.scheduler_metadata.get("container_runtime"),
            "container_runtime_version": record.scheduler_metadata.get(
                "container_runtime_version"
            ),
            "prepared_source_identity": None
            if preparation is None
            else preparation.source_identity,
            "prepared_source_sha256": None
            if preparation is None
            else preparation.source_digest,
            "prepared_image_uri": None
            if preparation is None
            else preparation.image_uri,
            "retry_parent_run_id": parent_id,
        },
    )
    if parent_id is not None:
        lineage = data_dir / LINEAGE_DIRECTORY / f"{record.run.id}.json"
        if lineage.is_file() and not lineage.is_symlink():
            with lineage.open("rb") as source:
                bundle.add(
                    f"{prefix}/retry-lineage.json",
                    source,
                    os.fstat(source.fileno()).st_size,
                )
    artifacts = tuple(
        item
        for item in record.artifacts
        if item.kind
        in {
            ArtifactKind.RAW_RESULT,
            ArtifactKind.OUTPUT_SHARD,
            ArtifactKind.REFERENCE_MANIFEST,
        }
    )
    if include_results and (
        record.run.state
        not in {
            ExecutionState.SUCCEEDED,
            ExecutionState.FAILED,
            ExecutionState.CANCELLED,
        }
        or record.run.retrieval_state is not RetrievalState.SUCCEEDED
        or not any(item.kind is ArtifactKind.RAW_RESULT for item in artifacts)
    ):
        raise RetainedInputError(
            "Materialized result files are unavailable. Fetch the saved Run with --mode copy --extract first."
        )
    root = (
        None
        if record.retrieval_destination is None
        else Path(record.retrieval_destination)
    )
    included = 0

    def result_rows() -> Iterator[dict[str, object]]:
        nonlocal included
        for item in sorted(artifacts, key=lambda artifact: str(artifact.path)):
            path = Path(item.path)
            relative = (
                None
                if root is None or not path.is_relative_to(root)
                else path.relative_to(root)
            )
            member = None
            if include_results and item.kind is ArtifactKind.RAW_RESULT:
                if (
                    root is None
                    or relative is None
                    or not relative.parts
                    or ".." in relative.parts
                ):
                    raise RetainedInputError(
                        "A saved result is outside the recorded materialized destination"
                    )
                member = f"results/{relative.as_posix()}"
                if not bundle.contains(f"{prefix}/{member}"):
                    _add_result(bundle, f"{prefix}/{member}", root, relative, item)
                    included += 1
            yield {
                "kind": item.kind.value,
                "task_id": None if item.task_id is None else str(item.task_id),
                "path": None if relative is None else relative.as_posix(),
                "size_bytes": item.size_bytes,
                "member": member,
            }

    bundle.add_index(f"{prefix}/results.json", "artifacts", result_rows())
    return included


def _add_result(
    bundle: _Bundle, member: str, root: Path, relative: Path, item: Artifact
) -> None:
    path = root
    if root.resolve(strict=True) != root:
        raise RetainedInputError(
            "The materialized result root contains a symbolic link"
        )
    for component in relative.parts:
        path /= component
        if path.is_symlink():
            raise RetainedInputError(
                "A materialized result path contains a symbolic link"
            )
    if not path.is_file():
        raise RetainedInputError("A recorded materialized result file is missing")
    with path.open("rb") as stream:
        status = os.fstat(stream.fileno())
        if not stat.S_ISREG(status.st_mode) or (
            item.size_bytes is not None and item.size_bytes != status.st_size
        ):
            raise RetainedInputError(
                "A materialized result differs from its saved index"
            )
        bundle.add(member, stream, status.st_size)


def _parameter_document(parameter: ParameterSet | None) -> dict[str, object] | None:
    return (
        None
        if parameter is None
        else {"id": parameter.id, "choices": dict(parameter.choices)}
    )
