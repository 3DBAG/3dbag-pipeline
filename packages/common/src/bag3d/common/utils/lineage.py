"""Record release provenance from the Dagster event log."""

import json
import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetRecordsFilter,
    DagsterInstance,
    EventLogRecord,
    JsonMetadataValue,
    MetadataValue,
)
from dagster._core.execution.context.invocation import DirectAssetExecutionContext

from bag3d.common.resources.executables import CommandRunner

INPUTS = "release inputs"
FILES = "output files"
TOOLS = "tool versions"
POINT_CLOUD_SOURCES = "point cloud sources"
ARTIFACT = "output artifact"
INPUT_EVENTS_TAG = "3dbag/input_events"
RELEASE_KEY_TAG = "3dbag/release_key"

RECONSTRUCTION = AssetKey(["reconstruction", "reconstructed_building_models"])
RECONSTRUCTION_INPUT = AssetKey(["input", "reconstruction_input"])
PARTY_WALLS = AssetKey(["party_walls", "building_surfaces"])
FLOORS = AssetKey(["floors_estimation", "save_cjfiles"])


def executing(context: AssetExecutionContext) -> bool:
    """Direct invocation has no Dagster step or input event pointers."""
    return isinstance(context, AssetExecutionContext) and not isinstance(
        context, DirectAssetExecutionContext
    )


def handoff_error(context: AssetExecutionContext, detail: str) -> ValueError:
    release = (
        context.run.tags.get(RELEASE_KEY_TAG)
        or os.getenv("BAG3D_RELEASE_KEY")
        or (context.run.root_run_id or context.run.run_id)
    )
    return ValueError(
        f"{context.asset_key.to_user_string()} for release {release}: {detail}"
    )


@dataclass(frozen=True)
class MaterializationRef:
    asset_key: list[str]
    storage_id: int
    run_id: str
    partition: str | None
    output: dict[str, Any]

    @classmethod
    def from_record(cls, record: EventLogRecord) -> "MaterializationRef":
        materialization = record.asset_materialization
        if materialization is None:
            raise ValueError(
                f"Event {record.storage_id} is missing its materialization"
            )
        return cls(
            list(materialization.asset_key.path),
            record.storage_id,
            record.run_id,
            materialization.partition,
            {
                key: value.value
                for key, value in materialization.metadata.items()
                # Include historical metadata so saved references still resolve.
                if key in {FILES, ARTIFACT, "table revision", "output value"}
            },
        )

    def resolve(self, instance: DagsterInstance) -> EventLogRecord:
        records = instance.fetch_materializations(
            AssetRecordsFilter(AssetKey(self.asset_key), storage_ids=[self.storage_id]),
            limit=1,
        ).records
        if not records or MaterializationRef.from_record(records[0]) != self:
            raise ValueError(
                f"Invalid materialization reference {'/'.join(self.asset_key)} "
                f"partition {self.partition!r}, event {self.storage_id}"
            )
        return records[0]


def input_selection(context: AssetExecutionContext) -> dict[str, Any]:
    raw = context.run.tags.get(INPUT_EVENTS_TAG, "{}")
    try:
        selection = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise handoff_error(context, f"Invalid {INPUT_EVENTS_TAG} JSON") from exc
    if not isinstance(selection, dict):
        raise handoff_error(context, f"Expected an object in {INPUT_EVENTS_TAG}")
    return selection


def select_input(
    context: AssetExecutionContext,
    asset_key: AssetKey,
    *,
    partition: str | None = None,
    storage_id: int | None = None,
) -> MaterializationRef:
    """Use the step's input pointer for a single dependency, or a pinned event."""
    key = asset_key.to_user_string()
    if storage_id is None and partition is None:
        storage_id = input_selection(context).get(key)
        if storage_id is None:
            step = context.get_step_execution_context()
            info = step.maybe_fetch_and_get_input_asset_version_info(asset_key)
            storage_id = info.storage_id if info else None
    if storage_id is not None and (type(storage_id) is not int or storage_id < 1):
        raise handoff_error(
            context,
            f"Invalid event ID for {key} partition {partition!r}: {storage_id!r}",
        )
    records = (
        context.instance.fetch_materializations(
            AssetRecordsFilter(
                asset_key,
                asset_partitions=[partition] if partition is not None else None,
                storage_ids=[storage_id] if storage_id is not None else None,
            ),
            limit=1,
        ).records
        if storage_id is not None or partition is not None
        else []
    )
    if not records:
        raise handoff_error(
            context,
            f"Missing materialization for {key} "
            f"partition {partition!r}, event {storage_id!r}",
        )
    reference = MaterializationRef.from_record(records[0])
    if reference.partition != partition:
        raise handoff_error(
            context, f"Unexpected partition on {key} event {reference.storage_id}"
        )
    return reference


def input_references(
    context: AssetExecutionContext, *inputs: str | AssetKey
) -> list[MaterializationRef]:
    """Record the Dagster events for named inputs or declared dependency keys."""
    if not executing(context):
        return []
    return [
        select_input(
            context,
            context.asset_key_for_input(item) if isinstance(item, str) else item,
        )
        for item in inputs
    ]


def references_metadata(refs: Iterable[MaterializationRef]) -> dict[str, MetadataValue]:
    return {INPUTS: MetadataValue.json([asdict(ref) for ref in refs])}


def walk_references(
    context: AssetExecutionContext, refs: Iterable[MaterializationRef]
) -> list[tuple[MaterializationRef, EventLogRecord]]:
    pending = list(refs)
    resolved: dict[int, tuple[MaterializationRef, EventLogRecord]] = {}
    while pending:
        ref = pending.pop()
        if ref.storage_id in resolved:
            if resolved[ref.storage_id][0] != ref:
                raise handoff_error(
                    context, f"Conflicting references for event {ref.storage_id}"
                )
            continue
        try:
            event = ref.resolve(context.instance)
        except ValueError as exc:
            raise handoff_error(context, str(exc)) from exc
        resolved[ref.storage_id] = (ref, event)
        materialization = event.asset_materialization
        inputs = (
            materialization.metadata.get(INPUTS)
            if materialization is not None
            else None
        )
        if inputs is not None:
            if not isinstance(inputs, JsonMetadataValue) or not isinstance(
                inputs.value, list
            ):
                raise handoff_error(
                    context, f"Invalid inputs on event {ref.storage_id}"
                )
            pending.extend(MaterializationRef(**item) for item in inputs.value)
    return [resolved[key] for key in sorted(resolved)]


def json_fingerprint(value: object) -> str:
    payload = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return sha256(payload.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def files_metadata(paths: Iterable[Path]) -> dict[str, MetadataValue]:
    return {FILES: MetadataValue.json(sorted({str(path.absolute()) for path in paths}))}


def selected_files(
    context: AssetExecutionContext, refs: Iterable[MaterializationRef]
) -> set[Path]:
    files = set()
    for ref in refs:
        if FILES not in ref.output:
            raise handoff_error(
                context,
                f"Missing output files for {'/'.join(ref.asset_key)} "
                f"partition {ref.partition!r}, event {ref.storage_id}",
            )
        # Older materializations stored a path-to-digest mapping.
        for filename in ref.output[FILES]:
            path = Path(filename)
            if path in files:
                raise handoff_error(
                    context, f"Multiple selected materializations provide {path}"
                )
            files.add(path)
    return files


def reconstruction_refs(
    context: AssetExecutionContext, partitions: Iterable[str]
) -> list[MaterializationRef]:
    selected = input_selection(context).get(RECONSTRUCTION.to_user_string())
    if selected is not None and (not isinstance(selected, dict) or not selected):
        raise handoff_error(
            context, "Select reconstruction inputs as a partition-to-event mapping"
        )
    keys = sorted(set(partitions)) if selected is None else sorted(selected)
    if not keys:
        raise handoff_error(context, "No reconstruction partitions were selected")
    return [
        select_input(
            context,
            RECONSTRUCTION,
            partition=key,
            storage_id=selected[key] if selected is not None else None,
        )
        for key in keys
    ]


def artifact_metadata(
    path: Path, files: Iterable[Path] | None = None
) -> dict[str, MetadataValue]:
    """Record where to find an artifact and its files."""
    metadata: dict[str, MetadataValue] = {
        ARTIFACT: MetadataValue.json({"path": str(path.absolute())})
    }
    if files is not None:
        metadata["artifact files"] = MetadataValue.json(
            [str(entry.absolute()) for entry in files]
        )
    return metadata


def artifact_files(
    context: AssetExecutionContext, ref: MaterializationRef
) -> list[Path]:
    if ARTIFACT not in ref.output:
        raise handoff_error(
            context,
            f"Missing artifact path on {'/'.join(ref.asset_key)} "
            f"event {ref.storage_id}",
        )
    event = ref.resolve(context.instance)
    materialization = event.asset_materialization
    assert materialization is not None
    listed = materialization.metadata.get("artifact files")
    if listed is not None:
        if not isinstance(listed, JsonMetadataValue) or not isinstance(
            listed.value, list
        ):
            raise handoff_error(
                context, f"Invalid artifact file list on event {ref.storage_id}"
            )
        return [Path(item) for item in listed.value]
    path = Path(ref.output[ARTIFACT]["path"])
    return (
        [entry for entry in path.rglob("*") if entry.is_file()]
        if path.is_dir()
        else [path]
    )


@contextmanager
def file_selection(
    context: AssetExecutionContext,
    root: Path,
    refs: Iterable[MaterializationRef],
) -> Iterator[Path]:
    """Expose exactly the selected files to directory readers and native indexes."""
    files = selected_files(context, refs)
    with TemporaryDirectory(prefix=".release-input-", dir=root.parent) as directory:
        snapshot = Path(directory)
        for path in files:
            if not path.is_relative_to(root):
                raise handoff_error(context, f"Selected file {path} is outside {root}")
            destination = snapshot / path.relative_to(root)
            destination.parent.mkdir(parents=True, exist_ok=True)
            os.link(path, destination)
        yield snapshot


def tool_version(
    runner: CommandRunner, name: str, flag: str = "--version"
) -> str | None:
    try:
        version = runner.version(name, version_cmd=flag)
    except (OSError, RuntimeError, ValueError):
        return None
    return (version.strip() or None) if isinstance(version, str) else None
