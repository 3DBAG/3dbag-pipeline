"""Lineage for the export job and its on-disk publication artifacts."""

import json
from dataclasses import asdict
from fcntl import LOCK_EX, flock
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.version import ReleaseIdentity, write_json_atomic
from bag3d.common.utils.durable import from_durable_mapping
from bag3d.common.utils.lineage import (
    FLOORS,
    handoff_error,
    input_selection,
    MaterializationRef,
    executing,
    select_input,
    verify_artifact,
)
from dagster import AssetExecutionContext, AssetKey

CITYJSON = "reconstruction_output_cityjson"
QUADTREE = "merged_quadtree"
OBJ = "reconstruction_output_obj"
GPKG = "reconstruction_output_gpkg"
IFC = "reconstruction_output_ifc"
INDEX = "export_index"
ARCHIVES = "compressed_tiles"
FEATURES = "feature_evaluation"
NATIONAL = "geopackage"
VALIDATION = "compressed_tiles_validation"
TILESETS = tuple(
    f"reconstruction_output_3dtiles_{lod}" for lod in ("lod12", "lod13", "lod22")
)
PUBLISHED_ASSETS = (
    QUADTREE,
    INDEX,
    ARCHIVES,
    FEATURES,
    NATIONAL,
    VALIDATION,
    *TILESETS,
)
# The release inventory: the top-level files that belong to a release staging
# directory. A staging directory must contain all of them before it can be
# packaged. Retired files must not be present at all — e.g. the legacy
# metadata.gpkg is explicitly excluded from every release.
RELEASE_FILES = (
    "metadata.json",
    "export_index.csv",
    "validate_compressed_files.csv",
    "validate_3dtiles.csv",
    "validation_coverage.json",
    "reconstructed_features.csv",
    "3dbag_nl.gpkg.zip",
    "debug/quadtree.tsv",
)
RETIRED_FILES = {"metadata.gpkg", "not_reconstructed_buildings.txt"}


def export_key(name: str) -> AssetKey:
    return AssetKey(["export", name])


def export_artifact_files(
    context: AssetExecutionContext, ref: MaterializationRef, path: Path | None = None
) -> list[Path]:
    # Keep the recorded archive inventory while allowing repairs to those files.
    return verify_artifact(
        context,
        ref,
        path,
        check_revision=ref.asset_key
        not in [["export", name] for name in (ARCHIVES, *TILESETS)],
    )


@contextmanager
def export_inputs(
    context: AssetExecutionContext, *names: str, **paths: Path
) -> Iterator[list[MaterializationRef]]:
    if not executing(context):
        yield []
        return
    inputs = {**dict.fromkeys(names), **paths}
    refs = [select_input(context, export_key(name)) for name in inputs]
    for ref, path in zip(refs, inputs.values(), strict=True):
        export_artifact_files(context, ref, path)
    yield refs
    for ref, path in zip(refs, inputs.values(), strict=True):
        export_artifact_files(context, ref, path)


def quadtree_export_dir(quadtree: Path) -> Path:
    return (
        quadtree.parent.parent if quadtree.parent.name == "debug" else quadtree.parent
    )


def release_floors(
    context: AssetExecutionContext,
    identity: ReleaseIdentity,
    file_store: FileStoreResource,
) -> MaterializationRef:
    """Pin the selected floors event across export runs for this release."""
    directory = file_store.create_subdir("release-state")
    path = directory / f"inputs-{identity.release_key}.json"
    with path.with_suffix(".lock").open("a", encoding="utf-8") as lock:
        flock(lock, LOCK_EX)
        pinned = input_selection(context).get(FLOORS.to_user_string())
        if path.is_file():
            ref = from_durable_mapping(
                MaterializationRef,
                json.loads(path.read_text(encoding="utf-8")),
                source=str(path),
            )
            if ref.asset_key != list(FLOORS.path) or (
                pinned is not None and pinned != ref.storage_id
            ):
                raise handoff_error(context, f"Floor selection conflicts with {path}")
            ref.resolve(context.instance)
            return ref
        ref = select_input(context, FLOORS)
        write_json_atomic(path, asdict(ref))
        return ref
