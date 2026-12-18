"""Prepare and validate the exact file inventory for an immutable release bundle."""

import csv
import json
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from bag3d.common.resources.executables import GDALResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.version import read_release_identity
from bag3d.common.utils.durable import from_durable_mapping
from bag3d.common.utils.lineage import (
    INPUTS,
    MaterializationRef,
    handoff_error,
    references_metadata,
    select_input,
    sha256_file,
    verify_artifact,
)
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    MetadataValue,
    Output,
    asset,
)

from bag3d.export.lineage import (
    PUBLISHED_ASSETS,
    RELEASE_FILES,
    RETIRED_FILES,
    export_artifact_files,
    export_key,
)

BUNDLE_FILES = (
    "3dbag-manifest.json",
    "tile_index.fgb",
    "validate_compressed_files.parquet",
    "reconstructed_features.parquet",
)

_RELEASE_TREE_DEPS = [export_key(name) for name in PUBLISHED_ASSETS]


@asset(
    ins={"export_index": AssetIn(key=AssetKey(("export", "export_index")))},
    deps=[AssetKey(("export", "compressed_tiles_validation"))],
)
def tile_index(
    gdal: GDALResource,
    export_index: Path,
) -> Output[Path]:
    """Build ``tile_index.fgb`` (FlatGeobuf, EPSG:28992) with download URLs and hashes.

    Join the per-format URLs and SHA-256 hashes in ``validate_compressed_files.csv``
    to the tile attributes and WKT polygons in ``export_index.csv`` by tile ID.
    """
    export_dir = export_index.parent
    validation_path = export_dir / "validate_compressed_files.csv"
    with validation_path.open(newline="", encoding="utf-8") as stream:
        validation = csv.DictReader(stream)
        validation_fields = [
            field
            for field in (validation.fieldnames or [])
            if field.endswith(("_download", "_sha256"))
        ]
        validation_by_tile = {
            row["tile_id"]: {field: row[field] for field in validation_fields}
            for row in validation
        }

    fgb_path = export_dir / "tile_index.fgb"
    tile_ids = []
    with TemporaryDirectory(prefix="tile_index_", dir=export_dir) as directory:
        work_dir = Path(directory)
        with (
            export_index.open(newline="", encoding="utf-8") as source,
            (work_dir / "joined_index.csv").open(
                "w", newline="", encoding="utf-8"
            ) as target,
        ):
            index = csv.DictReader(source)
            writer = csv.DictWriter(
                target, [*(index.fieldnames or []), *validation_fields]
            )
            writer.writeheader()
            for row in index:
                tile_id = row["tile_id"]
                tile_ids.append(tile_id)
                writer.writerow({**row, **validation_by_tile.get(tile_id, {})})

        if not tile_ids:
            raise ValueError(f"{export_index} contains no tile rows")

        runner = gdal.runner
        result = runner.run(
            "{exe} -f FlatGeobuf -nln tile_index -a_srs EPSG:28992 "
            "-oo GEOM_POSSIBLE_NAMES=wkt -oo KEEP_GEOM_COLUMNS=NO "
            "'{local_path}/tile_index.fgb' '{local_path}/joined_index.csv'",
            exe_name="ogr2ogr",
            local_path=work_dir,
        )
        if not result.success:
            raise RuntimeError(
                f"ogr2ogr could not build {fgb_path} from {export_index} "
                f"(exit {result.returncode}): {(result.stderr or result.stdout)[-1000:]}"
            )

        info = runner.run(
            "{exe} -ro -al -so -json '{local_path}/tile_index.fgb'",
            exe_name="ogrinfo",
            local_path=work_dir,
        )
        if not info.success:
            raise RuntimeError(
                f"ogrinfo could not read back {fgb_path}: {info.stderr[-500:]}"
            )
        layer = json.loads(info.stdout)["layers"][0]
        if layer["featureCount"] != len(tile_ids):
            raise RuntimeError(
                f"{fgb_path} has {layer['featureCount']} features but {export_index} "
                f"has {len(tile_ids)} tile rows"
            )
        (work_dir / "tile_index.fgb").replace(fgb_path)

    return Output(
        fgb_path,
        metadata={
            "artifact path": MetadataValue.path(fgb_path),
            "sha256": sha256_file(fgb_path),
            "layer": layer.get("name"),
            "geometry type": layer.get("geometryType"),
            "feature count": layer["featureCount"],
            "extent": MetadataValue.json(layer.get("extent")),
            "tile ids": MetadataValue.json(tile_ids),
        },
    )


@asset(
    ins={"metadata": AssetIn(key_prefix="export")},
    deps=[
        AssetKey(("export", "compressed_tiles_validation")),
        AssetKey(("export", "feature_evaluation")),
    ],
)
def dashboard_inputs(metadata: Path) -> Output[dict[str, Path]]:
    """Write the dashboard input files into the edition directory.

    Converts ``validate_compressed_files.csv`` and
    ``reconstructed_features.csv`` to the Parquet files the dashboard loads
    (same columns, real dashboard input schema) and copies the pipeline
    manifest unchanged as ``3dbag-manifest.json``.
    """
    import pyarrow.csv as pacsv
    import pyarrow.parquet as pq

    export_dir = metadata.parent
    outputs: dict[str, Path] = {}
    for csv_name in ("validate_compressed_files.csv", "reconstructed_features.csv"):
        source = export_dir / csv_name
        target = source.with_suffix(".parquet")
        if not source.is_file():
            raise FileNotFoundError(
                f"{source} is missing; materialize the export validation assets first"
            )
        table = pacsv.read_csv(source)
        pq.write_table(table, target)
        outputs[target.name] = target
    manifest_source = os.environ.get("BAG3D_MANIFEST_PATH")
    if not manifest_source:
        raise RuntimeError("BAG3D_MANIFEST_PATH is not set in the export container")
    manifest_target = export_dir / "3dbag-manifest.json"
    shutil.copyfile(manifest_source, manifest_target)
    outputs[manifest_target.name] = manifest_target
    return Output(
        outputs,
        metadata={
            name: {
                "artifact path": str(path),
                "sha256": sha256_file(path),
                "size": path.stat().st_size,
            }
            for name, path in outputs.items()
        },
    )


@asset(
    ins={
        "metadata": AssetIn(key_prefix="export"),
        "release_identity": AssetIn(key_prefix="export"),
    },
    deps=_RELEASE_TREE_DEPS
    + [
        AssetKey(("bundle", "tile_index")),
        AssetKey(("bundle", "dashboard_inputs")),
    ],
)
def release_tree(
    context: AssetExecutionContext,
    metadata: Path,
    file_store: FileStoreResource,
    release_identity: Path,
) -> Output[dict[str, Path]]:
    """Bind the bundle to the finalized metadata and its recorded export inputs."""
    identity = read_release_identity(release_identity)
    export_dir = identity.export_dir(file_store)
    if metadata != export_dir / "metadata.json":
        raise handoff_error(
            context, f"Metadata {metadata} does not belong to {export_dir}"
        )
    # The release inventory is fixed: a staging directory must contain every
    # release file and no retired file (e.g. a stale metadata.gpkg).
    retired_present = sorted(
        name for name in RETIRED_FILES if (export_dir / name).exists()
    )
    if retired_present:
        raise handoff_error(
            context,
            f"Retired files are present in {export_dir}: {retired_present}. "
            "Remove them before bundling the release.",
        )
    missing_release_files = sorted(
        name
        for name in (*RELEASE_FILES, *BUNDLE_FILES)
        if not (export_dir / name).is_file()
    )
    if missing_release_files:
        raise handoff_error(
            context,
            f"Missing required release artifacts in {export_dir}: "
            f"{missing_release_files}. Rerun the export stage for this release.",
        )
    coverage_path = export_dir / "validation_coverage.json"
    coverage = json.loads(coverage_path.read_text(encoding="utf-8"))
    publishable_failures = coverage.get("validation failures by format", {})
    if any(publishable_failures.values()):
        context.log.warning(
            "Release %s has validation failures that are reported in %s: %s",
            identity.edition,
            coverage_path,
            publishable_failures,
        )
    metadata_ref = select_input(context, export_key("metadata"))
    verify_artifact(context, metadata_ref, metadata)
    citation = json.loads(metadata.read_text(encoding="utf-8"))["identificationInfo"][
        "citation"
    ]
    if (citation["edition"], citation["identifier"]) != (
        identity.edition,
        identity.uuid,
    ):
        raise handoff_error(
            context, "Final metadata edition or UUID differs from release identity"
        )
    receipt_path = (
        file_store.path / "release-state" / f"metadata-{identity.release_key}.json"
    )
    if not receipt_path.is_file():
        raise handoff_error(
            context, f"Missing finalized release state at {receipt_path}"
        )
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if receipt["metadata sha256"] != sha256_file(metadata):
        raise handoff_error(
            context, f"Final metadata differs from release state at {receipt_path}"
        )
    final_event = metadata_ref.resolve(context.instance).asset_materialization
    assert final_event is not None
    if final_event.metadata[INPUTS].value != receipt["references"]:
        raise handoff_error(
            context, f"Final metadata references differ from {receipt_path}"
        )
    refs = [
        from_durable_mapping(MaterializationRef, record, source=str(receipt_path))
        for record in receipt["references"]
    ]
    if {tuple(ref.asset_key) for ref in refs} != {
        ("export", name) for name in PUBLISHED_ASSETS
    }:
        raise handoff_error(context, "Incomplete references in finalized release state")

    # Package the exact selected archive files. The tiles directory can still contain
    # artifacts from earlier exports of a different distribution grid.
    files = set()
    for ref in refs:
        files.update(export_artifact_files(context, ref))
    files.update(export_dir / name for name in BUNDLE_FILES)
    if not all(path.is_relative_to(export_dir) for path in files):
        raise handoff_error(context, f"Selected files are outside {export_dir}")

    paths = release_paths(export_dir, files | {metadata})
    missing = set(RELEASE_FILES).difference(paths)
    if missing:
        raise handoff_error(
            context, f"Files absent from finalized inventory: {sorted(missing)}"
        )
    if not any(
        key.startswith("tiles/") and key.endswith(".city.json.gz") for key in paths
    ):
        raise handoff_error(context, "No selected CityJSON tiles")
    if not any(key.startswith("cesium3dtiles/") for key in paths):
        raise handoff_error(context, "No selected 3D Tiles")
    return Output(
        paths,
        metadata={
            "edition": identity.edition,
            "UUID": identity.uuid,
            "file count": len(paths),
            "validation coverage": MetadataValue.json(coverage),
            **references_metadata([metadata_ref, *refs]),
        },
    )


def release_paths(export_dir: Path, files: set[Path]) -> dict[str, Path]:
    selected = {}
    for path in sorted(files):
        if (
            not path.is_file()
            or path.is_symlink()
            or path.resolve() != export_dir.resolve() / path.relative_to(export_dir)
            or ".." in path.parts
        ):
            raise ValueError(f"Unsafe release file {path}")
        relative = path.relative_to(export_dir)
        if relative.parts[0] == "ogc3dtiles":
            relative = Path("cesium3dtiles", *relative.parts[1:])
        key = relative.as_posix()
        if key in selected:
            raise ValueError(f"Duplicate release key {key}")
        selected[key] = path
    return selected
