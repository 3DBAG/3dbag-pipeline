"""Prepare the immutable release tree inside the export edition directory.

Prepares the FlatGeobuf tile index, dashboard Parquet files and pipeline manifest,
and checks the inputs to the staged release archive.
"""

import csv
import json
import os
import shutil
from pathlib import Path

from bag3d.common.resources.executables import GDALResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.version import read_release_identity
from dagster import AssetIn, AssetKey, MetadataValue, Output, asset, get_dagster_logger

from bag3d.export.assets.deploy.target import (
    check_release_tree,
    sha256_file,
)
from bag3d.export.lineage import PUBLISHED_ASSETS, export_key

logger = get_dagster_logger("deploy.release_tree")

_RELEASE_TREE_DEPS = [export_key(name) for name in PUBLISHED_ASSETS]


@asset(
    ins={"export_index": AssetIn(key=AssetKey(("export", "export_index")))},
    deps=[AssetKey(("export", "compressed_tiles"))],
)
def tile_index(
    gdal: GDALResource,
    export_index: Path,
) -> Output[Path]:
    """Build ``tile_index.fgb`` (FlatGeobuf, EPSG:28992) from ``export_index.csv``.

    The CSV carries one row per indexed distribution tile with a WKT polygon
    in EPSG:28992. The FlatGeobuf index is what the staging endpoint harness
    and byte-range clients read; it is produced from the generated index with
    GDAL (OGR VRT over the CSV, then ``ogr2ogr -f FlatGeobuf``).
    """
    export_dir = export_index.parent
    fgb_path = export_dir / "tile_index.fgb"
    fgb_path.unlink(missing_ok=True)
    vrt_path = export_dir / "tile_index.vrt"
    vrt_path.write_text(
        "<OGRVRTDataSource>\n"
        '  <OGRVRTLayer name="tile_index">\n'
        f"    <SrcDataSource>{export_index}</SrcDataSource>\n"
        f"    <SrcLayer>{export_index.stem}</SrcLayer>\n"
        '    <GeometryField encoding="WKT" field="wkt" reportSrcColumn="false"/>\n'
        "    <LayerSRS>EPSG:28992</LayerSRS>\n"
        "  </OGRVRTLayer>\n"
        "</OGRVRTDataSource>\n",
        encoding="utf-8",
    )
    runner = gdal.runner
    result = runner.run(
        "{exe} -f FlatGeobuf -nln tile_index -a_srs EPSG:28992 "
        f"'{fgb_path}' '{vrt_path}'",
        exe_name="ogr2ogr",
        local_path=export_dir,
    )
    if not result.success:
        raise RuntimeError(
            f"ogr2ogr could not build {fgb_path} from {export_index} "
            f"(exit {result.returncode}): {(result.stderr or result.stdout)[-1000:]}"
        )
    vrt_path.unlink(missing_ok=True)
    # Read it back with GDAL and report CRS, extent and the tile IDs.
    info = runner.run(
        "{exe} -ro -al -so -json '{local_path}/tile_index.fgb'",
        exe_name="ogrinfo",
        local_path=export_dir,
    )
    if not info.success:
        raise RuntimeError(
            f"ogrinfo could not read back {fgb_path}: {info.stderr[-500:]}"
        )
    summary = json.loads(info.stdout)
    layers = summary.get("layers", [])
    if not layers:
        raise RuntimeError(f"{fgb_path} has no layers after creation")
    layer = layers[0]
    with export_index.open("r", newline="", encoding="utf-8") as stream:
        tile_ids = [row["tile_id"] for row in csv.DictReader(stream)]
    if not tile_ids:
        raise ValueError(f"{export_index} contains no tile rows")
    feature_count = int(layer.get("featureCount") or 0)
    if feature_count != len(tile_ids):
        raise RuntimeError(
            f"{fgb_path} has {feature_count} features but {export_index} has "
            f"{len(tile_ids)} tile rows; the FlatGeobuf index is incomplete"
        )
    return Output(
        fgb_path,
        metadata={
            "artifact path": MetadataValue.path(fgb_path),
            "sha256": sha256_file(fgb_path),
            "layer": layer.get("name"),
            "geometry type": layer.get("geometryType"),
            "feature count": layer.get("featureCount"),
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
    manifest as ``3dbag-manifest.json`` (enriched with the services revision on
    the gateway during transfer).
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
        AssetKey(("deploy", "tile_index")),
        AssetKey(("deploy", "dashboard_inputs")),
    ],
)
def release_tree(
    metadata: Path,
    file_store: FileStoreResource,
    release_identity: Path,
) -> Output[Path]:
    """Validate the staging inputs before packaging the selected release files."""
    identity = read_release_identity(release_identity)
    export_dir = identity.export_dir(file_store)
    if metadata != export_dir / "metadata.json":
        raise RuntimeError(f"Metadata {metadata} does not belong to {export_dir}")
    missing = check_release_tree(export_dir)
    if missing:
        raise RuntimeError(
            f"release tree {export_dir} is missing required entries: {missing}"
        )
    tiles = sorted(
        p.relative_to(export_dir).as_posix()
        for p in (export_dir / "tiles").rglob("*")
        if p.is_file()
    )
    tilesets = sorted(
        p.relative_to(export_dir).as_posix()
        for p in (export_dir / "ogc3dtiles").rglob("tileset*.json")
    )
    return Output(
        export_dir,
        metadata={
            "release tree": MetadataValue.path(export_dir),
            "edition": identity.edition,
            "tile files": len(tiles),
            "tilesets": MetadataValue.json(tilesets),
            "required entries": "present",
        },
    )
