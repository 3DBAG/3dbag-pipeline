import gzip
import json
import zipfile
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from os import getenv
from pathlib import Path
from shutil import copyfile, copyfileobj
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from bag3d.common.resources.executables import CommandRunner, GDALResource
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.version import write_json_atomic
from bag3d.common.utils.lineage import (
    TOOLS,
    artifact_metadata,
    artifact_revision,
    handoff_error,
    executing,
    references_metadata,
    select_input,
    tool_version,
    verify_artifact,
)
from bag3d.common.utils.files import (
    read_nonempty_quadtree_leaves,
    tile_basename,
    tile_sidecars,
)
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Config,
    MetadataValue,
    Output,
    asset,
    get_dagster_logger,
)
from pydantic import Field

from bag3d.export.assets.export.metadata import read_indexed_tile_ids
from bag3d.export.lineage import (
    CITYJSON,
    GPKG,
    IFC,
    INDEX,
    NATIONAL,
    OBJ,
    QUADTREE,
    export_inputs,
    export_key,
    quadtree_export_dir,
)

logger = get_dagster_logger("export.archive")


def _run_geopackage_command(
    runner: CommandRunner, executable: str, command: list[str], operation: str
) -> None:
    try:
        result = runner.run(" ".join(command), exe_name=executable, logger=logger)
    except Exception as exc:
        raise RuntimeError(f"Could not run {executable} to {operation}. {exc}") from exc
    if not result.success:
        detail = (
            result.stderr.strip() or result.stdout.strip() or "no diagnostic output"
        )
        raise RuntimeError(
            f"{executable} could not {operation} (exit {result.returncode}). {detail[-1000:]}"
        )


@asset(
    ins={"merged_quadtree": AssetIn(key=AssetKey(("export", "merged_quadtree")))},
    deps={AssetKey(("export", "reconstruction_output_gpkg"))},
)
def geopackage(
    context: AssetExecutionContext,
    gdal: GDALResource,
    merged_quadtree: Path,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """GeoPackage of the whole Netherlands, containing all 3D BAG layers."""
    path_export_dir = quadtree_export_dir(merged_quadtree)
    with export_inputs(context, GPKG, **{QUADTREE: merged_quadtree}) as refs:
        path_tiles_dir = path_export_dir / tiles_dir.name
        path_nl = path_export_dir.joinpath("3dbag_nl.gpkg")

        # Remove existing
        path_nl.unlink(missing_ok=True)

        leaf_ids = [
            tile_id for tile_id, _ in read_nonempty_quadtree_leaves(merged_quadtree)
        ]
        logger.info(
            "Building %s from %d nonempty leaves in %s using tiles under %s",
            path_nl,
            len(leaf_ids),
            merged_quadtree,
            path_tiles_dir,
        )
        # Find the first leaf that actually has exported data
        first_i_with_data = None
        for i, lid in enumerate(leaf_ids):
            path_first = tile_basename(path_tiles_dir, lid).with_suffix(".gpkg")
            if path_first.is_file():
                first_i_with_data = i
                break
        if first_i_with_data is None:
            raise ValueError(
                f"Did not find any .gpkg file under {path_tiles_dir} for the "
                f"{len(leaf_ids)} nonempty leaves in {merged_quadtree}. "
                "Check export/reconstruction_output_gpkg and verify the tile paths "
                "before running compression."
            )

        # Init the gpkg-s so that we can append to them later
        lid = leaf_ids[first_i_with_data]
        first_path_with_data = tile_basename(path_tiles_dir, lid).with_suffix(".gpkg")
        cmd = [
            "OGR_SQLITE_SYNCHRONOUS=OFF",
            "{exe}",
            "-gt",
            "65536",
            "-lco",
            "SPATIAL_INDEX=NO",
            "-f",
            "GPKG",
            str(path_nl),
            str(first_path_with_data),
        ]
        runner = gdal.runner
        _run_geopackage_command(
            runner, "ogr2ogr", cmd, f"initialize {path_nl} from {first_path_with_data}"
        )

        nr_failed = first_i_with_data
        failed_sample = leaf_ids[: min(first_i_with_data, 10)]
        failure_details = [
            f"{lid}: {tile_basename(path_tiles_dir, lid).with_suffix('.gpkg')} was missing"
            for lid in failed_sample
        ]
        for lid in leaf_ids[first_i_with_data + 1 :]:
            path_with_data = tile_basename(path_tiles_dir, lid).with_suffix(".gpkg")
            cmd = [
                "OGR_SQLITE_SYNCHRONOUS=OFF",
                "{exe}",
                "-gt",
                "65536",
                "-lco",
                "SPATIAL_INDEX=NO",
                "-append",
                "-f",
                "GPKG",
                str(path_nl),
                str(path_with_data),
            ]
            try:
                _run_geopackage_command(
                    runner,
                    "ogr2ogr",
                    cmd,
                    f"append tile {lid} ({path_with_data}) to {path_nl}",
                )
            except RuntimeError as exc:
                nr_failed += 1
                if len(failed_sample) < 10:
                    failed_sample.append(lid)
                    failure_details.append(str(exc)[:500])

        if nr_failed:
            logger.warning(
                "%s is missing %d of %d GeoPackage tiles. Check "
                "export/reconstruction_output_gpkg and the ogr2ogr logs before publishing. "
                "Up to 10 failures: %s",
                path_nl,
                nr_failed,
                len(leaf_ids),
                " | ".join(failure_details),
            )

        layers = [
            "pand",
            "lod12_2d",
            "lod12_3d",
            "lod13_2d",
            "lod13_3d",
            "lod22_2d",
            "lod22_3d",
        ]
        for name_layer in layers:
            cmd = [
                "OGR_SQLITE_SYNCHRONOUS=OFF",
                "{exe}",
                "-sql",
                f"\"SELECT CreateSpatialIndex('{name_layer}','geom')\"",
                str(path_nl),
            ]
            _run_geopackage_command(
                runner,
                "ogrinfo",
                cmd,
                f"create the spatial index for {name_layer} in {path_nl}",
            )

        path_nl_zip = path_nl.with_suffix(".gpkg.zip")
        # Remove existing
        path_nl_zip.unlink(missing_ok=True)
        cmd = ["{exe}", "--junk-paths", str(path_nl_zip), str(path_nl)]
        _run_geopackage_command(
            runner, "sozip", cmd, f"compress {path_nl} into {path_nl_zip}"
        )

        metadata = {
            "artifact path": MetadataValue.path(path_nl_zip),
            "quadtree": MetadataValue.path(merged_quadtree),
            "expected tiles": len(leaf_ids),
            "nr_failed": nr_failed,
            "sample of failed tile IDs": MetadataValue.json(failed_sample),
        }
        metadata["size uncompressed [Gb]"] = path_nl.stat().st_size * 1e-9
        metadata["size compressed [Gb]"] = path_nl_zip.stat().st_size * 1e-9
        path_nl.unlink(missing_ok=True)

    metadata.update(
        {
            **artifact_metadata(path_nl_zip),
            **references_metadata(refs),
            TOOLS: MetadataValue.json({"gdal": tool_version(gdal.runner, "ogr2ogr")}),
        }
    )
    return Output(path_nl_zip, metadata=metadata)


def compress_files(input_tile_path: tuple[str, Path]) -> dict[str, Path]:
    tile_id, tiles_dir = input_tile_path
    try:
        return _compress_files(tile_id, tiles_dir)
    except (OSError, ValueError, zipfile.BadZipFile) as exc:
        raise RuntimeError(
            f"Could not compress tile {tile_id} under {tiles_dir}. "
            "Check the source files and output archives for this tile."
        ) from exc


def _tile_formats(basename: Path) -> dict[str, tuple[Path, tuple[Path, ...]]]:
    cityjson = basename.with_suffix(".city.json")
    gpkg = basename.with_suffix(".gpkg")
    return {
        "CityJSON": (basename.with_suffix(".city.json.gz"), (cityjson,)),
        "GeoPackage": (basename.with_suffix(".gpkg.gz"), (gpkg,)),
        "OBJ": (
            basename.with_name(f"{basename.name}-obj.zip"),
            tile_sidecars(basename, ".obj", ".mtl"),
        ),
        "IFC": (
            basename.with_name(f"{basename.name}-ifc.zip"),
            tile_sidecars(basename, ".ifc"),
        ),
    }


def _compress_files(
    tile_id: str, tiles_dir: Path, *, remove_sources: bool = True
) -> dict[str, Path]:
    basename = tile_basename(tiles_dir, tile_id)
    missing = {}
    for data_format, (target, candidates) in _tile_formats(basename).items():
        sources = [path for path in candidates if path.is_file()]
        if not sources:
            if not remove_sources:
                target.unlink(missing_ok=True)
            if not target.is_file():
                missing[data_format] = basename
            continue
        resume_zip = remove_sources and target.suffix == ".zip" and target.is_file()
        if not (resume_zip and data_format == "OBJ"):
            with TemporaryDirectory(dir=target.parent) as directory:
                pending = Path(directory) / target.name
                if target.suffix == ".gz":
                    with (
                        sources[0].open("rb") as source,
                        gzip.open(pending, "wb") as stream,
                    ):
                        copyfileobj(source, stream)
                else:
                    if resume_zip:
                        copyfile(target, pending)
                    with ZipFile(
                        pending,
                        "a" if resume_zip else "w",
                        compression=zipfile.ZIP_DEFLATED,
                        compresslevel=9,
                    ) as archive:
                        existing = set(archive.namelist())
                        for source in sorted(sources):
                            if source.name not in existing:
                                archive.write(source, arcname=source.name)
                pending.replace(target)
        if remove_sources:
            for source in sources:
                source.unlink()
    return missing


def _compress_selected_files(input_tile_path: tuple[str, Path]) -> dict[str, Path]:
    tile_id, tiles_dir = input_tile_path
    return _compress_files(tile_id, tiles_dir, remove_sources=False)


class CompressionConfig(Config):
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_ARCHIVE", "1")),
        description="ProcessPoolExecutor max_workers for compression",
    )


@asset(
    deps={
        AssetKey(("export", "geopackage")),
        AssetKey(("export", "reconstruction_output_cityjson")),
        AssetKey(("export", "reconstruction_output_gpkg")),
        AssetKey(("export", "reconstruction_output_ifc")),
        AssetKey(("export", "reconstruction_output_obj")),
    },
    pool="compression",
)
def compressed_tiles(
    context: AssetExecutionContext,
    config: CompressionConfig,
    file_store: FileStoreResource,
    export_index: Path,
    tiles_dir: TilesDirResource,
) -> Output[None]:
    """Each format is gzipped individually in each tile, for better transfer over the
    web. The OBJ files are collected into a single .zip file."""
    path_export_dir = export_index.parent
    path_tiles_dir = path_export_dir / tiles_dir.name
    tile_ids = read_indexed_tile_ids(export_index)
    inputs = (INDEX, NATIONAL, CITYJSON, GPKG, IFC, OBJ)
    refs = (
        [select_input(context, export_key(name)) for name in inputs]
        if executing(context)
        else []
    )
    receipt_path = (
        file_store.create_subdir("release-state")
        / f"archives-{path_export_dir.name}.json"
    )
    receipt = (
        json.loads(receipt_path.read_text(encoding="utf-8"))
        if refs and receipt_path.is_file()
        else {}
    )
    selected_ids = [ref.storage_id for ref in refs]
    if receipt and receipt["events"] == selected_ids:
        archives = [Path(path) for path in receipt["files"]]
        if all(path.is_file() for path in archives) and (
            artifact_revision(path_tiles_dir, archives) == receipt["artifact"]
        ):
            verify_artifact(context, refs[0], export_index)
            verify_artifact(context, refs[1])
            _remove_sources(tile_ids, path_tiles_dir, receipt["sources"])
            return _archive_output(
                path_tiles_dir,
                export_index,
                tile_ids,
                archives,
                receipt["missing"],
                refs,
            )
        # Rebuild from source files only if they still match the selected materializations.

    logger.info("Compressing %d indexed tiles from %s", len(tile_ids), export_index)
    source_paths = {}
    for ref in refs:
        selected = verify_artifact(
            context, ref, export_index if ref == refs[0] else None
        )
        if ref.asset_key[-1] in (CITYJSON, GPKG, IFC, OBJ):
            source_paths.update(
                {str(path): artifact_revision(path)["revision"] for path in selected}
            )

    if refs:
        for tile_id in tile_ids:
            basename = tile_basename(path_tiles_dir, tile_id)
            for _, files in _tile_formats(basename).values():
                for path in files:
                    if path.is_file() and str(path) not in source_paths:
                        raise handoff_error(
                            context,
                            f"Unexpected tile source outside selected inputs: {path}",
                        )

    worker = _compress_selected_files if refs else compress_files
    missing_counts: Counter[str] = Counter()
    with ProcessPoolExecutor(max_workers=config.concurrency) as executor:
        for missing in executor.map(
            worker, ((tile_id, path_tiles_dir) for tile_id in tile_ids)
        ):
            missing_counts.update(missing.keys())
    if missing_counts:
        logger.warning("Missing export inputs by format: %s", dict(missing_counts))

    archives = [
        target
        for tile_id in tile_ids
        for target, _ in _tile_formats(tile_basename(path_tiles_dir, tile_id)).values()
        if target.is_file()
    ]
    if refs:
        for ref in refs:
            verify_artifact(context, ref)
        write_json_atomic(
            receipt_path,
            {
                "events": selected_ids,
                "artifact": artifact_revision(path_tiles_dir, archives),
                "files": [str(path) for path in archives],
                "sources": source_paths,
                "missing": dict(missing_counts),
            },
        )
        _remove_sources(tile_ids, path_tiles_dir, source_paths)
    return _archive_output(
        path_tiles_dir, export_index, tile_ids, archives, dict(missing_counts), refs
    )


def _remove_sources(
    tile_ids: list[str], tiles_dir: Path, revisions: dict[str, str]
) -> None:
    for tile_id in tile_ids:
        for _, paths in _tile_formats(tile_basename(tiles_dir, tile_id)).values():
            for path in paths:
                if (
                    path.is_file()
                    and revisions.get(str(path)) == artifact_revision(path)["revision"]
                ):
                    path.unlink()


def _archive_output(
    tiles_dir, export_index, tile_ids, archives, missing, refs
) -> Output[None]:
    return Output(
        None,
        metadata={
            "artifact path": MetadataValue.path(tiles_dir),
            **artifact_metadata(tiles_dir, archives),
            **references_metadata(refs),
            "export index": MetadataValue.path(export_index),
            "tiles processed": len(tile_ids),
            "missing inputs by format": MetadataValue.json(missing),
        },
    )
