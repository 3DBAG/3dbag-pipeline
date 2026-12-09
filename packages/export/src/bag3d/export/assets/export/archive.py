import gzip
import json
import zipfile
import zlib
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from os import getenv
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory
from typing import Literal
from zipfile import ZipFile

from bag3d.common.resources.executables import CommandRunner, GDALResource
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.version import write_json_atomic
from bag3d.common.utils.files import (
    read_nonempty_quadtree_leaves,
    tile_basename,
    tile_sidecars,
)
from bag3d.common.utils.lineage import (
    TOOLS,
    artifact_metadata,
    artifact_revision,
    executing,
    handoff_error,
    references_metadata,
    select_input,
    tool_version,
    verify_artifact,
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


@dataclass(frozen=True)
class TileFormat:
    """The archive layout of one distribution format for a single tile."""

    name: str
    target: Path
    candidates: tuple[Path, ...]
    kind: Literal["gzip", "zip"]
    required: frozenset[str] = frozenset()
    allowed: Callable[[str], bool] | None = None


def _is_mtl_member(name: str) -> bool:
    return name.endswith(".mtl")


def _ifc_lods() -> tuple[str, ...]:
    from bag3d.export.ifc.convert import LODS

    return tuple(LODS)


def _tile_formats(basename: Path) -> dict[str, TileFormat]:
    name = basename.name
    cityjson = basename.with_suffix(".city.json")
    gpkg = basename.with_suffix(".gpkg")
    return {
        "CityJSON": TileFormat(
            "CityJSON",
            basename.with_suffix(".city.json.gz"),
            (cityjson,),
            "gzip",
            frozenset({cityjson.name}),
        ),
        "GeoPackage": TileFormat(
            "GeoPackage",
            basename.with_suffix(".gpkg.gz"),
            (gpkg,),
            "gzip",
            frozenset({gpkg.name}),
        ),
        "OBJ": TileFormat(
            "OBJ",
            basename.with_name(f"{name}-obj.zip"),
            tile_sidecars(basename, ".obj", ".mtl"),
            "zip",
            frozenset(f"{name}-lod{lod}.obj" for lod in ("12", "13", "22")),
            _is_mtl_member,
        ),
        "IFC": TileFormat(
            "IFC",
            basename.with_name(f"{name}-ifc.zip"),
            tile_sidecars(basename, ".ifc"),
            "zip",
            frozenset(f"{name}-{lod}.ifc" for lod in _ifc_lods()),
        ),
    }


def _compress_files(
    tile_id: str, tiles_dir: Path, *, remove_sources: bool = True
) -> dict[str, Path]:
    basename = tile_basename(tiles_dir, tile_id)
    missing = {}
    for data_format, fmt in _tile_formats(basename).items():
        sources = [path for path in fmt.candidates if path.is_file()]
        if not _compress_format(fmt, sources, remove_sources=remove_sources):
            missing[data_format] = basename
    return missing


def _compress_format(
    fmt: TileFormat, sources: list[Path], *, remove_sources: bool
) -> bool:
    """Build ``fmt.target`` from the available sources, or resume an earlier build.

    The archive is always written fresh from a complete set of sources into a
    temporary file, verified, and only then renamed over the destination, so
    re-exporting a tile replaces the previous archive instead of appending to it.
    Sources are deleted only after a verified replacement is in place.

    When the sources are incomplete, an existing archive is reused only if it is
    complete and the remaining sources match its contents (an interrupted cleanup);
    an empty, partial or corrupt archive is removed and the format reported missing.

    Returns True when the tile has a complete archive, False when inputs are absent.
    """
    available = {
        path.name: path
        for path in sources
        if path.name in fmt.required or (fmt.allowed and fmt.allowed(path.name))
    }
    unexpected = sorted(path.name for path in sources if path.name not in available)
    if unexpected:
        logger.warning(
            "Ignoring %s files that are not part of the expected archive for tile %s: %s",
            fmt.name,
            fmt.target.name,
            ", ".join(unexpected),
        )

    if fmt.required <= set(available):
        _build_archive(fmt, available)
        if remove_sources:
            for source in available.values():
                source.unlink()
        return True

    if not remove_sources:
        # A selected export must only ever publish archives built from its verified
        # inputs; never fall back to an archive from an earlier selection.
        fmt.target.unlink(missing_ok=True)
        return False

    if _archive_problem(fmt.target, fmt) is None:
        # A complete archive whose sources were only partially removed: finish the
        # interrupted cleanup instead of reporting the inputs as missing.
        if _members_match(fmt, available):
            for source in available.values():
                source.unlink()
            return True
        # The archive is complete but no longer matches the (partial) sources, so
        # keep it out of the rebuild and report the format as missing.
        return False
    # Never treat an empty or partial archive as an existing one.
    fmt.target.unlink(missing_ok=True)
    return False


def _build_archive(fmt: TileFormat, available: dict[str, Path]) -> None:
    """Write and verify the archive, then atomically replace the destination."""
    with TemporaryDirectory(
        prefix=f".{fmt.target.name}-", dir=fmt.target.parent
    ) as directory:
        pending = Path(directory) / fmt.target.name
        if fmt.kind == "gzip":
            source = next(iter(available.values()))
            with source.open("rb") as stream, gzip.open(pending, "wb") as out:
                copyfileobj(stream, out)
        else:
            with ZipFile(
                pending,
                "w",
                compression=zipfile.ZIP_DEFLATED,
                compresslevel=9,
            ) as archive:
                for name in sorted(available):
                    archive.write(available[name], arcname=name)
        if problem := _archive_problem(pending, fmt):
            raise ValueError(
                f"New {fmt.name} archive {pending} is not valid: {problem}."
            )
        pending.replace(fmt.target)


def _archive_problem(path: Path, fmt: TileFormat) -> str | None:
    """Describe why ``path`` is not a complete, valid archive for ``fmt``."""
    if fmt.kind == "gzip":
        return _gzip_archive_problem(path)
    return _zip_archive_problem(path, fmt.required, fmt.allowed)


def _zip_archive_problem(
    path: Path, required: frozenset[str], allowed: Callable[[str], bool] | None
) -> str | None:
    try:
        with ZipFile(path) as archive:
            infos = archive.infolist()
            names = [info.filename for info in infos]
            if len(names) != len(set(names)):
                return "duplicate members"
            if not required <= set(names):
                return f"missing members {sorted(required - set(names))}"
            unexpected = sorted(
                name
                for name in names
                if name not in required and not (allowed and allowed(name))
            )
            if unexpected:
                return f"unexpected members {unexpected}"
            empty = sorted(info.filename for info in infos if info.file_size == 0)
            if empty:
                return f"empty members {empty}"
            if (bad_member := archive.testzip()) is not None:
                return f"corrupt member {bad_member}"
    except (OSError, zipfile.BadZipFile) as exc:
        return str(exc)
    return None


def _gzip_archive_problem(path: Path) -> str | None:
    try:
        total = 0
        with gzip.open(path, "rb") as stream:
            while chunk := stream.read(1 << 20):
                total += len(chunk)
    except (OSError, EOFError, zlib.error) as exc:
        return str(exc)
    if total == 0:
        return "empty archive"
    return None


def _members_match(fmt: TileFormat, available: dict[str, Path]) -> bool:
    if fmt.kind == "gzip":
        source = next(iter(available.values()))
        with gzip.open(fmt.target, "rb") as stream:
            return stream.read() == source.read_bytes()
    with ZipFile(fmt.target) as archive:
        return all(
            archive.read(name) == path.read_bytes() for name, path in available.items()
        )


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
            for fmt in _tile_formats(basename).values():
                for path in fmt.candidates:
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
        fmt.target
        for tile_id in tile_ids
        for fmt in _tile_formats(tile_basename(path_tiles_dir, tile_id)).values()
        if fmt.target.is_file()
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
        for fmt in _tile_formats(tile_basename(tiles_dir, tile_id)).values():
            for path in fmt.candidates:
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
