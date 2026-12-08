"""Convert the authoritative CityJSON tiles to distribution formats."""

import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from itertools import repeat
from os import getenv
from pathlib import Path
from tempfile import TemporaryDirectory

from bag3d.common.resources import tool_versions
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.version import ReleaseVersionResource
from bag3d.common.utils.files import read_nonempty_quadtree_leaves, tile_basename
from cityjson_lib import CityModel, ModelSelection
from dagster import AssetIn, Config, MetadataValue, Output, asset, get_dagster_logger
from pydantic import Field

from bag3d.export.assets.export.tile import LevelOfDetail

logger = get_dagster_logger("export.convert")


def distribution_cityjson_tiles(quadtree: Path, tiles_dir: Path) -> list[Path]:
    """Resolve the nonempty quadtree leaves to their published CityJSON inputs."""
    paths = [
        tile_basename(tiles_dir, tile_id).with_suffix(".city.json")
        for tile_id, _ in read_nonempty_quadtree_leaves(quadtree)
    ]
    for path in paths:
        if not path.is_file():
            raise FileNotFoundError(
                f"CityJSON tile {path} is missing for a nonempty leaf in {quadtree}. "
                "Materialize export/reconstruction_output_cityjson before conversion."
            )
    return paths


class CjconvertConfig(Config):
    executable: str = Field(
        default_factory=lambda: getenv("EXE_PATH_CJCONVERT", "cjconvert"),
        description="Path or command name for the cjconvert executable",
    )


class OBJConfig(CjconvertConfig):
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_OBJ", "2")),
        ge=1,
        description="Maximum number of CityJSON tiles converted to OBJ at once",
    )


class GpkgConfig(CjconvertConfig):
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_GPKG", "2")),
        ge=1,
        description="Maximum number of CityJSON tiles converted to GeoPackage at once",
    )


def _run_cjconvert(
    executable: str,
    args: list[str],
    *,
    operation: str,
    input_bytes: bytes | None = None,
) -> None:
    try:
        subprocess.run(
            [executable, *args], input=input_bytes, capture_output=True, check=True
        )
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout).decode("utf-8", errors="replace").strip()
        raise RuntimeError(
            f"cjconvert failed to {operation} (exit {exc.returncode}). {detail[-1000:]}"
        ) from exc
    except OSError as exc:
        raise RuntimeError(f"Could not run {executable} to {operation}: {exc}") from exc


def _obj_geometry_indices(data: bytes) -> dict[str, list[tuple[str, int]]]:
    """Find the CityObject-local geometry indices accepted by the Rust selector."""
    selections: dict[str, list[tuple[str, int]]] = {
        lod.lod: [] for lod in LevelOfDetail
    }
    for object_id, cityobject in json.loads(data)["CityObjects"].items():
        if cityobject["type"] != "BuildingPart":
            continue
        for index, geometry in enumerate(cityobject.get("geometry", ())):
            lod = geometry.get("lod")
            if lod in selections:
                selections[lod].append((object_id, index))
    return selections


def convert_obj_tile(cityjson_path: Path, executable: str) -> int:
    """Write one OBJ for each available BuildingPart LoD under the source tile ID."""
    data = cityjson_path.read_bytes()
    selections = _obj_geometry_indices(data)
    basename = cityjson_path.name.removesuffix(".city.json")
    filenames = {lod: f"{basename}-{lod.value}.obj" for lod in LevelOfDetail}
    with (
        closing(CityModel.parse_document_bytes(data)) as model,
        TemporaryDirectory(dir=cityjson_path.parent) as directory,
    ):
        produced = {}
        for lod, name in filenames.items():
            indices = selections[lod.lod]
            if not indices:
                continue
            with (
                closing(
                    ModelSelection.select_geometries_by_cityobject_id_and_index(
                        model, indices
                    )
                ) as selection,
                closing(model.extract_selection(selection)) as filtered,
            ):
                filtered_data = filtered.serialize_document_bytes()
            pending = Path(directory) / name
            _run_cjconvert(
                executable,
                ["--format=obj", "--output", str(pending), "/dev/stdin"],
                operation=f"convert {cityjson_path} to OBJ at LoD {lod.lod}",
                input_bytes=filtered_data,
            )
            if not pending.is_file():
                raise RuntimeError(
                    f"cjconvert did not write {name} for {cityjson_path}"
                )
            if pending.stat().st_size:
                produced[lod] = pending
        for lod, name in filenames.items():
            target = cityjson_path.with_name(name)
            if lod in produced:
                produced[lod].replace(target)
            else:
                target.unlink(missing_ok=True)
        cityjson_path.with_name(f"{basename}-obj.zip").unlink(missing_ok=True)
    return len(produced)


@asset(
    ins={"merged_quadtree": AssetIn(key_prefix="export")},
    # cjconvert is built from the same Tyler revision as the tiler image.
    code_version=tool_versions.get_version("tyler"),
    pool="export_conversion",
)
def reconstruction_output_obj(
    config: OBJConfig,
    merged_quadtree: Path,
    file_store: FileStoreResource,
    version: ReleaseVersionResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """OBJ distribution tiles for LoDs 1.2, 1.3 and 2.2."""
    path_tiles_dir = file_store.stage_subdir("export", version.version) / tiles_dir.name
    paths = distribution_cityjson_tiles(merged_quadtree, path_tiles_dir)
    logger.info(
        "Converting %d CityJSON tiles to OBJ with %d workers",
        len(paths),
        config.concurrency,
    )
    with ThreadPoolExecutor(max_workers=config.concurrency) as executor:
        produced = sum(executor.map(convert_obj_tile, paths, repeat(config.executable)))
    return Output(
        path_tiles_dir,
        metadata={
            "artifact path": MetadataValue.path(path_tiles_dir),
            "CityJSON tiles converted": len(paths),
            "OBJ files written": produced,
            "LoDs": ", ".join(lod.lod for lod in LevelOfDetail),
        },
    )


def convert_gpkg_tile(cityjson_path: Path, executable: str) -> None:
    """Convert all LoDs and preserve CityObject and semantic hierarchy."""
    gpkg_name = cityjson_path.name.removesuffix(".city.json") + ".gpkg"
    with TemporaryDirectory(dir=cityjson_path.parent) as directory:
        pending = Path(directory) / gpkg_name
        _run_cjconvert(
            executable,
            [
                "--format=gpkg",
                "--gpkg-split-lod",
                "--gpkg-include-semantics",
                "--gpkg-include-hierarchy",
                "--output",
                str(pending),
                str(cityjson_path),
            ],
            operation=f"convert {cityjson_path} to GeoPackage",
        )
        if not pending.is_file() or not pending.stat().st_size:
            raise RuntimeError(f"cjconvert produced no GeoPackage for {cityjson_path}")
        pending.replace(cityjson_path.with_name(gpkg_name))


@asset(
    ins={"merged_quadtree": AssetIn(key_prefix="export")},
    code_version=tool_versions.get_version("tyler"),
    pool="export_conversion",
)
def reconstruction_output_gpkg(
    config: GpkgConfig,
    merged_quadtree: Path,
    file_store: FileStoreResource,
    version: ReleaseVersionResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """GeoPackage distribution tiles converted from the shared CityJSON leaves."""
    export_dir = file_store.stage_subdir("export", version.version)
    path_tiles_dir = export_dir / tiles_dir.name
    paths = distribution_cityjson_tiles(merged_quadtree, path_tiles_dir)
    logger.info(
        "Converting %d CityJSON tiles to GeoPackage with %d workers",
        len(paths),
        config.concurrency,
    )
    with ThreadPoolExecutor(max_workers=config.concurrency) as executor:
        for _ in executor.map(convert_gpkg_tile, paths, repeat(config.executable)):
            pass
    return Output(
        export_dir,
        metadata={
            "artifact path": MetadataValue.path(path_tiles_dir),
            "GeoPackage files written": len(paths),
        },
    )
