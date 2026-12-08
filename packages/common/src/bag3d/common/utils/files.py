"""Working with file inputs and outputs"""

import csv
from collections.abc import Iterator
from pathlib import Path
from zipfile import ZipFile

from dagster import get_dagster_logger

from bag3d.common.resources.files import DEFAULT_TILES_DIR_NAME
from bag3d.common.types import ExportResult


class BadArchiveError(OSError):
    """The archive contains a bad file"""


def tile_basename(tiles_dir: Path, tile_id: str) -> Path:
    """Return the Tyler basename, for example `0/0/0/0-0-0` for tile `0/0/0`."""
    level, x, y = tile_id.split("/")
    return tiles_dir / level / x / y / f"{level}-{x}-{y}"


def tile_sidecars(basename: Path, *suffixes: str) -> tuple[Path, ...]:
    """Find the files with this tile basename, including LoD-specific files."""
    prefixes = (f"{basename.name}.", f"{basename.name}-")
    return tuple(
        path
        for path in basename.parent.glob(f"{basename.name}*")
        if path.name.startswith(prefixes) and path.suffix in suffixes and path.is_file()
    )


def export_tile_path(
    export_dir: Path,
    tile_id: str,
    suffix: str,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
) -> Path:
    """Return the path of a Tyler tile output."""
    return tile_basename(export_dir / tiles_dir_name, tile_id).with_suffix(suffix)


def unzip(file: Path, dest: Path, remove: bool = True) -> None:
    """Uncompress the whole zip archive and optionally delete the zip.

    Args:
        file: The Path to the zip.
        dest: The Path to the destination directory.
        remove: Whether to remove the zip.

    Raises:
        BadArchiveError: The archive contains at least one bad file
    """
    logger = get_dagster_logger()
    logger.info(f"Uncompressing {file} to {dest}")
    with ZipFile(file, "r") as ezip:
        first_bad_file = ezip.testzip()
        if first_bad_file:
            raise BadArchiveError(
                f"The archive contains at least one bad file: {first_bad_file}"
            )
        ezip.extractall(path=dest)
    if remove:
        logger.info(f"Deleting {file}")
        file.unlink()


def read_nonempty_quadtree_leaves(path: Path) -> Iterator[tuple[str, str]]:
    """Yield the authoritative tile ID and cell polygon for each distribution leaf."""
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, delimiter="\t")
        missing = {"id", "nr_items", "leaf", "wkt"}.difference(reader.fieldnames or ())
        if missing:
            raise ValueError(f"Quadtree {path} is missing columns {sorted(missing)}.")
        for row in reader:
            if row["leaf"] == "true" and int(row["nr_items"]) > 0:
                yield row["id"], row["wkt"]


def check_export_results(
    path_quadtree_tsv: Path,
    export_dir: Path,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
) -> Iterator[ExportResult]:
    """Parse the `quadtree.tsv` written by *tyler*, check if all formats exists for each
    tile, add the tile WKT.

    Returns:
         Generator of ExportResult
    """
    for leaf_id, wkt in read_nonempty_quadtree_leaves(path_quadtree_tsv):
        basename = export_tile_path(
            export_dir, leaf_id, "", tiles_dir_name=tiles_dir_name
        )
        cityjson_path = basename.with_suffix(".city.json")
        gpkg_path = basename.with_suffix(".gpkg")
        ifc_path = basename.with_name(f"{basename.name}-ifc.zip")
        obj_paths = [
            path
            for lod in ("lod12", "lod13", "lod22")
            if (path := basename.with_name(f"{basename.name}-{lod}.obj")).is_file()
        ]
        ifc_paths = [
            basename.with_name(f"{basename.name}-{lod}.ifc")
            for lod in ("0", "1.2", "1.3", "2.2")
        ]
        if obj_paths or any(
            path.is_file() for path in (cityjson_path, gpkg_path, ifc_path)
        ):
            yield ExportResult(
                tile_id=leaf_id,
                cityjson_path=cityjson_path,
                gpkg_path=gpkg_path,
                ifc_path=ifc_path,
                obj_paths=obj_paths,
                wkt=wkt,
                ifc_paths=ifc_paths,
            )
