import csv
import sqlite3
import subprocess
from collections import Counter
from contextlib import closing
from os import getenv
from pathlib import Path
from shutil import copytree, which
from typing import cast
from zipfile import ZipFile

import pytest
from bag3d.common.resources.executables import CjconvertResource
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.version import ReleaseVersionResource
from bag3d.common.utils.files import tile_basename
from dagster import Output

from bag3d.export.assets.export.archive import compress_files
from bag3d.export.assets.export.convert import (
    GpkgConfig,
    OBJConfig,
    reconstruction_output_gpkg,
    reconstruction_output_obj,
)
from bag3d.export.assets.export.metadata import export_index
from bag3d.export.assets.export.tile import merged_quadtree


def _gpkg_layers(path: Path) -> dict:
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        layers = [
            row[0] for row in connection.execute("SELECT table_name FROM gpkg_contents")
        ]
        return {
            layer: (
                connection.execute(f'PRAGMA table_info("{layer}")').fetchall(),
                Counter(connection.execute(f'SELECT * FROM "{layer}"')),
            )
            for layer in [*layers, "gpkg_geometry_columns", "gpkg_spatial_ref_sys"]
        }


def test_distribution_conversion_on_verified_leaves(tmp_path):
    """Replay #574 with the real Tyler and cjconvert executables."""
    tyler = which(getenv("EXE_PATH_TYLER", "tyler"))
    cjconvert = which(getenv("EXE_PATH_CJCONVERT", "cjconvert"))
    if not tyler or not cjconvert:
        pytest.skip("This replay requires Tyler and cjconvert")

    input_directory = tmp_path / "input"
    fixture = Path(__file__).resolve().parents[3] / "repro" / "issue-574" / "input"
    copytree(fixture, input_directory)
    version = ReleaseVersionResource(version="test_version")
    file_store = FileStoreResource(root_dir=str(tmp_path))
    tiles_dir = TilesDirResource(name="distribution")
    export_dir = file_store.stage_subdir("export", version.version)
    reference_dir = tmp_path / "direct-gpkg"
    tyler_args = [
        tyler,
        "--qtree-capacity=6",
        "--grid-cellsize=20",
        f"--tiles-dir={tiles_dir.name}",
        "--lod-building=0",
        "--lod-building-part=1.2",
        "--lod-building-part=1.3",
        "--lod-building-part=2.2",
        str(input_directory),
    ]
    subprocess.run(
        [
            *tyler_args,
            "--format=cityjson",
            "--debug-dump-grid",
            f"--output={export_dir}",
        ],
        check=True,
    )
    subprocess.run(
        [
            *tyler_args,
            "--format=gpkg",
            "--gpkg-split-lod",
            "--gpkg-include-semantics",
            "--gpkg-include-hierarchy",
            f"--output={reference_dir}",
        ],
        check=True,
    )

    quadtree = cast(Output[Path], merged_quadtree(export_dir)).value
    tile_directory = export_dir / tiles_dir.name
    stale_tile = tile_basename(tile_directory, "2/0/0")
    stale_archive = stale_tile.with_name(f"{stale_tile.name}-obj.zip")
    with ZipFile(stale_archive, "w") as stale:
        stale.writestr(f"{stale_tile.name}-lod12.obj", "old mesh")
    converter = CjconvertResource(exe_cjconvert=cjconvert)
    inputs = (quadtree, converter, file_store, version, tiles_dir)
    reconstruction_output_obj(OBJConfig(concurrency=2), *inputs)
    reconstruction_output_gpkg(GpkgConfig(concurrency=2), *inputs)

    index = cast(Output[Path], export_index(file_store, version, quadtree, tiles_dir))
    with index.value.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert {row["tile_id"] for row in rows} == {"2/0/0", "2/3/3"}

    assert not stale_archive.exists()
    for row in rows:
        assert row["has_cityjson"] == row["has_gpkg"] == row["has_obj"] == "True"
        tile_id = row["tile_id"]
        basename = tile_basename(tile_directory, tile_id)
        reference = tile_basename(reference_dir / tiles_dir.name, tile_id)
        assert _gpkg_layers(basename.with_suffix(".gpkg")) == _gpkg_layers(
            reference.with_suffix(".gpkg")
        )

        obj_names = [f"{basename.name}-lod{lod}.obj" for lod in (12, 13, 22)]
        for name, face_count in zip(obj_names, (2, 2, 4), strict=True):
            lines = basename.with_name(name).read_text(encoding="utf-8").splitlines()
            objects = [line for line in lines if line.startswith("o ")]
            assert len(objects) == 1 and objects[0].endswith("-part")
            assert sum(line.startswith("f ") for line in lines) == face_count

        archive = basename.with_name(f"{basename.name}-obj.zip")
        compress_files((tile_id, tile_directory))
        with ZipFile(archive) as packed:
            remaining = packed.read(obj_names[0])
        # A retry after cleanup was interrupted keeps all LoDs in the archive.
        basename.with_name(obj_names[0]).write_bytes(remaining)
        compress_files((tile_id, tile_directory))
        with ZipFile(archive) as packed:
            assert sorted(packed.namelist()) == obj_names
            assert packed.read(obj_names[0]) == remaining
