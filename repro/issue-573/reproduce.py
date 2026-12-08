"""Verify leaf flags and export index rows against Tyler's staging cells."""

import csv
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.version import ReleaseVersionResource
from bag3d.common.utils.files import tile_basename
from bag3d.export.assets.export.metadata import export_index, read_indexed_tile_ids
from bag3d.export.assets.export.tile import _write_quadtree_tsv


def main() -> None:
    with TemporaryDirectory(prefix="pipeline-issue-573-") as directory:
        file_store = FileStoreResource(root_dir=directory)
        release = ReleaseVersionResource(version="mre")
        tiles = TilesDirResource()
        output = file_store.stage_subdir("export", release.version)
        debug = output / "debug"
        debug.mkdir()
        for fixture in Path(__file__).parent.glob("quadtree_level-*.tsv"):
            shutil.copyfile(fixture, debug / fixture.name)

        merged = _write_quadtree_tsv(debug)
        with merged.open(encoding="utf-8", newline="") as stream:
            flags = {
                row["id"]: row["leaf"] for row in csv.DictReader(stream, delimiter="\t")
            }
        print("Observed leaf flags:", flags)
        assert flags == {"3/8/4": "true", "3/16/8": "false", "4/16/8": "true"}

        for tile_id in ("3/8/4", "4/16/8"):
            path = tile_basename(output / tiles.name, tile_id).with_suffix(".gpkg")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()

        indexed = read_indexed_tile_ids(
            export_index(file_store, release, merged, tiles).value
        )
        print("Expected tile IDs: ['3/8/4', '4/16/8']")
        print("Observed tile IDs:", indexed)
        assert indexed == ["3/8/4", "4/16/8"]


if __name__ == "__main__":
    main()
