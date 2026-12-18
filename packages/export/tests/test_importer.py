import gzip
import subprocess
from pathlib import Path

import pytest
from bag3d.specs.projections.geopackage import load_geopackage_projection

from bag3d.export import importer
from bag3d.export.assets.export.metadata import EXPORT_INDEX_FIELDS
from bag3d.export.assets.export.validate import TileResults


def test_pinned_schema():
    assert importer.SPEC == {
        "layers": {c.name: c.kind for c in load_geopackage_projection().containers},
        "export_index": EXPORT_INDEX_FIELDS,
        "validate_compressed_files": TileResults().fieldnames(),
    }
    for name in ("lod", "tiles", "tiles_intermediary"):
        assert "${" not in importer.layer_sql(name)


@pytest.mark.parametrize("fail", [True, False])
def test_one_tile_at_a_time(monkeypatch, fail):
    paths = []

    def fetch(key, path):
        assert not any(previous.exists() for previous in paths)
        paths.append(path.parent)
        path.write_bytes(gzip.compress(key.encode()))

    def convert(command, check):
        if fail:
            raise subprocess.CalledProcessError(1, command)
        Path(command[-1]).write_bytes(Path(command[1]).read_bytes())

    monkeypatch.setattr(subprocess, "run", convert)
    keys = [f"tiles/{i}.city.json.gz" for i in range(40)]
    loaded = []
    if fail:
        with pytest.raises(subprocess.CalledProcessError):
            importer.import_tiles(keys, fetch, loaded.append)
        assert not loaded
    else:
        importer.import_tiles(keys, fetch, lambda path: loaded.append(path.read_text()))
        assert loaded == keys
    assert not any(previous.exists() for previous in paths)
