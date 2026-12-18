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


def test_staging_ddl_matches_pinned_csv_columns():
    import re

    ddl = importer.layer_sql("tiles_intermediary")
    for table in ("export_index", "validate_compressed_files"):
        match = re.search(
            rf"CREATE TABLE webservice_dev\.{table}\s*\(([^;]*?)\);", ddl, re.S
        )
        assert match is not None
        assert re.findall(r"^\s*(\w+)", match.group(1), re.M) == importer.SPEC[table]


def test_rejects_wrong_geopackage_before_recreating_schema(tmp_path, monkeypatch):
    from unittest.mock import MagicMock

    db = MagicMock()
    monkeypatch.setattr(
        subprocess,
        "check_output",
        lambda *a, **kw: (
            "INFO: Open using driver `GPKG' successful.\n1: pand (Polygon)\n"
        ),
    )
    with pytest.raises(ValueError, match="Unexpected GeoPackage inventory"):
        importer.load_webservice(db, tmp_path, 1)
    db.execute.assert_not_called()


@pytest.mark.parametrize("markers", [[], [("other",)], [("edition",), ("other",)]])
def test_partial_or_mismatched_pair_is_not_installed(markers):
    from unittest.mock import MagicMock

    db = MagicMock()
    db.execute.return_value.fetchall.side_effect = [[("edition",)], markers]
    assert not importer.installed(db, "edition")


def test_retry_does_not_swap_an_installed_pair():
    from unittest.mock import MagicMock

    db = MagicMock()
    db.execute.return_value.fetchall.return_value = [("edition",)]
    importer.activate(db, "edition")
    assert db.execute.call_count == 5
    assert all("ALTER SCHEMA" not in str(call) for call in db.execute.call_args_list)
