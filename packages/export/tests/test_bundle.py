import pytest

from bag3d.export.assets.bundle.release_tree import release_paths
from bag3d.export.assets.bundle.upload import expectations


def test_explicit_selection(tmp_path):
    source = tmp_path / "ogc3dtiles/lod0/tileset.json"
    source.parent.mkdir(parents=True)
    source.touch()
    (tmp_path / "stale").touch()
    assert release_paths(tmp_path, {source}) == {
        "cesium3dtiles/lod0/tileset.json": source
    }
    link = tmp_path / "linked"
    link.symlink_to(source)
    with pytest.raises(ValueError):
        release_paths(tmp_path, {link})


def test_building_and_counts(tmp_path):
    files = {}
    for name, content in {
        "reconstructed_features": "id,has_geometry\nNL.IMBAG.Pand.1234567890123456-1,True\nNL.IMBAG.Pand.1234567890123456,True",
        "export_index": "tile_id\n1\n2",
        "validate_compressed_files": "cj_nr_building,cj_nr_buildingpart\n4,6\n3,2",
    }.items():
        path = tmp_path / (name + ".csv")
        path.write_text(content)
        files[path.name] = path
    assert expectations(files) == {
        "sample": "NL.IMBAG.Pand.1234567890123456",
        "tiles": 2,
        "objects": 15,
    }
