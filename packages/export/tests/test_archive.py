"""Tests for the shared archive-building logic in ``bag3d.export.assets.export.archive``."""

import gzip
import zipfile

from bag3d.export.assets.export.archive import compress_files

OBJ_LODS = ("12", "13", "22")


def _tile_dir(tmp_path):
    tiles_dir = tmp_path / "tiles"
    base = tiles_dir / "10/434/716/10-434-716"
    base.parent.mkdir(parents=True, exist_ok=True)
    return "10/434/716", tiles_dir, base


def _write_obj_sources(base, content):
    for lod in OBJ_LODS:
        base.with_name(f"{base.name}-lod{lod}.obj").write_text(content)


def _obj_names(base):
    return [f"{base.name}-lod{lod}.obj" for lod in OBJ_LODS]


def test_obj_reexport_replaces_archive(tmp_path):
    """A re-exported tile replaces the archive instead of appending to it."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    _write_obj_sources(base, "first export")
    compress_files((tile_id, tiles_dir))
    _write_obj_sources(base, "second export")

    assert "OBJ" not in compress_files((tile_id, tiles_dir))

    with zipfile.ZipFile(base.with_name(f"{base.name}-obj.zip")) as archive:
        assert archive.namelist() == _obj_names(base)
        assert all(archive.read(name) == b"second export" for name in _obj_names(base))


def test_obj_archives_mtl_companions(tmp_path):
    """MTL companions are archived alongside the three required OBJ files."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    _write_obj_sources(base, "obj")
    base.with_name(f"{base.name}-lod22.obj.mtl").write_text("newmtl material")

    assert "OBJ" not in compress_files((tile_id, tiles_dir))

    with zipfile.ZipFile(base.with_name(f"{base.name}-obj.zip")) as archive:
        assert archive.namelist() == [
            *_obj_names(base),
            f"{base.name}-lod22.obj.mtl",
        ]


def test_obj_ignores_unexpected_sidecars(tmp_path):
    """Unexpected OBJ sidecars are not archived and left in place."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    _write_obj_sources(base, "obj")
    unexpected = base.with_name(f"{base.name}-lod42.obj")
    unexpected.write_text("legacy")

    compress_files((tile_id, tiles_dir))

    with zipfile.ZipFile(base.with_name(f"{base.name}-obj.zip")) as archive:
        assert archive.namelist() == _obj_names(base)
    assert unexpected.exists()


def test_obj_empty_archive_is_not_reused(tmp_path):
    """An empty OBJ archive is removed and reported missing, not reused."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    target = base.with_name(f"{base.name}-obj.zip")
    with zipfile.ZipFile(target, "w"):
        pass

    missing = compress_files((tile_id, tiles_dir))

    assert "OBJ" in missing
    assert not target.exists()


def test_obj_partial_reexport_reported_missing_and_archive_kept(tmp_path):
    """A partial re-export is reported missing and never mixes old and new members."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    _write_obj_sources(base, "first export")
    compress_files((tile_id, tiles_dir))
    target = base.with_name(f"{base.name}-obj.zip")
    base.with_name(f"{base.name}-lod12.obj").write_text("changed")

    missing = compress_files((tile_id, tiles_dir))

    assert "OBJ" in missing
    assert target.exists()
    with zipfile.ZipFile(target) as archive:
        assert archive.read(f"{base.name}-lod12.obj") == b"first export"


def test_obj_interrupted_cleanup_finishes(tmp_path):
    """A leftover source matching a complete archive is removed, not reported."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    _write_obj_sources(base, "obj")
    compress_files((tile_id, tiles_dir))
    target = base.with_name(f"{base.name}-obj.zip")
    with zipfile.ZipFile(target) as archive:
        leftover = base.with_name(_obj_names(base)[0])
        leftover.write_bytes(archive.read(leftover.name))

    missing = compress_files((tile_id, tiles_dir))

    assert "OBJ" not in missing
    assert not leftover.exists()
    with zipfile.ZipFile(target) as archive:
        assert archive.namelist() == _obj_names(base)


def test_gzip_reexport_replaces_archive(tmp_path):
    """A re-exported CityJSON tile replaces the gzip archive."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    cityjson = base.with_suffix(".city.json")
    cityjson.write_text('{"CityObjects":{}}')
    compress_files((tile_id, tiles_dir))
    target = base.with_suffix(".city.json.gz")
    cityjson.write_text('{"CityObjects":{"a":{}}}')

    assert "CityJSON" not in compress_files((tile_id, tiles_dir))

    with gzip.open(target, "rt", encoding="utf-8") as stream:
        assert stream.read() == '{"CityObjects":{"a":{}}}'


def test_gzip_corrupt_archive_is_not_reused(tmp_path):
    """A corrupt gzip archive is removed and reported missing."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    target = base.with_suffix(".city.json.gz")
    target.write_bytes(b"not a gzip")

    missing = compress_files((tile_id, tiles_dir))

    assert "CityJSON" in missing
    assert not target.exists()


def test_gzip_empty_archive_is_not_reused(tmp_path):
    """A gzip archive with an empty payload is removed and reported missing."""
    tile_id, tiles_dir, base = _tile_dir(tmp_path)
    target = base.with_suffix(".city.json.gz")
    with gzip.open(target, "wb"):
        pass

    missing = compress_files((tile_id, tiles_dir))

    assert "CityJSON" in missing
    assert not target.exists()
