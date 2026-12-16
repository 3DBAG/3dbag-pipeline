"""Tests for the IFC export asset and conversion logic."""

import json
import os
import warnings
import zipfile
from typing import cast
from unittest.mock import patch

import pytest
from bag3d.common.resources.files import TilesDirResource

from bag3d.export.assets.export import archive as archive_module
from bag3d.export.assets.export import ifc as ifc_module
from bag3d.export.assets.export.archive import compress_files
from bag3d.export.assets.export.ifc import IFCConfig, reconstruction_output_ifc
from bag3d.export.ifc.convert import convert_cityjson_to_ifc, load_cityjson

VERSION = "test_version"


def _minimal_cityjson() -> dict:
    """A minimal 3DBAG-style CityJSON with a Building and a BuildingPart."""
    return {
        "type": "CityJSON",
        "version": "2.0",
        "transform": {
            "scale": [0.001, 0.001, 0.001],
            "translate": [85000.0, 446000.0, 0.0],
        },
        "metadata": {"referenceSystem": "https://www.opengis.net/def/crs/EPSG/0/7415"},
        "vertices": [
            [0, 0, 0],
            [10000, 0, 0],
            [10000, 10000, 0],
            [0, 10000, 0],
            [0, 0, 5000],
            [10000, 0, 5000],
            [10000, 10000, 5000],
            [0, 10000, 5000],
        ],
        "CityObjects": {
            "NL.IMBAG.Pand.0503100000033172": {
                "type": "Building",
                "attributes": {
                    "identificatie": "NL.IMBAG.Pand.0503100000033172",
                    "b3_bouwlagen": 3,
                    "oorspronkelijkbouwjaar": 1990,
                },
                "children": ["NL.IMBAG.Pand.0503100000033172-0"],
                "geometry": [
                    {"type": "MultiSurface", "lod": "0", "boundaries": [[[0, 1, 2, 3]]]}
                ],
            },
            "NL.IMBAG.Pand.0503100000033172-0": {
                "type": "BuildingPart",
                "parents": ["NL.IMBAG.Pand.0503100000033172"],
                "geometry": [
                    {
                        "type": "MultiSurface",
                        "lod": "1.2",
                        "boundaries": [[[0, 1, 2, 3]]],
                    }
                ],
            },
        },
    }


def test_load_cityjson(tmp_path):
    """load_cityjson parses the object model and frees the raw CityObjects."""
    path = tmp_path / "tile.city.json"
    path.write_text(json.dumps(_minimal_cityjson()))

    with path.open("r") as infile:
        cm = load_cityjson(infile)

    cityobjects = cast(dict, cm.get_cityobjects())
    transform = cast(dict, cm.transform)
    assert "NL.IMBAG.Pand.0503100000033172" in cityobjects
    assert "NL.IMBAG.Pand.0503100000033172-0" in cityobjects
    assert transform["scale"] == [0.001, 0.001, 0.001]
    assert transform["translate"] == [85000.0, 446000.0, 0.0]
    assert cm.get_epsg() == 7415
    # The raw CityObjects JSON member is freed after loading
    assert cm.j["CityObjects"] == {}


def test_convert_cityjson_to_ifc(tmp_path):
    """convert_cityjson_to_ifc writes one IFC file per LoD."""
    path = tmp_path / "tile.city.json"
    path.write_text(json.dumps(_minimal_cityjson()))

    files = convert_cityjson_to_ifc(path)

    assert {f.name for f in files} == {
        "tile-0.ifc",
        "tile-1.2.ifc",
        "tile-1.3.ifc",
        "tile-2.2.ifc",
    }
    for f in files:
        assert f.exists()
        assert f.stat().st_size > 0


def test_convert_cityjson_to_ifc_no_transform(tmp_path):
    """A CityJSON tile without a transform (absolute coordinates) still converts."""
    cj = _minimal_cityjson()
    cj.pop("transform")
    path = tmp_path / "tile.city.json"
    path.write_text(json.dumps(cj))

    files = convert_cityjson_to_ifc(path)

    assert {f.name for f in files} == {
        "tile-0.ifc",
        "tile-1.2.ifc",
        "tile-1.3.ifc",
        "tile-2.2.ifc",
    }
    for f in files:
        assert f.exists()
        assert f.stat().st_size > 0


def test_convert_cityjson_to_ifc_standalone_building(tmp_path):
    """A Building with no parents/children (no BuildingPart) converts without raising."""
    cj = _minimal_cityjson()
    building_id = "NL.IMBAG.Pand.0503100000033172"
    cj["CityObjects"][building_id].pop("children")
    cj["CityObjects"].pop("NL.IMBAG.Pand.0503100000033172-0")
    path = tmp_path / "tile.city.json"
    path.write_text(json.dumps(cj))

    files = convert_cityjson_to_ifc(path)

    assert {f.name for f in files} == {
        "tile-0.ifc",
        "tile-1.2.ifc",
        "tile-1.3.ifc",
        "tile-2.2.ifc",
    }
    for f in files:
        assert f.exists()
        assert f.stat().st_size > 0


def test_compress_files_zips_ifc(tmp_path):
    """compress_files zips the per-LoD IFC files and removes the originals."""
    export_dir = tmp_path / "export"
    tile_id = "10/434/716"
    tiles_dir = export_dir / "tiles"
    base = tiles_dir / "10/434/716/10-434-716"
    base.parent.mkdir(parents=True, exist_ok=True)

    (base.with_suffix(".city.json")).write_text("{}")
    ifc_files = []
    for lod in ("0", "1.2", "1.3", "2.2"):
        ifc_path = base.with_name(f"{base.name}-{lod}.ifc")
        ifc_path.write_text(f"ifc-{lod}")
        ifc_files.append(ifc_path)

    compress_files((tile_id, tiles_dir))

    ifc_zip = base.with_name("10-434-716-ifc.zip")
    assert ifc_zip.exists()
    with zipfile.ZipFile(ifc_zip) as zf:
        assert sorted(zf.namelist()) == sorted(
            f"{base.name}-{lod}.ifc" for lod in ("0", "1.2", "1.3", "2.2")
        )
    for ifc_path in ifc_files:
        assert not ifc_path.exists()


IFC_LODS = ("0", "1.2", "1.3", "2.2")


def _ifc_tile_dir(tmp_path):
    tiles_dir = tmp_path / "tiles"
    base = tiles_dir / "10/434/716/10-434-716"
    base.parent.mkdir(parents=True, exist_ok=True)
    return "10/434/716", tiles_dir, base


def _write_ifc_sources(base, contents):
    for lod, content in contents.items():
        base.with_name(f"{base.name}-{lod}.ifc").write_text(content)


def _ifc_names(base, lods=IFC_LODS):
    return [f"{base.name}-{lod}.ifc" for lod in lods]


def test_compress_files_rebuilds_ifc_archive_on_reexport(tmp_path):
    """A re-export replaces the archive with one member per expected LoD."""
    tile_id, tiles_dir, base = _ifc_tile_dir(tmp_path)
    _write_ifc_sources(base, dict.fromkeys(IFC_LODS, "first export"))
    assert "IFC" not in compress_files((tile_id, tiles_dir))

    _write_ifc_sources(base, dict.fromkeys(IFC_LODS, "second export"))
    assert "IFC" not in compress_files((tile_id, tiles_dir))

    with zipfile.ZipFile(base.with_name(f"{base.name}-ifc.zip")) as archive:
        assert archive.namelist() == _ifc_names(base)
        assert all(archive.read(name) == b"second export" for name in _ifc_names(base))


def test_compress_files_ignores_unexpected_ifc_sidecars(tmp_path):
    """Only the expected LoD names are archived, not every *.ifc sidecar."""
    tile_id, tiles_dir, base = _ifc_tile_dir(tmp_path)
    _write_ifc_sources(base, dict.fromkeys(IFC_LODS, "ifc"))
    unexpected = base.with_name(f"{base.name}-lod12.ifc")
    unexpected.write_text("legacy")

    assert "IFC" not in compress_files((tile_id, tiles_dir))

    with zipfile.ZipFile(base.with_name(f"{base.name}-ifc.zip")) as archive:
        assert archive.namelist() == _ifc_names(base)
    assert unexpected.exists()


def test_compress_files_finishes_interrupted_ifc_cleanup(tmp_path):
    """Leftover sources matching a complete archive are removed, not reported."""
    tile_id, tiles_dir, base = _ifc_tile_dir(tmp_path)
    _write_ifc_sources(base, dict.fromkeys(IFC_LODS, "export"))
    compress_files((tile_id, tiles_dir))
    archive_path = base.with_name(f"{base.name}-ifc.zip")
    with zipfile.ZipFile(archive_path) as archive:
        leftover = base.with_name(_ifc_names(base)[0])
        leftover.write_bytes(archive.read(leftover.name))

    missing = compress_files((tile_id, tiles_dir))

    assert "IFC" not in missing
    assert not leftover.exists()
    with zipfile.ZipFile(archive_path) as archive:
        assert archive.namelist() == _ifc_names(base)


def test_compress_files_reports_missing_instead_of_partial_ifc_archive(tmp_path):
    """An incomplete set of IFC files never produces a partial archive."""
    tile_id, tiles_dir, base = _ifc_tile_dir(tmp_path)
    _write_ifc_sources(base, {"0": "ifc", "1.2": "ifc"})

    missing = compress_files((tile_id, tiles_dir))

    assert "IFC" in missing
    assert not base.with_name(f"{base.name}-ifc.zip").exists()
    assert _ifc_names(base, ("0", "1.2")) == sorted(
        path.name for path in base.parent.glob("*.ifc")
    )


def test_compress_files_removes_unusable_ifc_archive(tmp_path):
    """Empty, partial and duplicate-member ZIPs are not treated as archives."""
    tile_id, tiles_dir, base = _ifc_tile_dir(tmp_path)
    archive_path = base.with_name(f"{base.name}-ifc.zip")
    names = _ifc_names(base)
    with zipfile.ZipFile(archive_path, "w"):
        pass

    assert "IFC" in compress_files((tile_id, tiles_dir))
    assert not archive_path.exists()

    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(names[0], "ifc")
    assert "IFC" in compress_files((tile_id, tiles_dir))
    assert not archive_path.exists()

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        with zipfile.ZipFile(archive_path, "w") as archive:
            for name in names:
                archive.writestr(name, "ifc")
                archive.writestr(name, "ifc")
    assert "IFC" in compress_files((tile_id, tiles_dir))
    assert not archive_path.exists()


def test_compress_files_keeps_ifc_sources_when_archive_write_fails(
    tmp_path, monkeypatch
):
    """A failed archive write leaves the old archive and every source intact."""
    tile_id, tiles_dir, base = _ifc_tile_dir(tmp_path)
    _write_ifc_sources(base, dict.fromkeys(IFC_LODS, "first export"))
    compress_files((tile_id, tiles_dir))
    archive_path = base.with_name(f"{base.name}-ifc.zip")
    _write_ifc_sources(base, dict.fromkeys(IFC_LODS, "second export"))

    monkeypatch.setattr(
        archive_module, "_archive_problem", lambda *args, **kwargs: "corrupt"
    )
    with pytest.raises(RuntimeError, match="Could not compress tile"):
        compress_files((tile_id, tiles_dir))

    assert all(path.exists() for path in base.parent.glob("*.ifc"))
    with zipfile.ZipFile(archive_path) as archive:
        assert archive.namelist() == _ifc_names(base)
        assert archive.read(_ifc_names(base)[0]) == b"first export"


class _SyncPool:
    """A synchronous stand-in for ProcessPoolExecutor."""

    def __init__(self, *args, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def map(self, func, iterable):
        return [func(item) for item in iterable]


@pytest.mark.parametrize("fails", [False, True])
def test_ifc_worker_progress(tmp_path, capsys, fails):
    path = tmp_path / "tile.city.json"
    with (
        patch.object(
            ifc_module, "_resident_memory", side_effect=["100 MiB", "120 MiB"]
        ),
        patch.object(ifc_module, "convert_cityjson_to_ifc") as convert,
    ):
        if fails:
            convert.side_effect = RuntimeError("conversion failed")
            with pytest.raises(RuntimeError, match="conversion failed"):
                ifc_module._convert_tile((path, False, 2, 5))
        else:
            convert.return_value = [tmp_path / "tile.ifc"]
            assert ifc_module._convert_tile((path, False, 2, 5)) == convert.return_value

    tile = f"IFC tile 2/5 pid={os.getpid()} path={path}"
    status = "failed" if fails else "finished"
    assert capsys.readouterr().err.splitlines() == [
        f"{tile} started rss=100 MiB",
        f"{tile} {status} rss=120 MiB",
    ]


def test_reconstruction_output_ifc(tmp_path):
    """reconstruction_output_ifc converts the verified CityJSON leaves."""
    tiles_resource = TilesDirResource(name="custom-tiles")

    export_dir = tmp_path / "stages" / "export" / VERSION
    base = export_dir / tiles_resource.name / "10/434/716/10-434-716"
    base.parent.mkdir(parents=True, exist_ok=True)
    (base.with_suffix(".city.json")).write_text(json.dumps(_minimal_cityjson()))
    base.with_name("716.city.json").write_text(json.dumps(_minimal_cityjson()))
    stale = base.with_name("10-434-717.city.json")
    stale.write_text(json.dumps(_minimal_cityjson()))
    quadtree = export_dir / "quadtree.tsv"
    quadtree.write_text(
        "id\tnr_items\tleaf\twkt\n10/434/716\t1\ttrue\t\n", encoding="utf-8"
    )

    with patch("bag3d.export.assets.export.ifc.ProcessPoolExecutor", _SyncPool):
        reconstruction_output_ifc(
            None, IFCConfig(concurrency=1), quadtree, tiles_resource
        )

    for lod in ("0", "1.2", "1.3", "2.2"):
        assert (base.with_name(f"{base.name}-{lod}.ifc")).exists()
    assert not list(base.parent.glob("716-*.ifc"))
    assert not list(base.parent.glob("10-434-717-*.ifc"))
