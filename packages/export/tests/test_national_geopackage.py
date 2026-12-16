import json
import sqlite3
from contextlib import closing
from os import getenv
from pathlib import Path
from shutil import which
from typing import cast
from zipfile import ZipFile

import pytest
from bag3d.common.resources.executables import (
    CjconvertResource,
    GDALResource,
)
from bag3d.common.resources.files import TilesDirResource
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.utils.files import tile_basename
from bag3d.common.utils.lineage import INPUTS, artifact_metadata
from dagster import JsonMetadataValue, Output, asset, materialize

from bag3d.export.assets.export import archive as national
from bag3d.export.assets.export import national_geopackage as merger
from bag3d.export.assets.export.convert import convert_gpkg_tile


def _quadtree(path: Path, tile_ids: list[str]) -> Path:
    path.write_text(
        "id\tleaf\tnr_items\twkt\n"
        + "".join(f"{tile_id}\ttrue\t1\tPOLYGON EMPTY\n" for tile_id in tile_ids),
        encoding="utf-8",
    )
    return path


def _tile_path(stage: Path, tile_id: str) -> Path:
    path = tile_basename(stage / "tiles", tile_id).with_suffix(".gpkg")
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def _selected_assets(quadtree, files):
    @asset(key_prefix="export", name="merged_quadtree")
    def tree() -> Output[Path]:
        return Output(quadtree, metadata=artifact_metadata(quadtree))

    @asset(key_prefix="export", name="reconstruction_output_gpkg")
    def tiles() -> Output[Path]:
        directory = quadtree.parent / "tiles"
        return Output(directory, metadata=artifact_metadata(directory, files))

    return [tree, tiles, national.geopackage]


def test_national_requires_exact_selected_tiles_and_rechecks_before_replace(
    tmp_path, monkeypatch
):
    first, second = (_tile_path(tmp_path, tile_id) for tile_id in ("1/0/0", "1/1/1"))
    stale = _tile_path(tmp_path, "2/0/0")
    for path in (first, second, stale):
        path.write_bytes(b"tile")
    quadtree = _quadtree(tmp_path / "quadtree.tsv", ["1/1/1", "1/0/0"])
    final = tmp_path / "3dbag_nl.gpkg.zip"
    final.write_bytes(b"previous archive")
    resources = {
        "tiles_dir": TilesDirResource(),
        "specs": Specs3DBAGResource(),
        "gdal": GDALResource(exe_ogrinfo="true", exe_ogr2ogr="true", exe_sozip="true"),
    }

    def build(gpkg, pending, inputs, specs, runner):
        assert inputs == [("1/0/0", first), ("1/1/1", second)]
        gpkg.touch()
        pending.write_bytes(b"new archive")
        first.write_bytes(b"changed after merge")
        return {"semantics": 2}

    monkeypatch.setattr(national, "build_national_geopackage", build)
    with pytest.raises(
        ValueError, match=r"Missing: .*1-1-1.gpkg.*Unexpected: .*2-0-0.gpkg"
    ):
        materialize(_selected_assets(quadtree, [first, stale]), resources=resources)
    with pytest.raises(ValueError, match="changed since event"):
        materialize(_selected_assets(quadtree, [first, second]), resources=resources)
    assert final.read_bytes() == b"previous archive"

    def retry(gpkg, pending, inputs, specs, runner):
        assert inputs == [("1/0/0", first), ("1/1/1", second)]
        gpkg.touch()
        pending.write_bytes(b"new verified archive")
        return {"semantics": 2}

    monkeypatch.setattr(national, "build_national_geopackage", retry)
    result = materialize(
        _selected_assets(quadtree, [first, second]), resources=resources
    )
    assert final.read_bytes() == b"new verified archive"
    event = result.asset_materializations_for_node("geopackage")[0]
    assert event.metadata["merged tiles"].value == 2
    refs = event.metadata[INPUTS]
    assert isinstance(refs, JsonMetadataValue) and isinstance(refs.value, list)
    assert {tuple(ref["asset_key"]) for ref in refs.value} == {
        ("export", "merged_quadtree"),
        ("export", "reconstruction_output_gpkg"),
    }
    assert not list(tmp_path.glob(".national-gpkg-*"))


def test_national_rejects_duplicate_leaves(tmp_path):
    _tile_path(tmp_path, "1/0/0").touch()
    quadtree = _quadtree(tmp_path / "quadtree.tsv", ["1/0/0", "1/0/0"])
    with pytest.raises(ValueError, match="Duplicate nonempty leaf 1/0/0"):
        national._national_tile_paths(quadtree, tmp_path / "tiles")


@pytest.fixture
def conversion_tools():
    commands = {
        name: which(getenv(f"EXE_PATH_{name.upper()}", name))
        for name in ("cjconvert", "ogrinfo", "ogr2ogr", "sozip")
    }
    missing = [name for name, path in commands.items() if not path]
    if missing:
        pytest.skip(f"GeoPackage replay requires {', '.join(missing)}")
    cjconvert = commands["cjconvert"]
    assert cjconvert is not None
    return CjconvertResource(exe_cjconvert=cjconvert), GDALResource(
        exe_ogrinfo=commands["ogrinfo"],
        exe_ogr2ogr=commands["ogr2ogr"],
        exe_sozip=commands["sozip"],
    )


def _write_cityjson_tile(tile: Path, index: int) -> None:
    model = json.loads(
        (
            Path(__file__).resolve().parents[3]
            / "repro/issue-574/input/two-buildings.city.json"
        ).read_text(encoding="utf-8")
    )
    building_id = f"building-{index}"
    part_id = f"{building_id}-part"
    objects = model["CityObjects"]
    building, part = objects[building_id], objects[part_id]
    model["CityObjects"] = {building_id: building, part_id: part}
    building["attributes"] = {
        "b3_aantal_vbo": 2 if index == 2 else 0,
        "b3_bag_bag_overlap": 0.0,
        "b3_bevat_overbouw": 0,
        "b3_dak_type": "slanted",
        "b3_extrusie": "standard",
        "b3_is_glas_dak": 0,
        "b3_kas_warenhuis": 0,
        "b3_mutatie_ahn3_ahn4": 1,
        "b3_mutatie_ahn4_ahn5": 0,
        "b3_mutatie_ahn5_ahn6": 0,
        "b3_nodata_fractie_ahn3": 0.1,
        "b3_nodata_fractie_ahn4": 0.1,
        "b3_nodata_fractie_ahn5": 0.2,
        "b3_nodata_fractie_ahn6": 0.2,
        "b3_nodata_radius_ahn3": 0.0,
        "b3_nodata_radius_ahn4": 0.0,
        "b3_nodata_radius_ahn5": 0.0,
        "b3_nodata_radius_ahn6": 0.0,
        "b3_puntdichtheid_ahn3": 3.0,
        "b3_puntdichtheid_ahn4": 4.0,
        "b3_puntdichtheid_ahn5": 5.0,
        "b3_puntdichtheid_ahn6": 6.0,
        "b3_pw_bron": "ahn5",
        "b3_pw_datum": 2023,
        "b3_pw_onvoldoende": 0,
        "b3_pw_selectie_reden": "test",
        "b3_t_run": 100,
        "b3_z_maaiveld": 0.0,
        "begingeldigheid": "2023-01-01",
        "documentdatum": "2023-01-01",
        "documentnummer": "test",
        "fid": index,
        "geconstateerd": index - 1,
        "identificatie": building_id,
        "oorspronkelijkbouwjaar": 1990,
        "status": "Pand in gebruik",
        "tijdstipregistratie": "2023-01-01T00:00:00Z",
        "tijdstipregistratielv": "2023-01-01T00:00:00Z",
        "voorkomenidentificatie": 1,
    }
    if index == 2:
        building["attributes"]["b3_gebouwpositie"] = "vrijstaand"
    for geometry in part["geometry"]:
        geometry["type"] = "Solid"
        geometry["boundaries"] = [geometry["boundaries"]]
    part["geometry"].pop()  # Neither tile contains a LoD 2.2 layer.
    part["geometry"][0]["semantics"] = {
        "surfaces": [
            {"type": "RoofSurface", "children": [1]},
            {"type": "RoofSurface", "parent": 0},
        ],
        "values": [[0]],
    }
    tile.write_text(json.dumps(model), encoding="utf-8")


def test_national_merges_real_converter_tiles_and_verifies_sozip(
    tmp_path, conversion_tools, monkeypatch
):
    converter, gdal = conversion_tools
    specs = Specs3DBAGResource()
    tile_ids = ["1/0/0", "1/1/1"]
    tiles = [_tile_path(tmp_path, tile_id) for tile_id in tile_ids]
    tree = _quadtree(tmp_path / "quadtree.tsv", tile_ids)
    for index, tile in enumerate(tiles, 1):
        cityjson = tile.with_suffix(".city.json")
        _write_cityjson_tile(cityjson, index)
        convert_gpkg_tile(cityjson, converter.runner)
        with closing(sqlite3.connect(tile)) as db:
            assert db.execute("SELECT semantic_id FROM semantics").fetchall() == [(0,)]
            assert db.execute("SELECT * FROM semantic_hierarchy").fetchall() == [(0, 1)]

    def build() -> Output[Path]:
        return cast(
            Output[Path],
            national.geopackage(None, gdal, tree, TilesDirResource(), specs),
        )

    result = build()
    previous = result.value.read_bytes()
    with ZipFile(result.value) as archive:
        assert archive.namelist() == ["3dbag_nl.gpkg"]
        unpacked = Path(archive.extract("3dbag_nl.gpkg", tmp_path / "check"))
    with closing(sqlite3.connect(unpacked)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute(
            "SELECT COUNT(*) FROM buildingpart_solid_lod2_2"
        ).fetchall() == [(0,)]
        assert db.execute(
            "SELECT attribute__b3_gebouwpositie, attribute__b3_aantal_vbo, "
            "attribute__b3_pw_datum, "
            "typeof(attribute__b3_pw_datum), attribute__geconstateerd "
            "FROM building_multisurface_lod0 ORDER BY id"
        ).fetchall() == [
            (None, 0, "2023", "text", 0),
            ("vrijstaand", 2, "2023", "text", 1),
        ]
        assert db.execute(
            "SELECT p.cityobject_id, p.geom IS NULL, s.semantic_id, s.primitive_ix, "
            "s.solid_ix, s.shell_ix, s.surface_ix "
            "FROM buildingpart_solid_lod1_2 p JOIN semantics s USING (geometry_id) "
            "WHERE p.cityobject_id = s.cityobject_id ORDER BY p.id"
        ).fetchall() == [
            ("building-1-part", 1, 1, 0, None, 0, 0),
            ("building-2-part", 1, 3, 0, None, 0, 0),
        ]
        assert db.execute(
            "SELECT count(DISTINCT geometry_id) FROM ("
            "SELECT geometry_id FROM building_multisurface_lod0 UNION ALL "
            "SELECT geometry_id FROM buildingpart_solid_lod1_2 UNION ALL "
            "SELECT geometry_id FROM buildingpart_solid_lod1_3)"
        ).fetchone() == (6,)
        assert db.execute(
            "SELECT * FROM semantic_hierarchy ORDER BY parent_id"
        ).fetchall() == [(1, 2), (3, 4)]
        assert db.execute(
            "SELECT count(*) FROM gpkg_extensions WHERE extension_name='gpkg_rtree_index'"
        ).fetchone() == (5,)

    with closing(sqlite3.connect(tiles[1])) as db, db:
        db.execute("UPDATE semantics SET geometry_id = geometry_id + 100")
    with pytest.raises(
        ValueError, match=r"Tile 1/1/1 .*NULL geometry without semantic surfaces"
    ):
        build()
    with closing(sqlite3.connect(tiles[1])) as db, db:
        db.execute("UPDATE semantics SET geometry_id = geometry_id - 100")
        db.execute("ALTER TABLE semantics ADD unexpected TEXT")
    with pytest.raises(ValueError, match=r"Tile 1/1/1 .*semantics fields.*unexpected"):
        build()
    with closing(sqlite3.connect(tiles[1])) as db, db:
        db.execute("ALTER TABLE semantics DROP COLUMN unexpected")
        db.execute(
            "UPDATE gpkg_geometry_columns SET z = 0 WHERE table_name = 'semantics'"
        )
    with pytest.raises(
        ValueError, match=r"Tile 1/1/1 .*semantics geometry registration"
    ):
        build()
    with closing(sqlite3.connect(tiles[1])) as db, db:
        db.execute(
            "UPDATE gpkg_geometry_columns SET z = 1 WHERE table_name = 'semantics'"
        )
        db.execute("UPDATE building_multisurface_lod0 SET attribute__geconstateerd = 2")
    with pytest.raises(
        ValueError, match=r"Tile 1/1/1 .*attribute__geconstateerd.*Boolean"
    ):
        build()
    with closing(sqlite3.connect(tiles[1])) as db, db:
        db.execute("UPDATE building_multisurface_lod0 SET attribute__geconstateerd = 1")
        db.execute(
            "UPDATE cityobject_hierarchy SET parent_id = 'building-1', child_id = 'building-1-part'"
        )
    with pytest.raises(
        ValueError, match=r"Tile 1/1/1 .*cityobject_hierarchy: bulk copy failed.*UNIQUE"
    ):
        build()
    with closing(sqlite3.connect(tiles[1])) as db, db:
        db.execute(
            "UPDATE cityobject_hierarchy SET parent_id = 'building-2', child_id = 'building-2-part'"
        )
    run = merger._run_gdal

    def missing_index(runner, directory, executable, arguments, operation):
        if executable == "ogrinfo" and "for semantics in" in operation:
            return  # Reproduce GDAL returning success without making the index.
        run(runner, directory, executable, arguments, operation)

    with monkeypatch.context() as patch:
        patch.setattr(merger, "_run_gdal", missing_index)
        with pytest.raises(ValueError, match=r"semantics spatial index"):
            build()
    assert result.value.read_bytes() == previous

    def corrupt_zip(runner, directory, executable, arguments, operation):
        run(runner, directory, executable, arguments, operation)
        if executable == "sozip" and "--junk-paths" in arguments:
            Path(arguments[-2]).write_bytes(b"corrupt ZIP")

    with monkeypatch.context() as patch:
        patch.setattr(merger, "_run_gdal", corrupt_zip)
        with pytest.raises(RuntimeError, match=r"sozip could not validate"):
            build()
    assert result.value.read_bytes() == previous
    assert build().metadata["merged tiles"].value == 2


def test_national_source_checks_accept_writer_contract_tile(tmp_path):
    """The shared Table 1 module owns the writer-contract equivalences: the
    national merge input checks accept a BOOLEAN attribute declared as INTEGER
    and a %Y year column declared as INTEGER."""
    import gpkg_tile

    specs = Specs3DBAGResource()
    tile = gpkg_tile.make_tile(tmp_path / "tile.gpkg", specs)
    layers = merger._layers(specs)
    with closing(sqlite3.connect(":memory:", uri=True)) as db:
        db.execute(
            "ATTACH DATABASE ? AS tile", (f"{tile.absolute().as_uri()}?mode=ro",)
        )
        extents, srs_id, _ = merger._source_inventory(
            db, layers, "Tile test (tile.gpkg)"
        )
        for name, layer in layers.items():
            if name not in extents:
                continue
            count, _ = merger._source_columns(
                db, layer, "Tile test", extents[name], srs_id
            )
            assert count >= 0


def test_national_assigns_nap_crs_without_changing_geometry(tmp_path):
    import gpkg_tile

    specs = Specs3DBAGResource()
    tile = gpkg_tile.make_tile(tmp_path / "tile.gpkg", specs)
    layers = merger._layers(specs)
    name = "building_multisurface_lod0"
    with closing(sqlite3.connect(tile)) as db, db:
        db.execute("UPDATE gpkg_contents SET srs_id = 28992 WHERE srs_id = 7415")
        db.execute("UPDATE gpkg_geometry_columns SET srs_id = 28992")
        db.execute(
            "UPDATE gpkg_spatial_ref_sys SET srs_id = 28992, "
            "organization_coordsys_id = 28992, definition_12_063 = ? WHERE srs_id = 7415",
            ('PROJCRS["Amersfoort / RD New",ID["EPSG",28992]]',),
        )
        (expected,) = db.execute(
            "SELECT geom FROM building_multisurface_lod0"
        ).fetchone()
        source = expected[:4] + (28992).to_bytes(4, "little") + expected[8:]
        db.execute("UPDATE building_multisurface_lod0 SET geom = ?", (source,))

    with closing(sqlite3.connect(":memory:", uri=True)) as db:
        db.execute("ATTACH DATABASE ? AS tile", (f"{tile.as_uri()}?mode=ro",))
        extents, srs_id, definition = merger._source_inventory(db, layers, "Tile test")
        assert srs_id == 28992
        assert definition is None
        count, expressions = merger._source_columns(
            db, layers[name], "Tile test", extents[name], srs_id
        )
        assert count == 1
        assert db.execute(
            f"SELECT {expressions['geom']} FROM tile.building_multisurface_lod0"
        ).fetchone() == (expected,)


@pytest.mark.parametrize("value", [None, "3"])
def test_national_accepts_text_declared_number_only_if_all_null(tmp_path, value):
    import gpkg_tile

    specs = Specs3DBAGResource()
    name = "building_multisurface_lod0"
    field = "attribute__b3_bouwlagen"
    tile = gpkg_tile.make_tile(
        tmp_path / "tile.gpkg",
        specs,
        declared_overrides={f"{name}.{field}": "TEXT"},
        row_values={"b3_bouwlagen": value},
    )
    layers = merger._layers(specs)
    with closing(sqlite3.connect(":memory:", uri=True)) as db:
        db.execute("ATTACH DATABASE ? AS tile", (f"{tile.as_uri()}?mode=ro",))
        extents, srs_id, _ = merger._source_inventory(db, layers, "Tile test")
        if value is None:
            count, expressions = merger._source_columns(
                db, layers[name], "Tile test", extents[name], srs_id
            )
            assert count == 1
            assert expressions[field] == "NULL"
        else:
            with pytest.raises(ValueError, match=rf"{field}.*incompatible values"):
                merger._source_columns(
                    db, layers[name], "Tile test", extents[name], srs_id
                )


@pytest.mark.parametrize(
    ("attribute", "value", "expected"),
    [
        ("documentdatum", "1-01-01T", "0001-01-01"),
        ("begingeldigheid", "1-01-01T", "0001-01-01"),
        ("documentdatum", "4-02-29T", "0004-02-29"),
        ("documentdatum", "58-12-31T", "0058-12-31"),
        ("begingeldigheid", "99-06-22T", "0099-06-22"),
        ("documentdatum", "206-06-15T", "0206-06-15"),
        ("documentdatum", "2006-06-15", "2006-06-15"),
        ("documentdatum", "0-01-01T", None),
        ("documentdatum", "000-01-01T", None),
        ("documentdatum", "01-01-01T", None),
        ("documentdatum", "1-02-29T", None),
        ("documentdatum", "206-13-15T", None),
        ("documentdatum", "2006-06-15T", None),
    ],
)
def test_national_validates_the_date_it_copies(tmp_path, attribute, value, expected):
    import gpkg_tile

    specs = Specs3DBAGResource()
    tile = gpkg_tile.make_tile(
        tmp_path / "tile.gpkg", specs, row_values={attribute: value}
    )
    layers = merger._layers(specs)
    name = "building_multisurface_lod0"
    field = f"attribute__{attribute}"
    with closing(sqlite3.connect(":memory:", uri=True)) as db:
        db.execute("ATTACH DATABASE ? AS tile", (f"{tile.as_uri()}?mode=ro",))
        extents, srs_id, _ = merger._source_inventory(db, layers, "Tile test")
        if expected is None:
            with pytest.raises(
                ValueError, match=rf"{field}.*incompatible values.*examples: .*{value}"
            ):
                merger._source_columns(
                    db, layers[name], "Tile test", extents[name], srs_id
                )
        else:
            _, expressions = merger._source_columns(
                db, layers[name], "Tile test", extents[name], srs_id
            )
            assert db.execute(
                f"SELECT {expressions[field]} FROM tile.building_multisurface_lod0"
            ).fetchone() == (expected,)


@pytest.mark.parametrize(
    ("declaration", "value", "expected"),
    [
        ("INTEGER", 0, "0"),
        ("TEXT", "0", "0"),
        ("INTEGER", 23, None),
        ("INTEGER", None, None),
    ],
)
def test_national_preserves_roofer_unknown_pointcloud_year(
    tmp_path, declaration, value, expected
):
    import gpkg_tile

    specs = Specs3DBAGResource()
    layer = "building_multisurface_lod0"
    field = "attribute__b3_pw_datum"
    tile = gpkg_tile.make_tile(
        tmp_path / "tile.gpkg",
        specs,
        declared_overrides={f"{layer}.{field}": declaration},
        row_values={"b3_pw_datum": value},
    )
    layers = merger._layers(specs)
    with closing(sqlite3.connect(":memory:", uri=True)) as db:
        db.execute("ATTACH DATABASE ? AS tile", (f"{tile.as_uri()}?mode=ro",))
        extents, srs_id, _ = merger._source_inventory(db, layers, "Tile test")
        if expected is None:
            with pytest.raises(ValueError, match=rf"{field}.*incompatible values"):
                merger._source_columns(
                    db, layers[layer], "Tile test", extents[layer], srs_id
                )
        else:
            _, expressions = merger._source_columns(
                db, layers[layer], "Tile test", extents[layer], srs_id
            )
            assert db.execute(
                f"SELECT {expressions[field]} FROM tile.building_multisurface_lod0"
            ).fetchone() == (expected,)


def test_national_source_checks_reject_boolean_two(tmp_path):
    """A boolean attribute holding 2 fails the value check, not the schema."""
    import gpkg_tile

    specs = Specs3DBAGResource()
    tile = gpkg_tile.make_tile(
        tmp_path / "tile.gpkg", specs, row_values={"geconstateerd": 2}
    )
    layers = merger._layers(specs)
    with closing(sqlite3.connect(":memory:", uri=True)) as db:
        db.execute(
            "ATTACH DATABASE ? AS tile", (f"{tile.absolute().as_uri()}?mode=ro",)
        )
        extents, srs_id, _ = merger._source_inventory(
            db, layers, "Tile test (tile.gpkg)"
        )
        with pytest.raises(ValueError, match=r"attribute__geconstateerd.*Boolean"):
            merger._source_columns(
                db,
                layers["building_multisurface_lod0"],
                "Tile test",
                extents["building_multisurface_lod0"],
                srs_id,
            )
