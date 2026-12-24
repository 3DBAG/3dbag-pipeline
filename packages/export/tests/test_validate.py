import csv
import gzip
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock, patch

import pytest
from bag3d.common.resources.executables import CommandResult
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import initialize_release_identity
from bag3d.common.utils.files import tile_basename
from bag3d.common.utils.lineage import INPUTS, MaterializationRef
from dagster import Output

from bag3d.export import lineage
from bag3d.export.assets.export import validate
from bag3d.export.assets.export.inspect_tiles import inspect_tileset
from bag3d.export.assets.export.attributes import (
    AttributeValidationOutcome,
    AttributeValidationResultOne,
    AttributeValidationResults,
    cityobject_validate_attributes,
    gpkg_validate_attributes,
    ifc_validate_attributes,
)
from bag3d.export.assets.export.inspect_geopackage import GeoPackageInspection
from bag3d.export.assets.export.validate import (
    CityJSONFileResults,
    ValidationConfig,
    _record_cityjson_report,
)


@pytest.fixture
def specs():
    return Specs3DBAGResource()


def _write_ifc(path, entities):
    """Write a minimal IFC file with the given (Name, CompositionType) buildings."""
    import ifcopenshell

    model = ifcopenshell.file(schema="IFC4")
    for name, composition in entities:
        data = {"GlobalId": ifcopenshell.guid.new(), "Name": name}
        if composition is not None:
            data["CompositionType"] = composition
        model.create_entity("IfcBuilding", **data)
    model.write(path)


@pytest.mark.parametrize("cesium_errors", [0, 1])
def test_compressed_tiles_validation_uses_configured_directory(
    tmp_path, monkeypatch, cesium_errors
):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    _, identity = initialize_release_identity(
        file_store, "local-run", edition="2026.11.25"
    )
    tiles_dir = TilesDirResource(name="custom-tiles")
    export_dir = file_store.stage_subdir("export", "local-run")
    tile = export_dir / tiles_dir.name / "10/434/716/10-434-716"
    tile.parent.mkdir(parents=True)

    quadtree = export_dir / "debug" / "quadtree.tsv"
    quadtree.parent.mkdir(parents=True)
    quadtree.write_text(
        "id\tlevel\tnr_items\tleaf\twkt\n"
        "10/434/716\t3\t10\ttrue\tPOLYGON((0 0,1 0,1 1,0 1,0 0))\n"
    )
    export_index = export_dir / "export_index.csv"
    export_index.write_text("tile_id\n10/434/716\n")

    cityjson_content = json.dumps(
        {
            "CityObjects": {
                "NL.IMBAG.Pand.0000000000000001": {
                    "type": "BuildingPart",
                    "geometry": [
                        {"type": "Solid", "lod": lod, "boundaries": []}
                        for lod in ("1.2", "1.3", "2.2")
                    ],
                }
            }
        }
    )
    tile.with_suffix(".city.json.gz").write_bytes(
        gzip.compress(cityjson_content.encode())
    )
    tile.with_suffix(".gpkg.gz").write_bytes(gzip.compress(b"test geopackage"))
    with zipfile.ZipFile(tile.with_name("10-434-716-obj.zip"), "w") as archive:
        for lod in ("12", "13", "22"):
            archive.writestr(
                f"{tile.name}-lod{lod}.obj", "o NL.IMBAG.Pand.0000000000000001\n"
            )
    raw_obj = tile.with_name(f"{tile.name}-lod12.obj")
    raw_obj.write_text("raw export\n", encoding="utf-8")
    ifc_dir = tmp_path / "ifc"
    ifc_dir.mkdir()
    ifc_members = {
        "0": [("NL.IMBAG.Pand.0000000000000001", None)],
        "1.2": [("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")],
        "1.3": [("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")],
        "2.2": [("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")],
    }
    with zipfile.ZipFile(tile.with_name("10-434-716-ifc.zip"), "w") as archive:
        for lod, entities in ifc_members.items():
            member = ifc_dir / f"{tile.name}-{lod}.ifc"
            _write_ifc(member, entities)
            archive.write(member, member.name)

    def fake_val3dity(runner, path, report_path):
        assert path.is_file()
        report_path.touch()
        features = []
        if path.suffix == ".obj":
            features = [{"id": "NL.IMBAG.Pand.0000000000000001", "validity": True}]
        return CommandResult(0, ""), {"features": features, "validity": True}

    validation = SimpleNamespace(runner=MagicMock())
    validation.runner.run.return_value = CommandResult(0, "SUMMARY valid")

    def run_cesium(_exe, args):
        report_path = Path(args[3])
        assert Path(args[1]) == tilesets / report_path.stem / "tileset.json"
        errors = cesium_errors if report_path.stem == "lod12" else 0
        report_path.write_text(json.dumps({"numErrors": errors, "numWarnings": 1}))
        return CommandResult(0, "")

    validation.runner.run_executable.side_effect = run_cesium
    gdal = SimpleNamespace(runner=MagicMock())
    monkeypatch.setattr(validate, "_read_val3dity_report", fake_val3dity)
    monkeypatch.setattr(
        validate, "cityobject_validate_attributes", lambda specs, co: []
    )
    monkeypatch.setattr(
        validate,
        "inspect_geopackage",
        lambda *args: GeoPackageInspection(
            info={"layers": []},
            counts={
                "nr_building": None,
                "nr_buildingpart": None,
                "nr_invalid_2d_geom": None,
            },
            value_errors={},
            values_complete=False,
            geometry_valid=None,
            failures=[],
        ),
    )
    monkeypatch.setattr(validate, "inspect_tileset", lambda *args: (set(), 7))

    tilesets = export_dir / "ogc3dtiles"
    args = (
        None,
        ValidationConfig(concurrency=1),
        export_index,
        quadtree,
        identity,
        tilesets / "lod12",
        tilesets / "lod13",
        tilesets / "lod22",
        file_store,
        gdal,
        validation,
        tiles_dir,
    )
    if cesium_errors:
        with pytest.raises(RuntimeError, match="lod12: numErrors=1"):
            validate.compressed_tiles_validation(*args)
        assert validation.runner.run_executable.call_count == 3
        return

    def select_input(_context, key):
        return MaterializationRef(list(key.path), 1, "upstream-run", None, {})

    monkeypatch.setattr(lineage, "executing", lambda _context: True)
    monkeypatch.setattr(lineage, "select_input", select_input)
    verify_artifact = MagicMock()
    monkeypatch.setattr(lineage, "verify_artifact", verify_artifact)

    with patch.object(validate, "ProcessPoolExecutor") as executor:
        executor.return_value.__enter__.return_value.map.side_effect = map
        output = validate.compressed_tiles_validation(*args)

    assert isinstance(output, Output)
    assert output.value == export_dir / "validate_compressed_files.csv"
    verified = [
        (call.args[1].asset_key[-1], call.kwargs["check_revision"])
        for call in verify_artifact.call_args_list
    ]
    assert (
        verified
        == [
            (lineage.ARCHIVES, False),
            (lineage.INDEX, True),
            (lineage.QUADTREE, True),
            *((name, False) for name in lineage.TILESETS),
        ]
        * 2
    )
    inputs = cast(list[dict], output.metadata[INPUTS].value)
    assert inputs[0]["asset_key"] == ["export", lineage.ARCHIVES]
    # The mocked GeoPackage inspection reports no layers, so the tile counts as a
    # GeoPackage failure in the summary. The synthetic IFC files carry buildings
    # but no property sets, so the IFC attribute check also reports a failure.
    assert output.metadata["tiles failing checks by format"].value == {
        "CityJSON": 0,
        "OBJ": 0,
        "GeoPackage": 1,
        "IFC": 1,
    }
    coverage = cast(dict, output.metadata["validation coverage"].value)
    assert coverage["expected tiles"] == 1
    assert coverage["indexed tiles"] == 1
    assert coverage["validated tiles"] == 1
    assert coverage["tiles failing validation"] == ["10/434/716"]
    assert (export_dir / "validation_coverage.json").is_file()
    assert output.metadata["3D Tiles feature rows by LoD"].value == dict.fromkeys(
        ("lod12", "lod13", "lod22"), 7
    )
    reports = output.metadata["Cesium 3D Tiles reports by LoD"].value
    files = output.metadata["artifact files"].value
    assert isinstance(reports, dict)
    assert isinstance(files, list)
    assert set(reports) == {"lod12", "lod13", "lod22"}
    for report in reports.values():
        assert isinstance(report, dict)
        assert report["warnings"] == 1
        assert report["path"] in files
    with output.value.open(newline="") as stream:
        row = next(csv.DictReader(stream))
    prefix = "https://data.3dbag.nl/20261125/custom-tiles/10/434/716/10-434-716"
    assert row["cj_download"] == f"{prefix}.city.json.gz"
    assert row["gpkg_download"] == f"{prefix}.gpkg.gz"
    assert row["obj_download"] == f"{prefix}-obj.zip"
    assert row["ifc_download"] == f"{prefix}-ifc.zip"
    assert row["cj_status"] == "ok"
    assert row["obj_status"] == "ok"
    assert row["gpkg_status"] == "missing"
    assert row["ifc_status"] == "invalid"
    assert row["obj_zip_ok"] == "True"
    assert row["obj_file_ok"] == "True"
    assert row["obj_nr_building"] == "1"
    assert row["obj_nr_checked_building"] == "1"
    for lod in ("12", "13", "22"):
        assert row[f"obj_nr_checked_buildingpart_lod{lod}"] == "1"
        assert row[f"obj_nr_invalid_buildingpart_lod{lod}"] == "0"
    for column in (
        "gpkg_schema_valid",
        "gpkg_values_valid",
        "gpkg_geometry_valid",
        "gpkg_value_errors",
    ):
        assert column in row
    # The mocked inspection reports no layers, so the GeoPackage checks fail.
    assert row["gpkg_file_ok"] == "False"
    assert row["gpkg_schema_valid"] == "False"
    assert row["gpkg_values_valid"] == ""  # could not be determined
    assert row["gpkg_geometry_valid"] == ""  # could not be determined
    assert row["ifc_zip_ok"] == "True"
    assert row["ifc_nr_ifc_files"] == "4"
    assert row["ifc_nr_building"] == "1"
    assert row["ifc_nr_buildingpart"] == "1"
    assert list(tile.parent.glob("*.obj*")) == [raw_obj]
    assert raw_obj.read_text(encoding="utf-8") == "raw export\n"
    # The raw tile path is never touched: extraction happens in a private directory.
    assert not tile.with_suffix(".city.json").exists()


def _write_quadtree(path: Path, tile_ids: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t")
        writer.writerow(["id", "level", "nr_items", "leaf", "wkt"])
        for tile_id in tile_ids:
            writer.writerow(
                [tile_id, "3", "10", "true", "POLYGON((0 0,1 0,1 1,0 1,0 0))"]
            )


def _cityjson_bytes(lods) -> bytes:
    return json.dumps(
        {
            "CityObjects": {
                "NL.IMBAG.Pand.0000000000000001": {
                    "type": "BuildingPart",
                    "geometry": [
                        {"type": "Solid", "lod": lod, "boundaries": []} for lod in lods
                    ],
                }
            }
        }
    ).encode()


def _write_tile(
    tile: Path,
    *,
    cityjson: bytes | None = None,
    corrupt_cityjson: bool = False,
    gpkg: bytes | None = b"gpkg",
    obj_members: dict[str, str] | None = None,
    ifc_members: dict[str, list] | None = None,
) -> None:
    tile.parent.mkdir(parents=True, exist_ok=True)
    if cityjson is not None:
        data = b"not a gzip" if corrupt_cityjson else gzip.compress(cityjson)
        tile.with_suffix(".city.json.gz").write_bytes(data)
    if gpkg is not None:
        tile.with_suffix(".gpkg.gz").write_bytes(gzip.compress(gpkg))
    if obj_members is not None:
        with zipfile.ZipFile(tile.with_name(f"{tile.name}-obj.zip"), "w") as archive:
            for name, content in obj_members.items():
                archive.writestr(name, content)
    if ifc_members is not None:
        src_dir = tile.parent / f".ifc-src-{tile.name}"
        src_dir.mkdir(exist_ok=True)
        with zipfile.ZipFile(tile.with_name(f"{tile.name}-ifc.zip"), "w") as archive:
            for name, entities in ifc_members.items():
                member = src_dir / f"{name}.ifc"
                _write_ifc(member, entities)
                archive.write(member, name)


def _release_scaffold(tmp_path: Path, tile_ids: list[str]):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    _, identity = initialize_release_identity(
        file_store, "local-run", edition="2026.11.25"
    )
    tiles_dir = TilesDirResource(name="tiles")
    export_dir = file_store.stage_subdir("export", "local-run")
    quadtree = export_dir / "debug" / "quadtree.tsv"
    _write_quadtree(quadtree, tile_ids)
    export_index = export_dir / "export_index.csv"
    with export_index.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["tile_id", "has_cityjson", "has_gpkg", "has_ifc", "has_obj", "wkt"]
        )
        for tile_id in tile_ids:
            writer.writerow(
                [
                    tile_id,
                    "True",
                    "True",
                    "True",
                    "True",
                    "POLYGON((0 0,1 0,1 1,0 1,0 0))",
                ]
            )
    tilesets = export_dir / "ogc3dtiles"
    for lod in ("lod12", "lod13", "lod22"):
        (tilesets / lod).mkdir(parents=True, exist_ok=True)
        (tilesets / lod / "tileset.json").write_text("{}", encoding="utf-8")
    return file_store, identity, export_dir, tiles_dir, quadtree, export_index, tilesets


def _run_validation(
    monkeypatch,
    scaffold,
    *,
    gpkg_inspection: GeoPackageInspection | None = None,
    map_side_effect=None,
) -> Output[Path]:
    file_store, identity, export_dir, tiles_dir, quadtree, export_index, tilesets = (
        scaffold
    )

    def fake_val3dity(runner, path, report_path):
        report_path.touch()
        return CommandResult(0, ""), {"features": [], "validity": True}

    validation = SimpleNamespace(runner=MagicMock())
    validation.runner.run.return_value = CommandResult(0, "SUMMARY valid")

    def run_cesium(_exe, args):
        Path(args[3]).write_text(json.dumps({"numErrors": 0, "numWarnings": 0}))
        return CommandResult(0, "")

    validation.runner.run_executable.side_effect = run_cesium
    gdal = SimpleNamespace(runner=MagicMock())
    monkeypatch.setattr(validate, "_read_val3dity_report", fake_val3dity)
    monkeypatch.setattr(
        validate, "cityobject_validate_attributes", lambda specs, co: []
    )
    monkeypatch.setattr(
        validate,
        "inspect_geopackage",
        lambda *args: (
            gpkg_inspection
            or GeoPackageInspection(
                info={"layers": []},
                counts={
                    "nr_building": 1,
                    "nr_buildingpart": 0,
                    "nr_invalid_2d_geom": 0,
                },
                value_errors={},
                values_complete=True,
                geometry_valid=True,
                failures=[],
            )
        ),
    )
    monkeypatch.setattr(validate, "inspect_tileset", lambda *args: (set(), 0))
    args = (
        None,
        ValidationConfig(concurrency=1),
        export_index,
        quadtree,
        identity,
        tilesets / "lod12",
        tilesets / "lod13",
        tilesets / "lod22",
        file_store,
        gdal,
        validation,
        tiles_dir,
    )
    with patch.object(validate, "ProcessPoolExecutor") as executor:
        executor.return_value.__enter__.return_value.map.side_effect = (
            map_side_effect or map
        )
        return cast(Output[Path], validate.compressed_tiles_validation(*args))


def test_corrupt_tile_does_not_abort_the_validation_run(tmp_path, monkeypatch):
    """#591: a corrupt second tile yields a complete report with per-format results,
    and a failed rerun leaves the previous report untouched."""
    monkeypatch.setattr(validate, "TILES_PER_WORKER", 2)
    tile_ids = ["10/434/716", "10/435/717", "10/436/718"]
    scaffold = _release_scaffold(tmp_path, tile_ids)
    export_dir, tiles_dir = scaffold[2], scaffold[3]
    for index, tile_id in enumerate(tile_ids):
        tile = tile_basename(export_dir / tiles_dir.name, tile_id)
        _write_tile(
            tile,
            cityjson=_cityjson_bytes(("1.2", "1.3", "2.2")),
            corrupt_cityjson=index == 1,
            obj_members={
                f"{tile.name}-lod{lod}.obj": "o NL.IMBAG.Pand.0000000000000001\n"
                for lod in ("12", "13", "22")
            },
            ifc_members={
                f"{tile.name}-0.ifc": [("NL.IMBAG.Pand.0000000000000001", None)],
                f"{tile.name}-1.2.ifc": [
                    ("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")
                ],
                f"{tile.name}-1.3.ifc": [
                    ("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")
                ],
                f"{tile.name}-2.2.ifc": [
                    ("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")
                ],
            },
        )

    output = _run_validation(monkeypatch, scaffold)
    report = output.value
    with report.open(newline="") as stream:
        rows = {row["tile_id"]: row for row in csv.DictReader(stream)}
    # Every indexed tile has a row, including the corrupt one.
    assert list(rows) == tile_ids
    assert rows[tile_ids[0]]["cj_status"] == "ok"
    assert rows[tile_ids[1]]["cj_status"] == "corrupt"
    assert rows[tile_ids[1]]["cj_zip_ok"] == "False"
    assert rows[tile_ids[1]]["cj_file_ok"] == "False"
    assert rows[tile_ids[2]]["cj_status"] == "ok"
    for tile_id in tile_ids:
        assert rows[tile_id]["obj_status"] == "ok"
        # The synthetic IFC files carry buildings but no property sets.
        assert rows[tile_id]["ifc_status"] == "invalid"
    coverage = cast(dict, output.metadata["validation coverage"].value)
    assert coverage["expected tiles"] == 3
    assert coverage["validated tiles"] == 3
    assert coverage["validation failures by format"]["CityJSON"] == 1
    assert coverage["validation failures by format"]["OBJ"] == 0
    # The mocked GeoPackage inspection has no layers and the synthetic IFC files lack
    # property sets, so those two formats fail on every tile.
    assert coverage["tiles failing validation"] == sorted(tile_ids)

    # A failed later batch leaves the previous report untouched.
    before = report.read_bytes()
    first_batch = [validate.TileResults(tile_id=tile_id) for tile_id in tile_ids[:2]]
    with pytest.raises(RuntimeError, match="boom"):
        _run_validation(
            monkeypatch, scaffold, map_side_effect=[first_batch, RuntimeError("boom")]
        )
    assert report.read_bytes() == before


def test_footprint_only_tile_fails_every_format_with_source_lod_reason(
    tmp_path, monkeypatch, specs
):
    """#594: a tile whose source only has LoDs 0 and 2.2 fails in every format with
    the reason classified as source LoD unavailable, while the tile-wide unique
    counts stay correct for the LoDs that are present."""
    tile_id = "10/434/716"
    scaffold = _release_scaffold(tmp_path, [tile_id])
    export_dir, tiles_dir = scaffold[2], scaffold[3]
    tile = tile_basename(export_dir / tiles_dir.name, tile_id)
    _write_tile(
        tile,
        cityjson=_cityjson_bytes(("0", "2.2")),
        obj_members={
            f"{tile.name}-lod22.obj": (
                "o NL.IMBAG.Pand.0000000000000001\n"
                "o NL.IMBAG.Pand.0000000000000002\n"
                "o NL.IMBAG.Pand.0000000000000001-0\n"
            )
        },
        ifc_members={
            f"{tile.name}-0.ifc": [("NL.IMBAG.Pand.0000000000000001", None)],
            f"{tile.name}-2.2.ifc": [("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")],
        },
    )
    layers = [
        {"name": container.name, "fields": []}
        for container in specs.geopackage.containers
        if container.selector is None or container.selector.lod in ("0", "2.2")
    ]
    gpkg_inspection = GeoPackageInspection(
        info={"layers": layers},
        counts={"nr_building": 1, "nr_buildingpart": 1, "nr_invalid_2d_geom": 0},
        value_errors={},
        values_complete=True,
        geometry_valid=True,
        failures=[],
    )

    output = _run_validation(monkeypatch, scaffold, gpkg_inspection=gpkg_inspection)
    with output.value.open(newline="") as stream:
        row = next(csv.DictReader(stream))
    for column in ("cj_status", "obj_status", "gpkg_status", "ifc_status"):
        assert row[column] == "missing_source_lod", column
    assert json.loads(row["cj_lod"]) == ["0", "2.2"]
    # Tile-wide unique counts over the LoDs that are present.
    assert row["obj_nr_building"] == "2"
    assert row["obj_nr_buildingpart"] == "1"
    assert row["obj_zip_ok"] == "False"
    assert row["ifc_zip_ok"] == "False"
    # The raw tile path is never touched: extraction happens in a private directory.
    assert not tile.with_suffix(".city.json").exists()


def test_tileset_feature_count_deduplicates_content(tmp_path, specs):
    (tmp_path / "tileset.json").write_text(
        json.dumps(
            {"root": {"contents": [{"uri": "tile.gltf"}, {"uri": "./tile.gltf"}]}}
        )
    )
    (tmp_path / "tile.gltf").write_text(
        json.dumps(
            {
                "extensions": {
                    "EXT_structural_metadata": {
                        "schema": {"classes": {"building": {"properties": {}}}},
                        "propertyTables": [
                            {"class": "building", "count": 3, "properties": {}},
                            {"class": "other", "count": 5, "properties": {}},
                        ],
                    }
                }
            }
        )
    )
    _, feature_rows = inspect_tileset(tmp_path, "lod12", specs)
    assert feature_rows == 3


def test_ifc_counts_buildings_and_buildingparts_across_lods(tmp_path, specs):
    """IFC counts are distinct objects over all LoD files, not per file."""
    members = {
        "tile-0.ifc": [("NL.IMBAG.Pand.0000000000000001", None)],
        "tile-1.2.ifc": [
            ("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL"),
            ("NL.IMBAG.Pand.0000000000000001-1", "PARTIAL"),
            # Repeated entity for the same object, must not be counted twice.
            ("NL.IMBAG.Pand.0000000000000001-1", "PARTIAL"),
        ],
        "tile-1.3.ifc": [("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")],
        "tile-2.2.ifc": [("NL.IMBAG.Pand.0000000000000001-0", "PARTIAL")],
    }
    with zipfile.ZipFile(tmp_path / "10-434-716-ifc.zip", "w") as archive:
        for name, entities in members.items():
            member = tmp_path / name
            _write_ifc(member, entities)
            archive.write(member, name)

    system = MagicMock()
    system.run.side_effect = [
        CommandResult(0, "OK\nOK\nOK\nOK"),
        CommandResult(0, "abc123  10-434-716-ifc.zip"),
    ]
    results = validate.ifc(
        system,
        tmp_path,
        "10-434-716",
        url_root="https://data.3dbag.nl",
        version="2026.11.25",
        specs=specs,
    )

    assert results.zip_ok is True
    assert results.nr_ifc_files == 4
    assert results.nr_building == 1
    assert results.nr_buildingpart == 2


class TestAttributeValidationOutcome:
    """Test AttributeValidationOutcome enum."""

    def test_enum_values(self):
        """Test that enum values are correctly defined."""
        assert AttributeValidationOutcome.OK.value == 0
        assert AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES.value == 1
        assert AttributeValidationOutcome.INCORRECT_DATA_TYPE.value == 5

    def test_is_error(self):
        """Test is_error class method."""
        assert not AttributeValidationOutcome.is_error(AttributeValidationOutcome.OK)
        assert AttributeValidationOutcome.is_error(
            AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES
        )


class TestAttributeValidationResultOne:
    """Test AttributeValidationResultOne dataclass."""

    def test_creation_and_frozen(self):
        """Test creating instance and that it's frozen."""
        result = AttributeValidationResultOne(
            attribute_name="test_attr",
            outcome=AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES,
        )
        assert result.attribute_name == "test_attr"
        assert result.outcome == AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES

        # Test frozen
        with pytest.raises(AttributeError):
            result.attribute_name = "new_name"  # pyright: ignore[reportAttributeAccessIssue]


class TestAttributeValidationResults:
    """Test AttributeValidationResults class."""

    def test_init_and_all_ok(self):
        """Test initialization and all_ok method."""
        results = AttributeValidationResults()
        assert results.results == {}
        assert results.all_ok()

    def test_add_errors(self):
        """Test adding various types of errors."""
        results = AttributeValidationResults()

        # OK outcomes are not added
        ok_result = AttributeValidationResultOne(
            attribute_name="attr1", outcome=AttributeValidationOutcome.OK
        )
        results.add_error(ok_result)
        assert results.all_ok()

        # Single error
        error1 = AttributeValidationResultOne(
            attribute_name="attr1",
            outcome=AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES,
        )
        results.add_error(error1)
        assert not results.all_ok()
        assert error1 in results.results["attr1"]

        # Comma-separated attribute names
        error2 = AttributeValidationResultOne(
            attribute_name="attr2,attr3",
            outcome=AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES,
        )
        results.add_error(error2)
        assert "attr2" in results.results
        assert "attr3" in results.results
        assert error2 in results.results["attr2"]
        assert error2 in results.results["attr3"]

    def test_repr(self):
        """Test string representation."""
        results = AttributeValidationResults()
        error = AttributeValidationResultOne(
            attribute_name="attr1",
            outcome=AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES,
        )
        results.add_error(error)

        repr_str = repr(results)
        assert "attr1" in repr_str
        assert "1" in repr_str  # The enum value


class TestCityobjectValidateAttributes:
    """Test cityobject_validate_attributes function."""

    def test_building_validation(self, specs):
        """Test validation and the filesystem bundle passed to Tyler."""
        manifest = specs.attribute_specification
        assert manifest.is_file()
        bundle = json.loads(manifest.read_text(encoding="utf-8"))
        assert bundle["contractVersion"] == "1.0"
        for relative_path in [bundle["semantic"], *bundle["projections"].values()]:
            assert (manifest.parent / relative_path).is_file()
        # Valid CityObject with correct attributes
        co_valid = {
            "type": "Building",
            "attributes": {
                "b3_bag_bag_overlap": 0.95,
                "b3_bouwlagen": 3,
                "b3_z_dak_min": 10.5,
                "b3_h_gebouw": 6.5,
            },
        }
        results = list(cityobject_validate_attributes(specs, co_valid))
        # Should have some results since we're only including a few attributes
        assert any(
            r.outcome == AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES
            for r in results
        )

        # CityObject with extra attributes
        co_extra = {"type": "Building", "attributes": {"invalid_attr": "value"}}
        results = list(cityobject_validate_attributes(specs, co_extra))
        assert any(
            r.outcome == AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES
            for r in results
        )
        assert any("invalid_attr" in r.attribute_name for r in results)

        # CityObject with wrong data type
        co_wrong_type = {
            "type": "Building",
            "attributes": {"b3_bouwlagen": "3"},  # Should be int, not str
        }
        results = list(cityobject_validate_attributes(specs, co_wrong_type))
        assert any(
            r.outcome == AttributeValidationOutcome.INCORRECT_DATA_TYPE for r in results
        )
        for field, value, expected in (
            ("b3_bouwlagen", False, AttributeValidationOutcome.INCORRECT_DATA_TYPE),
            ("identificatie", None, AttributeValidationOutcome.INCORRECT_NULLABLE),
            (
                "b3_val3dity_lod22",
                '["error"]',
                AttributeValidationOutcome.INCORRECT_DATA_TYPE,
            ),
            (
                "b3_dak_type",
                "invalid-roof-category",
                AttributeValidationOutcome.INCORRECT_VALUE,
            ),
        ):
            outcomes = list(
                cityobject_validate_attributes(
                    specs, {"type": "Building", "attributes": {field: value}}
                )
            )
            assert any(
                result.attribute_name == field and result.outcome == expected
                for result in outcomes
            )
        missing = list(cityobject_validate_attributes(specs, {"type": "Building"}))
        assert any(
            result.outcome == AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES
            for result in missing
        )

    def test_semantic_surface_validation(self, specs):
        """Test validation of semantic surface attributes."""
        co_with_semantics = {
            "type": "Building",
            "geometry": [
                {
                    "semantics": {
                        "surfaces": [
                            {"type": "RoofSurface", "extra_semantic_attr": "value"}
                        ]
                    }
                }
            ],
        }

        results = list(cityobject_validate_attributes(specs, co_with_semantics))
        assert any(
            r.outcome == AttributeValidationOutcome.SURFACE_EXTRA_ATTRIBUTES
            for r in results
        )

    @pytest.mark.parametrize(
        ("lod", "angles", "expected"),
        [
            pytest.param(
                "2.2", {"b3_azimut": 180, "b3_hellingshoek": 35.5}, [], id="numeric"
            ),
            pytest.param(
                "2.2", {"b3_azimut": None, "b3_hellingshoek": None}, [], id="null"
            ),
            pytest.param(
                "1.2",
                {"b3_azimut": 180},
                [
                    AttributeValidationResultOne(
                        "b3_azimut", AttributeValidationOutcome.SURFACE_EXTRA_ATTRIBUTES
                    )
                ],
                id="extra-lod12",
            ),
            pytest.param(
                "1.3",
                {"b3_hellingshoek": 35.5},
                [
                    AttributeValidationResultOne(
                        "b3_hellingshoek",
                        AttributeValidationOutcome.SURFACE_EXTRA_ATTRIBUTES,
                    )
                ],
                id="extra-lod13",
            ),
            pytest.param(
                "2.2",
                {"b3_hellingshoek": 35.5},
                [
                    AttributeValidationResultOne(
                        "b3_azimut",
                        AttributeValidationOutcome.SURFACE_MISSING_ATTRIBUTES,
                    )
                ],
                id="missing-azimuth",
            ),
            pytest.param(
                "2.2",
                {"b3_azimut": 180},
                [
                    AttributeValidationResultOne(
                        "b3_hellingshoek",
                        AttributeValidationOutcome.SURFACE_MISSING_ATTRIBUTES,
                    )
                ],
                id="missing-slope",
            ),
            pytest.param(
                "2.2",
                {"b3_azimut": "180", "b3_hellingshoek": 35.5},
                [
                    AttributeValidationResultOne(
                        "b3_azimut", AttributeValidationOutcome.INCORRECT_DATA_TYPE
                    )
                ],
                id="string-angle",
            ),
        ],
    )
    def test_roof_orientation_in_mixed_lods(self, specs, lod, angles, expected):
        roof = {
            "type": "RoofSurface",
            "b3_z_dak_50p": 10.5,
            "b3_z_dak_70p": 11.5,
            "b3_z_dak_min": 9.5,
            "b3_z_max": 12.5,
        }
        angles_by_lod = {
            "1.2": {},
            "1.3": {},
            "2.2": {"b3_azimut": 180, "b3_hellingshoek": 35.5},
        }
        angles_by_lod[lod] = angles
        building_part = {
            "type": "BuildingPart",
            "geometry": [
                {"lod": geometry_lod, "semantics": {"surfaces": [roof | roof_angles]}}
                for geometry_lod, roof_angles in angles_by_lod.items()
            ],
        }

        assert list(cityobject_validate_attributes(specs, building_part)) == expected


class TestGpkgValidateAttributes:
    """Test gpkg_validate_attributes function."""

    @staticmethod
    def _info(specs, layers):
        """An inspection dict in the shape inspect_geopackage produces."""
        return {
            "layers": layers,
            "tables": {
                name: []
                for name in (
                    "gpkg_spatial_ref_sys",
                    "gpkg_contents",
                    "gpkg_geometry_columns",
                )
            },
            "contents": [],
            "geometry_columns": [],
            "spatial_ref_sys": [],
            "integrity": [("ok",)],
        }

    def test_building_layer_validation(self, specs):
        """Test validation of building layers in GPKG."""
        # Valid GPKG info
        gpkg_info_valid = self._info(
            specs,
            [
                {
                    "name": "building_multisurface_lod0",
                    "fields": [
                        {"name": "fid", "type": "Integer64", "nullable": False},
                        {
                            "name": "attribute__b3_bag_bag_overlap",
                            "type": "Real",
                            "nullable": False,
                            "storageType": "REAL",
                        },
                    ],
                }
            ],
        )
        results = list(gpkg_validate_attributes(specs, gpkg_info_valid))
        # Will have missing attributes since we only include two fields
        assert any(
            r.outcome == AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES
            for r in results
        )
        assert all(
            "attribute__b3_bag_bag_overlap" not in r.attribute_name for r in results
        )

        # GPKG with extra fields
        gpkg_info_extra = self._info(
            specs,
            [
                {
                    "name": "building_multisurface_lod0",
                    "fields": [
                        {"name": "extra_field", "type": "String", "nullable": True}
                    ],
                }
            ],
        )
        results = list(gpkg_validate_attributes(specs, gpkg_info_extra))
        assert any(
            r.outcome == AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES
            for r in results
        )
        assert any("extra_field" in r.attribute_name for r in results)

    def test_surface_layer_validation(self, specs):
        """Test validation of surface layers in GPKG."""
        gpkg_info = self._info(
            specs,
            [
                {
                    "name": "semantics",  # This is a surface layer
                    "fields": [
                        {"name": "fid", "type": "Integer64", "nullable": False},
                        {
                            "name": "extra_surface_field",
                            "type": "String",
                            "nullable": True,
                        },
                    ],
                }
            ],
        )
        results = list(gpkg_validate_attributes(specs, gpkg_info))
        # Should detect extra attributes as surface layer errors
        assert any(
            r.outcome == AttributeValidationOutcome.SURFACE_EXTRA_ATTRIBUTES
            for r in results
        )

    def test_field_type_validation(self, specs):
        """Test validation of field types; physical nullability is not compared."""
        gpkg_info = self._info(
            specs,
            [
                {
                    "name": "building_multisurface_lod0",
                    "fields": [
                        {
                            "name": "attribute__b3_val3dity_lod22",
                            "type": "StringList",
                            "nullable": True,
                            "storageType": "TEXT",
                        },  # Wrong OGR type for the declared TEXT
                        {
                            "name": "attribute__identificatie",
                            "type": "String",
                            "nullable": True,
                            "storageType": "TEXT",
                        },  # Physically nullable although required: allowed
                        {"name": "identificatie", "type": "String", "nullable": False},
                    ],
                }
            ],
        )
        results = list(gpkg_validate_attributes(specs, gpkg_info))

        type_errors = [
            r
            for r in results
            if r.outcome == AttributeValidationOutcome.INCORRECT_DATA_TYPE
        ]
        nullable_errors = [
            r
            for r in results
            if r.outcome == AttributeValidationOutcome.INCORRECT_NULLABLE
        ]

        # The StringList OGR type disagrees with the declared TEXT column.
        assert len(type_errors) == 1
        assert type_errors[0].attribute_name == (
            "building_multisurface_lod0.attribute__b3_val3dity_lod22"
        )
        # Nullability is a value-level rule, not a schema rule.
        assert nullable_errors == []

    def test_non_table1_declared_type_is_a_schema_finding(self, specs):
        """A VARCHAR(20) column is accepted by SQLite but not by OGC 12-128."""
        gpkg_info = self._info(
            specs,
            [
                {
                    "name": "building_multisurface_lod0",
                    "fields": [
                        {
                            "name": "attribute__b3_dak_type",
                            "type": "String",
                            "nullable": False,
                            "storageType": "VARCHAR(20)",
                        },
                    ],
                }
            ],
        )
        gpkg_info["tables"] = {
            "building_multisurface_lod0": [
                {
                    "name": "attribute__b3_dak_type",
                    "type": "VARCHAR(20)",
                    "notnull": 0,
                    "pk": 0,
                }
            ]
        }
        results = list(gpkg_validate_attributes(specs, gpkg_info))
        assert any(
            r.attribute_name == "building_multisurface_lod0.attribute__b3_dak_type"
            and r.outcome == AttributeValidationOutcome.INCORRECT_DATA_TYPE
            for r in results
        )

    def test_writer_contract_declared_types_pass(self, specs):
        """INTEGER for a BOOLEAN attribute and MEDIUMINT for an INTEGER attribute."""
        gpkg_info = self._info(
            specs,
            [
                {
                    "name": "building_multisurface_lod0",
                    "fields": [
                        {
                            "name": "attribute__geconstateerd",
                            "type": "Integer64",
                            "nullable": True,
                            "storageType": "INTEGER",
                        },
                        {
                            "name": "attribute__b3_bouwlagen",
                            "type": "Integer",
                            "nullable": True,
                            "storageType": "MEDIUMINT",
                        },
                    ],
                }
            ],
        )
        results = [
            r
            for r in gpkg_validate_attributes(specs, gpkg_info)
            if r.attribute_name
            in (
                "building_multisurface_lod0.attribute__geconstateerd",
                "building_multisurface_lod0.attribute__b3_bouwlagen",
            )
        ]
        assert results == []


class TestIfcValidateAttributes:
    """Test ifc_validate_attributes function."""

    @staticmethod
    def _valid_property_sets(specs):
        return {
            name: {n: p.value_type for n, p in pset.attributes.items()}
            for name, pset in specs.ifc.property_sets.items()
        }

    def test_valid_property_sets(self, specs):
        observed = self._valid_property_sets(specs)
        assert list(ifc_validate_attributes(specs, observed)) == []

    def test_missing_property_set(self, specs):
        observed = self._valid_property_sets(specs)
        del observed["3DBAG_attributes"]
        results = list(ifc_validate_attributes(specs, observed))
        assert any(
            r.outcome == AttributeValidationOutcome.MISSING_CONTAINER
            and r.attribute_name == "3DBAG_attributes"
            for r in results
        )

    def test_unexpected_property_set(self, specs):
        observed = self._valid_property_sets(specs)
        observed["Unexpected"] = {}
        results = list(ifc_validate_attributes(specs, observed))
        assert any(
            r.outcome == AttributeValidationOutcome.UNEXPECTED_CONTAINER
            and r.attribute_name == "Unexpected"
            for r in results
        )

    def test_extra_attribute(self, specs):
        observed = self._valid_property_sets(specs)
        observed["3DBAG_attributes"]["some_extra_attribute"] = "IFCLABEL"
        results = list(ifc_validate_attributes(specs, observed))
        assert any(
            r.outcome == AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES
            and "some_extra_attribute" in r.attribute_name
            for r in results
        )

    def test_missing_attribute(self, specs):
        observed = self._valid_property_sets(specs)
        del observed["3DBAG_attributes"]["identificatie"]
        results = list(ifc_validate_attributes(specs, observed))
        assert any(
            r.outcome == AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES
            and "identificatie" in r.attribute_name
            for r in results
        )

    def test_wrong_value_type(self, specs):
        observed = self._valid_property_sets(specs)
        observed["3DBAG_attributes"]["b3_bag_bag_overlap"] = "IFCLABEL"
        results = list(ifc_validate_attributes(specs, observed))
        assert any(
            r.outcome == AttributeValidationOutcome.INCORRECT_DATA_TYPE
            and "b3_bag_bag_overlap" in r.attribute_name
            for r in results
        )


@pytest.mark.parametrize(
    "value", ["[]", "[101,302]", [], [101, 302], None, "bad", "[true]", "null"]
)
def test_lod_error_representation(specs, value):
    results = cityobject_validate_attributes(
        specs, {"type": "Building", "attributes": {"b3_val3dity_lod22": value}}
    )
    incorrect = any(
        r.attribute_name == "b3_val3dity_lod22"
        and r.outcome == AttributeValidationOutcome.INCORRECT_DATA_TYPE
        for r in results
    )
    assert incorrect is (value in ("bad", "[true]", "null"))


def test_flat_report_counts_only_present_geometries_per_lod():
    objects = {
        "empty": {},
        "footprint": {"geometry": [{"lod": "0"}]},
        "building": {
            "type": "Building",
            "geometry": [{"lod": 0.0}],
            "children": ["a", "b"],
            "attributes": {"b3_val3dity_lod12": "[]", "b3_val3dity_lod22": "[302,601]"},
        },
        "a": {"type": "BuildingPart", "geometry": [{"lod": "2.2"}, {"lod": "1.2"}]},
        "b": {"type": "BuildingPart", "geometry": [{"lod": "1.2"}, {"lod": "2.2"}]},
    }
    report = {
        "features": [
            {"type": "Building", "id": "empty", "validity": False, "errors": []},
            {
                "type": "Building",
                "id": "footprint",
                "validity": False,
                "errors": [{"code": 104, "id": "coid=footprint|geom=0|face=0"}],
            },
            {
                "type": "Building",
                "id": "building",
                "validity": False,
                "errors": [
                    {"code": 302, "id": "coid=a|geom=0|shell=0|face="},
                    {"code": 601, "id": "coid=a|geom=0&&coid=b|geom=1"},
                ],
            },
        ]
    }
    results = CityJSONFileResults()
    _record_cityjson_report(results, report, objects)
    assert results.nr_checked_footprint == 2
    assert results.nr_invalid_footprint == 1
    assert results.asdict()["cj_errors_lod0"] == "[104]"
    assert results.nr_checked_building == 1
    assert results.nr_checked_buildingpart_lod12 == 2
    assert results.nr_checked_buildingpart_lod13 == 0
    assert results.nr_invalid_buildingpart_lod13 == 0
    assert results.nr_checked_buildingpart_lod22 == 2
    assert results.nr_invalid_building == 1
    assert results.nr_invalid_buildingpart_lod12 == 0
    assert results.nr_invalid_buildingpart_lod22 == 2
    assert results.errors_lod12 == []
    assert results.errors_lod22 == [302, 601]
    assert results.nr_mismatch_errors_lod12 == results.nr_mismatch_errors_lod22 == 0
    assert results.nr_mismatch_errors_lod13 == 0


class TestGeoPackageTileValidation:
    """End-to-end GeoPackage tile validation against synthetic writer-contract tiles."""

    @pytest.fixture
    def offline_gdal(self, monkeypatch):
        """Replace the ogrinfo schema read and the ST_IsValid query offline."""
        import bag3d.export.assets.export.inspect_geopackage as igp
        import gpkg_tile

        monkeypatch.setattr(
            igp,
            "_ogr_json",
            lambda runner, path, **kwargs: gpkg_tile.ogr_json_for(path),
        )
        monkeypatch.setattr(igp, "ogr_sql_rows", gpkg_tile.fake_ogr_sql_rows)
        return igp

    @staticmethod
    def _validate_gpkg(tmp_path, specs, name="10-434-716", post=None, **tile_kwargs):
        import gzip
        import sqlite3

        import gpkg_tile
        from bag3d.common.resources.executables import CommandRunner

        tile = gpkg_tile.make_tile(tmp_path / f"{name}.gpkg", specs, **tile_kwargs)
        if post is not None:
            with sqlite3.connect(tile) as con:
                post(con)
        (tmp_path / f"{name}.gpkg.gz").write_bytes(gzip.compress(tile.read_bytes()))
        return validate.gpkg(
            CommandRunner(),
            CommandRunner(),
            tmp_path,
            name,
            "https://data.3dbag.nl",
            "2026.11.25",
            specs,
        )

    def test_valid_tile_passes_all_checks(self, tmp_path, specs, offline_gdal):
        """A pinned-converter tile passes, with a required attribute populated in a
        physically nullable column and a permitted NULL in an optional one."""
        results = self._validate_gpkg(tmp_path, specs)
        assert results.zip_ok is True
        assert results.file_ok is True
        assert results.schema_valid is True
        assert results.values_valid is True
        assert results.geometry_valid is True
        assert results.value_errors == {}
        assert results.attributes_with_errors.all_ok()
        assert results.nr_building == 1
        assert results.nr_buildingpart == 0
        assert results.nr_invalid_2d_geom == 0
        assert json.loads(results.asdict()["gpkg_value_errors"]) == {}

    def test_null_in_required_attribute_fails_values(
        self, tmp_path, specs, offline_gdal
    ):
        results = self._validate_gpkg(tmp_path, specs, row_values={"b3_dak_type": None})
        assert results.file_ok is False
        assert results.schema_valid is True
        assert results.values_valid is False
        assert results.geometry_valid is True
        assert results.value_errors == {
            "building_multisurface_lod0": {
                "attribute__b3_dak_type": {"INCORRECT_NULLABLE": 1}
            }
        }

    def test_invalid_encoded_values_fail_values(self, tmp_path, specs, offline_gdal):
        for attr, value, outcome in (
            ("geconstateerd", 2, "INCORRECT_VALUE"),
            ("b3_val3dity_lod12", "not json", "INCORRECT_VALUE"),
            ("b3_dak_type", "invalid-roof", "INCORRECT_VALUE"),
            ("begingeldigheid", "2023-13-01", "INCORRECT_VALUE"),
        ):
            workdir = tmp_path / attr
            workdir.mkdir()
            results = self._validate_gpkg(workdir, specs, row_values={attr: value})
            assert results.file_ok is False, attr
            assert results.schema_valid is True, attr
            assert results.values_valid is False, attr
            column = f"attribute__{attr}"
            value_errors = results.value_errors
            assert value_errors is not None
            assert value_errors["building_multisurface_lod0"][column] == {outcome: 1}, (
                attr
            )

    def test_non_table1_declared_type_fails_schema(self, tmp_path, specs, offline_gdal):
        results = self._validate_gpkg(
            tmp_path,
            specs,
            declared_overrides={
                "building_multisurface_lod0.attribute__b3_dak_type": "VARCHAR(20)"
            },
        )
        assert results.file_ok is False
        assert results.schema_valid is False
        assert results.values_valid is True
        assert any(
            r.attribute_name == "building_multisurface_lod0.attribute__b3_dak_type"
            and r.outcome == AttributeValidationOutcome.INCORRECT_DATA_TYPE
            for r in results.attributes_with_errors.results.values()
            for r in r
        )

    def test_table1_equivalences_pass_schema(self, tmp_path, specs, offline_gdal):
        """BOOLEAN declared as INTEGER (writer contract) and MEDIUMINT for an
        integer attribute both pass the schema tier."""
        results = self._validate_gpkg(
            tmp_path,
            specs,
            declared_overrides={
                "building_multisurface_lod0.attribute__geconstateerd": "INTEGER",
                "building_multisurface_lod0.attribute__b3_bouwlagen": "MEDIUMINT",
            },
        )
        assert results.schema_valid is True
        assert results.file_ok is True

    def test_boolean_two_fails_values_but_not_schema(
        self, tmp_path, specs, offline_gdal
    ):
        results = self._validate_gpkg(tmp_path, specs, row_values={"geconstateerd": 2})
        assert results.schema_valid is True
        assert results.values_valid is False
        assert results.file_ok is False

    def test_corrupt_geometry_registration_fails_schema(
        self, tmp_path, specs, offline_gdal
    ):
        def corrupt(con):
            con.execute(
                "UPDATE gpkg_geometry_columns SET geometry_type_name = 'POINT' "
                "WHERE table_name = 'building_multisurface_lod0'"
            )

        results = self._validate_gpkg(tmp_path, specs, post=corrupt)
        assert results.schema_valid is False
        assert results.file_ok is False
        assert any(
            "gpkg_geometry_columns" in name
            for name in results.attributes_with_errors.results
        )

    def test_self_intersecting_footprint_fails_geometry(
        self, tmp_path, specs, offline_gdal
    ):
        import gpkg_tile

        bowtie = [(0, 0, 0), (10, 10, 0), (10, 0, 0), (0, 10, 0), (0, 0, 0)]
        results = self._validate_gpkg(
            tmp_path,
            specs,
            footprint_wkb=gpkg_tile.wkb_multipolygonz([[bowtie]]),
        )
        assert results.geometry_valid is False
        assert results.nr_invalid_2d_geom == 1
        assert results.schema_valid is True
        assert results.values_valid is True
        assert results.file_ok is False

    def test_empty_footprint_layer_passes_with_zero(
        self, tmp_path, specs, offline_gdal
    ):
        results = self._validate_gpkg(tmp_path, specs, empty_footprint=True)
        assert results.geometry_valid is True
        assert results.nr_invalid_2d_geom == 0
        assert results.file_ok is True

    def test_missing_footprint_layer_cannot_pass(self, tmp_path, specs, offline_gdal):
        results = self._validate_gpkg(
            tmp_path, specs, drop_layers=("building_multisurface_lod0",)
        )
        assert results.geometry_valid is None
        assert results.nr_invalid_2d_geom is None
        assert results.schema_valid is False
        assert results.file_ok is False
        assert results.asdict()["gpkg_geometry_valid"] is None

    def test_failed_geometry_query_cannot_pass(
        self, tmp_path, specs, offline_gdal, monkeypatch
    ):
        def boom(runner, path, sql, member=None):
            raise RuntimeError("ogrinfo exploded")

        monkeypatch.setattr(offline_gdal, "ogr_sql_rows", boom)
        results = self._validate_gpkg(tmp_path, specs)
        assert results.geometry_valid is None
        assert results.nr_invalid_2d_geom is None
        assert results.schema_valid is True
        assert results.values_valid is True
        assert results.file_ok is False

    def test_vertical_wall_does_not_affect_footprint_validity(
        self, tmp_path, specs, offline_gdal
    ):
        """A vertical semantic face collapses to a line in XY; the 2D criterion
        uses the LoD0 footprint layer only."""
        import gpkg_tile

        wall = gpkg_tile.wkb_polygonz(
            [[(0, 0, 0), (0, 0, 10), (10, 0, 10), (10, 0, 0), (0, 0, 0)]]
        )

        def add_wall(con):
            con.execute(
                "INSERT INTO semantics (id, cityobject_id, geometry_id, semantic_id, "
                "primitive_ix, geometry_type, geometry_lod, semantic_type, geom) "
                "VALUES (1, 'x', 1, 1, 0, 'Wall', '2.2', 'Wall', ?)",
                (gpkg_tile.gpkg_blob(wall),),
            )

        results = self._validate_gpkg(tmp_path, specs, post=add_wall)
        assert results.geometry_valid is True
        assert results.nr_invalid_2d_geom == 0
        assert results.file_ok is True

    def test_real_gdal_inspection(self, tmp_path, specs):
        """Run the inspection through a real ogrinfo when it is available."""
        import os
        from shutil import which

        from bag3d.common.resources.executables import CommandRunner
        import bag3d.export.assets.export.inspect_geopackage as igp
        import gpkg_tile

        exe = which(os.getenv("EXE_PATH_OGRINFO", "ogrinfo"))
        if not exe:
            pytest.skip("ogrinfo is not available")
        tile = gpkg_tile.make_tile(tmp_path / "t.gpkg", specs)
        inspection = igp.inspect_geopackage(
            tile, specs, CommandRunner(exes={"ogrinfo": exe})
        )
        assert inspection.failures == []
        assert inspection.geometry_valid is True
        assert inspection.counts["nr_invalid_2d_geom"] == 0
        assert inspection.value_errors == {}
        assert inspection.values_complete is True
        assert list(gpkg_validate_attributes(specs, inspection.info)) == []

        bowtie = [(0, 0, 0), (10, 10, 0), (10, 0, 0), (0, 10, 0), (0, 0, 0)]
        tile = gpkg_tile.make_tile(
            tmp_path / "bowtie.gpkg",
            specs,
            footprint_wkb=gpkg_tile.wkb_multipolygonz([[bowtie]]),
        )
        inspection = igp.inspect_geopackage(
            tile, specs, CommandRunner(exes={"ogrinfo": exe})
        )
        assert inspection.geometry_valid is False
        assert inspection.counts["nr_invalid_2d_geom"] == 1
