"""Integration tests for the export stage data flow.

Tests that export assets correctly read from reconstruction/export stages
and produce the expected output files.
"""

import csv
import json
import shlex
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest
from bag3d.common.resources.cjindex import CityIndexResource
from bag3d.common.resources.executables import CommandResult
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import ReleaseVersionResource
from bag3d.common.utils.files import tile_basename
from dagster import MetadataValue, Output, asset, materialize

from bag3d.export.assets.export import metadata as metadata_module
from bag3d.export.assets.export.archive import (
    CompressionConfig,
    compressed_tiles,
    geopackage,
)
from bag3d.export.assets.export.metadata import export_index, feature_evaluation
from bag3d.export.assets.export.tile import (
    TylerConfig,
    TylerOutputFormat,
    generate_tyler_config,
    merged_quadtree,
    reconstruction_output_cityjson,
    reconstruction_output_gpkg,
    reconstruction_output_obj_lod12,
    reconstruction_output_obj_lod13,
    reconstruction_output_obj_lod22,
)

VERSION = "test_version"


def _make_reconstruction_feature(root_dir: Path, tile_id: str, pand_id: str) -> Path:
    """Create a CityJSONFeature in the reconstruction stage layout."""
    feature_path = (
        root_dir
        / "stages"
        / "reconstruction"
        / tile_id
        / "objects"
        / pand_id
        / "reconstruct"
        / f"{pand_id}.city.jsonl"
    )
    feature_path.parent.mkdir(parents=True, exist_ok=True)
    content = {
        "type": "CityJSONFeature",
        "id": pand_id,
        "CityObjects": {
            pand_id: {
                "type": "Building",
                "attributes": {
                    "b3_pw_selectie_reden": "A",
                    "b3_pw_bron": "ahn4",
                    "b3_puntdichtheid_ahn3": 5.0,
                    "b3_puntdichtheid_ahn4": 10.0,
                    "b3_puntdichtheid_ahn5": None,
                    "b3_puntdichtheid_ahn6": 18.5,
                    "b3_mutatie_ahn3_ahn4": 0.1,
                    "b3_mutatie_ahn4_ahn5": None,
                    "b3_mutatie_ahn5_ahn6": True,
                    "b3_nodata_fractie_ahn3": 0.0,
                    "b3_nodata_fractie_ahn4": 0.0,
                    "b3_nodata_fractie_ahn5": None,
                    "b3_nodata_fractie_ahn6": 0.125,
                    "b3_nodata_radius_ahn3": 0.0,
                    "b3_nodata_radius_ahn4": 0.0,
                    "b3_nodata_radius_ahn5": None,
                    "b3_nodata_radius_ahn6": 1.5,
                },
                "geometry": [
                    {"type": "Solid", "lod": "0", "boundaries": []},
                    {"type": "Solid", "lod": "1.2", "boundaries": []},
                    {"type": "Solid", "lod": "1.3", "boundaries": []},
                    {"type": "Solid", "lod": "2.2", "boundaries": []},
                ],
            }
        },
        "vertices": [],
    }
    feature_path.write_text(json.dumps(content))
    return feature_path


def test_feature_evaluation_reads_reconstruction(tmp_path):
    """feature_evaluation reads reconstruction stage via cjindex and produces reconstructed_features.csv."""
    tile_id = "10/434/716"
    pand_ids = [
        "NL.IMBAG.Pand.0307100000308298",
        "NL.IMBAG.Pand.0307100000368987",
    ]
    extra_input_id = "NL.IMBAG.Pand.9999999999999999"

    paths = [
        _make_reconstruction_feature(tmp_path, tile_id, pand_id) for pand_id in pand_ids
    ]

    # Build mock PackageRef objects backed by the real on-disk files
    refs_with_bytes = []
    for pand_id, path in zip(pand_ids, paths):
        ref = MagicMock()
        ref.model_id = pand_id
        ref.source_path = str(path)
        refs_with_bytes.append((ref, path.read_bytes()))

    refs = [r for r, _ in refs_with_bytes]
    bytes_map = {r.model_id: b for r, b in refs_with_bytes}

    mock_idx = MagicMock()
    mock_idx.status.return_value = MagicMock(needs_reindex=False)
    mock_idx.feature_bounds_summary.return_value.package_count = len(refs)
    mock_idx.package_ref_page_after_record_id.side_effect = lambda after, limit: (
        refs if after is None else []
    )
    mock_idx.read_package.side_effect = lambda ref: json.loads(bytes_map[ref.model_id])

    recon_resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )

    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    output_dir = tmp_path / "stages" / "export" / VERSION

    mock_db = MagicMock()
    # Return reconstructed + one extra that was not reconstructed
    mock_db.connection.get_query.return_value = [
        (pand_ids[0],),
        (pand_ids[1],),
        (extra_input_id,),
    ]

    with patch(
        "bag3d.export.assets.export.metadata.open_ready_index",
        return_value=mock_idx,
    ):
        output = cast(
            Output[Path],
            feature_evaluation(file_store, mock_db, version, recon_resource),
        )

    result_csv = output.value
    assert result_csv.exists()
    assert result_csv.name == "reconstructed_features.csv"
    assert output.metadata["artifact path"] == MetadataValue.path(result_csv)
    assert output.metadata["unreconstructed buildings"].value == 1

    with result_csv.open() as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    row_ids = {row["id"] for row in rows}
    assert pand_ids[0] in row_ids
    assert pand_ids[1] in row_ids
    assert extra_input_id in row_ids

    ahn6_values = {
        "b3_puntdichtheid_ahn6": "18.5",
        "b3_mutatie_ahn5_ahn6": "True",
        "b3_nodata_fractie_ahn6": "0.125",
        "b3_nodata_radius_ahn6": "1.5",
    }
    expected_cols = {
        "id",
        "identificatie",
        "lod_0",
        "lod_12",
        "lod_13",
        "lod_22",
        "has_geometry",
        *ahn6_values,
    }
    assert reader.fieldnames is not None
    assert expected_cols.issubset(set(reader.fieldnames))

    # Reconstructed buildings should have geometry
    for row in rows:
        if row["id"] in pand_ids:
            assert row["has_geometry"] == "True"
            assert row["lod_0"] == "1"
            assert row["lod_22"] == "1"
            assert {name: row[name] for name in ahn6_values} == ahn6_values
        elif row["id"] == extra_input_id:
            assert row["has_geometry"] == "False"
            assert all(row[name] == "" for name in ahn6_values)

    # not_reconstructed_buildings.txt should list the extra ID
    not_recon_file = output_dir / "not_reconstructed_buildings.txt"
    assert not_recon_file.exists()
    not_recon_ids = not_recon_file.read_text().strip().splitlines()
    assert extra_input_id in not_recon_ids
    assert pand_ids[0] not in not_recon_ids


def test_metadata_creates_versioned_export_directory(tmp_path, monkeypatch):
    """metadata writes metadata.json even when the versioned export dir is absent."""
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)

    mock_instance = MagicMock()
    mock_instance.fetch_materializations.return_value.records = []
    context = cast(object, SimpleNamespace(instance=mock_instance))

    monkeypatch.setattr(metadata_module, "_build_software_list", list)

    decorated_fn = cast(Any, metadata_module.metadata.op.compute_fn).decorated_fn
    result = decorated_fn(
        context,
        file_store,
        version,
    )

    output_path = tmp_path / "stages" / "export" / VERSION / "metadata.json"
    assert output_path.exists()
    assert cast(Path, result.value) == output_path
    assert result.metadata["artifact path"] == MetadataValue.path(output_path)

    metadata_json = json.loads(output_path.read_text())
    assert metadata_json["dataQualityInfo"]["lineage"]["software"] == []


def _make_quadtree_tsv(path: Path, tile_ids: list[str]) -> None:
    """Create a tyler-format quadtree.tsv."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.writer(f, delimiter="\t")
        writer.writerow(["id", "level", "nr_items", "leaf", "wkt"])
        for tid in tile_ids:
            writer.writerow([tid, "3", "10", "true", "POLYGON((0 0,1 0,1 1,0 1,0 0))"])


def _make_tile_files(basename: Path) -> None:
    """Create placeholder Tyler tile files."""
    basename.parent.mkdir(parents=True, exist_ok=True)
    (basename.with_suffix(".city.json")).write_text("{}")
    (basename.with_suffix(".gpkg")).write_bytes(b"")
    (basename.with_name(f"{basename.name}-ifc.zip")).write_bytes(b"")
    for suffix in ("-lod12.obj", "-lod13.obj", "-lod22.obj"):
        (basename.with_name(f"{basename.name}{suffix}")).write_text("")


@pytest.mark.parametrize(
    ("tiles_resource", "directory_name"),
    [(TilesDirResource(), "tiles"), (TilesDirResource(name="t"), "t")],
)
def test_export_index_reads_quadtree(tmp_path, tiles_resource, directory_name):
    """export_index parses quadtree.tsv and checks tile file existence."""
    tile_ids = ["10/434/716", "10/435/717"]
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)

    export_dir = tmp_path / "stages" / "export" / VERSION
    tiles_dir = export_dir / directory_name

    _make_quadtree_tsv(export_dir / "quadtree.tsv", tile_ids)
    _make_tile_files(tiles_dir / "10/434/716/10-434-716")
    _make_tile_files(tiles_dir / "10/435/717/10-435-717")

    output = cast(
        Output[Path],
        export_index(file_store, version, export_dir / "quadtree.tsv", tiles_resource),
    )
    result_path = output.value

    assert result_path.exists()
    assert result_path.name == "export_index.csv"
    assert output.metadata["artifact path"] == MetadataValue.path(result_path)
    assert output.metadata["indexed tiles"].value == 2

    with result_path.open() as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    assert len(rows) == len(tile_ids)
    expected_cols = {"tile_id", "has_cityjson", "has_gpkg", "has_ifc", "has_obj", "wkt"}
    assert reader.fieldnames is not None
    assert expected_cols == set(reader.fieldnames)

    for row in rows:
        assert row["tile_id"] in tile_ids
        assert row["has_cityjson"] == "True"
        assert row["has_gpkg"] == "True"
        assert row["has_ifc"] == "True"
        assert row["has_obj"] == "True"
        assert row["wkt"] == "POLYGON((0 0,1 0,1 1,0 1,0 0))"


def test_compressed_tiles(tmp_path):
    """compressed_tiles gzips CityJSON/GPKG and zips OBJ files, removing originals."""
    tile_id = "10/434/71"
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    tiles_resource = TilesDirResource(name="custom-tiles")

    export_dir = tmp_path / "stages" / "export" / VERSION
    tiles_dir = export_dir / tiles_resource.name
    basename = tiles_dir / "10/434/71/10-434-71"
    basename.parent.mkdir(parents=True, exist_ok=True)

    # Create tile files
    cj_file = basename.with_suffix(".city.json")
    gpkg_file = basename.with_suffix(".gpkg")
    obj_file = basename.with_name("10-434-71-lod22.obj")
    mtl_file = basename.with_name("10-434-71-lod22.obj.mtl")

    cj_file.write_text('{"type":"CityJSON"}')
    gpkg_file.write_bytes(b"fake-gpkg-content")
    obj_file.write_text("v 0 0 0")
    mtl_file.write_text("newmtl material")
    neighboring_obj_file = basename.with_name("10-434-716-lod22.obj")
    neighboring_obj_file.write_text("v 0 0 0")

    # Create export_index.csv as input
    export_index_path = export_dir / "export_index.csv"
    with export_index_path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["tile_id", "has_cityjson", "has_gpkg", "has_obj", "wkt"])
        writer.writerow(
            [tile_id, "True", "True", "True", "POLYGON((0 0,1 0,1 1,0 1,0 0))"]
        )

    output = cast(
        Output[None],
        compressed_tiles(
            CompressionConfig(concurrency=1),
            file_store,
            version,
            export_index_path,
            tiles_resource,
        ),
    )

    # Compressed files exist
    assert basename.with_suffix(".city.json.gz").exists()
    assert basename.with_suffix(".gpkg.gz").exists()
    assert basename.with_name("10-434-71-obj.zip").exists()
    assert output.metadata["artifact path"] == MetadataValue.path(tiles_dir)
    assert output.metadata["tiles processed"].value == 1
    assert output.metadata["missing inputs by format"].value == {"IFC": 1}

    # Original uncompressed files are deleted
    assert not cj_file.exists()
    assert not gpkg_file.exists()
    assert not obj_file.exists()
    assert not mtl_file.exists()
    assert neighboring_obj_file.exists()


def test_distribution_exports_use_cityjson_quadtree(tmp_path):
    """CityJSON provides the tile cells for the index and national GeoPackage."""
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    tiles_resource = TilesDirResource(name="custom-tiles")
    export_dir = file_store.stage_subdir("export", VERSION)
    tiles_dir = export_dir / tiles_resource.name
    debug_dir = export_dir / "debug"
    debug_dir.mkdir()
    stale_level = debug_dir / "quadtree_level-5.tsv"
    stale_level.touch()
    (debug_dir / "quadtree.tsv").write_text("old merge", encoding="utf-8")
    fixture_dir = Path(__file__).resolve().parents[3] / "repro" / "issue-573"
    leaf_ids = ["3/8/4", "4/16/8"]
    empty_leaf = "4/18/8"
    internal_node = "3/16/8"
    metadata_path = tmp_path / "metadata.json"
    metadata_path.write_text(
        json.dumps({"identificationInfo": {"citation": {"edition": VERSION}}})
    )

    runner = MagicMock()

    def run(command, *, exe_name, cwd, logger):
        assert exe_name == "tyler"
        arguments = shlex.split(command)
        assert "RUST_LOG=debug" in arguments
        assert "--tiles-dir=custom-tiles" in arguments
        assert Path(cwd) == export_dir
        assert f"--output={export_dir}" in arguments
        assert "--verbose" not in arguments
        assert not any(arg.startswith("--attribute-") for arg in arguments)
        assert arguments[arguments.index("--lod-building") + 1] == "0"
        assert [
            arguments[i + 1]
            for i, arg in enumerate(arguments)
            if arg == "--lod-building-part"
        ] == ["1.2", "1.3", "2.2"]
        gpkg_flags = {
            "--gpkg-split-lod",
            "--gpkg-include-semantics",
            "--gpkg-include-hierarchy",
        }
        if "--format=cityjson" in arguments:
            assert "--debug-dump-grid" in arguments
            assert gpkg_flags.isdisjoint(arguments)
            assert not stale_level.exists()
            for fixture in fixture_dir.glob("quadtree_level-*.tsv"):
                copyfile(fixture, debug_dir / fixture.name)
            with (debug_dir / "quadtree_level-4.tsv").open("a", encoding="utf-8") as f:
                f.write(
                    f"{empty_leaf}\t4\t0\tPOLYGON((120748.32449951171 484199.4384907532, "
                    "121492.32449951171 484199.4384907532, 121492.32449951171 484943.4384907532, "
                    "120748.32449951171 484943.4384907532, 120748.32449951171 484199.4384907532))\n"
                )
            suffix = ".city.json"
        else:
            assert "--format=gpkg" in arguments
            assert "--debug-dump-grid" not in arguments
            assert gpkg_flags <= set(arguments)
            suffix = ".gpkg"
        for tile_id in [*leaf_ids, internal_node, empty_leaf]:
            path = tile_basename(tiles_dir, tile_id).with_suffix(suffix)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        return CommandResult(0, "")

    runner.run.side_effect = run
    tyler = SimpleNamespace(runner=runner)

    for exporter in (reconstruction_output_gpkg, reconstruction_output_cityjson):
        output = cast(
            Output[Path],
            exporter(
                TylerConfig(concurrency=1, verbose=True),
                metadata_path,
                tyler,
                file_store,
                version,
                Specs3DBAGResource(),
                tiles_resource,
            ),
        )
        assert output.value == export_dir
        assert output.metadata["artifact path"] == MetadataValue.path(export_dir)

    @asset(key_prefix="export", name="reconstruction_output_cityjson")
    def tyler_result() -> Path:
        return export_dir

    result = materialize([tyler_result, merged_quadtree])
    quadtree_path = result.output_for_node("merged_quadtree")
    assert quadtree_path == debug_dir / "quadtree.tsv"
    with quadtree_path.open(encoding="utf-8", newline="") as f:
        flags = {row["id"]: row["leaf"] for row in csv.DictReader(f, delimiter="\t")}
    assert flags == {
        **dict.fromkeys([*leaf_ids, empty_leaf], "true"),
        internal_node: "false",
    }
    event = result.asset_materializations_for_node("merged_quadtree")[0]
    assert event.metadata["artifact path"] == MetadataValue.path(quadtree_path)
    index = cast(
        Output[Path], export_index(file_store, version, quadtree_path, tiles_resource)
    )
    assert index.value == export_dir / "export_index.csv"
    with index.value.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    assert [row["tile_id"] for row in rows] == leaf_ids
    assert all(row["has_cityjson"] == row["has_gpkg"] == "True" for row in rows)

    merge_runner = MagicMock()

    def run_gdal(command, *, exe_name, logger):
        args = shlex.split(command)
        if exe_name == "ogr2ogr" or exe_name == "sozip":
            Path(args[-2]).touch()
        return CommandResult(0, "")

    merge_runner.run.side_effect = run_gdal
    national = cast(
        Output[Path],
        geopackage(
            file_store,
            SimpleNamespace(runner=merge_runner),
            version,
            quadtree_path,
            tiles_resource,
        ),
    )
    merge_inputs = [
        shlex.split(call.args[0])[-1]
        for call in merge_runner.run.call_args_list
        if call.kwargs["exe_name"] == "ogr2ogr"
    ]
    assert merge_inputs == [
        str(tile_basename(tiles_dir, tile_id).with_suffix(".gpkg"))
        for tile_id in leaf_ids
    ]
    assert national.metadata["expected tiles"].value == len(leaf_ids)
    assert national.metadata["nr_failed"].value == 0


def test_reconstruction_output_obj_lods(tmp_path):
    """Export arguments select the correct LoD and 3D Tiles attributes."""
    from bag3d.export.assets.export.tile import LevelOfDetail

    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    metadata_path = tmp_path / "metadata.json"
    metadata_path.write_text(
        json.dumps({"identificationInfo": {"citation": {"edition": VERSION}}})
    )

    specs = Specs3DBAGResource()
    export_dir = tmp_path / "stages" / "export" / VERSION

    # Test generate_tyler_config for each LoD
    for loc, expected_lod in [
        (LevelOfDetail.lod12, "1.2"),
        (LevelOfDetail.lod13, "1.3"),
        (LevelOfDetail.lod22, "2.2"),
    ]:
        params, out_dir = generate_tyler_config(
            specs=specs,
            data_format=TylerOutputFormat.OBJ,
            locations=(loc,),
            export_dir=export_dir,
        )
        assert out_dir == export_dir
        assert f"--format={TylerOutputFormat.OBJ}" in params
        assert f"--output={export_dir}" in params
        assert "--tiles-dir=tiles" in params
        assert "--object-type=BuildingPart" in params
        assert f"--lod-building-part={expected_lod}" in params
        assert not any(p.startswith("--attribute-") for p in params)
        tiles_params, tileset_dir = generate_tyler_config(
            specs=specs,
            data_format=TylerOutputFormat.OGC3DTILES,
            locations=(loc,),
            export_dir=export_dir,
            tiles_dir_name="custom-tiles",
        )
        assert tileset_dir == export_dir / "ogc3dtiles" / loc.value
        assert "--tiles-dir=custom-tiles" in tiles_params
        assert "--format=3dtiles" in tiles_params
        assert "--3dtiles-metadata-class=building" in tiles_params
        assert "--include-parent-attributes" in tiles_params
        assert not any(p.startswith("--attribute-") for p in tiles_params)
        assert {
            "--object-attributes=b3_h_gebouw:float",
            "--object-attributes=b3_z_maaiveld:float",
            "--object-attributes=b3_z_nok:float",
        }.issubset(tiles_params)
        assert {
            "--object-attributes=b3_mutatie_ahn5_ahn6:bool",
            "--object-attributes=b3_nodata_fractie_ahn6:float",
            "--object-attributes=b3_nodata_radius_ahn6:float",
            "--object-attributes=b3_puntdichtheid_ahn6:float",
        }.issubset(tiles_params)
        assert {
            p.removeprefix("--object-attributes=").split(":", 1)[0]
            for p in tiles_params
            if p.startswith("--object-attributes=")
        } == set(specs.tileset(loc.value).properties)

    for data_format in (TylerOutputFormat.CITYJSON, TylerOutputFormat.GPKG):
        params, _ = generate_tyler_config(
            specs=specs, data_format=data_format, locations=(), export_dir=export_dir
        )
        assert "--tiles-dir=tiles" in params
        assert not any(p.startswith("--attribute-") for p in params)

    # Test asset functions
    ran_commands = []
    runner = MagicMock()

    def run(command, **kwargs):
        ran_commands.append(command)
        return CommandResult(0, "")

    runner.run.side_effect = run
    tyler = SimpleNamespace(runner=runner)

    for asset_func, expected_lod in [
        (reconstruction_output_obj_lod12, "1.2"),
        (reconstruction_output_obj_lod13, "1.3"),
        (reconstruction_output_obj_lod22, "2.2"),
    ]:
        out = cast(
            Output[Path],
            asset_func(
                TylerConfig(concurrency=1),
                metadata_path,
                tyler,
                file_store,
                version,
                specs,
                TilesDirResource(name="custom-tiles"),
            ),
        )
        assert out.value == export_dir
        assert out.metadata["LoDs"].value == expected_lod
        arguments = shlex.split(ran_commands[-1])
        assert f"--lod-building-part={expected_lod}" in arguments
        assert "--tiles-dir=custom-tiles" in arguments


def test_tyler_failure_reports_export_and_command_error(tmp_path):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    metadata_path = tmp_path / "metadata.json"
    metadata_path.write_text(
        json.dumps({"identificationInfo": {"citation": {"edition": VERSION}}})
    )
    runner = MagicMock()
    runner.run.return_value = CommandResult(2, "", "missing input tiles")
    tyler = SimpleNamespace(runner=runner)

    with pytest.raises(
        RuntimeError, match=r"Tyler obj .*LoD 1.2.*exit 2.*missing input tiles"
    ) as error:
        reconstruction_output_obj_lod12(
            TylerConfig(),
            metadata_path,
            tyler,
            file_store,
            version,
            Specs3DBAGResource(),
            TilesDirResource(),
        )
    assert str(tmp_path / "stages" / "export" / VERSION) in str(error.value)


@pytest.mark.parametrize(
    ("tiles_dir_name", "tile_id", "tile_file"),
    [
        ("t", "0/0/0", "0/0/0/0-0-0.gpkg"),
        ("custom-tiles", "10/434/716", "10/434/716/10-434-716.gpkg"),
    ],
)
def test_geopackage_index_failure_reports_layer_and_command_error(
    tmp_path, tiles_dir_name, tile_id, tile_file
):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    tiles_resource = TilesDirResource(name=tiles_dir_name)
    export_dir = tmp_path / "stages" / "export" / VERSION
    quadtree = export_dir / "quadtree.tsv"
    _make_quadtree_tsv(quadtree, [tile_id])
    gpkg_path = export_dir / tiles_dir_name / tile_file
    gpkg_path.parent.mkdir(parents=True)
    gpkg_path.touch()
    runner = MagicMock()
    runner.run.side_effect = [
        CommandResult(0, ""),
        CommandResult(1, "", "missing layer"),
    ]
    gdal = SimpleNamespace(runner=runner)

    with pytest.raises(
        RuntimeError, match=r"ogrinfo .*spatial index for pand .*exit 1.*missing layer"
    ):
        geopackage(file_store, gdal, version, quadtree, tiles_resource)

    command = shlex.split(runner.run.call_args_list[0].args[0])
    assert command[-1] == str(gpkg_path)


def test_geopackage_rejects_short_tile_filename(tmp_path):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    version = ReleaseVersionResource(version=VERSION)
    tiles_resource = TilesDirResource(name="t")
    export_dir = file_store.stage_subdir("export", version.version)
    quadtree = export_dir / "debug" / "quadtree.tsv"
    _make_quadtree_tsv(quadtree, ["0/0/0"])
    short_path = export_dir / "t/0/0/0.gpkg"
    short_path.parent.mkdir(parents=True)
    short_path.touch()
    runner = MagicMock()

    with pytest.raises(ValueError, match=r"Did not find any \.gpkg file"):
        geopackage(
            file_store,
            SimpleNamespace(runner=runner),
            version,
            quadtree,
            tiles_resource,
        )

    runner.run.assert_not_called()
