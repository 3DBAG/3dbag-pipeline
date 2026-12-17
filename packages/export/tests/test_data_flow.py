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
from typing import cast
from unittest.mock import MagicMock, patch

import pytest
from bag3d.common.resources.cjindex import CityIndexResource
from bag3d.common.resources.executables import CommandResult
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import initialize_release_identity
from bag3d.common.utils.files import tile_basename
from dagster import MetadataValue, Output, asset, materialize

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

    without_geometry = json.loads(paths[1].read_text())
    without_geometry["CityObjects"][pand_ids[1]].pop("geometry")
    paths[1].write_text(json.dumps(without_geometry))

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
    _, identity = initialize_release_identity(file_store, VERSION)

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
            feature_evaluation(None, identity, file_store, mock_db, recon_resource),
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
        if row["id"] == pand_ids[0]:
            assert row["has_geometry"] == "True"
            assert row["lod_0"] == "1"
            assert row["lod_22"] == "1"
            assert {name: row[name] for name in ahn6_values} == ahn6_values
        elif row["id"] == pand_ids[1]:
            assert row["has_geometry"] == "False"
            assert row["reconstruction_status"] == "reconstructed"
        elif row["id"] == extra_input_id:
            assert row["has_geometry"] == "False"
            assert all(row[name] == "" for name in ahn6_values)

    assert {
        row["id"] for row in rows if row["reconstruction_status"] == "not_reconstructed"
    } == {extra_input_id}
    assert not (result_csv.parent / "not_reconstructed_buildings.txt").exists()
    assert output.metadata["point cloud sources"].value == ["AHN3", "AHN4", "AHN6"]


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

    export_dir = tmp_path / "stages" / "export" / VERSION
    tiles_dir = export_dir / directory_name

    _make_quadtree_tsv(export_dir / "quadtree.tsv", tile_ids)
    _make_tile_files(tiles_dir / "10/434/716/10-434-716")
    _make_tile_files(tiles_dir / "10/435/717/10-435-717")

    output = cast(
        Output[Path],
        export_index(None, export_dir / "quadtree.tsv", tiles_resource),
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


def test_export_index_covers_every_nonempty_leaf(tmp_path):
    """#593: the index has a row for every nonempty leaf; the has_* flags check the
    exported tile files of each leaf, including leaves with missing formats."""
    tiles_resource = TilesDirResource(name="tiles")
    export_dir = tmp_path / "stages" / "export" / VERSION
    tiles_dir = export_dir / tiles_resource.name
    leaf_ids = ["10/434/716", "10/435/717", "10/436/718"]
    quadtree = export_dir / "quadtree.tsv"
    _make_quadtree_tsv(quadtree, leaf_ids)

    full = tile_basename(tiles_dir, leaf_ids[0])
    _make_tile_files(full)

    partial = tile_basename(tiles_dir, leaf_ids[1])
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.with_suffix(".city.json").write_text("{}")
    partial.with_suffix(".gpkg").write_bytes(b"gpkg")
    # leaf_ids[2] has no files at all: still a nonempty quadtree leaf.

    index = cast(Output[Path], export_index(None, quadtree, tiles_resource))
    with index.value.open(encoding="utf-8", newline="") as stream:
        rows = {row["tile_id"]: row for row in csv.DictReader(stream)}

    assert set(rows) == set(leaf_ids)
    assert all(
        rows[leaf_ids[0]][f"has_{fmt}"] == "True"
        for fmt in ("cityjson", "gpkg", "ifc", "obj")
    )
    assert rows[leaf_ids[1]]["has_cityjson"] == "True"
    assert rows[leaf_ids[1]]["has_gpkg"] == "True"
    assert rows[leaf_ids[1]]["has_obj"] == "False"
    assert rows[leaf_ids[1]]["has_ifc"] == "False"
    assert all(
        rows[leaf_ids[2]][f"has_{fmt}"] == "False"
        for fmt in ("cityjson", "gpkg", "ifc", "obj")
    )


def test_compressed_export_rejects_stale_metadata_gpkg(tmp_path):
    """#593: a staging directory with a retired file (stale metadata.gpkg) or a
    missing release artifact fails the deploy handoff."""
    from dagster import DagsterInstance, asset, materialize

    from bag3d.export.assets.deploy.servers import compressed_export
    from bag3d.export.lineage import RELEASE_FILES

    file_store = FileStoreResource(root_dir=str(tmp_path))
    _, identity_path = initialize_release_identity(
        file_store, "attempt", edition="v2026.12.09"
    )
    export_dir = file_store.stage_subdir("export", "attempt")
    for name in RELEASE_FILES:
        path = export_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    (export_dir / "metadata.gpkg").touch()

    @asset(key_prefix="export", name="release_identity")
    def saved_identity() -> Path:
        return identity_path

    @asset(key_prefix="export", name="metadata")
    def staged_metadata() -> Path:
        return export_dir / "metadata.json"

    with DagsterInstance.ephemeral() as instance:
        with pytest.raises(ValueError, match="Retired files.*metadata.gpkg"):
            materialize(
                [saved_identity, staged_metadata, compressed_export],
                resources={"file_store": file_store},
                instance=instance,
            )

        (export_dir / "metadata.gpkg").unlink()
        (export_dir / "validation_coverage.json").unlink()
        with pytest.raises(ValueError, match="Missing required release artifacts"):
            materialize(
                [saved_identity, staged_metadata, compressed_export],
                resources={"file_store": file_store},
                instance=instance,
            )


def test_compressed_tiles(tmp_path):
    """compressed_tiles gzips CityJSON/GPKG and zips OBJ files, removing originals."""
    tile_id = "10/434/71"
    file_store = FileStoreResource(root_dir=str(tmp_path))
    tiles_resource = TilesDirResource(name="custom-tiles")

    export_dir = tmp_path / "stages" / "export" / VERSION
    tiles_dir = export_dir / tiles_resource.name
    basename = tiles_dir / "10/434/71/10-434-71"
    basename.parent.mkdir(parents=True, exist_ok=True)

    # Create tile files
    cj_file = basename.with_suffix(".city.json")
    gpkg_file = basename.with_suffix(".gpkg")
    obj_files = [
        basename.with_name(f"10-434-71-lod{lod}.obj") for lod in ("12", "13", "22")
    ]
    mtl_file = basename.with_name("10-434-71-lod22.obj.mtl")

    cj_file.write_text('{"type":"CityJSON"}')
    gpkg_file.write_bytes(b"fake-gpkg-content")
    for obj_file in obj_files:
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
            None,
            CompressionConfig(concurrency=1),
            file_store,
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
    for obj_file in obj_files:
        assert not obj_file.exists()
    assert not mtl_file.exists()
    assert neighboring_obj_file.exists()


def test_distribution_exports_use_cityjson_quadtree(tmp_path):
    """CityJSON provides the tile cells for the index and national GeoPackage."""
    file_store = FileStoreResource(root_dir=str(tmp_path))
    tiles_resource = TilesDirResource(name="custom-tiles")
    _, identity = initialize_release_identity(file_store, VERSION)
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
        assert "--format=cityjson" in arguments
        assert "--debug-dump-grid" in arguments
        assert not stale_level.exists()
        for fixture in fixture_dir.glob("quadtree_level-*.tsv"):
            copyfile(fixture, debug_dir / fixture.name)
        with (debug_dir / "quadtree_level-4.tsv").open("a", encoding="utf-8") as f:
            f.write(
                f"{empty_leaf}\t4\t0\tPOLYGON((120748.32449951171 484199.4384907532, "
                "121492.32449951171 484199.4384907532, 121492.32449951171 484943.4384907532, "
                "120748.32449951171 484943.4384907532, 120748.32449951171 484199.4384907532))\n"
            )
        for tile_id in [*leaf_ids, internal_node, empty_leaf]:
            base = tile_basename(tiles_dir, tile_id)
            base.parent.mkdir(parents=True, exist_ok=True)
            base.with_suffix(".city.json").touch()
            base.with_suffix(".gpkg").touch()
        return CommandResult(0, "")

    runner.run.side_effect = run
    tyler = SimpleNamespace(runner=runner)

    output = cast(
        Output[Path],
        reconstruction_output_cityjson(
            None,
            TylerConfig(concurrency=1, verbose=True),
            identity,
            tyler,
            file_store,
            Specs3DBAGResource(),
            tiles_resource,
        ),
    )
    assert output.value == export_dir
    assert output.metadata["artifact path"] == MetadataValue.path(export_dir)

    @asset(key_prefix="export", name="reconstruction_output_cityjson")
    def tyler_result() -> Output[Path]:
        return Output(export_dir, metadata=output.metadata)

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
    index = cast(Output[Path], export_index(None, quadtree_path, tiles_resource))
    assert index.value == export_dir / "export_index.csv"
    with index.value.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    assert [row["tile_id"] for row in rows] == leaf_ids
    assert all(row["has_cityjson"] == row["has_gpkg"] == "True" for row in rows)

    def build_archive(gpkg, archive, inputs, _specs, _runner):
        assert inputs == [
            (tile_id, tile_basename(tiles_dir, tile_id).with_suffix(".gpkg"))
            for tile_id in leaf_ids
        ]
        gpkg.touch()
        archive.write_bytes(b"verified archive")
        return {"semantics": 2}

    with patch(
        "bag3d.export.assets.export.archive.build_national_geopackage", build_archive
    ):
        national = cast(
            Output[Path],
            geopackage(
                None,
                SimpleNamespace(runner=MagicMock()),
                quadtree_path,
                tiles_resource,
                Specs3DBAGResource(),
            ),
        )
    assert national.metadata["expected tiles"].value == len(leaf_ids)
    assert national.metadata["merged tiles"].value == len(leaf_ids)
    assert national.metadata["layer row counts"].value == {"semantics": 2}


def test_tyler_3dtiles_selects_lod_and_attributes(tmp_path):
    """Export arguments select the correct LoD and 3D Tiles attributes."""
    from bag3d.export.assets.export.tile import LevelOfDetail

    specs = Specs3DBAGResource()
    export_dir = tmp_path / "stages" / "export" / VERSION

    for loc, expected_lod in [
        (LevelOfDetail.lod12, "1.2"),
        (LevelOfDetail.lod13, "1.3"),
        (LevelOfDetail.lod22, "2.2"),
    ]:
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
        assert f"--lod-building-part={expected_lod}" in tiles_params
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


def test_tyler_failure_reports_export_and_command_error(tmp_path):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    _, identity = initialize_release_identity(file_store, VERSION)
    runner = MagicMock()
    runner.run.return_value = CommandResult(2, "", "missing input tiles")
    tyler = SimpleNamespace(runner=runner)

    with pytest.raises(
        RuntimeError, match=r"Tyler cityjson .*exit 2.*missing input tiles"
    ) as error:
        reconstruction_output_cityjson(
            None,
            TylerConfig(),
            identity,
            tyler,
            file_store,
            Specs3DBAGResource(),
            TilesDirResource(),
        )
    assert str(tmp_path / "stages" / "export" / VERSION) in str(error.value)


def test_geopackage_rejects_short_tile_filename(tmp_path):
    file_store = FileStoreResource(root_dir=str(tmp_path))
    tiles_resource = TilesDirResource(name="t")
    export_dir = file_store.stage_subdir("export", VERSION)
    quadtree = export_dir / "debug" / "quadtree.tsv"
    _make_quadtree_tsv(quadtree, ["0/0/0"])
    short_path = export_dir / "t/0/0/0.gpkg"
    short_path.parent.mkdir(parents=True)
    short_path.touch()
    runner = MagicMock()

    with pytest.raises(ValueError, match=r"Missing GeoPackage for tile 0/0/0"):
        geopackage(
            None,
            SimpleNamespace(runner=runner),
            quadtree,
            tiles_resource,
            Specs3DBAGResource(),
        )

    runner.run.assert_not_called()


def test_release_identity_concurrent_retries(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import date

    file_store = FileStoreResource(root_dir=str(tmp_path))
    first = date(2026, 12, 9)
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(
            executor.map(
                lambda _: initialize_release_identity(
                    file_store, "release", staging_key="stage", today=first
                ),
                range(16),
            )
        )
    identity, path = results[0]
    assert all(result == (identity, path) for result in results)
    assert identity.edition == "v2026.12.09"
    assert identity.citation_date == first.isoformat()
    assert initialize_release_identity(
        file_store, "release", staging_key="stage", today=date(2026, 12, 10)
    ) == (identity, path)
    assert (
        initialize_release_identity(file_store, "another", today=first)[0].uuid
        != identity.uuid
    )
    with pytest.raises(ValueError, match="belongs to"):
        initialize_release_identity(file_store, "third", staging_key="stage")
    with pytest.raises(ValueError, match="Conflicting"):
        initialize_release_identity(
            file_store, "release", staging_key="stage", edition="v2026.12.10"
        )


@pytest.mark.parametrize("point_cloud", ["AHN5", "AHN6"])
def test_selected_materializations_are_preserved_in_packaged_metadata(
    tmp_path, point_cloud
):
    from tarfile import open as open_tar

    from bag3d.common.utils.lineage import (
        FLOORS,
        PARTY_WALLS,
        RECONSTRUCTION,
        RECONSTRUCTION_INPUT,
        TOOLS,
        MaterializationRef,
        artifact_metadata,
        references_metadata,
    )
    from dagster import (
        AssetKey,
        AssetMaterialization,
        AssetRecordsFilter,
        DagsterInstance,
    )

    from bag3d.export.assets.deploy.servers import _archived_edition, compressed_export
    from bag3d.export.assets.deploy.target import release_manifest
    from bag3d.export.assets.export.metadata import metadata
    from bag3d.export.lineage import (
        ARCHIVES,
        CITYJSON,
        FEATURES,
        GPKG,
        IFC,
        INDEX,
        NATIONAL,
        OBJ,
        QUADTREE,
        TILESETS,
        VALIDATION,
        export_key,
    )

    file_store = FileStoreResource(root_dir=str(tmp_path))
    identity, identity_path = initialize_release_identity(
        file_store, "attempt", edition="v2026.12.09"
    )
    export_dir = file_store.stage_subdir("export", "attempt")

    @asset(key_prefix="export", name="release_identity")
    def saved_identity() -> Path:
        return identity_path

    with DagsterInstance.ephemeral() as instance:

        def record(key, refs=(), *, partition=None, path=None, **values):
            legacy = values.pop("legacy", False)
            measured = {} if legacy else references_metadata(refs)
            if path:
                measured.update(artifact_metadata(path))
            instance.report_runless_asset_event(
                AssetMaterialization(
                    key,
                    partition=partition,
                    metadata={**measured, **values},
                    tags={
                        f"dagster/input_event_pointer/{'/'.join(ref.asset_key)}": str(
                            ref.storage_id
                        )
                        for ref in refs
                    }
                    if legacy
                    else None,
                )
            )
            event = instance.fetch_materializations(
                AssetRecordsFilter(
                    key, asset_partitions=[partition] if partition else None
                ),
                limit=1,
            ).records[0]
            return MaterializationRef.from_record(event)

        bag_key = AssetKey(["bag", "extract_bag"])
        bag = record(bag_key, Rows=11, Timeliness="2026-11-08")
        top10nl = record(
            AssetKey(["top10nl", "extract_top10nl"]),
            **{"Timeliness [gebouw]": "2026-11-09"},
        )
        bgt_key = AssetKey(["bgt", "extract_bgt"])
        bgt = record(bgt_key, **{"Timeliness [pand]": "2026-10-09"})
        join = record(
            AssetKey(["input", "intermediary", "bag_bgt_join"]), [bag, bgt], legacy=True
        )
        reconstruction_input = record(RECONSTRUCTION_INPUT, [top10nl, join])
        key_figures_key = AssetKey(["cbs", "extract_cbs_key_figures"])
        key_figures = record(key_figures_key, Year="2024", **{"Table ID": "85984NED"})
        boundaries = record(
            AssetKey(["cbs", "extract_cbs_buurtkaart"]), Year="2025", Version="v1"
        )
        cbs_tables = [
            record(AssetKey(["cbs", name]), [source], legacy=True)
            for name, source in (
                ("cbs_key_figures", key_figures),
                ("cbs_buurten", boundaries),
            )
        ]
        external = record(
            AssetKey(["floors_estimation", "external_features"]),
            cbs_tables,
        )
        height_sources = (
            ["AHN 5 m DTM", "Street LiDAR"] if point_cloud == "AHN6" else []
        )
        supplied_point_clouds = (
            (["AHN3", "AHN4"], ["AHN5", "AHN6"]) if height_sources else (["AHN5"], [])
        )
        reconstruction_refs = [reconstruction_input]
        if height_sources:
            reconstruction_refs.append(
                record(AssetKey(["underpasses", "heights"]), Rows=1)
            )
        partitions = [
            record(
                RECONSTRUCTION,
                reconstruction_refs,
                partition=partition,
                **{
                    TOOLS: {"roofer": "old-roofer"},
                    "underpass height sources": height_sources,
                    "point cloud sources": supplied,
                    "buildings": count,
                },
            )
            for partition, count, supplied in zip(
                ("10/434/716", "10/434/717"),
                (3, 5 if height_sources else None),
                supplied_point_clouds,
                strict=True,
            )
        ]
        party = record(PARTY_WALLS, partitions, **{"Nr. features": 8})
        floors = record(FLOORS, [party, external], **{"Nr. features": 8})
        latest_bag = record(bag_key, Rows=22, Timeliness="2026-12-08")
        latest_bgt = record(bgt_key, **{"Timeliness [pand]": "2026-11-09"})
        latest_key_figures = record(
            key_figures_key, Year="2025", **{"Table ID": "86165NED"}
        )
        record(
            RECONSTRUCTION,
            [reconstruction_input],
            partition=partitions[0].partition,
            **{TOOLS: {"roofer": "new-roofer"}},
        )

        def artifact(name, filename, refs=(), **values):
            path = export_dir / filename
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
            return record(export_key(name), refs, path=path, **values)

        cityjson = record(
            export_key(CITYJSON), [floors], **{TOOLS: {"tyler": "original-tyler"}}
        )
        quadtree = artifact(QUADTREE, "debug/quadtree.tsv", [cityjson])
        gpkg = record(export_key(GPKG), [cityjson, quadtree])
        obj = record(export_key(OBJ), [cityjson, quadtree])
        ifc = record(export_key(IFC), [cityjson, quadtree])
        index = artifact(
            INDEX, "export_index.csv", [cityjson, gpkg, obj, ifc, quadtree]
        )
        national = artifact(NATIONAL, "3dbag_nl.gpkg.zip", [gpkg, quadtree])
        archive_tile = export_dir / "tiles/0/0/0/0-0-0.city.json.gz"
        archive_tile.parent.mkdir(parents=True)
        archive_tile.touch()
        archives = record(
            export_key(ARCHIVES),
            [index, national, gpkg, obj, ifc, cityjson],
            **artifact_metadata(export_dir / "tiles", [archive_tile]),
        )
        archive_tile.write_bytes(b"repaired tile archive")
        tilesets = [
            artifact(name, f"ogc3dtiles/lod{i}/tileset.json", [floors])
            for i, name in enumerate(TILESETS)
        ]
        artifact(
            VALIDATION,
            "validate_compressed_files.csv",
            [index, archives, *tilesets],
            release=identity.edition,
            **{"tiles checked": 1},
        )
        artifact(
            FEATURES,
            "reconstructed_features.csv",
            [floors, reconstruction_input, *partitions],
            **{"point cloud sources": [point_cloud]},
        )
        # The remaining release inventory files that the export stage produces.
        (export_dir / "validate_3dtiles.csv").write_text(
            "lod,attribute,outcome\n", encoding="utf-8"
        )
        (export_dir / "validation_coverage.json").write_text(
            json.dumps(
                {
                    "expected tiles": 1,
                    "indexed tiles": 1,
                    "validated tiles": 1,
                    "tiles missing from the index": [],
                    "missing artifacts by format": {
                        "CityJSON": [],
                        "OBJ": [],
                        "GeoPackage": [],
                        "IFC": [],
                    },
                    "validation failures by format": {
                        "CityJSON": 0,
                        "OBJ": 0,
                        "GeoPackage": 0,
                        "IFC": 0,
                    },
                    "tiles failing validation": [],
                }
            ),
            encoding="utf-8",
        )
        staging_manifest = export_dir / "3dbag-manifest.json"
        staging_manifest.write_text('{"pipeline": "build"}', encoding="utf-8")
        stale_tile = export_dir / "tiles" / "stale.city.json.gz"
        stale_tile.touch()

        result = materialize(
            [
                saved_identity,
                metadata.with_attributes(
                    asset_key_replacements={metadata.key: export_key("metadata")}
                ),
                compressed_export,
            ],
            resources={"file_store": file_store},
            instance=instance,
        )
        assert result.success
        exported = result.output_for_node("compressed_export")
        assert _archived_edition(exported) == identity.edition
        staging_manifest.write_text(
            '{"pipeline": "build", "services": "stage"}', encoding="utf-8"
        )
        manifest = release_manifest(exported, staging_manifest)
        assert "stale.city.json.gz" not in {Path(name).name for name in manifest}
        assert "cesium3dtiles/lod0/tileset.json" in manifest
        assert (export_dir / "ogc3dtiles/lod0/tileset.json").is_file()
        assert (
            manifest["3dbag-manifest.json"]["size"] == staging_manifest.stat().st_size
        )
        with open_tar(exported) as archive:
            members = {Path(name).name for name in archive.getnames()}
            assert {"3dbag_nl.gpkg.zip", "metadata.json"} <= members
            assert members.isdisjoint(
                {"metadata.gpkg", "not_reconstructed_buildings.txt"}
            )
            tile_stream = archive.extractfile(
                "export_attempt/tiles/0/0/0/0-0-0.city.json.gz"
            )
            assert tile_stream is not None
            assert tile_stream.read() == b"repaired tile archive"
            stream = archive.extractfile("export_attempt/metadata.json")
            assert stream is not None
            document = json.load(stream)
        coverage = cast(
            dict,
            result.asset_materializations_for_node("compressed_export")[0]
            .metadata["validation coverage"]
            .value,
        )
        assert coverage["validated tiles"] == 1
        assert document["identificationInfo"]["citation"]["identifier"] == identity.uuid
        lineage = document["dataQualityInfo"]["lineage"]
        steps = lineage["processStep"]
        assert [step["name"] for step in steps] == [
            "preprocessing",
            *(["underpasses"] if height_sources else []),
            "reconstruct",
            "party_walls",
            "floors_estimation",
            "export",
        ]
        assert all(step["description"] and step["dateTime"] for step in steps)
        assert all(
            set(step).isdisjoint({"eventId", "assetKey", "runId", "partition"})
            for step in steps
        )
        reconstruction = next(step for step in steps if step["name"] == "reconstruct")
        assert reconstruction["partitionCount"] == 2
        assert reconstruction["featureCount"] == (8 if height_sources else None)
        assert steps[-1]["tileCount"] == 1
        assert any(
            tool["name"].lower() == "roofer" and tool["version"] == "old-roofer"
            for tool in lineage["software"]
        )

        state_path = tmp_path / "release-state" / "metadata-attempt.json"
        state = json.loads(state_path.read_text(encoding="utf-8"))
        events = {entry["eventId"]: entry for entry in state["materializations"]}
        assert events[bag.storage_id]["assetKey"] == list(bag_key.path)
        assert {
            entry["partition"]
            for entry in events.values()
            if entry["assetKey"] == list(RECONSTRUCTION.path)
        } == {"10/434/716", "10/434/717"}
        assert {ref.storage_id for ref in partitions} <= events.keys()
        assert {
            latest_bag.storage_id,
            latest_bgt.storage_id,
            latest_key_figures.storage_id,
        }.isdisjoint(events)
        assert {
            entry["softwareVersions"]["roofer"]
            for entry in events.values()
            if "roofer" in entry.get("softwareVersions", {})
        } == {"old-roofer"}
        metadata_event = result.asset_materializations_for_node("metadata")[0]
        assert metadata_event.metadata["release state path"] == MetadataValue.path(
            state_path
        )
        sources = {item["source"]["name"]: item["source"] for item in lineage["source"]}
        assert set(sources) == {
            "BAG 2.0 Extract",
            "BGT",
            "TOP10NL",
            "CBS Kerncijfers wijken en buurten",
            "CBS Wijk- en buurtkaart",
            *set().union(*supplied_point_clouds, {point_cloud}),
            *height_sources,
        }
        assert sources["BAG 2.0 Extract"]["date"] == "2026-11-08"
        assert sources["BGT"]["date"] == "2026-10-09"
        assert sources["TOP10NL"]["date"] == "2026-11-09"
        assert sources["CBS Kerncijfers wijken en buurten"]["date"] == "2024"
        assert sources["CBS Kerncijfers wijken en buurten"]["website"].endswith(
            "/85984NED"
        )
        assert sources["CBS Wijk- en buurtkaart"]["date"] == "2025"
        assert sources["AHN5"]["date"] == ["2023", "2024"]
        if height_sources:
            assert sources["AHN3"]["date"] == ["2014", "2019"]
            assert sources["AHN4"]["date"] == ["2020", "2022"]
            assert sources["AHN6"]["date"] == ["2025", "2026"]
            street_lidar = sources["Street LiDAR"]
            assert street_lidar["author"] == "Gemeente Amsterdam"
            assert "Niet-openbare" in street_lidar["description"]
            assert "3DBAG-innovatieplatform" in street_lidar["description"]
            assert street_lidar["licence"] is None
            assert street_lidar["website"] is None
        assert (
            result.asset_materializations_for_node("metadata")[0]
            .metadata["reconstruction partitions"]
            .value
            == 2
        )


def test_webservice_staging_columns_agree_with_the_emitted_csv_headers():
    """The staging DDL column order, the producer CSV header, and the header
    accepted by _copy_columns() are the same ordered list for both CSVs."""
    import re
    from importlib.resources import files

    from bag3d.export.assets.deploy.servers import _copy_columns
    from bag3d.export.assets.export.metadata import EXPORT_INDEX_FIELDS
    from bag3d.export.assets.export.validate import TileResults

    ddl = (
        files("bag3d.export.sqlfiles")
        .joinpath("webservice_tiles_intermediary.sql")
        .read_text()
    )

    def ddl_columns(table: str) -> list[str]:
        match = re.search(rf"CREATE TABLE \$\{{{table}}}\s*\(([^;]*?)\);", ddl, re.S)
        assert match is not None
        return re.findall(r"^\s*(\w+)", match.group(1), re.M)

    for filename, table, producer_fields in (
        ("export_index.csv", "export_index", EXPORT_INDEX_FIELDS),
        (
            "validate_compressed_files.csv",
            "validate_compressed_files",
            TileResults().fieldnames(),
        ),
    ):
        assert ddl_columns(table) == producer_fields
        header = ",".join(producer_fields)
        assert _copy_columns(filename, header) == producer_fields
        # Unknown, duplicate, missing, and reordered columns are rejected.
        with pytest.raises(ValueError, match="Unsupported CSV columns"):
            _copy_columns(filename, ",".join([*producer_fields, "unknown_column"]))
        with pytest.raises(ValueError, match="Unsupported CSV columns"):
            _copy_columns(filename, ",".join([*producer_fields, producer_fields[0]]))
        with pytest.raises(ValueError, match="Unsupported CSV columns"):
            _copy_columns(filename, ",".join(producer_fields[:-1]))
        reordered = [producer_fields[1], producer_fields[0], *producer_fields[2:]]
        with pytest.raises(ValueError, match="Unsupported CSV columns"):
            _copy_columns(filename, ",".join(reordered))


def test_release_identity_adopts_only_verified_legacy_metadata(tmp_path):
    from uuid import uuid4

    from bag3d.common.utils.lineage import sha256_file

    file_store = FileStoreResource(root_dir=str(tmp_path))
    legacy = file_store.stage_subdir("export", "staging") / "metadata.json"
    citation = {
        "edition": "v2026.12.08",
        "identifier": str(uuid4()),
        "date": "2026-12-08",
    }
    legacy.write_text(json.dumps({"identificationInfo": {"citation": citation}}))
    with pytest.raises(ValueError, match="Unclaimed export directory"):
        initialize_release_identity(
            file_store, "attempt", staging_key="staging", adopt_metadata_sha256="wrong"
        )
    identity, _ = initialize_release_identity(
        file_store,
        "attempt",
        staging_key="staging",
        adopt_metadata_sha256=sha256_file(legacy),
    )
    assert (identity.edition, identity.uuid, identity.citation_date) == (
        citation["edition"],
        citation["identifier"],
        citation["date"],
    )


def test_webservice_rejects_legacy_archive_before_recreating_schema(tmp_path):
    from bag3d.common.resources.database import DatabaseResource

    from bag3d.export.assets.deploy.servers import webservice_publication

    connection = MagicMock()
    session = connection.__enter__.return_value
    session.run.return_value.stdout = (
        "INFO: Open of archive using driver `GPKG' successful.\n"
        "1: pand (Polygon)\n2: lod12_2d (Polygon)\n"
    )
    server = SimpleNamespace(host="publication", connection=connection)
    db = DatabaseResource(host="postgres", user="test", dbname="test", port=5432)
    with pytest.raises(
        ValueError, match=r"Publication archive .*Expected the GeoPackage projection"
    ):
        webservice_publication(
            (tmp_path, "edition"), db, server, db, Specs3DBAGResource()
        )
    session.run.assert_called_once()
    assert shlex.split(session.run.call_args.args[0])[:2] == [
        "LC_ALL=C",
        "/usr/bin/ogrinfo",
    ]
