import json
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock, patch

import cityjson_index
from bag3d.common.resources.cjindex import CityIndexResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.testing import build_asset_context_for

from bag3d.party_walls.assets.party_walls import (
    PartyWallsConfig,
    _has_lod_geometry,
    building_surfaces,
)


def _make_feature_bytes(pand_id: str, lod: str | None = "2.2") -> bytes:
    """Create a minimal CityJSONFeature payload for testing.

    ``lod=None`` produces a building with no geometry, mirroring an "empty"
    building that the reconstruction did not model at LoD 2.2.
    """
    geometry = (
        [{"type": "Solid", "lod": lod, "boundaries": []}] if lod is not None else []
    )
    content = {
        "type": "CityJSONFeature",
        "id": pand_id,
        "CityObjects": {
            pand_id: {
                "type": "Building",
                "attributes": {},
                "geometry": geometry,
            }
        },
        "vertices": [],
    }
    return json.dumps(content).encode()


def _make_root_bytes() -> bytes:
    content = {
        "type": "CityJSON",
        "version": "2.0",
        "transform": {
            "scale": [0.001, 0.001, 0.001],
            "translate": [100.0, 200.0, 300.0],
        },
        "metadata": {"title": "reconstruction-root"},
        "CityObjects": {},
        "vertices": [],
    }
    return json.dumps(content).encode()


def _stream_items(path: Path) -> list[dict]:
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


_SOURCE_PATHS: dict[str, str] = {}


def _make_refs_and_index(
    tmp_path: Path, pand_ids: list[str], tile_id: str, lod: str | None = "2.2"
):
    """Create PackageRef mocks backed by a tile-level reconstruction source."""
    source_path = (
        tmp_path / "stages" / "reconstruction" / tile_id / "reconstruct.ndjson"
    )
    source_path.parent.mkdir(parents=True, exist_ok=True)
    source_path.write_bytes(
        b"\n".join(
            [
                _make_root_bytes(),
                *[_make_feature_bytes(pand_id, lod) for pand_id in pand_ids],
            ]
        )
        + b"\n"
    )
    refs_with_bytes = []
    for pand_id in pand_ids:
        ref = cityjson_index.PackageRef(record_id=0, model_id=pand_id)
        refs_with_bytes.append((ref, _make_feature_bytes(pand_id, lod)))
    _SOURCE_PATHS.clear()
    _SOURCE_PATHS.update({pand_id: str(source_path) for pand_id in pand_ids})
    return refs_with_bytes


def _stub_open_index(refs_with_bytes: list) -> MagicMock:
    """Build a mock OpenedIndex that serves the given (ref, bytes) pairs."""
    mock_idx = MagicMock()
    mock_idx.status.return_value = MagicMock(needs_reindex=False)
    mock_idx.feature_bounds_summary.return_value.package_count = len(refs_with_bytes)

    refs = [r for r, _ in refs_with_bytes]
    feature_map = {r.model_id: json.loads(b) for r, b in refs_with_bytes}

    mock_idx.package_ref_page_after_record_id.side_effect = lambda after, limit: (
        refs if after is None else []
    )
    mock_idx.package_source_paths.side_effect = lambda page: [
        _SOURCE_PATHS[ref.model_id] for ref in page
    ]
    mock_idx.read_package.side_effect = lambda ref: feature_map[ref.model_id]
    mock_idx.get_json.side_effect = lambda fid: feature_map.get(fid)
    return mock_idx


def test_building_surfaces_empty_index(tmp_path):
    """building_surfaces returns [] when the reconstruction index has no features."""
    file_store = FileStoreResource(root_dir=str(tmp_path))
    mock_db = MagicMock()
    resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )

    mock_idx = MagicMock()
    mock_idx.status.return_value = MagicMock(needs_reindex=False)
    mock_idx.feature_bounds_summary.return_value.package_count = 0
    mock_idx.package_ref_page_after_record_id.return_value = []

    with (
        patch(
            "bag3d.party_walls.assets.party_walls.open_ready_index",
            return_value=mock_idx,
        ),
        build_asset_context_for(building_surfaces) as context,
    ):
        result = building_surfaces(
            context,
            PartyWallsConfig(),
            resource,
            mock_db,
            file_store,
        )

    assert result == []
    mock_db.connection.get_dict.assert_not_called()


def test_building_surfaces_writes_computed_features(tmp_path, monkeypatch):
    """building_surfaces computes shared walls for tile features and writes outputs."""
    tile_id = "10/434/716"
    file_store = FileStoreResource(root_dir=str(tmp_path))
    target_id = "NL.IMBAG.Pand.0307100000308298"
    adjacent_id = "NL.IMBAG.Pand.0307100000368987"

    resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )
    refs_with_bytes = _make_refs_and_index(tmp_path, [target_id, adjacent_id], tile_id)
    mock_idx = _stub_open_index(refs_with_bytes)

    def fake_shared_walls(target, adjacent):
        return SimpleNamespace(
            area_shared_wall=12.5,
            area_exterior_wall=8.0,
            area_ground=0.0,
            area_roof_flat=0.0,
            area_roof_sloped=0.0,
        )

    monkeypatch.setattr(
        "bag3d.party_walls.assets.party_walls.shared_walls",
        fake_shared_walls,
    )

    mock_db = MagicMock()
    mock_db.connection.get_dict.return_value = [
        {"identificatie": target_id, "adjacent_identificatie": adjacent_id},
        {"identificatie": adjacent_id, "adjacent_identificatie": target_id},
    ]

    # Workers open their own index via cityjson_index.OpenedIndex.open(dataset_dir)
    import cityjson_index as _cityjson_index

    monkeypatch.setattr(_cityjson_index.OpenedIndex, "open", lambda *a, **kw: mock_idx)

    with (
        patch(
            "bag3d.party_walls.assets.party_walls.open_ready_index",
            return_value=mock_idx,
        ),
        build_asset_context_for(building_surfaces) as context,
    ):
        result = building_surfaces(
            context,
            PartyWallsConfig(concurrency=1),
            resource,
            mock_db,
            file_store,
        )

    output_paths = cast(list[Path], result)
    assert len(output_paths) == 1

    for output_path in output_paths:
        assert output_path.exists()
        items = _stream_items(output_path)
        assert len(items) == 3
        assert items[0]["type"] == "CityJSON"
        assert items[0]["metadata"]["title"] == "reconstruction-root"
        for data in items[1:]:
            pand_id = data["id"]
            assert (
                data["CityObjects"][pand_id]["attributes"]["b3_opp_scheidingsmuur"]
                == 12.5
            )
            assert (
                data["CityObjects"][pand_id]["attributes"]["b3_opp_buitenmuur"] == 8.0
            )

    mock_db.connection.get_dict.assert_called_once()


def test_building_surfaces_writes_profile_summary(tmp_path, monkeypatch):
    """building_surfaces can emit a minimal profiling summary artifact."""
    tile_id = "10/434/716"
    file_store = FileStoreResource(root_dir=str(tmp_path))
    target_id = "NL.IMBAG.Pand.0307100000308298"
    adjacent_id = "NL.IMBAG.Pand.0307100000368987"

    resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )
    refs_with_bytes = _make_refs_and_index(tmp_path, [target_id, adjacent_id], tile_id)
    mock_idx = _stub_open_index(refs_with_bytes)

    def fake_shared_walls(target, adjacent):
        return SimpleNamespace(
            area_shared_wall=12.5,
            area_exterior_wall=8.0,
            area_ground=0.0,
            area_roof_flat=0.0,
            area_roof_sloped=0.0,
        )

    monkeypatch.setattr(
        "bag3d.party_walls.assets.party_walls.shared_walls",
        fake_shared_walls,
    )

    mock_db = MagicMock()
    mock_db.connection.get_dict.return_value = [
        {"identificatie": target_id, "adjacent_identificatie": adjacent_id},
        {"identificatie": adjacent_id, "adjacent_identificatie": target_id},
    ]

    import cityjson_index as _cityjson_index

    monkeypatch.setattr(_cityjson_index.OpenedIndex, "open", lambda *a, **kw: mock_idx)

    with (
        patch(
            "bag3d.party_walls.assets.party_walls.open_ready_index",
            return_value=mock_idx,
        ),
        build_asset_context_for(building_surfaces) as context,
    ):
        _ = building_surfaces(
            context,
            PartyWallsConfig(concurrency=1, profile=True),
            resource,
            mock_db,
            file_store,
        )

    profile_path = (
        tmp_path
        / "stages"
        / "party_walls"
        / "_profiling"
        / "building_surfaces_profile.json"
    )
    assert profile_path.exists()

    summary = json.loads(profile_path.read_text())
    assert summary["buildings_profiled"] == 2
    assert summary["features_written"] == 2
    assert summary["tiles_written"] == 1
    assert summary["adjacency_rows"] == 2
    assert summary["max_workers"] == 1
    assert len(summary["top_slowest_buildings"]) == 2


def test_has_lod_geometry():
    feature = {
        "CityObjects": {
            "lod22": {"geometry": [{"type": "Solid", "lod": "2.2"}]},
            "lod12": {"geometry": [{"type": "Solid", "lod": "1.2"}]},
            "no_geometry": {"attributes": {}},
        }
    }
    assert _has_lod_geometry(feature, "lod22") is True
    assert _has_lod_geometry(feature, "lod12") is False
    assert _has_lod_geometry(feature, "no_geometry") is False
    assert _has_lod_geometry(feature, "missing") is False


def test_building_surfaces_writes_null_attributes_without_lod22(tmp_path, monkeypatch):
    """Buildings with no LoD 2.2 geometry are passed through with null surface attributes."""
    tile_id = "10/434/716"
    file_store = FileStoreResource(root_dir=str(tmp_path))
    empty_id = "NL.IMBAG.Pand.0363100012207371"

    resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )
    refs_with_bytes = _make_refs_and_index(tmp_path, [empty_id], tile_id, lod=None)
    mock_idx = _stub_open_index(refs_with_bytes)

    mock_db = MagicMock()
    mock_db.connection.get_dict.return_value = []

    import cityjson_index as _cityjson_index

    monkeypatch.setattr(_cityjson_index.OpenedIndex, "open", lambda *a, **kw: mock_idx)

    with (
        patch(
            "bag3d.party_walls.assets.party_walls.open_ready_index",
            return_value=mock_idx,
        ),
        build_asset_context_for(building_surfaces) as context,
    ):
        result = building_surfaces(
            context,
            PartyWallsConfig(concurrency=1),
            resource,
            mock_db,
            file_store,
        )

    output_paths = cast(list[Path], result)
    assert len(output_paths) == 1

    output_path = output_paths[0]
    assert output_path.exists()
    items = _stream_items(output_path)
    assert len(items) == 2
    assert items[0]["type"] == "CityJSON"
    feature = items[1]
    assert feature["id"] == empty_id
    attributes = feature["CityObjects"][empty_id]["attributes"]
    for name in (
        "b3_opp_scheidingsmuur",
        "b3_opp_buitenmuur",
        "b3_opp_grond",
        "b3_opp_dak_plat",
        "b3_opp_dak_schuin",
    ):
        assert attributes[name] is None


def test_completed_tiles_flush_in_order_with_skips(tmp_path):
    from bag3d.party_walls.assets.party_walls import (
        BuildingProcessingResult,
        _write_completed_tiles,
    )

    source = tmp_path / "source.jsonl"
    source.write_bytes(_make_root_bytes())
    first = tmp_path / "10/2/3/3.city.jsonl"
    last = tmp_path / "10/2/5/5.city.jsonl"

    def results():
        for pand in ["b", "a"]:
            yield (
                "10/2/3",
                pand,
                BuildingProcessingResult(
                    "10/2/3", json.loads(_make_feature_bytes(pand)), None
                ),
            )
        assert not first.exists()
        yield "10/2/3", "skip", BuildingProcessingResult(None, None, None)
        assert first.exists()
        yield "10/2/4", "empty", BuildingProcessingResult(None, None, None)
        yield (
            "10/2/5",
            "c",
            BuildingProcessingResult(
                "10/2/5", json.loads(_make_feature_bytes("c")), None
            ),
        )

    paths, count = _write_completed_tiles(
        results(),
        [("10/2/3", 3), ("10/2/4", 1), ("10/2/5", 1)],
        dict.fromkeys("abc", str(source)),
        tmp_path,
        [],
    )
    assert paths == [first, last]
    assert count == 3
    assert not (tmp_path / "10/2/4").exists()
    for path, ids in [(first, ["a", "b"]), (last, ["c"])]:
        root, *features = _stream_items(path)
        assert root["metadata"]["title"] == "reconstruction-root"
        assert [feature["id"] for feature in features] == ids


def test_incomplete_tile_preserves_previous_output(tmp_path):
    import pytest

    from bag3d.party_walls.assets.party_walls import (
        BuildingProcessingResult,
        _write_completed_tiles,
    )

    output = tmp_path / "tile/tile.city.jsonl"
    output.parent.mkdir()
    output.write_bytes(b"previous")
    result = BuildingProcessingResult("tile", {"id": "a"}, None)
    with pytest.raises(RuntimeError, match="Incomplete results for tile"):
        _write_completed_tiles(
            iter([("tile", "a", result)]),
            [("tile", 2)],
            {"a": "source"},
            tmp_path,
            [],
        )
    assert output.read_bytes() == b"previous"


def test_progress_reconciles_partial_page_skips_and_failure(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    import pytest

    from bag3d.party_walls.assets import party_walls as walls

    records = _make_refs_and_index(tmp_path, ["a", "b", "c"], "10/434/716")
    refs = [ref for ref, _ in records]
    resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )
    db = MagicMock()
    db.connection.get_dict.return_value = []
    context = MagicMock()
    index = _stub_open_index(records)
    monkeypatch.setattr(walls, "open_ready_index", lambda _: index)
    monkeypatch.setattr(
        walls, "ProcessPoolExecutor", lambda **kwargs: ThreadPoolExecutor(max_workers=1)
    )
    monkeypatch.setattr(walls, "write_feature_records_as_cityjsonseq", MagicMock())

    def process(pand, ref, tile, profile, neighbours):
        if pand == "b":
            return walls.BuildingProcessingResult(None, None, None)
        return walls.BuildingProcessingResult(
            tile, {"id": pand}, None, missing_lod=pand == "c"
        )

    monkeypatch.setattr(walls, "_process_building", process)

    def run():
        context.log.info.reset_mock()
        index.package_ref_page_after_record_id.side_effect = [refs[:2], refs[2:], []]
        walls._build_surfaces(
            context,
            PartyWallsConfig(concurrency=1),
            resource,
            db,
            FileStoreResource(root_dir=str(tmp_path)),
        )

    run()
    events = [json.loads(call.args[0]) for call in context.log.info.call_args_list]
    finished = {e["phase"]: e for e in events if e["status"] == "finished"}
    page = finished["references"]
    assert page["pages"] == 2
    assert page["completed"] == page["total"] == 3
    assert all(page[key] >= 0 for key in ("paths_s", "fetch_s", "insert_s"))
    workers = finished["workers"]
    assert workers["submitted"] == workers["completed"] == 3
    assert workers["completed_per_s"] > 0
    assert workers["skipped"] == workers["missing_lod"] == 1
    assert finished["output"]["features_written"] == 2
    assert finished["output"]["tiles_written"] == 1
    assert finished["output"]["failures"] == 0

    monkeypatch.setattr(
        walls, "_process_building", MagicMock(side_effect=ValueError("broken"))
    )
    with pytest.raises(RuntimeError, match="processing building a"):
        run()
    failure = json.loads(context.log.info.call_args.args[0])
    assert failure["phase"] == "workers"
    assert failure["status"] == "failed"
    assert failure["failures"] == 1
    assert failure["submitted"] == 2
    assert failure["completed"] == 0
