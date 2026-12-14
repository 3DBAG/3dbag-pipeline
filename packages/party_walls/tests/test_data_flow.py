"""Integration test: reconstruction stage -> party_walls stage.

Runs building_surfaces directly to verify stage-to-stage handoff.
"""

import json
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, patch

import cityjson_index
from bag3d.common.resources.cjindex import CityIndexResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.testing import build_asset_context_for

from bag3d.party_walls.assets.party_walls import (
    PartyWallsConfig,
    building_surfaces,
)


def _make_feature_bytes(pand_id: str) -> bytes:
    """Create a minimal CityJSONFeature payload for testing."""
    content = {
        "type": "CityJSONFeature",
        "id": pand_id,
        "CityObjects": {
            pand_id: {
                "type": "Building",
                "attributes": {},
                "geometry": [],
            }
        },
        "vertices": [],
    }
    content["CityObjects"][f"{pand_id}-0"] = {
        "type": "BuildingPart",
        "parents": [pand_id],
        "geometry": [
            {
                "type": "Solid",
                "lod": "2.2",
                "boundaries": [[[[0, 1, 2]]]],
                "semantics": {
                    "surfaces": [{"type": "OuterCeilingSurface"}],
                    "values": [[0]],
                },
            }
        ],
    }
    content["vertices"] = [[0, 0, 2500], [1000, 0, 2500], [0, 1000, 2500]]
    return json.dumps(content).encode()


def _make_root_bytes() -> bytes:
    return json.dumps(
        {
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
    ).encode()


def test_reconstruction_to_party_walls(tmp_path, monkeypatch):
    """building_surfaces reads reconstruction stage data and writes party_walls output."""
    tile_id = "10/434/716"
    target_id = "NL.IMBAG.Pand.0307100000308298"
    adjacent_id = "NL.IMBAG.Pand.0307100000368987"

    # Seed reconstruction stage refs
    source_path = (
        tmp_path / "stages" / "reconstruction" / tile_id / "reconstruct.ndjson"
    )
    source_path.parent.mkdir(parents=True, exist_ok=True)
    file_store = FileStoreResource(root_dir=str(tmp_path))
    resource = CityIndexResource(
        dataset_dir=str(tmp_path / "stages" / "reconstruction")
    )

    mock_idx = MagicMock()
    mock_idx.status.return_value = MagicMock(needs_reindex=False)
    mock_idx.feature_bounds_summary.return_value.package_count = 2

    refs = []
    feature_map = {}
    for pand_id in (target_id, adjacent_id):
        ref = cityjson_index.PackageRef(record_id=0, model_id=pand_id)
        refs.append(ref)
        feature_map[pand_id] = json.loads(_make_feature_bytes(pand_id))
    source_path.write_bytes(
        b"\n".join(
            [
                _make_root_bytes(),
                *[_make_feature_bytes(pand_id) for pand_id in feature_map],
            ]
        )
        + b"\n"
    )

    mock_idx.package_ref_page_after_record_id.side_effect = lambda after, limit: (
        refs if after is None else []
    )
    adjacent_path = source_path.parents[1] / "717" / source_path.name
    adjacent_path.parent.mkdir(parents=True)
    adjacent_path.write_bytes(source_path.read_bytes())
    mock_idx.package_source_paths.side_effect = lambda page: [
        str(source_path if ref.model_id == target_id else adjacent_path) for ref in page
    ]
    mock_idx.read_package.side_effect = lambda ref: feature_map[ref.model_id]
    mock_idx.get_json.side_effect = lambda fid: feature_map.get(fid)

    import cityjson_index as _cityjson_index

    monkeypatch.setattr(_cityjson_index.OpenedIndex, "open", lambda *a, **kw: mock_idx)

    def fake_shared_walls(target: Any, adjacent: Any) -> SimpleNamespace:
        expected = adjacent_id if target[0]["id"] == target_id else target_id
        assert [feature["id"] for feature, _ in adjacent] == [expected]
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
        {"identificatie": target_id, "adjacent_identificatie": "missing"},
        {
            "identificatie": target_id,
            "adjacent_identificatie": adjacent_id,
        },
        {
            "identificatie": adjacent_id,
            "adjacent_identificatie": target_id,
        },
    ]

    with (
        patch(
            "bag3d.party_walls.assets.party_walls.open_ready_index",
            return_value=mock_idx,
        ),
        build_asset_context_for(building_surfaces) as context,
    ):
        output_paths = building_surfaces(
            context,
            PartyWallsConfig(concurrency=1),
            resource,
            mock_db,
            file_store,
        )

    # Verify output files exist at stages/party_walls/{tile_id}/
    party_walls_dir = tmp_path / "stages" / "party_walls" / tile_id
    assert party_walls_dir.is_dir()
    assert sorted(path.name for path in cast(list, output_paths)) == [
        "716.city.jsonl",
        "717.city.jsonl",
    ]
    for output_file in cast(list, output_paths):
        items = [
            json.loads(line)
            for line in output_file.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        assert len(items) == 2
        assert items[0]["type"] == "CityJSON"
        feature = items[1]
        pand_id = feature["id"]
        attrs = feature["CityObjects"][pand_id]["attributes"]
        assert attrs["b3_opp_scheidingsmuur"] == 12.5
        assert attrs["b3_opp_buitenmuur"] == 8.0
        geometry = feature["CityObjects"][f"{pand_id}-0"]["geometry"][0]
        assert geometry["semantics"]["surfaces"] == [{"type": "OuterCeilingSurface"}]

    # shared_walls was called for both buildings (verified via output file content above;
    # call-count cannot be asserted directly with ProcessPoolExecutor since worker
    # mutations to the local list are not visible in the parent process)


def test_party_walls_depends_on_roofer_output():
    from dagster import AssetKey

    parents = building_surfaces.asset_deps[building_surfaces.key]
    assert AssetKey(["reconstruction", "reconstructed_building_models"]) in parents
    assert AssetKey(["underpasses", "building_models"]) not in parents


def test_party_walls_selects_two_exact_reconstruction_partitions(tmp_path, monkeypatch):
    from bag3d.common.utils.lineage import (
        FILES,
        INPUTS,
        RECONSTRUCTION,
        files_metadata,
        sha256_file,
    )
    from dagster import AssetKey, AssetMaterialization, DagsterInstance, materialize

    root = tmp_path / "stages" / "reconstruction"
    tiles = {
        f"10/434/{y}": f"NL.IMBAG.Pand.030710000030829{y - 716}"
        for y in range(716, 719)
    }
    paths = {}
    for tile, pand in tiles.items():
        path = root / tile / "reconstruct.city.jsonl"
        path.parent.mkdir(parents=True)
        path.write_bytes(_make_root_bytes() + b"\n" + _make_feature_bytes(pand) + b"\n")
        paths[tile] = path

    monkeypatch.setattr(
        "bag3d.party_walls.assets.party_walls.shared_walls",
        lambda **kwargs: SimpleNamespace(
            area_shared_wall=0.0,
            area_exterior_wall=1.0,
            area_ground=0.0,
            area_roof_flat=0.0,
            area_roof_sloped=0.0,
        ),
    )
    db = MagicMock()
    legacy_tile, checksummed_tile = list(tiles)[:2]
    db.connection.get_query.return_value = [(legacy_tile,), (checksummed_tile,)]
    db.connection.get_dict.return_value = []
    adjacency = AssetKey(["input", "intermediary", "bag_adjacency"])
    tile_input = AssetKey(["input", "tiles"])
    with DagsterInstance.ephemeral() as instance:
        for key in (adjacency, tile_input):
            instance.report_runless_asset_event(AssetMaterialization(key))
        outputs = {
            legacy_tile: {FILES: [str(paths[legacy_tile])]},
            checksummed_tile: files_metadata([paths[checksummed_tile]]),
        }
        selected = {}
        for tile, output in outputs.items():
            instance.report_runless_asset_event(
                AssetMaterialization(
                    RECONSTRUCTION,
                    partition=tile,
                    metadata=output,
                )
            )
            from dagster import AssetRecordsFilter

            event_record = instance.fetch_materializations(
                AssetRecordsFilter(RECONSTRUCTION, asset_partitions=[tile]), limit=1
            ).records[0]
            selected[tile] = event_record.storage_id

        def run(selection=None):
            return materialize(
                [building_surfaces],
                instance=instance,
                resources={
                    "reconstruction_index": CityIndexResource(dataset_dir=str(root)),
                    "file_store": FileStoreResource(root_dir=str(tmp_path)),
                    "computation_db": db,
                },
                tags={
                    "3dbag/input_events": json.dumps(
                        {RECONSTRUCTION.to_user_string(): selection}
                    )
                }
                if selection is not None
                else None,
                run_config={
                    "ops": {"building_surfaces": {"config": {"concurrency": 1}}}
                },
            )

        result = run(selected)
        assert result.success
        event = result.asset_materializations_for_node("building_surfaces")[0]
        inputs = event.metadata[INPUTS].value
        assert isinstance(inputs, list)
        refs = {
            item["partition"]: item
            for item in cast(list[dict[str, Any]], inputs)
            if item["asset_key"] == list(RECONSTRUCTION.path)
        }
        assert {
            partition: ref["storage_id"] for partition, ref in refs.items()
        } == selected
        assert refs[legacy_tile]["output"][FILES] == [str(paths[legacy_tile])]
        assert refs[checksummed_tile]["output"][FILES] == {
            str(paths[checksummed_tile]): sha256_file(paths[checksummed_tile])
        }
        assert len(result.output_for_node("building_surfaces")) == 2

        automatic_run = run()
        assert automatic_run.success
        automatic_event = automatic_run.asset_materializations_for_node(
            "building_surfaces"
        )[0]
        automatic_inputs = cast(
            list[dict[str, Any]], automatic_event.metadata[INPUTS].value
        )
        assert {tuple(item["asset_key"]) for item in automatic_inputs} == {
            tuple(RECONSTRUCTION.path),
            tuple(adjacency.path),
            tuple(tile_input.path),
        }

        paths[checksummed_tile].write_text("replaced", encoding="utf-8")
        import pytest

        with pytest.raises(
            ValueError, match="Selected input file is missing or changed"
        ):
            run(selected)
        with pytest.raises(ValueError, match="Missing materialization.*10/434/718"):
            run({**selected, "10/434/718": max(selected.values()) + 100})
