from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
from unittest.mock import MagicMock, patch

import cityjson_index
import pytest
from bag3d.common.utils.cityjsonseq import EncodedFeature

from bag3d.party_walls.assets import party_walls as walls


def test_slow_first_building_does_not_block_later_tiles():
    release = Event()
    tiles = {
        str(i): [
            (str(j), cityjson_index.PackageRef(record_id=j, model_id=str(j)))
            for j in range(i * 3, i * 3 + 3)
        ]
        for i in range(10)
    }
    sources = {pand: tile for tile, buildings in tiles.items() for pand, _ in buildings}
    progress = walls._Progress(MagicMock())

    def process(pand_id, ref, tile_id, profile, neighbours):
        if pand_id == "0":
            assert release.wait(timeout=5)
        if pand_id == "4":
            return walls.BuildingProcessingResult(None, None, None)
        return walls.BuildingProcessingResult(
            tile_id, EncodedFeature.from_dict({"id": pand_id}), None
        )

    config = walls.PartyWallsConfig(concurrency=2, pending_per_worker=1)
    with (
        patch.object(walls, "_process_building", process),
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        results = walls._completed_tiles(
            pool,
            tiles=tiles,
            config=config,
            adjacency={},
            source_paths=sources,
            building_timings=[],
            progress=progress,
        )
        try:
            tile_id, tile = next(results)
            assert tile_id == "1"
            assert progress.submitted == 7
            assert progress.completed == 5
            assert progress.skipped == 1
            assert tile.remaining == 0
            assert [record.source_path for record in tile.features] == ["1", "1"]
        finally:
            release.set()
        rest = dict(results)
    assert set(rest) == tiles.keys() - {"1"}
    assert all(len(tile.features) == 3 for tile in rest.values())
    assert progress.submitted == progress.completed == 30


def test_failure_stops_submission_and_identifies_building():
    pool = MagicMock()
    slow, failed = Future(), Future()
    failed.set_exception(ValueError("broken"))
    pool.submit.side_effect = [slow, failed]
    with pytest.raises(RuntimeError, match="Error processing building 1") as error:
        list(
            walls._completed_tiles(
                pool,
                tiles={"tile": [(str(i), MagicMock()) for i in range(10)]},
                config=walls.PartyWallsConfig(concurrency=1, pending_per_worker=2),
                adjacency={},
                source_paths={},
                building_timings=[],
                progress=walls._Progress(MagicMock()),
            )
        )
    assert isinstance(error.value.__cause__, ValueError)
    assert slow.cancelled()
    assert pool.submit.call_count == 2


def test_partial_tiles_bound_submission_when_multiple_buildings_stall():
    pool = MagicMock()
    futures = [Future() for _ in range(9)]
    pool.submit.side_effect = futures
    skip = walls.BuildingProcessingResult(None, None, None)
    for i, future in enumerate(futures):
        if i not in (0, 3):
            future.set_result(skip)
    progress = walls._Progress(MagicMock())
    config = walls.PartyWallsConfig(concurrency=2, pending_per_worker=2)
    wait = walls.wait

    def complete_stalled(pending, *, return_when):
        if not any(future.done() for future in pending):
            # Two three-building tiles fill the assembly window. Even with
            # two free worker slots, no building from the third tile can start.
            assert pool.submit.call_count == 6
            assert progress.completed == 4
            futures[0].set_result(skip)
            futures[3].set_result(skip)
        return wait(pending, return_when=return_when)

    with patch.object(walls, "wait", complete_stalled):
        tiles = dict(
            walls._completed_tiles(
                pool,
                tiles={
                    str(i): [(str(j), MagicMock()) for j in range(i * 3, i * 3 + 3)]
                    for i in range(3)
                },
                config=config,
                adjacency={},
                source_paths={},
                building_timings=[],
                progress=progress,
            )
        )
    assert len(tiles) == 3
    assert all(not tile.features for tile in tiles.values())
    assert progress.submitted == progress.completed == progress.skipped == 9
