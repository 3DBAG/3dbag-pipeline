from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import MagicMock, patch

import pytest

from bag3d.party_walls.assets import party_walls as walls


def test_slow_first_building_bounds_completed_and_running_tasks():
    second_done = Event()
    submitted = 0
    consumed = 0
    peak = 0

    def tasks():
        nonlocal submitted, peak
        for i in range(50):
            submitted += 1
            peak = max(peak, submitted - consumed)
            yield str(i // 10), str(i), MagicMock()

    def process(pand_id, ref, tile_id, profile, neighbours):
        if pand_id == "0":
            assert second_done.wait(timeout=5)
        if pand_id == "1":
            second_done.set()
        return walls.BuildingProcessingResult(tile_id, {"id": pand_id}, None)

    config = walls.PartyWallsConfig(concurrency=2, pending_per_worker=3)
    with (
        patch.object(walls, "_process_building", process),
        ThreadPoolExecutor(max_workers=2) as pool,
    ):
        for tile, pand, result in walls._ordered_results(pool, tasks(), config, {}):
            assert tile == str(consumed // 10)
            assert pand == str(consumed)
            assert result.feature_json == {"id": pand}
            consumed += 1
    assert consumed == 50
    assert peak == 6


def test_failure_stops_submission_and_identifies_building():
    tasks = iter(("tile", str(i), MagicMock()) for i in range(10))
    config = walls.PartyWallsConfig(concurrency=1, pending_per_worker=2)
    with (
        patch.object(walls, "_process_building", side_effect=ValueError("broken")),
        ThreadPoolExecutor(max_workers=1) as pool,
        pytest.raises(RuntimeError, match="Error processing building 0") as error,
    ):
        list(walls._ordered_results(pool, tasks, config, {}))
    assert isinstance(error.value.__cause__, ValueError)
    assert next(tasks)[1] == "2"
