import json

import pandas as pd
from bag3d.common.resources.cjindex import CityIndexResource
from bag3d.common.resources.files import FileStoreResource

from bag3d.floors_estimation.assets.floors_estimation import (
    FloorsEstimationIOConfig,
    save_cjfiles,
)


def test_party_walls_to_floors_estimation(tmp_path):
    stages = tmp_path / "stages"
    party_walls = stages / "party_walls"
    tiles = {
        "10/434/716/716.city.jsonl": {"pand-a": 3, "pand-b": None},
        "10/434/717/717.city.jsonl": {"pand-c": None},
    }
    inputs = {}
    for tile_number, (tile, expected) in enumerate(tiles.items()):
        header = {
            "type": "CityJSON",
            "version": "2.0",
            "transform": {
                "scale": [0.001, 0.001, 0.001],
                "translate": [100.0, 200.0 + tile_number, 300.0],
            },
            "metadata": {"title": "party walls"},
            "CityObjects": {},
            "vertices": [],
        }
        records = [header]
        for pand_id in expected:
            records.append(
                {
                    "type": "CityJSONFeature",
                    "id": pand_id,
                    "CityObjects": {
                        pand_id: {
                            "type": "Building",
                            "attributes": {"b3_opp_scheidingsmuur": 10.0},
                            "geometry": [
                                {
                                    "type": "MultiSurface",
                                    "lod": "0",
                                    "boundaries": [[[0, 1, 2]]],
                                }
                            ],
                        }
                    },
                    "vertices": [[0, 0, 0], [1000, 0, 0], [0, 1000, 0]],
                }
            )
        source = party_walls / tile
        source.parent.mkdir(parents=True)
        source.write_text("\n".join(map(json.dumps, records)), encoding="utf-8")
        inputs[tile] = records

    save_cjfiles(
        None,
        FloorsEstimationIOConfig(concurrency=2),
        pd.DataFrame({"floors_int": [3.0, 8.0]}, index=pd.Index(["pand-a", "pand-b"])),
        CityIndexResource(dataset_dir=str(party_walls)),
        FileStoreResource(root_dir=str(tmp_path)),
    )

    for tile, expected in tiles.items():
        output = stages / "floors_estimation" / tile
        records = inputs[tile]
        for feature in records[1:]:
            pand_id = feature["id"]
            feature["CityObjects"][pand_id]["attributes"]["b3_bouwlagen"] = expected[
                pand_id
            ]
        assert [
            json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()
        ] == records
