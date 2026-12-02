import gzip
import json
from pathlib import Path

_dir = Path(__file__).parent
AHN3_TILE_IDS = set(
    json.loads(gzip.decompress((_dir / "ahn3_tile_ids.json.gz").read_bytes()))
)
AHN4_TILE_IDS = set(
    json.loads(gzip.decompress((_dir / "ahn4_tile_ids.json.gz").read_bytes()))
)
AHN5_TILE_IDS = set(
    json.loads(gzip.decompress((_dir / "ahn5_tile_ids.json.gz").read_bytes()))
)
AHN6_TILE_IDS = set(
    json.loads(gzip.decompress((_dir / "ahn6_tile_ids.json.gz").read_bytes()))
)
