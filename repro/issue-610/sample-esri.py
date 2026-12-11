"""Fetch a deterministic sample of public Esri classes and the two issue cases."""

import argparse
import csv
import gzip
import json
import random
import re
from collections import defaultdict
from itertools import islice
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

SERVICE = (
    "https://services-eu1.arcgis.com/KN0jTtngioOvaKxl/arcgis/rest/services/"
    "Woningtypering/FeatureServer/0/query"
)
CASES = ("0363100012108961", "0363100012148793")
SEED = 610
SAMPLE_PER_CLASS = 500
BATCH_SIZE = 40


def main(source: Path, sample_per_class: int = SAMPLE_PER_CLASS) -> None:
    strata: dict[str, list[str]] = defaultdict(list)
    with gzip.open(
        source / "footprints.csv.gz", "rt", encoding="utf-8", newline=""
    ) as stream:
        for row in csv.DictReader(stream):
            if row["in_reconstruction"] == "t" and row["staged_position"]:
                label = (
                    "appartement"
                    if int(row["staged_vbo_count"]) > 1
                    else row["staged_position"]
                )
                strata[label].append(row["pand_id"].rsplit(".", 1)[-1])
    sample: dict[str, float] = {}
    rng = random.Random(SEED)
    for label in sorted(strata):
        population = sorted(strata[label])
        size = min(sample_per_class, len(population))
        sample.update(
            dict.fromkeys(rng.sample(population, size), len(population) / size)
        )
    for case in CASES:
        sample.setdefault(case, 0)
    if not all(re.fullmatch(r"[0-9]{16}", pand) for pand in sample):
        raise ValueError("Unexpected BAG Pand ID.")

    fields = (
        "identificatie",
        "Woningtypering",
        "bouwjaar",
        "Aantal_VBO",
        "documentdatum",
    )
    pending = iter(sample)
    with (source / "esri-sample.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow((*fields, "sample_weight"))
        while batch := list(islice(pending, BATCH_SIZE)):
            ids = ",".join(f"'{pand}'" for pand in batch)
            parameters = {
                "where": f"identificatie IN ({ids})",
                "outFields": ",".join(fields),
                "returnGeometry": "false",
                "f": "json",
            }
            with urlopen(f"{SERVICE}?{urlencode(parameters)}", timeout=25) as response:
                body = json.load(response)
            if "features" not in body or body.get("exceededTransferLimit"):
                raise ValueError(
                    f"Incomplete Esri response for batch starting {batch[0]}."
                )
            returned = set()
            for feature in body["features"]:
                attrs = feature["attributes"]
                pand = attrs["identificatie"]
                writer.writerow([*(attrs[key] for key in fields), sample[pand]])
                returned.add(pand)
            for pand in sorted(set(batch) - returned):
                writer.writerow([pand, "", "", "", "", sample[pand]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--sample-per-class", type=int, default=SAMPLE_PER_CLASS)
    args = parser.parse_args()
    if args.sample_per_class < 1:
        parser.error("--sample-per-class must be positive")
    main(args.source, args.sample_per_class)
