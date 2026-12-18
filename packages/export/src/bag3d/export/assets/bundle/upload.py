"""Publish an export from its materialized inventory, independent of any slot."""

import csv
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from bag3d.common.resources.version import read_release_identity
from dagster import AssetExecutionContext, AssetIn, MaterializeResult, asset


def expectations(files: dict[str, Path]) -> dict:
    with files["reconstructed_features.csv"].open(
        newline="", encoding="utf-8"
    ) as source:
        sample = next(
            (
                r["id"]
                for r in csv.DictReader(source)
                if re.fullmatch(r"NL\.IMBAG\.Pand\.[0-9]{16}", r["id"])
                and r["has_geometry"].lower() == "true"
            ),
            None,
        )
    if not sample:
        raise ValueError("No reconstructed sample building")
    with files["validate_compressed_files.csv"].open(
        newline="", encoding="utf-8"
    ) as source:
        objects = sum(
            int(row[key] or 0)
            for row in csv.DictReader(source)
            for key in ("cj_nr_building", "cj_nr_buildingpart")
        )
    with files["export_index.csv"].open(newline="", encoding="utf-8") as source:
        tiles = sum(1 for _ in csv.DictReader(source))
    return {"sample": sample, "objects": objects, "tiles": tiles}


@asset(ins={"release_identity": AssetIn(key_prefix="export")})
def upload_bundle(
    context: AssetExecutionContext,
    release_tree: dict[str, Path],
    release_identity: Path,
) -> MaterializeResult:
    identity = read_release_identity(release_identity)
    files = release_tree
    citation = json.loads(files["metadata.json"].read_text(encoding="utf-8"))[
        "identificationInfo"
    ]["citation"]
    if (citation["edition"], citation["identifier"]) != (
        identity.edition,
        identity.uuid,
    ):
        raise ValueError("Bundle inventory does not belong to this release")
    request = {
        "edition": identity.edition,
        "uuid": identity.uuid,
        "pipeline_revision": os.environ["BAG3D_BUNDLE_REVISION"],
        "files": {key: str(path) for key, path in files.items()},
        **expectations(files),
    }
    result = subprocess.run(
        [sys.executable, "/run/b3d-bundle/bundle.py"],
        input=json.dumps(request),
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    )
    receipt = json.loads(result.stdout)
    if receipt["edition"] != identity.edition or not re.fullmatch(
        "[0-9a-f]{64}", receipt["manifest_sha256"]
    ):
        raise ValueError("Invalid bundle receipt")
    context.log.info(
        "Uploaded %s, installation manifest SHA-256 %s",
        identity.edition,
        receipt["manifest_sha256"],
    )
    return MaterializeResult(metadata=receipt)
