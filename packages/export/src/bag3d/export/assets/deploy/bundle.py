"""Publish an export from its materialized inventory, independent of any slot."""

import csv
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.version import read_release_identity
from dagster import AssetExecutionContext, AssetIn, AssetKey, MaterializeResult, asset

from bag3d.export.assets.deploy.servers import selected_release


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


@asset(
    ins={
        "metadata": AssetIn(key_prefix="export"),
        "release_identity": AssetIn(key_prefix="export"),
    },
    deps=[AssetKey(("deploy", "release_tree"))],
)
def upload_bundle(
    context: AssetExecutionContext,
    metadata: Path,
    release_identity: Path,
    file_store: FileStoreResource,
) -> MaterializeResult:
    identity = read_release_identity(release_identity)
    files, _, _ = selected_release(context, metadata, release_identity, file_store)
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
