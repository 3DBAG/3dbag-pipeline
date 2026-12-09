"""Read-only adapters for the local integration-data snapshot."""

import json
import shutil
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from bag3d.common.resources.files import FileStoreResource
from bag3d.common.terrain import terrain_snapshot
from bag3d.common.resources.database import DatabaseResource
from bag3d.common.streetlidar import (
    TILE_INDEX,
    empty_catalog,
    ensure_tables,
    fixture_catalog,
    publish,
)
from bag3d.common.types import PostgresTableIdentifier
from psycopg import connect
from dagster import AssetExecutionContext, AssetKey, DataVersion, Output, asset

from bag3d.core.assets.ahn.core import (
    partition_definition_ahn3,
    partition_definition_ahn4,
    partition_definition_ahn5,
    partition_definition_ahn6_batches,
    tiles_in_batch,
)
from bag3d.core.assets.ahn.download import BatchLAZDownload, LAZDownload
from bag3d.core.fixture_contract import VECTOR_PROCESSING, validate_dataset_extents
from bag3d.core.utils import sha256_file
from bag3d.common.utils.lineage import files_metadata, json_fingerprint


@dataclass(frozen=True)
class FixtureManifest:
    root: Path
    value: Mapping[str, Any]

    def path(self, relative: str) -> Path:
        path = (self.root / relative).resolve()
        try:
            path.relative_to(self.root.resolve())
        except ValueError as exc:
            raise ValueError(
                f"Fixture path escapes snapshot root: {relative!r}"
            ) from exc
        if not path.exists():
            raise FileNotFoundError(f"Fixture path is missing: {relative}")
        return path


def _verify(root: Path, manifest: Mapping[str, Any], relative: str) -> None:
    files = manifest.get("files")
    path = (root / relative).resolve()
    if path.is_dir():
        if not isinstance(files, Mapping):
            raise ValueError("Fixture manifest must contain a file mapping")
        prefix = relative.rstrip("/") + "/"
        declared = [name for name in files if name.startswith(prefix)]
        if not declared:
            raise ValueError(f"Fixture manifest declares no files in {relative!r}")
        for name in declared:
            _verify(root, manifest, name)
        return
    if not isinstance(files, Mapping) or relative not in files:
        raise ValueError(
            f"Fixture manifest does not declare required file {relative!r}"
        )
    if not path.is_file():
        raise FileNotFoundError(f"Fixture file is missing: {relative}")
    entry = (
        files[relative]
        if isinstance(files[relative], Mapping)
        else {"size": files[relative]}
    )
    if entry.get("size") is not None and path.stat().st_size != int(entry["size"]):
        raise ValueError(f"Fixture file size does not match manifest: {relative}")
    if entry.get("sha256") and sha256_file(path) != entry["sha256"]:
        raise ValueError(f"Fixture checksum does not match manifest: {relative}")


def validate_fixture_manifest(root: Path) -> FixtureManifest:
    root = root.resolve()
    path = root / "manifest.json"
    if not path.is_file():
        raise FileNotFoundError(
            f"Integration-data snapshot is incomplete: {path} is missing"
        )
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid integration-data manifest: {path}") from exc
    if not isinstance(manifest, Mapping):
        raise TypeError("Integration-data manifest must contain a JSON object")
    version = str(manifest.get("fixture_version"))
    if version not in {"2", "3"}:
        raise ValueError(
            f"Unsupported integration-data fixture version {manifest.get('fixture_version')!r}; expected 2 or 3"
        )
    aoi = manifest.get("aoi")
    expected_aoi = {"wkt", "minx", "miny", "maxx", "maxy"}
    if not isinstance(aoi, Mapping) or not expected_aoi.issubset(aoi):
        raise ValueError("Integration-data manifest is missing AOI metadata")
    clipping = manifest.get("clipping")
    if (
        not isinstance(clipping, Mapping)
        or clipping.get("vectors") != ("gdal" if version == "2" else VECTOR_PROCESSING)
        or clipping.get("pointclouds") != "las2las_keep_xy"
    ):
        raise ValueError("Integration-data manifest has unsupported clipping metadata")
    validation = manifest.get("validation")
    if not isinstance(validation, Mapping) or validation.get("buffer_metres") != 10.0:
        raise ValueError(
            "Integration-data manifest is missing 10 m validation metadata"
        )
    extents = validation.get("extents")
    if (
        not isinstance(extents, Mapping)
        or not isinstance(extents.get("vectors"), Mapping)
        or not isinstance(extents.get("pointclouds"), Mapping)
    ):
        raise TypeError("Integration-data manifest is missing computed extents")
    bounds = (
        float(aoi["minx"]) - 10.0,
        float(aoi["miny"]) - 10.0,
        float(aoi["maxx"]) + 10.0,
        float(aoi["maxy"]) + 10.0,
    )
    native_paths = set()
    if version == "3":
        sources = manifest.get("sources")
        if not isinstance(sources, Mapping):
            raise TypeError("Integration-data manifest is missing sources")
        for dataset in ("bgt", "top10nl"):
            source = sources.get(dataset)
            if not isinstance(source, Mapping) or not isinstance(
                source.get("path"), str
            ):
                raise ValueError(f"Missing native source path for {dataset}")
            relative = source["path"]
            if relative in native_paths:
                raise ValueError("Native source paths must be distinct")
            native_paths.add(relative)
            if not extents["vectors"].get(relative):
                raise ValueError(f"Missing dataset extent for {dataset}")
    for category in ("vectors", "pointclouds"):
        for name, values in extents[category].items():
            if not isinstance(name, str) or not isinstance(values, list):
                raise TypeError("Invalid computed extent metadata")
            values_to_check = values if category == "vectors" else [values]
            dataset_extents = []
            for extent in values_to_check:
                if not isinstance(extent, list) or len(extent) != 4:
                    raise ValueError(f"Invalid computed extent metadata for {name}")
                extent_values = tuple(float(value) for value in extent)
                if category == "vectors" and name in native_paths:
                    dataset_extents.append(extent_values)
                    continue
                if not (
                    bounds[0] <= extent_values[0]
                    and bounds[1] <= extent_values[1]
                    and extent_values[2] <= bounds[2]
                    and extent_values[3] <= bounds[3]
                ):
                    raise ValueError(
                        f"Computed extent for {name} exceeds the AOI plus 10 m"
                    )
            if category == "vectors" and name in native_paths:
                validate_dataset_extents(
                    dataset_extents,
                    tuple(float(aoi[key]) for key in ("minx", "miny", "maxx", "maxy")),
                    name,
                )
    sources = manifest.get("sources")
    required = {"bag", "bgt", "top10nl", "cbs_key_figures", "cbs_buurtkaart"}
    if not isinstance(sources, Mapping):
        raise TypeError("Integration-data manifest is missing sources")
    if missing := required - set(sources):
        raise ValueError(
            f"Integration-data manifest is missing sources: {sorted(missing)}"
        )
    ahn = manifest.get("ahn")
    if (
        not isinstance(ahn, Mapping)
        or not isinstance(ahn.get("indexes"), Mapping)
        or not isinstance(ahn.get("checksums"), Mapping)
        or not isinstance(ahn.get("partitions"), Mapping)
    ):
        raise TypeError(
            "Integration-data manifest is missing AHN indexes, checksums, or partitions"
        )
    if not {"3", "6"}.issubset(ahn["indexes"]):
        raise ValueError("Integration-data manifest must contain AHN3 and AHN6 indexes")
    if not {"3", "4", "5", "6"}.issubset(ahn["checksums"]):
        raise ValueError("Integration-data manifest must contain AHN3-AHN6 checksums")
    for version, partitions in ahn["partitions"].items():
        if not isinstance(partitions, Mapping):
            raise TypeError(f"Invalid AHN{version} partition mapping")
        values = (
            entry
            for batch in partitions.values()
            for entry in (
                batch.values()
                if version == "6" and isinstance(batch, Mapping)
                else [batch]
            )
        )
        for entry in values:
            if not isinstance(entry, Mapping) or not isinstance(entry.get("path"), str):
                raise TypeError(f"Invalid AHN{version} partition entry")
            _verify(root, manifest, entry["path"])
    files = manifest.get("files")
    if not isinstance(files, Mapping):
        raise TypeError("Integration-data manifest is missing files")
    actual = {
        str(path.relative_to(root))
        for path in root.rglob("*")
        if path.is_file() and path.name != "manifest.json"
    }
    if missing := set(files) - actual:
        raise ValueError(
            f"Integration-data snapshot is missing files: {sorted(missing)}"
        )
    # The directory may retain files from an older extract. The manifest is the
    # authority: verify every declared file and never consume undeclared extras.
    for relative in files:
        _verify(root, manifest, relative)
    for name, source in sources.items():
        if not isinstance(source, Mapping) or not isinstance(source.get("path"), str):
            raise TypeError(
                f"Invalid source entry in integration-data manifest: {name}"
            )
        _verify(root, manifest, source["path"])
    if "streetlidar" in sources:
        fixture_catalog(
            root,
            sources["streetlidar"]["path"],
            lambda name: _verify(root, manifest, name),
        )
    if "terrain" in sources:
        terrain_snapshot(root, manifest)
    return FixtureManifest(root, manifest)


def _m(store):
    return validate_fixture_manifest(Path(store.root_dir))


def _src(m, name):
    return m.value["sources"][name]


def _path(m, name):
    return m.path(_src(m, name)["path"])


def _writable_fixture_copy(
    file_store: FileStoreResource, manifest: FixtureManifest, relative: str
) -> Path:
    source = manifest.path(relative)
    destination = Path(file_store.root_dir) / "fixture-inputs" / relative
    if source.is_dir():
        shutil.rmtree(destination, ignore_errors=True)
        destination.mkdir(parents=True)
        prefix = relative.rstrip("/") + "/"
        for name in manifest.value["files"]:
            if name.startswith(prefix):
                target = destination / Path(name).relative_to(relative)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(manifest.path(name), target)
    else:
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
    return destination


def _fixture_asset(*, name: str, key_prefix: str, **kwargs):
    # Applying the key prefix after definition preserves the original op name.
    # Runner run-config addresses these ops by name, independently of asset keys.
    def decorate(fn):
        definition = asset(name=name, **kwargs)(fn)
        return definition.with_attributes(
            asset_key_replacements={definition.key: AssetKey([key_prefix, name])}
        )

    return decorate


@_fixture_asset(name="extract_bag", key_prefix="bag", group_name="bag")
def fixture_extract_bag(
    integration_data_store: FileStoreResource, file_store: FileStoreResource
):
    m = _m(integration_data_store)
    s = _src(m, "bag")
    extract = _writable_fixture_copy(file_store, m, _src(m, "bag")["path"])
    metadata = dict(s["metadata"])
    return Output(
        (extract, metadata, str(s["shortdate"])),
        metadata={
            **metadata,
            **files_metadata(path for path in extract.rglob("*") if path.is_file()),
        },
        data_version=DataVersion(str(metadata.get("Timeliness", s["shortdate"]))),
    )


@_fixture_asset(name="extract_bgt", key_prefix="bgt", group_name="bgt")
def fixture_extract_bgt(integration_data_store: FileStoreResource):
    manifest = _m(integration_data_store)
    source = _src(manifest, "bgt")
    path = _path(manifest, "bgt")
    return Output(
        path, metadata={**source.get("metadata", {}), **files_metadata([path])}
    )


@_fixture_asset(name="extract_top10nl", key_prefix="top10nl", group_name="top10nl")
def fixture_extract_top10nl(integration_data_store: FileStoreResource):
    manifest = _m(integration_data_store)
    source = _src(manifest, "top10nl")
    path = _path(manifest, "top10nl")
    timeliness = source.get("metadata", {}).get("Timeliness [gebouw]")
    return Output(
        path,
        metadata=files_metadata([path]),
        data_version=DataVersion(str(timeliness)) if timeliness else None,
    )


@_fixture_asset(name="extract_cbs_key_figures", key_prefix="cbs", group_name="cbs")
def fixture_extract_cbs_key_figures(integration_data_store: FileStoreResource):
    manifest = _m(integration_data_store)
    source = _src(manifest, "cbs_key_figures")
    value = json.loads(_path(manifest, "cbs_key_figures").read_text(encoding="utf-8"))
    if not isinstance(value, list):
        raise TypeError("Fixture CBS key figures must be a JSON list")
    return Output(
        value,
        metadata={
            **source.get("metadata", {}),
            "Records": len(value),
            "output value": json_fingerprint(value),
        },
    )


@_fixture_asset(name="extract_cbs_buurtkaart", key_prefix="cbs", group_name="cbs")
def fixture_extract_cbs_buurtkaart(integration_data_store: FileStoreResource):
    manifest = _m(integration_data_store)
    source = _src(manifest, "cbs_buurtkaart")
    path = _path(manifest, "cbs_buurtkaart")
    return Output(
        path, metadata={**source.get("metadata", {}), **files_metadata([path])}
    )


def _ahn(store, version):
    value = _m(store).value["ahn"]["indexes"].get(str(version))
    if not isinstance(value, Mapping):
        raise TypeError(f"Fixture AHN{version} index is missing")
    return dict(value)


@_fixture_asset(name="tile_index_ahn3", key_prefix="ahn", group_name="ahn")
def fixture_tile_index_ahn3(integration_data_store: FileStoreResource):
    return _ahn(integration_data_store, 3)


@_fixture_asset(name="tile_index_ahn4", key_prefix="ahn", group_name="ahn")
def fixture_tile_index_ahn4(integration_data_store: FileStoreResource):
    return _ahn(integration_data_store, 4)


@_fixture_asset(name="tile_index_ahn5", key_prefix="ahn", group_name="ahn")
def fixture_tile_index_ahn5(integration_data_store: FileStoreResource):
    return _ahn(integration_data_store, 5)


@_fixture_asset(name="tile_index_ahn6", key_prefix="ahn", group_name="ahn")
def fixture_tile_index_ahn6(integration_data_store: FileStoreResource):
    return _ahn(integration_data_store, 6)


def _laz(store, version, tile, pointcloud_store):
    m = _m(store)
    entries = m.value["ahn"]["partitions"].get(str(version), {})
    entry = entries.get(tile)
    if version == 6 and entry is None:
        entry = next(
            (
                batch.get(tile)
                for batch in entries.values()
                if isinstance(batch, Mapping) and tile in batch
            ),
            None,
        )
    if not isinstance(entry, Mapping) or not isinstance(entry.get("path"), str):
        raise TypeError(f"Fixture AHN{version} partition is missing tile {tile}")
    source = m.path(entry["path"])
    destination = (
        Path(pointcloud_store.root_dir)
        / "integration-fixture"
        / f"AHN{version}"
        / source.name
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.is_file() or destination.stat().st_size != source.stat().st_size:
        shutil.copy2(source, destination)
    source_lax = source.with_suffix(".lax")
    destination_lax = destination.with_suffix(".lax")
    if source_lax.is_file() and (
        not destination_lax.is_file()
        or destination_lax.stat().st_size != source_lax.stat().st_size
    ):
        shutil.copy2(source_lax, destination_lax)
    digest = sha256_file(destination)
    expected = entry.get("sha256")
    if expected and digest != expected:
        raise ValueError(
            f"Fixture AHN{version} checksum does not match manifest: {source}"
        )
    return LAZDownload(
        str(entry.get("url", source.name)),
        destination,
        True,
        "sha256",
        digest,
        False,
        destination.stat().st_size / 1e6,
    )


def _adapter(version):
    def adapter(
        context: AssetExecutionContext,
        integration_data_store: FileStoreResource,
        pointcloud_store: FileStoreResource,
    ):
        value = _laz(
            integration_data_store, version, context.partition_key, pointcloud_store
        )
        return Output(value, metadata=value.asdict())

    return adapter


fixture_laz_files_ahn3 = _fixture_asset(
    name="laz_files_ahn3",
    key_prefix="ahn",
    group_name="ahn",
    partitions_def=partition_definition_ahn3,
)(_adapter(3))
fixture_laz_files_ahn4 = _fixture_asset(
    name="laz_files_ahn4",
    key_prefix="ahn",
    group_name="ahn",
    partitions_def=partition_definition_ahn4,
)(_adapter(4))
fixture_laz_files_ahn5 = _fixture_asset(
    name="laz_files_ahn5",
    key_prefix="ahn",
    group_name="ahn",
    partitions_def=partition_definition_ahn5,
)(_adapter(5))


@_fixture_asset(
    name="laz_files_ahn6",
    key_prefix="ahn",
    group_name="ahn",
    partitions_def=partition_definition_ahn6_batches,
)
def fixture_laz_files_ahn6(
    context: AssetExecutionContext,
    integration_data_store: FileStoreResource,
    pointcloud_store: FileStoreResource,
):
    m = _m(integration_data_store)
    entries = m.value["ahn"]["partitions"].get("6", {}).get(context.partition_key, {})
    tiles = {
        tile: _laz(integration_data_store, 6, tile, pointcloud_store)
        for tile in tiles_in_batch(context.partition_key)
        if tile in entries
    }
    return Output(
        BatchLAZDownload(context.partition_key, tiles),
        metadata={"batch": context.partition_key, "tiles": len(tiles)},
    )


@asset(name="tile_index", key_prefix="streetlidar", group_name="streetlidar")
def fixture_streetlidar_index(
    integration_data_store: FileStoreResource,
    streetlidar_store: FileStoreResource,
    computation_db: DatabaseResource,
) -> Output[PostgresTableIdentifier]:
    m = _m(integration_data_store)
    source = m.value["sources"].get("streetlidar")
    catalog = (
        fixture_catalog(
            m.root, source["path"], lambda name: _verify(m.root, m.value, name)
        )
        if source
        else empty_catalog()
    )
    catalog.validate_root(Path(streetlidar_store.root_dir))
    with connect(computation_db.connection.dsn) as connection:
        ensure_tables(connection)
        stats = publish(connection, catalog)
    return Output(
        TILE_INDEX, metadata=stats, data_version=DataVersion(catalog.identity)
    )


fixture_assets = [
    fixture_streetlidar_index,
    fixture_extract_bag,
    fixture_extract_bgt,
    fixture_extract_top10nl,
    fixture_extract_cbs_key_figures,
    fixture_extract_cbs_buurtkaart,
    fixture_tile_index_ahn3,
    fixture_tile_index_ahn4,
    fixture_tile_index_ahn5,
    fixture_tile_index_ahn6,
    fixture_laz_files_ahn3,
    fixture_laz_files_ahn4,
    fixture_laz_files_ahn5,
    fixture_laz_files_ahn6,
]
