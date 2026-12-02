"""AOI-subset source-data fixtures for integration and pipeline tests."""

import json
import re
import shutil
import sqlite3
import tempfile
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import Any
from zipfile import ZIP_DEFLATED, ZipFile

from bag3d.common.resources.executables import GDALResource, LASToolsResource
from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.executables import PDALResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.terrain import terrain_snapshot
from bag3d.common.utils.requests import download_file
from dagster import AssetIn, AssetKey, AutomationCondition, Config, asset
from lxml import etree  # pyright: ignore[reportAttributeAccessIssue]
from pydantic import Field

from bag3d.core.fixture_contract import (
    FIXTURE_VERSION,
    VECTOR_PROCESSING,
    validate_dataset_extents,
)
from bag3d.core.utils import sha256_file

AOI_WKT = "POLYGON ((122129.03 486127.65, 122434.74 486127.65, 122434.74 486314.89, 122129.03 486314.89, 122129.03 486127.65))"

AHN6_AOI_TILE_ALLOWLIST = ["122000_486000"]
_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")
_EXTENT = re.compile(
    r"Extent(?:\s+[^:]+)?:\s*\(([-+0-9.eE]+),\s*([-+0-9.eE]+)\)\s*-\s*\(([-+0-9.eE]+),\s*([-+0-9.eE]+)\)"
)
_LAS_BOUND = re.compile(
    r"^\s*(min|max) x y z:\s*([-+0-9.eE]+)\s+([-+0-9.eE]+)",
    re.MULTILINE | re.IGNORECASE,
)
_STAND_TAG = re.compile(rb"<(?:[A-Za-z_][\w.-]*:)?stand(?:\s|>)")
_POS_TAG = re.compile(rb"<(?:[A-Za-z_][\w.-]*:)?pos(?:\s|>)")
_BAG_LAYER_NAME = re.compile(
    r"(?:\d{4}[A-Za-z]+|GEM-WPL-RELATIE-)(\d{8})(?:\.zip)?", re.IGNORECASE
)
_AOI_COORDINATE = re.compile(
    rb"(?:^|\s|>)(?:12[23]\d{3})(?:\.\d+)?\s+(?:485[7-9]\d{2}|486[0-5]\d{2})(?:\.\d+)?(?:\s|$)"
)
BUFFER_METRES = 10.0

_NATIVE_VECTOR_DATASETS = {
    "bgt": {
        "feature_type": "pand",
        "geometry_column": "geometrie2d",
        "xsd": "http://register.geostandaarden.nl/gmlapplicatieschema/imgeo/2.1.1/imgeo-simple.xsd",
    },
    "top10nl": {
        "feature_type": "gebouw",
        "geometry_column": "GEOMETRY",
        "xsd": "https://register.geostandaarden.nl/gmlapplicatieschema/top10nl/1.2.0/top10nl.xsd",
    },
}

# IMGeo code-list field names that GDAL's GML writer rewrites with underscores
# ("bgt-status" -> "bgt_status"). The XSD-driven re-import in ``stage_bgt_pand``
# expects the hyphenated names, so ``_subset_native_gml_archive`` restores them
# after writing the subset GML.
_HYPHENATED_FIELDS = ("bgt-status", "plus-status", "LV-publicatiedatum")


def _restore_hyphenated_field_names(path: Path) -> None:
    """Undo GDAL's hyphen-to-underscore rewriting in a freshly written GML file."""
    data = path.read_text(encoding="utf-8")
    for field in _HYPHENATED_FIELDS:
        data = data.replace(f"ogr:{field.replace('-', '_')}", f"ogr:{field}")
    path.write_text(data, encoding="utf-8")


class IntegrationDataConfig(Config):
    geofilter: str = Field(default=AOI_WKT)
    cbs_year: str = Field(default="2025")
    ahn6_allowlist: list[str] = Field(
        default_factory=lambda: AHN6_AOI_TILE_ALLOWLIST.copy()
    )


def _integration_staging_dir(store: FileStoreResource) -> Path:
    """Sibling directory where the snapshot is assembled before publication."""
    root = Path(store.root_dir).resolve()
    return root.parent / f".{root.name}.staging"


def _reset_integration_staging(store: FileStoreResource) -> Path:
    """Remove and recreate the staging directory for a fresh snapshot build."""
    staging = _integration_staging_dir(store)
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True, exist_ok=True)
    return staging


def _publish_integration_snapshot(store: FileStoreResource, staging: Path) -> Path:
    """Atomically replace the snapshot root with the assembled staging directory."""
    root = Path(store.root_dir).resolve()
    backup = root.parent / f".{root.name}.previous"
    if backup.exists():
        shutil.rmtree(backup)
    if root.exists():
        root.rename(backup)
    staging.rename(root)
    if backup.exists():
        shutil.rmtree(backup)
    return root


@asset(
    group_name="integration_data",
    automation_condition=AutomationCondition.eager(),
)
def integration_data_staging(integration_data_store: FileStoreResource) -> Path:
    """Reset and return the staging directory used to assemble the snapshot."""
    return _reset_integration_staging(integration_data_store)


@asset(
    group_name="integration_data",
    ins={
        "streetlidar_index": AssetIn(key=AssetKey(["streetlidar", "tile_index"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_streetlidar(
    config: IntegrationDataConfig,
    streetlidar_store: FileStoreResource,
    computation_db: DatabaseResource,
    streetlidar_index: PostgresTableIdentifier,
    staging: Path,
    lastools: LASToolsResource,
    pdal: PDALResource,
) -> Path:
    """Cropped streetlidar and a portable catalog for the integration AOI."""
    from bag3d.core.streetlidar_fixture import crop_catalog

    return crop_catalog(
        computation_db.connection.dsn,
        streetlidar_index,
        staging / "streetlidar",
        _buffered_extent(_aoi_bbox(config.geofilter)),
        lastools,
        pdal,
        streetlidar_root=Path(streetlidar_store.root_dir),
    )


@asset(
    group_name="integration_data",
    ins={
        "ahn_download": AssetIn(key=AssetKey(["terrain", "ahn_download"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
)
def integration_terrain(
    terrain_store: FileStoreResource,
    ahn_download: Path,
    staging: Path,
) -> Path:
    """Raw AOI AHN rasters and interpolation neighbors from live terrain."""
    from bag3d.core.terrain_fixture import crop_terrain

    return crop_terrain(
        ahn_download,
        Path(terrain_store.root_dir),
        staging / "terrain",
        _aoi_bbox(AOI_WKT),
    )


def _aoi_bbox(wkt: str) -> tuple[float, float, float, float]:
    if not re.match(r"^\s*POLYGON\s*\(\(", wkt, re.IGNORECASE):
        raise ValueError(f"Expected a polygon WKT, got {wkt!r}")
    values = [float(value) for value in _NUMBER.findall(wkt)]
    points = list(zip(values[0::2], values[1::2]))
    if len(points) < 4 or points[0] != points[-1]:
        raise ValueError(f"Expected a closed polygon WKT, got {wkt!r}")
    extent = (
        min(x for x, _ in points),
        min(y for _, y in points),
        max(x for x, _ in points),
        max(y for _, y in points),
    )
    if extent[0] >= extent[2] or extent[1] >= extent[3]:
        raise ValueError(f"Polygon WKT has no area: {wkt!r}")
    return extent


def _bbox_intersects(
    a: tuple[float, float, float, float], b: tuple[float, float, float, float]
) -> bool:
    return max(a[0], b[0]) <= min(a[2], b[2]) and max(a[1], b[1]) <= min(a[3], b[3])


def _geometry_bbox(geometry: Mapping[str, Any]) -> tuple[float, float, float, float]:
    values: list[float] = []

    def visit(value: Any) -> None:
        if isinstance(value, (list, tuple)):
            if len(value) >= 2 and all(
                isinstance(item, (int, float)) for item in value[:2]
            ):
                values.extend((float(value[0]), float(value[1])))
            else:
                for child in value:
                    visit(child)

    visit(geometry.get("coordinates", []))
    if len(values) < 2:
        raise ValueError("Geometry has no coordinates")
    return min(values[0::2]), min(values[1::2]), max(values[0::2]), max(values[1::2])


def overlapping_tile_ids(
    tile_index: Mapping[str, Mapping[str, Any]],
    geofilter: str = AOI_WKT,
    allowlist: Iterable[str] | None = None,
) -> list[str]:
    aoi = _aoi_bbox(geofilter)
    allowed = set(allowlist) if allowlist is not None else None
    return sorted(
        tile_id
        for tile_id, entry in tile_index.items()
        if (allowed is None or tile_id in allowed)
        and entry.get("geometry")
        and _bbox_intersects(_geometry_bbox(entry["geometry"]), aoi)
    )


def ahn6_tiles_for_aoi(
    tile_index: Mapping[str, Mapping[str, Any]],
    geofilter: str = AOI_WKT,
    allowlist: Iterable[str] = (),
) -> list[str]:
    return overlapping_tile_ids(tile_index, geofilter, allowlist)


def _filter_bag_xml(
    data: bytes, aoi: tuple[float, float, float, float]
) -> bytes | None:
    if aoi == _aoi_bbox(AOI_WKT) and not _AOI_COORDINATE.search(data):
        return None
    if not _STAND_TAG.search(data) and not _POS_TAG.search(data):
        return data
    try:
        root = etree.fromstring(data)
    except etree.XMLSyntaxError as exc:
        raise ValueError("BAG XML is not well formed") from exc
    stands = list(root.iter("{*}stand"))
    buffered_aoi = (
        aoi[0] - BUFFER_METRES,
        aoi[1] - BUFFER_METRES,
        aoi[2] + BUFFER_METRES,
        aoi[3] + BUFFER_METRES,
    )
    if not stands:
        features = [child for child in root if list(child.iter("{*}pos"))]
        if not features:
            return data
        for feature in features:
            coordinates = []
            for pos in feature.iter("{*}pos"):
                values = [float(value) for value in _NUMBER.findall(pos.text or "")]
                dimension = int(pos.get("srsDimension", "3"))
                if dimension < 2 or len(values) % dimension:
                    coordinates = []
                    break
                coordinates.extend(
                    (values[index], values[index + 1])
                    for index in range(0, len(values), dimension)
                )
            if not coordinates:
                root.remove(feature)
                continue
            bbox = (
                min(x for x, _ in coordinates),
                min(y for _, y in coordinates),
                max(x for x, _ in coordinates),
                max(y for _, y in coordinates),
            )
            if not _bbox_intersects(bbox, aoi) or not (
                buffered_aoi[0] <= bbox[0]
                and buffered_aoi[1] <= bbox[1]
                and bbox[2] <= buffered_aoi[2]
                and bbox[3] <= buffered_aoi[3]
            ):
                root.remove(feature)
        return (
            etree.tostring(root, encoding="UTF-8", xml_declaration=True)
            if any(root.iter("{*}pos"))
            else None
        )
    for stand in stands:
        coordinates: list[tuple[float, float]] = []
        valid_geometry = True
        for position in stand.iter("{*}posList", "{*}pos"):
            values = [float(value) for value in _NUMBER.findall(position.text or "")]
            dimension_value = position.get("srsDimension")
            if dimension_value is None:
                dimension = 3 if len(values) % 3 == 0 else 2
            else:
                try:
                    dimension = int(dimension_value)
                except ValueError:
                    valid_geometry = False
                    break
            if dimension < 2 or len(values) % dimension:
                valid_geometry = False
                break
            coordinates.extend(
                (values[index], values[index + 1])
                for index in range(0, len(values), dimension)
            )
        if not valid_geometry:
            parent = stand.getparent()
            if parent is not None:
                parent.remove(stand)
            continue
        if not coordinates:
            parent = stand.getparent()
            if parent is not None:
                parent.remove(stand)
            continue
        bbox = (
            min(x for x, _ in coordinates),
            min(y for _, y in coordinates),
            max(x for x, _ in coordinates),
            max(y for _, y in coordinates),
        )
        if not _bbox_intersects(bbox, aoi) or not (
            buffered_aoi[0] <= bbox[0]
            and buffered_aoi[1] <= bbox[1]
            and bbox[2] <= buffered_aoi[2]
            and bbox[3] <= buffered_aoi[3]
        ):
            parent = stand.getparent()
            if parent is not None:
                parent.remove(stand)
    if not any(root.iter("{*}stand")):
        return None
    return etree.tostring(root, encoding="UTF-8", xml_declaration=True)


def _filter_bag_member(
    data: bytes, aoi: tuple[float, float, float, float], filename: str
) -> bytes | None:
    if filename.lower().endswith(".zip"):
        output = BytesIO()
        with (
            ZipFile(BytesIO(data)) as source_zip,
            ZipFile(output, "w", ZIP_DEFLATED) as target_zip,
        ):
            for info in source_zip.infolist():
                member = _filter_bag_member(source_zip.read(info), aoi, info.filename)
                if member is not None:
                    target_zip.writestr(info, member)
        return output.getvalue() if output.tell() else None
    if filename.lower().endswith((".xml", ".gml")) and data.strip():
        return _filter_bag_xml(data, aoi)
    return data


def filter_bag_extract(
    source: Path, destination: Path, shortdate: str, geofilter: str = AOI_WKT
) -> Path:
    aoi = _aoi_bbox(geofilter)
    destination.mkdir(parents=True, exist_ok=True)
    for source_file in source.iterdir():
        layer = _BAG_LAYER_NAME.fullmatch(source_file.name)
        if layer and layer[1] != shortdate:
            continue
        target = destination / source_file.name
        if source_file.is_dir():
            raise ValueError(
                f"Expected BAG layer ZIPs, found directory {source_file}. "
                "Rematerialize extract_bag to create an intact snapshot."
            )
        if source_file.suffix.lower() != ".zip":
            shutil.copy2(source_file, target)
            continue
        if re.search(r"(?:NUM|OPR|RELATIE)", source_file.name.upper()):
            shutil.copy2(source_file, target)
            continue
        with (
            ZipFile(source_file) as source_zip,
            ZipFile(target, "w", ZIP_DEFLATED) as target_zip,
        ):
            for info in source_zip.infolist():
                data = _filter_bag_member(source_zip.read(info), aoi, info.filename)
                if data is not None:
                    target_zip.writestr(info, data)
    # A reused fixture directory may still contain layers from an earlier run.
    for target in destination.iterdir():
        layer = _BAG_LAYER_NAME.fullmatch(target.name)
        if layer and layer[1] != shortdate:
            if target.is_dir():
                shutil.rmtree(target)
            else:
                target.unlink()
    return destination


def _subset_native_gml_archive(
    source: Path, destination: Path, dataset: str, geofilter: str, gdal: GDALResource
) -> Path:
    """Select features fully contained in the AOI from the downloaded GML archive.

    PDOK's download geofilter selects whole map sheets, so the downloaded
    extract overshoots the AOI by kilometres. Re-publish only the features whose
    geometry is fully contained in the AOI, without clipping their geometry.
    """
    config = _NATIVE_VECTOR_DATASETS[dataset]
    feature_type = config["feature_type"]
    geometry_column = config["geometry_column"]
    xsd = config["xsd"]
    member = f"{dataset}_{feature_type}.gml"
    _aoi_bbox(geofilter)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as temp_dir:
        # The SQLite dialect needs random access, which /vsizip does not provide,
        # so extract the member GML to a regular file before querying it.
        extracted = Path(temp_dir) / f"source_{member}"
        with ZipFile(source) as archive:
            extracted.write_bytes(archive.read(member))
        output = Path(temp_dir) / member
        result = gdal.runner.run(
            "{exe} -f GML -nln {feature_type} -dialect SQLITE "
            '-sql "SELECT * FROM {feature_type} '
            "WHERE ST_Within({geometry_column}, ST_GeomFromText('{aoi}'))\" "
            "-oo XSD='{xsd}' -oo WRITE_GFS=NO "
            "'{output}' '{input_path}'",
            exe_name="ogr2ogr",
            kwargs={
                "feature_type": feature_type,
                "geometry_column": geometry_column,
                "aoi": geofilter,
                "xsd": xsd,
                "output": output,
                "input_path": extracted,
            },
        )
        if not result.success or not output.is_file():
            raise RuntimeError(f"Could not subset {source.name}: {result.stderr}")
        _restore_hyphenated_field_names(output)
        temp_zip = Path(temp_dir) / destination.name
        with ZipFile(temp_zip, "w", ZIP_DEFLATED) as archive:
            archive.write(output, member)
        temp_zip.replace(destination)
    return destination


def _copy_download(url: str, target_dir: Path) -> Path:
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / url.rsplit("/", 1)[-1]
    if download_file(url, target, chunk_size=1024 * 1024) is None:
        raise RuntimeError(f"Failed to download {url}")
    return target


def _write_json(path: Path, value: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def _codes_from_clipped_buurtkaart(path: Path) -> set[str]:
    codes: set[str] = set()
    with sqlite3.connect(path) as connection:
        tables = connection.execute(
            "SELECT table_name FROM gpkg_contents WHERE data_type = 'features'"
        ).fetchall()
        for (table,) in tables:
            columns = [
                row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')
            ]
            code_columns = [
                column
                for column in columns
                if any(
                    token in column.lower() for token in ("code", "codering", "regio")
                )
            ]
            if not code_columns:
                continue
            selected = ", ".join(f'"{column}"' for column in code_columns)
            for row in connection.execute(f'SELECT {selected} FROM "{table}"'):
                codes.update(str(value).strip() for value in row if value is not None)
    return codes


@asset(
    group_name="integration_data",
    ins={
        "extract_bag": AssetIn(key=AssetKey(["bag", "extract_bag"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_bag(
    config: IntegrationDataConfig,
    extract_bag,
    staging: Path,
) -> Path:
    source, _, shortdate = extract_bag
    return filter_bag_extract(
        Path(source), staging / "bag", shortdate, config.geofilter
    )


@asset(
    group_name="integration_data",
    ins={
        "extract_bgt": AssetIn(key=AssetKey(["bgt", "extract_bgt"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_bgt(
    config: IntegrationDataConfig,
    extract_bgt,
    staging: Path,
    gdal: GDALResource,
) -> Path:
    return _subset_native_gml_archive(
        Path(extract_bgt),
        staging / "bgt" / "bgt.zip",
        "bgt",
        config.geofilter,
        gdal,
    )


@asset(
    group_name="integration_data",
    ins={
        "extract_top10nl": AssetIn(key=AssetKey(["top10nl", "extract_top10nl"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_top10nl(
    config: IntegrationDataConfig,
    extract_top10nl,
    staging: Path,
    gdal: GDALResource,
) -> Path:
    return _subset_native_gml_archive(
        Path(extract_top10nl),
        staging / "top10nl" / "top10nl.zip",
        "top10nl",
        config.geofilter,
        gdal,
    )


@asset(
    group_name="integration_data",
    ins={
        "extract_cbs_key_figures": AssetIn(
            key=AssetKey(["cbs", "extract_cbs_key_figures"])
        ),
        "clipped_buurtkaart": AssetIn(key=AssetKey(["integration_cbs_buurtkaart"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_cbs_key_figures(
    config: IntegrationDataConfig,
    extract_cbs_key_figures,
    clipped_buurtkaart,
    staging: Path,
) -> Path:
    codes = _codes_from_clipped_buurtkaart(Path(clipped_buurtkaart))
    records = [
        record
        for record in extract_cbs_key_figures
        if any(
            str(record.get(key, "")).strip() in codes
            for key in (
                "WijkenEnBuurten",
                "Codering",
                "Code",
                "code",
                "BU_CODE",
                "RegioS",
            )
        )
    ]
    return _write_json(staging / "cbs" / "key_figures.json", records)


@asset(
    group_name="integration_data",
    ins={
        "extract_cbs_buurtkaart": AssetIn(
            key=AssetKey(["cbs", "extract_cbs_buurtkaart"])
        ),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_cbs_buurtkaart(
    config: IntegrationDataConfig,
    extract_cbs_buurtkaart,
    staging: Path,
    gdal: GDALResource,
) -> Path:
    _aoi_bbox(config.geofilter)
    target = staging / "cbs" / "buurtkaart.gpkg"
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        target.unlink()
    result = gdal.runner.run(
        "{exe} -f GPKG -clipsrc '{aoi}' '{output}' '{source}'",
        exe_name="ogr2ogr",
        kwargs={
            "aoi": config.geofilter,
            "output": target,
            "source": Path(extract_cbs_buurtkaart),
        },
    )
    if not result.success or not target.is_file():
        raise RuntimeError(f"Could not clip buurtkaart: {result.stderr}")
    return target


def _download_ahn_tiles(
    index: Mapping[str, Mapping[str, Any]],
    version: int,
    target: Path,
    geofilter: str,
    lastools: LASToolsResource,
    allowlist: Iterable[str] = (),
) -> Path:
    selected = overlapping_tile_ids(
        index, geofilter, allowlist if version == 6 else None
    )
    version_dir = target / f"AHN{version}"
    version_dir.mkdir(parents=True, exist_ok=True)
    minx, miny, maxx, maxy = _aoi_bbox(geofilter)
    for tile_id in selected:
        entry = index[tile_id]
        url = entry.get("url")
        if not url:
            continue
        with tempfile.TemporaryDirectory(dir=target) as temp_dir:
            source = _copy_download(url, Path(temp_dir))
            destination = version_dir / source.name
            result = lastools.runner.run(
                "{exe} -i '{source}' -keep_xy {minx} {miny} {maxx} {maxy} -o '{output}'",
                exe_name="las2las",
                kwargs={
                    "source": source,
                    "minx": minx,
                    "miny": miny,
                    "maxx": maxx,
                    "maxy": maxy,
                    "output": destination,
                },
            )
            if (
                not result.success
                or not destination.is_file()
                or destination.stat().st_size == 0
            ):
                raise RuntimeError(
                    f"las2las failed for AHN{version} tile {tile_id}: {result.stderr}"
                )
    return target


@asset(
    group_name="integration_data",
    ins={
        "tile_index_ahn3": AssetIn(key=AssetKey(["ahn", "tile_index_ahn3"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_ahn3(
    config: IntegrationDataConfig,
    tile_index_ahn3,
    staging: Path,
    lastools: LASToolsResource,
) -> Path:
    return _download_ahn_tiles(
        tile_index_ahn3,
        3,
        staging / "pointclouds",
        config.geofilter,
        lastools,
    )


@asset(
    group_name="integration_data",
    ins={
        "tile_index_ahn4": AssetIn(key=AssetKey(["ahn", "tile_index_ahn4"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_ahn4(
    config: IntegrationDataConfig,
    tile_index_ahn4,
    staging: Path,
    lastools: LASToolsResource,
) -> Path:
    return _download_ahn_tiles(
        tile_index_ahn4,
        4,
        staging / "pointclouds",
        config.geofilter,
        lastools,
    )


@asset(
    group_name="integration_data",
    ins={
        "tile_index_ahn5": AssetIn(key=AssetKey(["ahn", "tile_index_ahn5"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_ahn5(
    config: IntegrationDataConfig,
    tile_index_ahn5,
    staging: Path,
    lastools: LASToolsResource,
) -> Path:
    return _download_ahn_tiles(
        tile_index_ahn5,
        5,
        staging / "pointclouds",
        config.geofilter,
        lastools,
    )


@asset(
    group_name="integration_data",
    ins={
        "tile_index_ahn6": AssetIn(key=AssetKey(["ahn", "tile_index_ahn6"])),
        "staging": AssetIn(key=AssetKey(["integration_data_staging"])),
    },
    automation_condition=AutomationCondition.eager(),
)
def integration_ahn6(
    config: IntegrationDataConfig,
    tile_index_ahn6,
    staging: Path,
    lastools: LASToolsResource,
) -> Path:
    return _download_ahn_tiles(
        tile_index_ahn6,
        6,
        staging / "pointclouds",
        config.geofilter,
        lastools,
        config.ahn6_allowlist,
    )


def _command_has_gdal_error(result: Any) -> bool:
    return result.returncode != 0 or bool(
        re.search(r"(?im)^\s*(?:error|fatal|critical)\b", result.stdout + result.stderr)
    )


def _ogrinfo_extents(
    gdal_runner: Any, path: Path, require_extent: bool = True
) -> list[tuple[float, float, float, float]]:
    result = gdal_runner.run(
        "{exe} -so -al '{local_path}'", exe_name="ogrinfo", local_path=path
    )
    if _command_has_gdal_error(result):
        raise RuntimeError(
            f"ogrinfo failed for {path}: {result.stderr or result.stdout}"
        )
    extents: list[tuple[float, float, float, float]] = []
    for min_x, min_y, max_x, max_y in _EXTENT.findall(result.stdout):
        extents.append((float(min_x), float(min_y), float(max_x), float(max_y)))
    if not extents and require_extent:
        raise RuntimeError(f"ogrinfo returned no extent for {path}")
    return extents


def _ogrinfo_xml(
    gdal_runner: Any, data: bytes, suffix: str, require_extent: bool = True
) -> list[tuple[float, float, float, float]]:
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / Path(suffix).name
        path.write_bytes(data)
        return _ogrinfo_extents(gdal_runner, path, require_extent)


def _native_archive_extents(
    gdal_runner: Any, archive: Path
) -> list[tuple[float, float, float, float]]:
    """Compute the extent of a native BGT/TOP10NL archive.

    Mirrors ``extract_bgt``/``extract_top10nl``: ``ogrinfo`` cannot open a ``.zip``
    directly, so the GML is opened through ``/vsizip/`` with the dataset XSD.
    """
    dataset = archive.stem
    config = _NATIVE_VECTOR_DATASETS[dataset]
    feature_type = config["feature_type"]
    xsd = config["xsd"]
    member = f"{dataset}_{feature_type}.gml"
    result = gdal_runner.run(
        '{exe} -so -al -oo XSD="{xsd}" -oo WRITE_GFS=NO '
        "/vsizip/{local_path}/{member} {feature_type}",
        exe_name="ogrinfo",
        kwargs={"xsd": xsd, "member": member, "feature_type": feature_type},
        local_path=archive,
    )
    if _command_has_gdal_error(result):
        raise RuntimeError(
            f"ogrinfo failed for {archive}: {result.stderr or result.stdout}"
        )
    extents: list[tuple[float, float, float, float]] = []
    for min_x, min_y, max_x, max_y in _EXTENT.findall(result.stdout):
        extents.append((float(min_x), float(min_y), float(max_x), float(max_y)))
    if not extents:
        raise RuntimeError(f"ogrinfo returned no extent for {archive}")
    return extents


def _nested_bag_xml(data: bytes, prefix: str = "") -> Iterable[tuple[str, bytes]]:
    with ZipFile(BytesIO(data)) as archive:
        for info in archive.infolist():
            member = archive.read(info)
            name = f"{prefix}!{info.filename}" if prefix else info.filename
            if info.filename.lower().endswith(".zip"):
                yield from _nested_bag_xml(member, name)
            elif info.filename.lower().endswith((".xml", ".gml")) and member.strip():
                yield name, member


def _is_spatial_bag_xml(data: bytes) -> bool:
    return bool(_STAND_TAG.search(data) or _POS_TAG.search(data))


def _buffered_extent(
    aoi: tuple[float, float, float, float],
) -> tuple[float, float, float, float]:
    return (
        aoi[0] - BUFFER_METRES,
        aoi[1] - BUFFER_METRES,
        aoi[2] + BUFFER_METRES,
        aoi[3] + BUFFER_METRES,
    )


def _validate_extent(
    extent: tuple[float, float, float, float],
    allowed: tuple[float, float, float, float],
    label: str,
) -> None:
    if not (
        allowed[0] <= extent[0]
        and allowed[1] <= extent[1]
        and extent[2] <= allowed[2]
        and extent[3] <= allowed[3]
    ):
        raise ValueError(
            f"Extent for {label} is outside the AOI plus {BUFFER_METRES:g} m: {extent}"
        )


def _validate_outputs(
    root: Path,
    bag: Path,
    bgt: Path,
    top10nl: Path,
    cbs: Path,
    ahn_roots: Iterable[Path],
    aoi: tuple[float, float, float, float],
    gdal: GDALResource,
    lastools: LASToolsResource,
) -> dict[str, Any]:
    allowed = _buffered_extent(aoi)
    gdal_runner = gdal.runner
    vector_extents: dict[str, list[list[float]]] = {}
    for archive in sorted(bag.rglob("*.zip")):
        for name, data in _nested_bag_xml(
            archive.read_bytes(), str(archive.relative_to(root))
        ):
            if not _is_spatial_bag_xml(data):
                continue
            extents = [
                _validate_and_return(extent, allowed, f"{archive.name}!{name}")
                for extent in _ogrinfo_xml(
                    gdal_runner, data, name, require_extent=False
                )
            ]
            vector_extents[f"{archive.name}!{name}"] = [
                list(extent) for extent in extents
            ]
    for path in sorted(bag.rglob("*")):
        if (
            path.is_file()
            and path.suffix.lower() in {".xml", ".gml"}
            and path.stat().st_size
        ):
            data = path.read_bytes()
            if not _is_spatial_bag_xml(data):
                continue
            extents = [
                _validate_and_return(extent, allowed, str(path.relative_to(root)))
                for extent in _ogrinfo_extents(gdal_runner, path)
            ]
            vector_extents[str(path.relative_to(root))] = [
                list(extent) for extent in extents
            ]

    for archive in (bgt, top10nl):
        extents = _native_archive_extents(gdal_runner, archive)
        validate_dataset_extents(extents, aoi, str(archive))
        vector_extents[str(archive.relative_to(root))] = [
            list(extent) for extent in extents
        ]

    extents = [
        _validate_and_return(extent, allowed, str(cbs))
        for extent in _ogrinfo_extents(gdal_runner, cbs)
    ]
    vector_extents[str(cbs.relative_to(root))] = [list(extent) for extent in extents]

    pointcloud_extents: dict[str, list[float]] = {}
    lastools_runner = lastools.runner
    # AHN assets share a pointcloud root; overlapping roots and aliases may also
    # refer to the same file. Keep the original path for manifest labels.
    pointcloud_files: dict[Path, Path] = {}
    for pointcloud_root in dict.fromkeys(ahn_roots):
        for path in sorted(pointcloud_root.rglob("*")):
            if path.suffix.lower() in {".las", ".laz"} and path.is_file():
                pointcloud_files.setdefault(path.resolve(), path)
    for path in sorted(pointcloud_files.values()):
        result = lastools_runner.run(
            "{exe} -i '{local_path}'", exe_name="lasinfo", local_path=path
        )
        if result.returncode != 0 or bool(
            re.search(
                r"(?im)^\s*(?:error|fatal|critical)\b",
                result.stdout + result.stderr,
            )
        ):
            raise RuntimeError(
                f"lasinfo failed for {path}: {result.stderr or result.stdout}"
            )
        las_output = result.stdout + result.stderr
        bounds = {
            kind: (float(x), float(y)) for kind, x, y in _LAS_BOUND.findall(las_output)
        }
        if set(bounds) != {"min", "max"}:
            raise RuntimeError(f"lasinfo returned no complete XY bounds for {path}")
        extent = (
            bounds["min"][0],
            bounds["min"][1],
            bounds["max"][0],
            bounds["max"][1],
        )
        _validate_extent(extent, allowed, str(path.relative_to(root)))
        pointcloud_extents[str(path.relative_to(root))] = list(extent)
    return {
        "buffer_metres": BUFFER_METRES,
        "extents": {"vectors": vector_extents, "pointclouds": pointcloud_extents},
    }


def _validate_and_return(
    extent: tuple[float, float, float, float],
    allowed: tuple[float, float, float, float],
    label: str,
) -> tuple[float, float, float, float]:
    _validate_extent(extent, allowed, label)
    return extent


@asset(
    group_name="integration_data",
    automation_condition=AutomationCondition.eager(),
    ins={
        "extract_bag": AssetIn(key=AssetKey(["bag", "extract_bag"])),
        "extract_bgt": AssetIn(key=AssetKey(["bgt", "extract_bgt"])),
        "extract_top10nl": AssetIn(key=AssetKey(["top10nl", "extract_top10nl"])),
        "extract_cbs_key_figures": AssetIn(
            key=AssetKey(["cbs", "extract_cbs_key_figures"])
        ),
        "extract_cbs_buurtkaart": AssetIn(
            key=AssetKey(["cbs", "extract_cbs_buurtkaart"])
        ),
        "tile_index_ahn3": AssetIn(key=AssetKey(["ahn", "tile_index_ahn3"])),
        "tile_index_ahn4": AssetIn(key=AssetKey(["ahn", "tile_index_ahn4"])),
        "tile_index_ahn5": AssetIn(key=AssetKey(["ahn", "tile_index_ahn5"])),
        "tile_index_ahn6": AssetIn(key=AssetKey(["ahn", "tile_index_ahn6"])),
    },
)
def integration_manifest(
    integration_data_store: FileStoreResource,
    integration_bag,
    integration_bgt,
    integration_top10nl,
    integration_cbs_key_figures,
    integration_cbs_buurtkaart,
    integration_ahn3,
    integration_ahn4,
    integration_ahn5,
    integration_ahn6,
    integration_streetlidar,
    integration_terrain,
    extract_bag,
    extract_bgt,
    extract_top10nl,
    extract_cbs_key_figures,
    extract_cbs_buurtkaart,
    tile_index_ahn3,
    tile_index_ahn4,
    tile_index_ahn5,
    tile_index_ahn6,
    gdal: GDALResource,
    lastools: LASToolsResource,
) -> Path:
    staging = _integration_staging_dir(integration_data_store)
    aoi = _aoi_bbox(AOI_WKT)
    validation = _validate_outputs(
        staging,
        Path(integration_bag),
        Path(integration_bgt),
        Path(integration_top10nl),
        Path(integration_cbs_buurtkaart),
        (
            Path(integration_ahn3),
            Path(integration_ahn4),
            Path(integration_ahn5),
            Path(integration_ahn6),
            Path(integration_streetlidar).parent,
        ),
        aoi,
        gdal,
        lastools,
    )
    files: dict[str, dict[str, Any]] = {}
    for path in sorted(
        path
        for path in staging.rglob("*")
        if path.is_file() and path.name not in {"manifest.json", ".terrain.lock"}
    ):
        digest = sha256_file(path)
        files[str(path.relative_to(staging))] = {
            "size": path.stat().st_size,
            "sha256": digest,
        }

    def rel(path: Path | str) -> str:
        return str(Path(path).resolve().relative_to(staging.resolve()))

    bag_value = extract_bag if isinstance(extract_bag, tuple) else (extract_bag, {}, "")
    sources = {
        "streetlidar": {"path": rel(integration_streetlidar)},
        "terrain": {"path": rel(integration_terrain)},
        "bag": {
            "path": rel(integration_bag),
            "metadata": bag_value[1],
            "shortdate": bag_value[2],
        },
        "bgt": {"path": rel(integration_bgt)},
        "top10nl": {"path": rel(integration_top10nl)},
        "cbs_key_figures": {"path": rel(integration_cbs_key_figures)},
        "cbs_buurtkaart": {"path": rel(integration_cbs_buurtkaart)},
    }
    partitions: dict[str, Any] = {}
    for version, index in (
        (3, tile_index_ahn3),
        (4, tile_index_ahn4),
        (5, tile_index_ahn5),
    ):
        version_dir = staging / "pointclouds" / f"AHN{version}"
        partitions[str(version)] = {
            tile_id: {
                "path": rel(version_dir / Path(entry["url"]).name),
                "url": entry["url"],
                "size": (version_dir / Path(entry["url"]).name).stat().st_size,
                "sha256": sha256_file(version_dir / Path(entry["url"]).name),
            }
            for tile_id, entry in index.items()
            if entry.get("url") and (version_dir / Path(entry["url"]).name).is_file()
        }
    partitions["6"] = {}
    for tile_id, entry in tile_index_ahn6.items():
        if not entry.get("url"):
            continue
        path = staging / "pointclouds" / "AHN6" / Path(entry["url"]).name
        if path.is_file():
            x, y = (int(value) for value in tile_id.split("_"))
            batch = f"{x // 10000 * 10000:06d}_{y // 10000 * 10000:06d}"
            partitions["6"].setdefault(batch, {})[tile_id] = {
                "path": rel(path),
                "url": entry["url"],
                "size": path.stat().st_size,
                "sha256": sha256_file(path),
            }
    manifest = {
        "fixture_version": FIXTURE_VERSION,
        "date": datetime.now(tz=UTC).date().isoformat(),
        "aoi": {
            "wkt": AOI_WKT,
            "minx": aoi[0],
            "miny": aoi[1],
            "maxx": aoi[2],
            "maxy": aoi[3],
        },
        "clipping": {"vectors": VECTOR_PROCESSING, "pointclouds": "las2las_keep_xy"},
        "validation": validation,
        "sources": sources,
        "ahn": {
            # Checksums are embedded in the per-version tile indexes.
            "indexes": {
                "3": tile_index_ahn3,
                "4": tile_index_ahn4,
                "5": tile_index_ahn5,
                "6": tile_index_ahn6,
            },
            "checksums": {
                "3": tile_index_ahn3,
                "4": tile_index_ahn4,
                "5": tile_index_ahn5,
                "6": tile_index_ahn6,
            },
            "partitions": partitions,
        },
        "files": files,
    }
    terrain_snapshot(staging, manifest)
    _write_json(staging / "manifest.json", manifest)
    root = _publish_integration_snapshot(integration_data_store, staging)
    return root / "manifest.json"
