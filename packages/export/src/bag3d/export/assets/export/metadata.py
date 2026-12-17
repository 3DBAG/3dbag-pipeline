import csv
import json
import re
from collections.abc import Collection, Iterable
from contextlib import nullcontext
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from bag3d.common.resources.cjindex import (
    CityIndexResource,
    iter_package_refs,
    open_ready_index,
    read_package_feature_json,
)
from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.files import FileStoreResource, TilesDirResource
from bag3d.common.resources.version import (
    read_release_identity,
    write_atomic,
    write_json_atomic,
)
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.lineage import (
    FLOORS,
    POINT_CLOUD_SOURCES,
    RECONSTRUCTION,
    RECONSTRUCTION_INPUT,
    MaterializationRef,
    TOOLS,
    artifact_metadata,
    executing,
    file_selection,
    handoff_error,
    references_metadata,
    select_input,
    sha256_file,
    verify_table,
    walk_references,
)
from bag3d.common.utils.files import check_export_results
from bag3d.common.utils.manifest import get_tool_metadata
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    MetadataValue,
    Output,
    asset,
    get_dagster_logger,
)
from psycopg.sql import SQL

from bag3d.export.lineage import (
    CITYJSON,
    FEATURES,
    GPKG,
    IFC,
    OBJ,
    PUBLISHED_ASSETS,
    QUADTREE,
    export_artifact_files,
    export_inputs,
    export_key,
    quadtree_export_dir,
    release_floors,
)

logger = get_dagster_logger("export.metadata")

EXPORT_INDEX_FORMAT_FIELDS = ("has_cityjson", "has_gpkg", "has_ifc", "has_obj")
EXPORT_INDEX_FIELDS = ["tile_id", *EXPORT_INDEX_FORMAT_FIELDS, "wkt"]


def read_export_edition(metadata_path: Path) -> str:
    """Read the release edition from the generated metadata file."""
    try:
        with metadata_path.open("r", encoding="utf-8") as stream:
            edition = json.load(stream)["identificationInfo"]["citation"]["edition"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError(
            f"Could not read identificationInfo.citation.edition from {metadata_path}. "
            "Check the file or materialize export/metadata again."
        ) from exc
    if not isinstance(edition, str) or not edition.strip():
        raise ValueError(
            f"Expected a non-empty release edition in {metadata_path}, got {edition!r}. "
            "Check export/metadata."
        )
    return edition


def read_indexed_tile_ids(index_path: Path) -> list[str]:
    with index_path.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if "tile_id" not in (reader.fieldnames or ()):
            raise ValueError(
                f"Export index {index_path} is missing the tile_id column. "
                "Materialize export/export_index again."
            )
        tile_ids = []
        for row in reader:
            tile_id = row["tile_id"]
            if not tile_id:
                raise ValueError(
                    f"Missing tile_id in export index {index_path} at line {reader.line_num}. "
                    "Check export/export_index."
                )
            tile_ids.append(tile_id)
    return tile_ids


_SOFTWARE_TOOLS = (
    "roofer",
    "tyler",
    "tyler-db",
    "cjconvert",
    "gdal",
    "pdal",
    "lastools",
)
_LIBRARIES = {
    "val3dity": ("https://github.com/tudelft3d/val3dity", "3D geometry validation"),
    "3d-tiles-validator": (
        "https://github.com/CesiumGS/3d-tiles-validator",
        "3D Tiles validation",
    ),
    "IfcOpenShell": (
        "https://github.com/IfcOpenShell/IfcOpenShell",
        "IFC file writing",
    ),
    "cjio": ("https://github.com/cityjson/cjio", "CityJSON parsing"),
    "building-surfaces": (
        "https://github.com/3DGI/3dbag-surfaces",
        "Party walls calculation",
    ),
    "scikit-learn": (
        "https://github.com/scikit-learn/scikit-learn",
        "Floor estimation",
    ),
    "joblib": (
        "https://github.com/joblib/joblib",
        "Loading the floor estimation model",
    ),
}


def _build_software_list(measurements: dict[str, set[str]]) -> list[dict]:
    software = []
    for name in (*_SOFTWARE_TOOLS, *_LIBRARIES):
        if name in _LIBRARIES:
            repository, description = _LIBRARIES[name]
            display_name = name
        else:
            tool = get_tool_metadata(name)
            display_name = tool.get("display_name", name)
            repository, description = tool["repository"], tool["description"]
        versions = sorted(measurements.get(name, set()))
        software.extend(
            {
                "name": display_name,
                "version": version,
                "repository": repository,
                "description": description,
            }
            for version in versions or [None]
        )
    return software


def get_info_per_cityobject(
    cityjson: dict, cityobject_info: dict, attribute_names: Iterable
) -> dict[str, dict]:
    """Given a CityJSON object as a dict, it returns information about
    the available LoD level per city object and the requested attributes.
    The output is a dictionary
    with the cityobject ids as keys. The value is a dictionary with
    the available lod-levels, and attributes as follows:
    {'NL.IMBAG.Pand.0614100000003764':{'1.2': 0, '1.3': 0, '2.2': 0, 'has_geometry': False, '...': ...}}
    """
    all_objects = {}
    info = {**cityobject_info, "reconstruction_status": "reconstructed"}
    for coid, co in cityjson["CityObjects"].items():
        geometry = co.get("geometry")
        if geometry and len(geometry) > 0:
            info["has_geometry"] = True
            for g in geometry:
                info[g["lod"]] = 1
        co_attributes = co.get("attributes")
        if co_attributes:
            for aname in attribute_names:
                info[aname] = co_attributes.get(aname)
        all_objects[coid] = info
    return all_objects


def features_to_csv(
    output_csv: Path,
    features: dict[str, dict[str, int]],
    cityobject_info: dict,
    lods: list,
) -> None:
    """Creates a csv with the city object id and the city object information"""
    fieldnames = ["id", "identificatie", "lod_0", "lod_12", "lod_13", "lod_22"]
    fieldnames += [k for k in cityobject_info if k not in lods]
    with open(output_csv, "w", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        for feature, coinfo in features.items():
            row = {
                "id": feature,
                "identificatie": feature[:30],
                "lod_0": coinfo["0"],
                "lod_12": coinfo["1.2"],
                "lod_13": coinfo["1.3"],
                "lod_22": coinfo["2.2"],
            }
            row.update({k: v for k, v in coinfo.items() if k not in lods})
            writer.writerow(row)


_PAGE_SIZE = 1000


@asset(
    deps={FLOORS},
)
def feature_evaluation(
    context: AssetExecutionContext,
    release_identity: Path,
    file_store: FileStoreResource,
    computation_db: DatabaseResource,
    reconstruction_index: CityIndexResource,
) -> Output[Path]:
    """Compare the reconstruction output to the input, for each feature.
    Check if all LoD-s are generated for the feature and include some attributes from
    the CityObjects"""
    identity = read_release_identity(release_identity)
    output_dir = identity.export_dir(file_store)
    output_dir.mkdir(parents=True, exist_ok=True)
    root = Path(reconstruction_index.dataset_dir).absolute()
    refs = []
    floors = input_ref = None
    table = PostgresTableIdentifier("reconstruction_input", "reconstruction_input")
    if executing(context):
        floors = release_floors(context, identity, file_store)
        upstream = walk_references(context, [floors])
        refs = [
            ref for ref, _ in upstream if ref.asset_key == list(RECONSTRUCTION.path)
        ]
        input_refs = [
            ref
            for ref, _ in upstream
            if ref.asset_key == list(RECONSTRUCTION_INPUT.path)
        ]
        partitions = {ref.partition for ref in refs}
        if not refs or len(partitions) != len(refs) or len(input_refs) != 1:
            raise handoff_error(
                context,
                "Expected one reconstruction input and one event per consumed partition",
            )
        input_ref = input_refs[0]
        verify_table(context, input_ref, computation_db, table)

    selection = file_selection(context, root, refs) if refs else nullcontext(root)
    with selection as selected:
        index = (
            CityIndexResource(dataset_dir=str(selected))
            if refs
            else reconstruction_index
        )
        output = _evaluate_features(output_dir, index, computation_db)
    if floors is not None and input_ref is not None:
        verify_table(context, input_ref, computation_db, table)
        refs = [floors, *refs, input_ref]
    return Output(
        output.value,
        metadata={
            **output.metadata,
            **references_metadata(refs),
            "release key": identity.release_key,
        },
    )


def _evaluate_features(
    output_dir: Path,
    reconstruction_index: CityIndexResource,
    computation_db: DatabaseResource,
) -> Output[Path]:
    output_csv = output_dir / "reconstructed_features.csv"
    conn = computation_db.connection
    lods = ("0", "1.2", "1.3", "2.2")
    attributes_to_include = (
        "b3_pw_selectie_reden",
        "b3_pw_bron",
        "b3_puntdichtheid_ahn3",
        "b3_puntdichtheid_ahn4",
        "b3_puntdichtheid_ahn5",
        "b3_puntdichtheid_ahn6",
        "b3_mutatie_ahn3_ahn4",
        "b3_mutatie_ahn4_ahn5",
        "b3_mutatie_ahn5_ahn6",
        "b3_nodata_fractie_ahn3",
        "b3_nodata_fractie_ahn4",
        "b3_nodata_fractie_ahn5",
        "b3_nodata_fractie_ahn6",
        "b3_nodata_radius_ahn3",
        "b3_nodata_radius_ahn4",
        "b3_nodata_radius_ahn5",
        "b3_nodata_radius_ahn6",
    )
    cityobject_info: dict[str, Any] = {lod: 0 for lod in lods}
    cityobject_info["has_geometry"] = False
    cityobject_info["reconstruction_status"] = "not_reconstructed"
    cityobject_info.update({a: None for a in attributes_to_include})

    reconstructed_buildings = set()
    point_clouds = set()
    cityobjects = {}

    logger.info(
        "Evaluating reconstruction features from %s against reconstruction_input.reconstruction_input",
        reconstruction_index.dataset_dir,
    )
    idx = open_ready_index(reconstruction_index)
    try:
        for refs in iter_package_refs(idx, _PAGE_SIZE):
            for ref in refs:
                reconstructed_buildings.add(ref.model_id)
                try:
                    cityjson = read_package_feature_json(idx, ref)
                    codata = get_info_per_cityobject(
                        cityjson, cityobject_info, attributes_to_include
                    )
                except Exception as exc:
                    raise RuntimeError(
                        f"Could not evaluate CityJSON model {ref.model_id} from "
                        f"the reconstruction index at {reconstruction_index.dataset_dir}."
                    ) from exc
                attributes = (
                    cityjson["CityObjects"].get(ref.model_id, {}).get("attributes")
                    or {}
                )
                source = attributes.get("b3_pw_bron")
                if isinstance(source, str):
                    point_clouds.add(source.strip().upper())
                for generation in range(3, 7):
                    density = attributes.get(f"b3_puntdichtheid_ahn{generation}")
                    if isinstance(density, (int, float)) and density > 0:
                        point_clouds.add(f"AHN{generation}")
                cityobjects.update(codata)
    finally:
        idx.close()

    res = conn.get_query(
        SQL("""
        SELECT identificatie
        FROM reconstruction_input.reconstruction_input;
        """)
    )
    input_buildings = {row[0] for row in res}
    not_reconstructed = input_buildings.difference(reconstructed_buildings)

    for feature in not_reconstructed:
        cityobjects[feature] = cityobject_info

    features_to_csv(output_csv, cityobjects, cityobject_info, list(lods))

    return Output(
        output_csv,
        metadata={
            "artifact path": MetadataValue.path(output_csv),
            "input buildings": len(input_buildings),
            "reconstructed buildings": len(reconstructed_buildings),
            "unreconstructed buildings": len(not_reconstructed),
            "CSV rows": len(cityobjects),
            POINT_CLOUD_SOURCES: MetadataValue.json(sorted(point_clouds)),
            **artifact_metadata(output_csv),
        },
    )


@asset(
    ins={"merged_quadtree": AssetIn(key=AssetKey(("export", "merged_quadtree")))},
    # Check format availability after all distribution conversions finish.
    deps={
        AssetKey(("export", "reconstruction_output_cityjson")),
        AssetKey(("export", "reconstruction_output_gpkg")),
        AssetKey(("export", "reconstruction_output_obj")),
        AssetKey(("export", "reconstruction_output_ifc")),
    },
)
def export_index(
    context: AssetExecutionContext,
    merged_quadtree: Path,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """Index of the distribution tiles.

    Every nonempty leaf of the merged CityJSON quadtree gets a row, whether or not
    its files exist; the `has_*` flags check the exported tile files. The index is
    written atomically to export_index.csv.
    """
    path_export_dir = quadtree_export_dir(merged_quadtree)
    path_export_index = path_export_dir.joinpath("export_index.csv")
    path_tiles_dir = path_export_dir / tiles_dir.name

    format_fields = EXPORT_INDEX_FORMAT_FIELDS
    indexed_tiles = 0
    missing_formats: dict[str, int] = {field: 0 for field in format_fields}
    with export_inputs(
        context, CITYJSON, GPKG, OBJ, IFC, **{QUADTREE: merged_quadtree}
    ) as refs:

        def write_index(stream) -> None:
            nonlocal indexed_tiles
            csvwriter = csv.DictWriter(
                stream, fieldnames=EXPORT_INDEX_FIELDS, extrasaction="ignore"
            )
            csvwriter.writeheader()
            for result in check_export_results(
                merged_quadtree, path_export_dir, tiles_dir_name=tiles_dir.name
            ):
                row = dict(result)
                csvwriter.writerow(row)
                indexed_tiles += 1
                for field in format_fields:
                    missing_formats[field] += not row[field]

        try:
            # Written atomically: a failed run leaves the previous index untouched.
            write_atomic(path_export_index, write_index)
        except (OSError, KeyError, ValueError) as exc:
            raise RuntimeError(
                f"Could not build {path_export_index} from quadtree {merged_quadtree} "
                f"and tile directory {path_tiles_dir}."
            ) from exc
    if not indexed_tiles:
        logger.warning(
            "No exported tiles from %s were indexed in %s. Check that Tyler "
            "wrote files for nonempty quadtree leaves under %s.",
            merged_quadtree,
            path_export_index,
            path_tiles_dir,
        )
    if (
        missing_formats["has_cityjson"]
        or missing_formats["has_gpkg"]
        or missing_formats["has_obj"]
    ):
        logger.warning(
            "Incomplete distribution exports in %s. Missing CityJSON on %d tiles, "
            "GeoPackage on %d, and complete OBJ outputs on %d. "
            "Use the has_* columns to identify the tile IDs and inspect the corresponding conversion logs.",
            path_export_index,
            missing_formats["has_cityjson"],
            missing_formats["has_gpkg"],
            missing_formats["has_obj"],
        )
    return Output(
        path_export_index,
        metadata={
            "artifact path": MetadataValue.path(path_export_index),
            "quadtree": MetadataValue.path(merged_quadtree),
            **artifact_metadata(path_export_index),
            **references_metadata(refs),
            "indexed tiles": indexed_tiles,
            "indexed tiles missing each format": MetadataValue.json(missing_formats),
        },
    )


_CC_BY = "https://creativecommons.org/licenses/by/4.0/"
_CC0 = "https://creativecommons.org/publicdomain/zero/1.0/"

_EXTRACT_SOURCES = {
    ("bag", "extract_bag"): {
        "name": "BAG 2.0 Extract",
        "description": "Basisregistratie Adressen en Gebouwen (BAG) 2.0 Extract. Gebruikt voor pandgeometrie, bouwjaar, gebruiksfuncties en woningtypering.",
        "author": "Het Kadaster",
        "website": "https://www.kadaster.nl/zakelijk/producten/adressen-en-gebouwen/bag-2.0-extract",
        "dateType": "creation",
        "licence": "https://creativecommons.org/publicdomain/mark/1.0/deed.nl",
    },
    ("bgt", "extract_bgt"): {
        "name": "BGT",
        "description": "Basisregistratie Grootschalige Topografie, pandlaag. Gebruikt om BAG-pandgeometrieën te controleren en overbouwingen te bepalen.",
        "author": "Kadaster en BGT-bronhouders",
        "website": "https://www.pdok.nl/downloadviewer/-/article/basisregistratie-grootschalige-topografie-bgt-",
        "dateType": "creation",
        "licence": _CC0,
    },
    ("top10nl", "extract_top10nl"): {
        "name": "TOP10NL",
        "description": "Gebouwenlaag uit de Basisregistratie Topografie (BRT). Gebruikt om kassen en warenhuizen te herkennen.",
        "author": "Het Kadaster",
        "website": "https://www.kadaster.nl/zakelijk/producten/geo-informatie/topnl",
        "dateType": "access",
        "licence": _CC_BY,
    },
    ("cbs", "extract_cbs_key_figures"): {
        "name": "CBS Kerncijfers wijken en buurten",
        "description": "Buurtstatistieken, waaronder bevolkingsdichtheid, woningvoorraad en nabijheid van voorzieningen, gebruikt voor de schatting van het aantal bouwlagen.",
        "author": "Centraal Bureau voor de Statistiek (CBS)",
        "website": "https://opendata.cbs.nl",
        "dateType": "creation",
        "licence": _CC_BY,
    },
    ("cbs", "extract_cbs_buurtkaart"): {
        "name": "CBS Wijk- en buurtkaart",
        "description": "Buurtgrenzen waarmee CBS-buurtstatistieken aan panden worden gekoppeld voor de schatting van het aantal bouwlagen.",
        "author": "CBS en Kadaster",
        "website": "https://www.cbs.nl/nl-nl/dossier/nederland-regionaal/geografische-data/wijk-en-buurtkaart",
        "dateType": "creation",
        "licence": "https://www.cbs.nl/nl-nl/dossier/nederland-regionaal/geografische-data/wijk-en-buurtkaart",
    },
}
_EXTRACT_DATE_FIELDS = {
    ("bag", "extract_bag"): "Timeliness",
    ("bgt", "extract_bgt"): "Timeliness [pand]",
    ("top10nl", "extract_top10nl"): "Timeliness [gebouw]",
    ("cbs", "extract_cbs_key_figures"): "Year",
    ("cbs", "extract_cbs_buurtkaart"): "Year",
}
# Published acquisition seasons in the AHN acquisition maps and dated flight lines.
_AHN_ACQUISITION = {
    "AHN3": (["2014", "2019"], "https://www.ahn.nl/ontwikkeling-van-ahn"),
    "AHN4": (["2020", "2022"], "https://www.ahn.nl/ahn-4"),
    "AHN5": (
        ["2023", "2024"],
        "https://services.arcgis.com/nSZVuSZjHpEZZbRo/ArcGIS/rest/services/Inwinning_AHN/FeatureServer/3",
    ),
    "AHN6": (["2025", "2026"], "https://www.ahn.nl/dataroom"),
}
_UNDERPASS_SOURCES = {
    "AHN 5 m DTM": {
        "name": "AHN 5 m DTM",
        "description": "Maaiveldmodel uit de AHN5- en AHN6-collecties. Gebruikt voor de maaiveldhoogte bij het bepalen van doorgangshoogten.",
        "author": "Het Waterschapshuis",
        "website": "https://www.ahn.nl/dataroom",
        "dateType": "creation",
        "date": None,
        "licence": _CC_BY,
    },
    "Street LiDAR": {
        "name": "Street LiDAR",
        "description": "Niet-openbare puntenwolken op straatniveau, door de gemeente Amsterdam beschikbaar gesteld aan het 3DBAG-innovatieplatform. Gebruikt om plafondhoogten van overbouwingen te schatten.",
        "author": "Gemeente Amsterdam",
        "website": None,
        "dateType": "creation",
        "date": None,
        "licence": None,
    },
}


# The job names describe production stages. Each key identifies the output
# that demonstrates the stage contributed to this release.
_PROCESS_STEPS = (
    (
        "preprocessing",
        tuple(RECONSTRUCTION_INPUT.path),
        "Bereidt de brongegevens voor en combineert pandgeometrieën en kenmerken uit BAG, BGT en TOP10NL tot invoer voor de reconstructie.",
    ),
    (
        "underpasses",
        ("underpasses", "heights"),
        "Detecteert overbouwingen en schat waar mogelijk de plafondhoogte met straatlidar en het AHN-maaiveldmodel.",
    ),
    (
        "reconstruct",
        tuple(RECONSTRUCTION.path),
        "Reconstrueert 3D-gebouwmodellen per tegel op meerdere detailniveaus uit pandgeometrieën en AHN-puntenwolken.",
    ),
    (
        "party_walls",
        ("party_walls", "building_surfaces"),
        "Bepaalt scheidingsmuren tussen aangrenzende gebouwen en berekent de oppervlakten van de gebouwonderdelen.",
    ),
    (
        "floors_estimation",
        tuple(FLOORS.path),
        "Schat het aantal bouwlagen met gebouwkenmerken en CBS-buurtgegevens en voegt die schatting toe aan de modellen.",
    ),
    (
        "export",
        ("export", "compressed_tiles_validation"),
        "Maakt de distributietegels, 3D Tiles en het landelijke GeoPackage en controleert de tegelarchieven en hun inhoud.",
    ),
)

_MaterializationsByAsset = dict[
    tuple[str, ...], list[tuple[MaterializationRef, dict[str, Any], dict[str, Any]]]
]


def _build_process_steps(by_asset: _MaterializationsByAsset) -> list[dict]:
    steps = []
    for job, asset_key, description in _PROCESS_STEPS:
        outputs = by_asset.get(asset_key)
        if not outputs:
            continue
        records = [record for _, _, record in outputs]
        step = {
            "name": job,
            "description": description,
            "dateTime": max(record["dateTime"] for record in records),
        }
        if job == "export":
            step["tileCount"] = outputs[0][1].get("tiles checked")
        else:
            counts = [record["featureCount"] for record in records]
            step["featureCount"] = (
                sum(counts) if all(type(count) is int for count in counts) else None
            )
        if job == "reconstruct":
            step["partitionCount"] = len({ref.partition for ref, _, _ in outputs})
        steps.append(step)
    return steps


def _build_sources(
    by_asset: _MaterializationsByAsset,
    point_clouds: Collection[str],
    underpass_sources: Collection[str],
) -> list[dict]:
    sources = []
    for key, fields in _EXTRACT_SOURCES.items():
        for _, values, step in by_asset.get(key, []):
            source_date = values.get(_EXTRACT_DATE_FIELDS[key])
            version = step.get("dataVersion")
            if (
                source_date is None
                and isinstance(version, str)
                and re.fullmatch(r"\d{4}(?:-\d{2}-\d{2})?", version)
            ):
                source_date = version
            source = {**fields, "date": source_date}
            if key == ("cbs", "extract_cbs_key_figures") and values.get("Table ID"):
                source["website"] = (
                    f"https://dataportal.cbs.nl/detail/CBS/{values['Table ID']}"
                )
            if {"source": source} not in sources:
                sources.append({"source": source})

    sources.extend(
        {
            "source": {
                "name": name,
                "description": f"Actueel Hoogtebestand Nederland ({name}), puntenwolk (LAZ). Gebruikt voor de reconstructie of vergelijking van gebouwhoogten.",
                "author": "Het Waterschapshuis",
                "website": website,
                "dateType": "creation",
                "date": period,
                "licence": _CC0 if name in {"AHN3", "AHN4"} else _CC_BY,
            }
        }
        for name, (period, website) in _AHN_ACQUISITION.items()
        if name in point_clouds
    )
    sources.extend(
        {"source": source}
        for name, source in _UNDERPASS_SOURCES.items()
        if name in underpass_sources
    )
    return sources


@asset(deps=[export_key(name) for name in PUBLISHED_ASSETS])
def metadata(
    context: AssetExecutionContext,
    release_identity: Path,
    file_store: FileStoreResource,
) -> Output[Path]:
    """Write the Dutch ISO-profile publication metadata after export validation."""
    identity = read_release_identity(release_identity)
    output_dir = identity.export_dir(file_store)
    refs = [select_input(context, export_key(name)) for name in PUBLISHED_ASSETS]
    for ref in refs:
        for path in export_artifact_files(context, ref):
            if not path.is_relative_to(output_dir):
                raise handoff_error(context, f"Artifact {path} is outside {output_dir}")

    lineage = walk_references(context, refs)
    by_asset: _MaterializationsByAsset = {}
    materializations = []
    measurements: dict[str, set[str]] = {}
    for ref, event in lineage:
        materialization = event.asset_materialization
        assert materialization is not None
        values: dict[str, Any] = {
            key: value.value for key, value in materialization.metadata.items()
        }
        count = next(
            (
                values[key]
                for key in (
                    "Rows",
                    "Feature Count [gebouw]",
                    "Feature Count [pand]",
                    "Records",
                    "buildings",
                    "Nr. features",
                    "CSV rows",
                    "indexed tiles",
                    "tiles checked",
                    "tiles processed",
                    "expected tiles",
                    "GeoPackage files written",
                    "IFC files written",
                    "OBJ files written",
                )
                if key in values
            ),
            None,
        )
        tools = values.get(TOOLS, {})
        for name, tool_version in tools.items():
            if tool_version and tool_version != "unknown":
                measurements.setdefault(name, set()).add(tool_version)
        if values.get("release key", identity.release_key) != identity.release_key:
            raise handoff_error(
                context, f"Event {ref.storage_id} belongs to another release"
            )
        tags = materialization.tags or {}
        record = {
            "assetKey": ref.asset_key,
            "runId": ref.run_id,
            "eventId": ref.storage_id,
            "partition": ref.partition,
            "featureCount": count,
            "dateTime": datetime.fromtimestamp(event.event_log_entry.timestamp, tz=UTC)
            .date()
            .isoformat(),
            "dataVersion": tags.get("dagster/data_version"),
        }
        if tools:
            record["softwareVersions"] = tools
        materializations.append(record)
        by_asset.setdefault(tuple(ref.asset_key), []).append((ref, values, record))

    for required in (
        ("bag", "extract_bag"),
        ("top10nl", "extract_top10nl"),
        tuple(RECONSTRUCTION_INPUT.path),
        tuple(RECONSTRUCTION.path),
        ("party_walls", "building_surfaces"),
        tuple(FLOORS.path),
    ):
        items = by_asset.get(required, [])
        if not items or (
            required not in {tuple(RECONSTRUCTION.path), ("bag", "extract_bag")}
            and len(items) != 1
        ):
            raise handoff_error(
                context, f"Expected unambiguous lineage for {'/'.join(required)}"
            )

    # A report or archive selected after an upstream retry must still refer to the
    # very same exports as the other selected outputs.
    for name in (*PUBLISHED_ASSETS, CITYJSON, GPKG, OBJ, IFC):
        items = by_asset.get(("export", name), [])
        if len(items) != 1:
            raise handoff_error(
                context, f"Expected exactly one contributing export/{name} event"
            )
    validation = by_asset[("export", "compressed_tiles_validation")][0][1]
    if validation.get("release") != identity.edition:
        raise handoff_error(
            context, "Validation edition differs from the release identity"
        )

    for consumer, required_sources in {
        ("input", "intermediary", "bag_bgt_join"): [("bgt", "extract_bgt")],
        ("floors_estimation", "external_features"): [
            ("cbs", "extract_cbs_key_figures"),
            ("cbs", "extract_cbs_buurtkaart"),
        ],
    }.items():
        if consumer in by_asset:
            for source_key in required_sources:
                if source_key not in by_asset:
                    raise handoff_error(
                        context,
                        f"{'/'.join(consumer)} is missing lineage for {'/'.join(source_key)}",
                    )
    reconstruction_events = by_asset[tuple(RECONSTRUCTION.path)]
    point_clouds = set(
        by_asset[("export", FEATURES)][0][1].get(POINT_CLOUD_SOURCES, [])
    )
    point_clouds.update(
        source
        for _, values, _ in reconstruction_events
        for source in values.get(POINT_CLOUD_SOURCES, [])
    )
    underpass_sources = {
        source
        for _, values, _ in reconstruction_events
        for source in values.get("underpass height sources", [])
    }

    metadata = {
        "identificationInfo": {
            "citation": {
                "title": "3DBAG",
                "date": identity.citation_date,
                "dateType": "creation",
                "edition": identity.edition,
                "identifier": identity.uuid,
            },
            "abstract": "De 3DBAG is een up-to-date landsdekkende dataset met 3D gebouwmodellen van Nederland. De 3DBAG is open data. Het bevat 3D modellen op verscheidene detailniveaus welke zijn gegenereerd door de combinatie van twee open datasets: de pand-gegevens uit de BAG en de hoogtegegevens uit de AHN. De 3DBAG wordt regelmatig geüpdatet met de meest recente openlijk beschikbare pand- en hoogtegegevens.",
            "pointOfContact": {
                "organisationName": "3DBAG",
                "contactInfo": {
                    "address": {
                        "country": "Nederland",
                        "electronicMailAddress": "info@3dbag.nl",
                    },
                    "onlineResource": "https://3dbag.nl",
                },
                "role": "pointOfContact",
            },
            "resourceConstraints": [
                {
                    "accessConstraints": "otherRestrictions",
                    "otherConstraints": [
                        {
                            "href": "http://creativecommons.org/licenses/by/4.0/?ref=chooser-v1",
                            "text": "Naamensvermelding verplicht, 3DBAG door de 3D geoinformation onderzoeksgroep (TU Delft) en 3DGI",
                        }
                    ],
                }
            ],
        },
        "language": "dut",
        "referenceSystemInfo": [
            {"referenceSystemIdentifier": "https://www.opengis.net/def/crs/EPSG/0/7415"}
        ],
        "dataQualityInfo": {
            "lineage": {
                "processStep": _build_process_steps(by_asset),
                "source": _build_sources(by_asset, point_clouds, underpass_sources),
                "software": _build_software_list(measurements),
            },
        },
    }
    outfile = output_dir / "metadata.json"
    # Keep the exact contributing events and packaging inputs with the release.
    state_path = (
        file_store.create_subdir("release-state")
        / f"metadata-{identity.release_key}.json"
    )
    write_json_atomic(outfile, metadata)
    write_json_atomic(
        state_path,
        {
            "metadata sha256": sha256_file(outfile),
            "references": [asdict(ref) for ref in refs],
            "materializations": materializations,
        },
    )
    return Output(
        outfile,
        metadata={
            "artifact path": MetadataValue.path(outfile),
            "release": identity.edition,
            "UUID": identity.uuid,
            "lineage events": len(materializations),
            "release state path": MetadataValue.path(state_path),
            "reconstruction partitions": len(by_asset[tuple(RECONSTRUCTION.path)]),
            **artifact_metadata(outfile),
            **references_metadata(refs),
        },
    )
