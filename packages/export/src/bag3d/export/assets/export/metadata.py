import csv
import json
from collections.abc import Iterable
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
from bag3d.common.resources.version import read_release_identity, write_json_atomic
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.lineage import (
    FLOORS,
    RECONSTRUCTION,
    RECONSTRUCTION_INPUT,
    TOOLS,
    artifact_metadata,
    executing,
    file_selection,
    handoff_error,
    references_metadata,
    select_input,
    sha256_file,
    verify_artifact,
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
    export_inputs,
    export_key,
    quadtree_export_dir,
    release_floors,
)

logger = get_dagster_logger("export.metadata")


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
            "point cloud sources": MetadataValue.json(sorted(point_clouds)),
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

    Checks format availability for nonempty leaves in the merged CityJSON quadtree.
    The index is written to export_index.csv.
    """
    path_export_dir = quadtree_export_dir(merged_quadtree)
    path_export_index = path_export_dir.joinpath("export_index.csv")
    path_tiles_dir = path_export_dir / tiles_dir.name

    format_fields = ("has_cityjson", "has_gpkg", "has_ifc", "has_obj")
    indexed_tiles = 0
    missing_formats: dict[str, int] = {field: 0 for field in format_fields}
    with export_inputs(
        context, CITYJSON, GPKG, OBJ, IFC, **{QUADTREE: merged_quadtree}
    ) as refs:
        with path_export_index.open("w") as fw:
            fieldnames = ["tile_id", *format_fields, "wkt"]
            csvwriter = csv.DictWriter(fw, fieldnames=fieldnames, extrasaction="ignore")
            csvwriter.writeheader()
            try:
                for result in check_export_results(
                    merged_quadtree, path_export_dir, tiles_dir_name=tiles_dir.name
                ):
                    row = dict(result)
                    csvwriter.writerow(row)
                    indexed_tiles += 1
                    for field in format_fields:
                        missing_formats[field] += not row[field]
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
        for path in verify_artifact(context, ref):
            if not path.is_relative_to(output_dir):
                raise handoff_error(context, f"Artifact {path} is outside {output_dir}")

    lineage = walk_references(context, refs)
    resolved_ids = {ref.storage_id for ref, _ in lineage}
    by_asset = {}
    process_step_list = []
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
        step = {
            "name": ".".join(ref.asset_key),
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
            step["softwareVersions"] = tools
        process_step_list.append(step)
        by_asset.setdefault(tuple(ref.asset_key), []).append((ref, values, step))

    for required in (
        ("bag", "extract_bag"),
        ("top10nl", "extract_top10nl"),
        tuple(RECONSTRUCTION_INPUT.path),
        tuple(RECONSTRUCTION.path),
        ("party_walls", "building_surfaces"),
        tuple(FLOORS.path),
    ):
        items = by_asset.get(required, [])
        if not items or (required != tuple(RECONSTRUCTION.path) and len(items) != 1):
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

    bagdate = by_asset[("bag", "extract_bag")][0][2]["dataVersion"]
    top10NLdate = by_asset[("top10nl", "extract_top10nl")][0][2]["dataVersion"]
    point_clouds = by_asset[("export", FEATURES)][0][1].get("point cloud sources", [])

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
                "processStep": process_step_list,
                "source": [
                    {
                        "source": {
                            "name": "BAG 2.0 Extract",
                            "description": "Basisregistratie Adressen en Gebouwen (BAG) 2.0 Extract.",
                            "author": "Het Kadaster",
                            "website": "https://www.kadaster.nl/zakelijk/producten/adressen-en-gebouwen/bag-2.0-extract",
                            "dateType": "creation",
                            "date": bagdate,
                            "licence": "http://creativecommons.org/publicdomain/mark/1.0/deed.nl",
                        },
                    },
                    {
                        "source": {
                            "name": "TOP10NL",
                            "description": "Basisregistratie Topografie (BRT) TOP10NL gebouwen laag, gedownload van de PDOK download API, gebruikt voor informatie over kassen en warenhuizen.",
                            "author": "Het Kadaster",
                            "website": "https://www.kadaster.nl/zakelijk/producten/geo-informatie/topnl",
                            "dateType": "access",
                            "date": top10NLdate,
                            "licence": "http://creativecommons.org/licenses/by/4.0/deed.nl",
                        },
                    },
                    {
                        "source": {
                            "name": "AHN3",
                            "description": "Actueel Hoogtebestaand Nederland (AHN) 3 puntenwolk (LAZ), gebruikt voor de hoogte-informatie voor de gebouwmodellen.",
                            "author": "Het Waterschapshuis",
                            "website": "https://www.ahn.nl",
                            "date": ["2014", "2019"],
                            "dateType": "creation",
                            "licence": "https://creativecommons.org/publicdomain/zero/1.0/deed.nl",
                        },
                    },
                    {
                        "source": {
                            "name": "AHN4",
                            "description": "Actueel Hoogtebestaand Nederland (AHN) 4 puntenwolk (LAZ), gebruikt voor de hoogte-informatie voor de gebouwmodellen.",
                            "author": "Het Waterschapshuis",
                            "website": "https://www.ahn.nl",
                            "date": ["2020", "2022"],
                            "dateType": "creation",
                            "licence": "https://creativecommons.org/publicdomain/zero/1.0/deed.nl",
                        },
                    },
                    {
                        "source": {
                            "name": "AHN5",
                            "description": "Actueel Hoogtebestaand Nederland (AHN) 5 puntenwolk (LAZ), gebruikt voor de hoogte-informatie voor de gebouwmodellen.",
                            "author": "Het Waterschapshuis",
                            "website": "https://www.ahn.nl",
                            "date": ["2023", "2025"],
                            "dateType": "creation",
                            "licence": "http://creativecommons.org/licenses/by/4.0/deed.nl",
                        },
                    },
                ],
                "software": _build_software_list(measurements),
            },
        },
    }
    sources = metadata["dataQualityInfo"]["lineage"]["source"]
    sources.append(
        {
            "source": {
                **sources[-1]["source"],
                "name": "AHN6",
                "description": "Actueel Hoogtebestand Nederland (AHN) 6 puntenwolk (LAZ), gebruikt voor de hoogte-informatie voor de gebouwmodellen.",
                "date": None,
            }
        }
    )
    metadata["dataQualityInfo"]["lineage"]["source"] = [
        item
        for item in sources
        if not item["source"]["name"].startswith("AHN")
        or item["source"]["name"] in point_clouds
    ]

    outfile = output_dir / "metadata.json"
    # Persist the selected archive inputs independently of the public record.
    state = file_store.create_subdir("release-state")
    write_json_atomic(outfile, metadata)
    write_json_atomic(
        state / f"metadata-{identity.release_key}.json",
        {
            "metadata sha256": sha256_file(outfile),
            "references": [asdict(ref) for ref in refs],
        },
    )
    return Output(
        outfile,
        metadata={
            "artifact path": MetadataValue.path(outfile),
            "release": identity.edition,
            "UUID": identity.uuid,
            "lineage events": len(resolved_ids),
            "reconstruction partitions": len(by_asset[tuple(RECONSTRUCTION.path)]),
            **artifact_metadata(outfile),
            **references_metadata(refs),
        },
    )
