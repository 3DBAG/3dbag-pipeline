import json
import os
import time
from copy import deepcopy
from datetime import UTC, datetime
from hashlib import sha1
from os import getenv
from pathlib import Path

from bag3d.common.resources import NlTransform
from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.executables import RooferResource, ValidationResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.dagster import format_date
from bag3d.common.utils.lineage import (
    POINT_CLOUD_SOURCES,
    TOOLS,
    executing,
    files_metadata,
    references_metadata,
    table_inputs,
    tool_version,
)
from bag3d.common.utils.manifest import get_tool_metadata
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Config,
    MetadataValue,
    StaticPartitionsDefinition,
    asset,
    get_dagster_logger,
)
from psycopg.conninfo import make_conninfo
from psycopg.sql import SQL
from pydantic import Field

from bag3d.core.assets.input import RECONSTRUCTION_INPUT_SCHEMA
from bag3d.core.assets.input.tile import get_tile_ids
from bag3d.core.assets.reconstruction.stream import write_validated_tile

logger = get_dagster_logger("reconstruction.reconstruction")


class RooferConfig(Config):
    """Configuration for roofer reconstruction asset."""

    drop_views: bool = Field(
        default=True, description="Drop the tile view after reconstruction"
    )
    loglevel: str = Field(default="info", description="Roofer --loglevel.")
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_ROOFER", "10")),
        description="Roofer --jobs",
    )


def generate_3dbag_version_date():
    """Generate a version from today's date and current timestamp hash."""
    sha1().update(str(time.time()).encode("utf-8"))
    hs = sha1().hexdigest()
    dt = datetime.now(tz=UTC).strftime("%Y%m%d")
    template = "v_{date}_{hash}"
    version = template.format(date=dt, hash=hs)
    logger.info(f"Generated version: {version}")
    return version


@asset
def reconstruction_date() -> str:
    """Generates a version from today's date, so that each partition in the
    reconstruction assets get the same version, even if they are executed over multiple
    days.
    """
    template = "v{date}"
    return template.format(date=format_date(datetime.now(tz=UTC).date()))


class PartitionDefinition3DBagReconstruction(StaticPartitionsDefinition):
    def __init__(self, schema: str, table_tiles: str, wkt: str | None = None):
        logger = get_dagster_logger("PartitionDefinition3DBagReconstruction")
        tile_ids = get_tile_ids(schema, table_tiles, logger, wkt)
        super().__init__(partition_keys=sorted(tile_ids))


@asset(
    partitions_def=PartitionDefinition3DBagReconstruction(
        schema=RECONSTRUCTION_INPUT_SCHEMA, table_tiles="tiles"
    ),
    ins={
        "metadata_ahn3_index": AssetIn(key_prefix="ahn"),
        "metadata_ahn4_index": AssetIn(key_prefix="ahn"),
        "metadata_ahn5_index": AssetIn(key_prefix="ahn"),
        "metadata_ahn6_index": AssetIn(key_prefix="ahn"),
        "underpass_heights": AssetIn(key=AssetKey(["underpasses", "heights"])),
        "tiles": AssetIn(key_prefix="input"),
        "index": AssetIn(key_prefix="input"),
        "reconstruction_input": AssetIn(key_prefix="input"),
    },
    code_version=f"{get_tool_metadata('roofer')['image']['digest']}+{get_tool_metadata('val3dity')['version']}",
    pool="roofer",
)
def reconstructed_building_models(
    context: AssetExecutionContext,
    config: RooferConfig,
    computation_db: DatabaseResource,
    roofer: RooferResource,
    validation: ValidationResource,
    file_store: FileStoreResource,
    nl_transform: NlTransform,
    tiles,
    index,
    reconstruction_input,
    metadata_ahn3_index,
    metadata_ahn4_index,
    metadata_ahn5_index,
    metadata_ahn6_index,
    underpass_heights: PostgresTableIdentifier,
) -> None:
    """Generate the 3D building models by running the reconstruction sequentially
    within one partition.
    Runs roofer."""

    tile_view = PostgresTableIdentifier(tiles.schema, f"t_{context.partition_key}")
    underpass_view = PostgresTableIdentifier(tiles.schema, f"u_{context.partition_key}")
    try:
        with table_inputs(
            context,
            computation_db,
            reconstruction_input=reconstruction_input,
            tiles=tiles,
            index=index,
            underpass_heights=underpass_heights,
        ) as refs:
            roofer_toml, output_dir, tile_view, point_cloud_sources = (
                create_roofer_config(
                    context,
                    computation_db=computation_db,
                    file_store=file_store,
                    nl_transform=nl_transform,
                    reconstruction_input=reconstruction_input,
                    index=index,
                    tiles=tiles,
                    metadata_ahn3=metadata_ahn3_index,
                    metadata_ahn4=metadata_ahn4_index,
                    metadata_ahn5=metadata_ahn5_index,
                    metadata_ahn6=metadata_ahn6_index,
                    underpass_heights=underpass_heights,
                )
            )
            # Reuse a legacy coordinate-named tile on reruns so cjindex sees one copy.
            existing = list(output_dir.glob("*.city.jsonl"))
            if len(existing) > 1:
                raise ValueError(f"Multiple reconstruction sequences in {output_dir}")
            target = (
                existing[0]
                if existing
                else output_dir / f"{output_dir.name}.city.jsonl"
            )
            if not validation.exe_val3dity:
                raise ValueError(
                    "Configure the validation resource's exe_val3dity or set EXE_PATH_VAL3DITY"
                )
            counts = write_validated_tile(
                [
                    roofer.exes["roofer"],
                    "--config",
                    str(roofer_toml),
                    "-j",
                    str(config.concurrency),
                    "--loglevel",
                    config.loglevel,
                    "--skip-pc-check",
                    "-",
                ],
                roofer_environment(computation_db),
                validation.exe_val3dity,
                target,
            )
            height_sources = (
                _underpass_height_sources(computation_db, underpass_view)
                if executing(context)
                else []
            )
        context.add_output_metadata(
            {
                "buildings": counts.buildings,
                "buildings_with_validation_errors": counts.buildings_with_errors,
                "cityjsonseq": str(target),
                POINT_CLOUD_SOURCES: MetadataValue.json(point_cloud_sources),
                "underpass height sources": MetadataValue.json(height_sources),
                **files_metadata([target]),
                **references_metadata(refs),
                TOOLS: MetadataValue.json(
                    {
                        "roofer": tool_version(roofer.runner, "roofer"),
                        "val3dity": tool_version(validation.runner, "val3dity"),
                    }
                ),
                "val3dity_pin": get_tool_metadata("val3dity")["version"],
            }
        )
    finally:
        if config.drop_views:
            computation_db.connection.send_query(
                SQL("DROP VIEW IF EXISTS {underpass_view}, {tile_view}"),
                query_params={"underpass_view": underpass_view, "tile_view": tile_view},
            )


def _underpass_height_sources(
    computation_db: DatabaseResource, view: PostgresTableIdentifier
) -> list[str]:
    """Record which inputs supplied measured ceiling estimates in this partition."""
    row = computation_db.connection.get_query(
        SQL("""
            SELECT
                COALESCE(bool_or(b3_overbouw_hoogtebron = 'straatlidar'), false),
                COALESCE(bool_or(underpass_terrain_elevation IS NOT NULL), false)
            FROM {}
            WHERE underpass_candidate_elevations IS NOT NULL
        """).format(view.id)
    )[0]
    return [
        source
        for source, used in zip(("Street LiDAR", "AHN 5 m DTM"), row, strict=True)
        if used
    ]


def roofer_environment(database):
    env = os.environ.copy()
    password = database.password
    if password is None:
        password = (database.other_params or {}).get("password")
    if password is not None:
        env["PGPASSWORD"] = password
    return env


def ogr_source(database, table, geometry=None):
    parameters = dict(database.other_params or {})
    parameters.pop("password", None)
    dsn = make_conninfo(
        host=database.host,
        port=database.port,
        dbname=database.dbname,
        user=database.user,
        **parameters,
    )
    suffix = f"({geometry})" if geometry else ""
    return f"PG:{dsn} tables={table}{suffix}"


def create_roofer_config(
    context: AssetExecutionContext,
    computation_db: DatabaseResource,
    file_store: FileStoreResource,
    nl_transform: NlTransform,
    reconstruction_input,
    index,
    tiles,
    metadata_ahn3,
    metadata_ahn4,
    metadata_ahn5,
    metadata_ahn6,
    underpass_heights: PostgresTableIdentifier,
) -> tuple[Path, Path, PostgresTableIdentifier, list[str]]:
    toml_template = """
    [input]
    polygon-source = {footprint_file}
    polygon-snap-threshold = 0.001
    underpass-source = {underpass_source}
    underpass-attributes = ["b3_overbouw_betrouwbaarheidsscore", "b3_overbouw_hoogtebron", "b3_overbouw_is_doorgang"]
    underpass-id-attribute = "identificatie"
    underpass-height-attribute = "underpass_candidate_elevations"
    underpass-default-height = 2.4
    id-attribute = "identificatie"
    force-lod11-attribute = "b3_kas_warenhuis"
    yoc-attribute = "oorspronkelijkbouwjaar"

    [[input.pointclouds]]
    name = "ahn3"
    quality = 3
    source = {ahn3_files}

    [[input.pointclouds]]
    name = "ahn4"
    quality = 2
    source = {ahn4_files}

    [[input.pointclouds]]
    name = "ahn5"
    quality = 1
    source = {ahn5_files}

    [[input.pointclouds]]
    name = "ahn6"
    quality = 0
    source = {ahn6_files}

    [crop]
    lod11-fallback-area = 45000

    [reconstruction]
    lod12 = true
    lod13 = true
    lod22 = true

    [reconstruction.plane-detector]
    normal-angle-threshold = 25

    [reconstruction.line-detector]
    distance-threshold = 0.3

    [reconstruction.arrangement-optimiser]
    complexity-factor = 0.9

    [output]
    split-cjseq = false
    omit-metadata = false

    [output.attributes]
    success = ""
    force_lod11 = ""
    h_pc_98p = ""
    reconstruction_time = "b3_t_run"
    val3dity_lod12 = "b3_val3dity_lod12"
    val3dity_lod13 = "b3_val3dity_lod13"
    val3dity_lod22 = "b3_val3dity_lod22"
    is_glass_roof = "b3_is_glas_dak"
    nodata_frac = "b3_nodata_fractie"
    nodata_r = "b3_nodata_radius"
    pt_density = "b3_puntdichtheid"
    is_mutated = "b3_mutatie"
    pc_select = "b3_pw_selectie_reden"
    pc_source = "b3_pw_bron"
    pc_year = "b3_pw_datum"
    roof_type = "b3_dak_type"
    h_roof_50p = "b3_z_dak_50p"
    h_roof_70p = "b3_z_dak_70p"
    h_roof_min = "b3_z_dak_min"
    h_roof_max = "b3_z_max"
    roof_n_planes = "b3_n_vlakken"
    rmse_lod12 = "b3_rmse_lod12"
    rmse_lod13 = "b3_rmse_lod13"
    rmse_lod22 = "b3_rmse_lod22"
    volume_lod12 = "b3_volume_lod12"
    volume_lod13 = "b3_volume_lod13"
    volume_lod22 = "b3_volume_lod22"
    h_ground = "b3_z_maaiveld"
    slope = "b3_hellingshoek"
    azimuth = "b3_azimut"
    extrusion_mode = "b3_extrusie"
    pointcloud_unusable = "b3_pw_onvoldoende"
    h_roof_ridge = "b3_z_nok"
    roof_n_ridgelines = "b3_n_nok"
    has_underpass = "b3_bevat_overbouw"
    on_footprint_edge = "b3_op_bag_lijnstuk"
    """
    tile_id = context.partition_key
    query_laz_tiles = SQL("""
    SELECT DISTINCT ON (m.tile_id) m.tile_id, m.pdal_info ->> 'filename' AS filename
    FROM {metadata_ahn} m
             JOIN {reconstruction_input} r
                  ON st_intersects(r.geometrie, m.boundary)
             JOIN {tile_index} AS i USING (fid)
    WHERE i.tile_id = {tile_id}
      AND NULLIF(m.pdal_info ->> 'filename', '') IS NOT NULL
      AND m.hash IS NOT NULL
    ORDER BY m.tile_id, m.insert_time DESC;
    """)
    query_params = {
        "metadata_ahn": None,
        "reconstruction_input": reconstruction_input,
        "tile_index": index,
        "tile_id": tile_id,
    }
    query_params_ahn3 = deepcopy(query_params)
    query_params_ahn3["metadata_ahn"] = metadata_ahn3
    query_params_ahn4 = deepcopy(query_params)
    query_params_ahn4["metadata_ahn"] = metadata_ahn4
    query_params_ahn5 = deepcopy(query_params)
    query_params_ahn5["metadata_ahn"] = metadata_ahn5
    query_params_ahn6 = deepcopy(query_params)
    query_params_ahn6["metadata_ahn"] = metadata_ahn6
    laz_files_ahn3 = [
        r["filename"]  # type: ignore[index]
        for r in computation_db.connection.get_dict(
            query_laz_tiles,
            query_params=query_params_ahn3,
        )
    ]
    laz_files_ahn4 = [
        r["filename"]  # type: ignore[index]
        for r in computation_db.connection.get_dict(
            query_laz_tiles, query_params=query_params_ahn4
        )
    ]
    laz_files_ahn5 = [
        r["filename"]  # type: ignore[index]
        for r in computation_db.connection.get_dict(
            query_laz_tiles,
            query_params=query_params_ahn5,
        )
    ]
    laz_files_ahn6 = [
        r["filename"]  # type: ignore[index]
        for r in computation_db.connection.get_dict(
            query_laz_tiles,
            query_params=query_params_ahn6,
        )
    ]

    # Would be neater if we could use -sql in the OGR connection to do this query,
    # instead of creating a view.
    tile_view = PostgresTableIdentifier(tiles.schema, f"t_{tile_id}")
    query_tile_view = SQL("""
    CREATE OR REPLACE VIEW {tile_view} AS
    SELECT i.*
    FROM {reconstruction_input} i JOIN {tile_index} ti
            USING (fid)
    WHERE ti.tile_id = {tile_id}
    """)
    computation_db.connection.send_query(
        query_tile_view,
        query_params={
            "tile_view": tile_view,
            "reconstruction_input": reconstruction_input,
            "tile_index": index,
            "tile_id": tile_id,
        },
    )
    # Match building IDs rather than clipping extended underpass polygons.
    # NULL estimates deliberately reach Roofer for its floor-relative fallback.
    underpass_view = PostgresTableIdentifier(tiles.schema, f"u_{tile_id}")
    computation_db.connection.send_query(
        SQL("""CREATE OR REPLACE VIEW {underpass_view} AS
        SELECT h.* FROM {heights} h
        WHERE EXISTS (SELECT 1 FROM {tile_view} f
                      WHERE f.identificatie = h.identificatie)"""),
        query_params={
            "underpass_view": underpass_view,
            "heights": underpass_heights,
            "tile_view": tile_view,
        },
    )
    output_dir = file_store.stage_dir("reconstruction").joinpath(tile_id)
    output_dir.mkdir(exist_ok=True, parents=True)
    output_toml = toml_template.format(
        footprint_file=json.dumps(ogr_source(computation_db, tile_view)),
        underpass_source=json.dumps(ogr_source(computation_db, underpass_view, "geom")),
        ahn3_files=laz_files_ahn3,
        ahn4_files=laz_files_ahn4,
        ahn5_files=laz_files_ahn5,
        ahn6_files=laz_files_ahn6,
        nl_transform_scale=nl_transform.scale,
        nl_transform_translate=nl_transform.translate,
    )
    path_toml = output_dir / "roofer.toml"
    with path_toml.open("w") as of:
        of.write(output_toml)

    point_cloud_sources = [
        name
        for name, files in (
            ("AHN3", laz_files_ahn3),
            ("AHN4", laz_files_ahn4),
            ("AHN5", laz_files_ahn5),
            ("AHN6", laz_files_ahn6),
        )
        if files
    ]
    return path_toml, output_dir, tile_view, point_cloud_sources
