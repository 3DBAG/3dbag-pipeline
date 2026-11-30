from collections.abc import Iterable, Mapping
from copy import deepcopy
from typing import Any

from dagster import (
    AssetSelection,
    AssetsDefinition,
    AssetSpec,
    ConfigMapping,
    Definitions,
    SourceAsset,
    define_asset_job,
)

from bag3d.core.assets.integration_data import AOI_WKT

job_bgt = define_asset_job(
    name="bgt",
    description="Load the latest BGT Pand layer.",
    selection=AssetSelection.groups("bgt"),
)

job_cbs = define_asset_job(
    name="cbs",
    description="Download and load CBS data (key figures, buurtkaart, address mapping).",
    selection=AssetSelection.groups("cbs"),
)

job_ahn_tile_index = define_asset_job(
    name="ahn_tile_index",
    description="Get the tile index (bladwijzer) and the sha256 hashes of the LAZ files and "
    "create the tables for storing the metadata for AHN 3, 4, 5, and 6, so that "
    "the AHN jobs can be run.",
    selection=AssetSelection.assets(["ahn", "tile_index_ahn3"])
    | AssetSelection.assets(["ahn", "tile_index_ahn4"])
    | AssetSelection.assets(["ahn", "tile_index_ahn5"])
    | AssetSelection.assets(["ahn", "tile_index_ahn6"])
    | AssetSelection.assets(["ahn", "metadata_table_ahn3"])
    | AssetSelection.assets(["ahn", "metadata_table_ahn4"])
    | AssetSelection.assets(["ahn", "metadata_table_ahn5"])
    | AssetSelection.assets(["ahn", "metadata_table_ahn6"]),
)

# WARNING!!! multi_assets don't have key_prefix, https://github.com/dagster-io/dagster/issues/9344
job_ahn3 = define_asset_job(
    name="ahn3",
    description="Make sure that the available AHN3 LAZ files are present on disk, "
    "and their metadata is recorded.",
    selection=AssetSelection.assets(["ahn", "laz_files_ahn3"])
    | AssetSelection.assets(["ahn", "metadata_ahn3"])
    | AssetSelection.assets(["ahn", "lasindex_ahn3"]),
)

job_ahn4 = define_asset_job(
    name="ahn4",
    description="Make sure that the available AHN4 LAZ files are present on disk, "
    "and their metadata is recorded.",
    selection=AssetSelection.assets(["ahn", "laz_files_ahn4"])
    | AssetSelection.assets(["ahn", "metadata_ahn4"])
    | AssetSelection.assets(["ahn", "lasindex_ahn4"]),
)

job_ahn5 = define_asset_job(
    name="ahn5",
    description="Make sure that the available AHN5 LAZ files are present on disk, "
    "and their metadata is recorded.",
    selection=AssetSelection.assets(["ahn", "laz_files_ahn5"])
    | AssetSelection.assets(["ahn", "metadata_ahn5"])
    | AssetSelection.assets(["ahn", "lasindex_ahn5"]),
)


job_ahn6 = define_asset_job(
    name="ahn6",
    description="Make sure that the available AHN6 COPC.LAZ files in 1x1 km grid "
    "tiles are present on disk, and their metadata is recorded.",
    selection=AssetSelection.assets(["ahn", "laz_files_ahn6"])
    | AssetSelection.assets(["ahn", "metadata_ahn6"]),
)


job_ahn_metadata_index = define_asset_job(
    name="ahn_metadata_index",
    description="Creates indices on the AHN metadata tables",
    selection=AssetSelection.assets(["ahn", "metadata_ahn3_index"])
    | AssetSelection.assets(["ahn", "metadata_ahn4_index"])
    | AssetSelection.assets(["ahn", "metadata_ahn5_index"])
    | AssetSelection.assets(["ahn", "metadata_ahn6_index"]),
)


job_source_input = define_asset_job(
    name="source_input",
    description="Update the source data sets.",
    selection=AssetSelection.assets(["bag", "extract_bag"])
    | AssetSelection.assets(["bag", "stage_bag_pand"])
    | AssetSelection.assets(["bag", "bag_pandactueelbestaand"])
    | AssetSelection.assets(["bag", "stage_bag_verblijfsobject"])
    | AssetSelection.assets(["bag", "bag_verblijfsobjectactueelbestaand"])
    | AssetSelection.groups("bgt")
    | AssetSelection.groups("cbs")
    | AssetSelection.groups("top10nl")
    | AssetSelection.assets(["streetlidar", "tile_index"]),
)

job_streetlidar_index = define_asset_job(
    name="streetlidar_index",
    description="Refresh the manifest-driven PostGIS streetlidar tile catalog.",
    selection=AssetSelection.assets(["streetlidar", "tile_index"]),
)


job_preprocessing = define_asset_job(
    name="preprocessing",
    description="Prepare the input for reconstruction (intermediary processing and tiling).",
    selection=AssetSelection.groups("input"),
)

job_reconstruct = define_asset_job(
    name="reconstruct",
    description="Run the crop and reconstruct steps for the Netherlands.",
    selection=AssetSelection.assets(
        ["reconstruction", "reconstructed_building_models"]
    ),
)

job_reconstruct_debug = define_asset_job(
    name="reconstruct_debug",
    description="Run the crop and reconstruct steps for the Netherlands with debug info.",
    selection=AssetSelection.assets(
        ["reconstruction", "reconstructed_building_models"]
    ),
)


INTEGRATION_DATA_JOB_NAME = "integration_data"

_integration_data_job = define_asset_job(
    name=INTEGRATION_DATA_JOB_NAME,
    description="Refresh the AOI-specific native-format integration-data fixtures.",
    selection=AssetSelection.groups("integration_data")
    | AssetSelection.assets(["streetlidar", "tile_index"])
    | AssetSelection.assets(["bag", "extract_bag"])
    | AssetSelection.assets(["bgt", "extract_bgt"])
    | AssetSelection.assets(["top10nl", "extract_top10nl"])
    | AssetSelection.assets(["cbs", "extract_cbs_key_figures"])
    | AssetSelection.assets(["cbs", "extract_cbs_buurtkaart"])
    | AssetSelection.assets(["ahn", "tile_index_ahn3"])
    | AssetSelection.assets(["ahn", "tile_index_ahn4"])
    | AssetSelection.assets(["ahn", "tile_index_ahn5"])
    | AssetSelection.assets(["ahn", "tile_index_ahn6"]),
)


def _map_integration_data_config(run_config: dict[str, Any]) -> dict[str, Any]:
    mapped = deepcopy(run_config)
    ops = mapped.setdefault("ops", {})
    downloads = ("extract_bgt", "extract_top10nl")
    for name in downloads:
        op = ops.setdefault(name, {})
        if op.get("config") is None:
            op["config"] = {}

    for name, op in ops.items():
        config = op.get("config")
        if isinstance(config, dict) and (
            name in downloads
            or (name.startswith("integration_") and "geofilter" in config)
        ):
            if config.get("geofilter") not in (None, AOI_WKT):
                raise ValueError(f"{name} must use the fixed integration snapshot AOI")
            config["geofilter"] = AOI_WKT
    return mapped


def build_integration_data_job(
    assets: Iterable[AssetsDefinition | AssetSpec | SourceAsset],
    resources: Mapping[str, object],
):
    """Apply the snapshot AOI at run submission and preserve Launchpad scaffolding.

    A job config dictionary is validated as a preset when Dagster builds the
    workspace snapshot. An AOI-only preset fails in the default deployment
    because the database and file-store values are required and supplied at launch.

    Resolve the job with the active deployment's resources to get its native
    schema. Launchpad uses this schema to scaffold each resource field. When a
    run is submitted, the mapping adds the fixed AOI to the asset config and
    passes the supplied resources through to Dagster for validation.
    """
    native_job = Definitions(
        assets=assets, resources=resources, jobs=[_integration_data_job]
    ).resolve_job_def(INTEGRATION_DATA_JOB_NAME)
    return define_asset_job(
        name=INTEGRATION_DATA_JOB_NAME,
        selection=_integration_data_job.selection,
        description=_integration_data_job.description,
        config=ConfigMapping(
            config_schema=native_job.run_config_schema.config_type,
            config_fn=_map_integration_data_config,
            # Let Dagster resolve environment-variable references in the mapped config.
            receive_processed_config_values=False,
        ),
    )
