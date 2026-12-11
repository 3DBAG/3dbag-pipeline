from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from importlib.metadata import version as package_version
from os import getenv
from pathlib import Path
from typing import Any
from uuid import uuid4

import cityjson_index
import numpy as np
import pandas as pd
from bag3d.common.resources.cjindex import (
    CityIndexResource,
    iter_package_refs,
    open_ready_index,
    read_package_feature_json,
)
from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.cityjsonseq import (
    FeatureRecord,
    write_feature_records_as_cityjsonseq,
)
from bag3d.common.utils.database import (
    create_schema,
    load_sql,
    postgrestable_from_query,
)
from bag3d.common.utils.lineage import (
    PARTY_WALLS,
    TOOLS,
    executing,
    file_selection,
    files_metadata,
    handoff_error,
    references_metadata,
    select_input,
    selected_tables,
    sha256_file,
    table_inputs,
    table_output,
    walk_references,
)
from dagster import (
    AssetExecutionContext,
    AssetKey,
    Config,
    MetadataValue,
    Output,
    asset,
    get_dagster_logger,
)
from joblib import load
from pgutils import PostgresConnection, inject_parameters
from psycopg import connect
from psycopg.sql import SQL
from pydantic import Field

from bag3d.floors_estimation.resources import ModelStoreResource

SCHEMA = "floors_estimation"
CHUNK_SIZE = 1000

logger = get_dagster_logger("floors_estimation")


class FloorsEstimationConfig(Config):
    """Configuration for floors_estimation assets."""

    concurrency: int = Field(
        default_factory=lambda: int(
            getenv("BAG3D_CONCURRENCY_TOOL_FLOORS_ESTIMATION", "4")
        ),
        description="Number of threads for parallel processing.",
    )


class FloorsEstimationIOConfig(Config):
    """Configuration for I/O-bound floors_estimation assets."""

    concurrency: int = Field(
        default_factory=lambda: int(
            getenv("BAG3D_CONCURRENCY_TOOL_FLOORS_ESTIMATION_IO", "8")
        ),
        description="Number of threads for parallel file writing.",
    )


_REQUIRED_ATTRIBUTES = [
    "identificatie",
    "oorspronkelijkbouwjaar",
    "b3_dak_type",
    "b3_z_dak_50p",
    "b3_z_dak_70p",
    "b3_z_max",
    "b3_z_dak_min",
    "b3_opp_dak_plat",
    "b3_opp_dak_schuin",
    "b3_opp_buitenmuur",
    "b3_opp_scheidingsmuur",
    "b3_opp_grond",
    "b3_volume_lod22",
    "b3_volume_lod12",
]


def _process_chunk(
    conn: PostgresConnection,
    chunk_attrs: list[dict],
    chunk_id: int,
    table: PostgresTableIdentifier,
    logger,
):
    """Insert a chunk of attribute dicts into the bag3d_features table."""
    data = []
    for attr_dict in chunk_attrs:
        missing_attrs = [attr for attr in _REQUIRED_ATTRIBUTES if attr not in attr_dict]
        if missing_attrs:
            raise KeyError(f"Missing required attributes: {missing_attrs}")

        opp_dak_plat = attr_dict.get("b3_opp_dak_plat") or 0
        opp_dak_schuin = attr_dict.get("b3_opp_dak_schuin") or 0
        row = (
            attr_dict["identificatie"],
            attr_dict["oorspronkelijkbouwjaar"],
            attr_dict["b3_dak_type"],
            attr_dict["b3_z_dak_50p"],
            attr_dict["b3_z_dak_70p"],
            attr_dict["b3_z_max"],
            attr_dict["b3_z_dak_min"],
            opp_dak_plat + opp_dak_schuin,
            attr_dict["b3_opp_buitenmuur"],
            attr_dict["b3_opp_scheidingsmuur"],
            attr_dict["b3_opp_grond"],
            attr_dict["b3_volume_lod22"],
            attr_dict["b3_volume_lod12"],
        )
        data.append(row)

    query = SQL("""
        INSERT INTO {}
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (id) DO NOTHING;""").format(table.id)

    with connect(conn.dsn) as connection, connection.cursor() as cur:
        cur.executemany(query, data, returning=True)
        connection.commit()

    logger.info(f"Chunk {chunk_id} done.")


@asset(
    deps=[AssetKey(["party_walls", "building_surfaces"])],
    op_tags={"compute_kind": "sql"},
)
def bag3d_features(
    context: AssetExecutionContext,
    config: FloorsEstimationConfig,
    party_walls_index: CityIndexResource,
    computation_db: DatabaseResource,
) -> Output[PostgresTableIdentifier]:
    """Creates the `floors_estimation.building_features_bag3d` table.
    Extracts 3DBAG features from the party_walls index,
    which already contain the party walls information."""
    if not executing(context):
        return _bag3d_features(config, party_walls_index, computation_db)
    ref = select_input(context, PARTY_WALLS)
    with file_selection(
        context, Path(party_walls_index.dataset_dir).absolute(), [ref]
    ) as source:
        output = _bag3d_features(
            config, CityIndexResource(dataset_dir=str(source)), computation_db
        )
    return Output(
        output.value,
        metadata={
            **output.metadata,
            **table_output(context, computation_db, output.value, [ref]),
        },
    )


def _bag3d_features(
    config: FloorsEstimationConfig,
    party_walls_index: CityIndexResource,
    computation_db: DatabaseResource,
) -> Output[PostgresTableIdentifier]:
    logger.info("Extracting 3DBAG features.")
    table_name = "building_features_bag3d"
    bag3d_features_table = PostgresTableIdentifier(SCHEMA, table_name)
    logger.info(f"Creating the {table_name} table.")
    query = load_sql(
        filename="bag3d_features.sql",
        query_params={"bag3d_features": bag3d_features_table},
    )
    metadata = postgrestable_from_query(
        computation_db, query, bag3d_features_table, logger
    )

    idx = open_ready_index(party_walls_index)
    total = idx.feature_bounds_summary().package_count
    logger.info(f"Extracting 3DBAG features for {total} buildings.")

    chunk_id = 0
    futures_map = {}

    with ThreadPoolExecutor(max_workers=config.concurrency) as pool:
        for refs in iter_package_refs(idx, CHUNK_SIZE):
            chunk_attrs = []
            for ref in refs:
                feature_json = read_package_feature_json(idx, ref)
                attributes = feature_json["CityObjects"][ref.model_id]["attributes"]
                chunk_attrs.append(attributes)

            future = pool.submit(
                _process_chunk,
                computation_db.connection,
                chunk_attrs,
                chunk_id,
                bag3d_features_table,
                logger,
            )
            futures_map[future] = chunk_id
            chunk_id += 1

        for i, future in enumerate(as_completed(futures_map)):
            try:
                _ = future.result()
            except Exception as e:  # noqa: BLE001  # pragma: no cover
                raise RuntimeError(
                    f"Could not load building features from chunk {i}"
                ) from e

    idx.close()
    logger.info(f"Processed {chunk_id} chunks.")
    return Output(bag3d_features_table, metadata=metadata)


@asset(
    op_tags={"compute_kind": "sql"},
    deps=[
        AssetKey(["cbs", "cbs_key_figures"]),
        AssetKey(["cbs", "cbs_buurten"]),
        AssetKey(["bag", "bag_pandactueelbestaand"]),
        AssetKey(["bag", "bag_verblijfsobjectactueelbestaand"]),
        AssetKey(["input", "intermediary", "bag_building_type"]),
    ],
)
def external_features(
    context: AssetExecutionContext,
    computation_db: DatabaseResource,
) -> Output[PostgresTableIdentifier]:
    """Creates the `floors_estimation.building_features_external` table.
    It contains features from CBS, BAG and the building position classification."""
    logger.info("Extracting external features, from CBS and BAG.")
    create_schema(computation_db, SCHEMA, logger)
    table_name = "building_features_external"
    external_features_table = PostgresTableIdentifier(SCHEMA, table_name)
    cbs_key_figures = PostgresTableIdentifier(
        "cbs", "key_figures_districts_neighbourhoods"
    )
    cbs_buurten = PostgresTableIdentifier("cbs", "buurten")
    building_type = PostgresTableIdentifier("reconstruction_input", "bag_building_type")
    query = load_sql(
        query_params={
            "external_features": external_features_table,
            "cbs_key_figures": cbs_key_figures,
            "cbs_buurten": cbs_buurten,
            "building_type": building_type,
        }
    )
    inputs = {
        AssetKey(["cbs", "cbs_key_figures"]): cbs_key_figures,
        AssetKey(["cbs", "cbs_buurten"]): cbs_buurten,
        AssetKey(["bag", "bag_pandactueelbestaand"]): PostgresTableIdentifier(
            "lvbag", "pandactueelbestaand"
        ),
        AssetKey(
            ["bag", "bag_verblijfsobjectactueelbestaand"]
        ): PostgresTableIdentifier("lvbag", "verblijfsobjectactueelbestaand"),
        AssetKey(["input", "intermediary", "bag_building_type"]): building_type,
    }
    with selected_tables(context, computation_db, inputs) as refs:
        metadata = postgrestable_from_query(
            computation_db, query, external_features_table, logger
        )
    metadata.update(
        table_output(context, computation_db, external_features_table, refs)
    )
    return Output(external_features_table, metadata=metadata)


@asset(op_tags={"compute_kind": "sql"})
def all_features(
    context: AssetExecutionContext,
    external_features: PostgresTableIdentifier,
    bag3d_features: PostgresTableIdentifier,
    computation_db: DatabaseResource,
) -> Output[PostgresTableIdentifier]:
    """Creates the `floors_estimation.building_features_all` table."""
    create_schema(computation_db, SCHEMA, logger)
    table_name = "building_features_all"
    all_features = PostgresTableIdentifier(SCHEMA, table_name)
    query = load_sql(
        query_params={
            "all_features": all_features,
            "external_features": external_features,
            "bag3d_features": bag3d_features,
        }
    )
    with table_inputs(
        context,
        computation_db,
        external_features=external_features,
        bag3d_features=bag3d_features,
    ) as refs:
        metadata = postgrestable_from_query(computation_db, query, all_features, logger)
    metadata.update(table_output(context, computation_db, all_features, refs))
    return Output(all_features, metadata=metadata)


@asset
def preprocessed_features(
    context: AssetExecutionContext,
    all_features: PostgresTableIdentifier,
    computation_db: DatabaseResource,
) -> pd.DataFrame:
    """Runs the inference on the features."""
    logger.info("Querying the features.")
    query = SQL("""
        SELECT *
        FROM {all_features}
        WHERE  construction_year > 1005
        AND construction_year < 2025
        AND h_roof_max < 300;
        """)

    query_params = {
        "all_features": all_features,
    }

    query = inject_parameters(query, query_params)
    with table_inputs(context, computation_db, all_features=all_features) as refs:
        res = computation_db.connection.get_dict(query)
    data = pd.DataFrame.from_records(res)
    logger.info(f"Retrieved {len(data)} buildings.")
    data.set_index("identificatie", inplace=True, drop=True)
    # rejecting all buildings with missing 70th percentile roof height
    data.dropna(subset=["h_roof_70p"], inplace=True)
    logger.debug(f"Dataframe columns: {data.columns}")
    logger.info(f"Processed features for {len(data)} buildings.")
    _record_frame(context, data, refs)
    return data


def _record_frame(context, frame, refs, metadata=None):
    if executing(context):
        frame.attrs["release output"] = str(uuid4())
        context.add_output_metadata(
            {
                "output value": frame.attrs["release output"],
                **references_metadata(refs),
                **(metadata or {}),
            }
        )


def _frame_reference(context, name, frame):
    ref = select_input(context, context.asset_key_for_input(name))
    if ref.output.get("output value") is None or ref.output[
        "output value"
    ] != frame.attrs.get("release output"):
        raise handoff_error(
            context, f"Loaded {name} differs from event {ref.storage_id}"
        )
    return ref


@asset
def inferenced_floors(
    context: AssetExecutionContext,
    preprocessed_features: pd.DataFrame,
    model_store: ModelStoreResource,
) -> pd.DataFrame:
    """Runs the inference on the features."""
    logger.info(f"Loading model from {model_store.model_path}")
    refs = (
        [_frame_reference(context, "preprocessed_features", preprocessed_features)]
        if executing(context)
        else []
    )
    model_path = Path(model_store.model_path)
    model_digest = sha256_file(model_path) if executing(context) else None
    pipeline = load(model_path)
    logger.info("Running the inference.")
    labels = pipeline.predict(preprocessed_features)
    preprocessed_features["floors"] = labels
    preprocessed_features["floors_int"] = preprocessed_features["floors"].apply(np.rint)
    logger.debug(preprocessed_features.head(5))
    if executing(context) and model_digest != sha256_file(model_path):
        raise handoff_error(context, f"Model changed while loading {model_path}")
    _record_frame(
        context,
        preprocessed_features,
        refs,
        {
            "model SHA-256": model_digest,
            TOOLS: MetadataValue.json(
                {
                    "scikit-learn": package_version("scikit-learn"),
                    "joblib": package_version("joblib"),
                }
            ),
        },
    )
    return preprocessed_features


@asset
def predictions_table(
    inferenced_floors: pd.DataFrame, computation_db: DatabaseResource
) -> Output[PostgresTableIdentifier]:
    """Saves the floor predictions to the
    'floors_estimation.predictions' table."""

    logger.info("Saving to the 'floors_estimation.predictions'.")
    table_name = "predictions"
    predictions_table = PostgresTableIdentifier(SCHEMA, table_name)
    logger.info(f"Creating the {table_name} table.")
    query = load_sql(query_params={"predictions_table": predictions_table})
    metadata = postgrestable_from_query(
        computation_db, query, predictions_table, logger
    )

    inferenced_floors.reset_index(inplace=True)
    data = [tuple(v) for v in inferenced_floors[["identificatie", "floors"]].to_numpy()]

    query = SQL("""INSERT INTO {}
                VALUES (%s, %s);""").format(predictions_table.id)

    with (
        connect(computation_db.connection.dsn) as connection,
        connection.cursor() as cur,
    ):
        cur.executemany(query, data, returning=True)
        connection.commit()

    return Output(predictions_table, metadata=metadata)


def _inject_floors(
    ref: cityjson_index.PackageRef,
    feature_json: dict[str, Any],
    source_path: str,
    inferenced_floors: pd.DataFrame,
    party_walls_stage_dir: Path,
) -> tuple[str, dict[str, Any]]:
    """Inject b3_bouwlagen into a feature and return (tile_id, modified_feature)."""
    pand_id = ref.model_id
    attributes = feature_json["CityObjects"][pand_id]["attributes"]

    if pand_id in inferenced_floors.index:
        num_floors = int(inferenced_floors.loc[pand_id, "floors_int"])
        attributes["b3_bouwlagen"] = num_floors if num_floors <= 5 else None
    else:
        attributes["b3_bouwlagen"] = None

    source = Path(source_path)
    try:
        rel = source.relative_to(party_walls_stage_dir)
    except ValueError:
        rel = source
    tile_id = "/".join(rel.parts[:3])  # e.g. "10/434/716"
    return tile_id, feature_json


@asset(
    deps=[AssetKey(["party_walls", "building_surfaces"])],
)
def save_cjfiles(
    context: AssetExecutionContext,
    config: FloorsEstimationIOConfig,
    inferenced_floors: pd.DataFrame,
    party_walls_index: CityIndexResource,
    file_store: FileStoreResource,
) -> None:
    """Saves per-tile cityjsonseq files with b3_bouwlagen injected."""
    if not executing(context):
        _save_cjfiles(config, inferenced_floors, party_walls_index, file_store)
        return
    predictions = _frame_reference(context, "inferenced_floors", inferenced_floors)
    matches = [
        ref
        for ref, _ in walk_references(context, [predictions])
        if ref.asset_key == list(PARTY_WALLS.path)
    ]
    if len(matches) != 1:
        raise handoff_error(
            context, "Expected one party walls input in the floor predictions"
        )
    party_walls = matches[0]
    with file_selection(
        context, Path(party_walls_index.dataset_dir).absolute(), [party_walls]
    ) as source:
        paths, total = _save_cjfiles(
            config,
            inferenced_floors,
            CityIndexResource(dataset_dir=str(source)),
            file_store,
        )
        metadata = files_metadata(paths)
    context.add_output_metadata(
        {
            **metadata,
            **references_metadata([party_walls, predictions]),
            "Nr. features": total,
            "Nr. tiles": len(paths),
        }
    )


def _save_cjfiles(
    config: FloorsEstimationIOConfig,
    inferenced_floors: pd.DataFrame,
    party_walls_index: CityIndexResource,
    file_store: FileStoreResource,
) -> tuple[list[Path], int]:
    floors_estimation_dir = file_store.stage_dir("floors_estimation")
    party_walls_stage_dir = Path(party_walls_index.dataset_dir)
    logger.info(f"Saving to {floors_estimation_dir}")

    idx = open_ready_index(party_walls_index)
    total = idx.feature_bounds_summary().package_count

    # Resolve provenance in page order and pass it separately to the worker.
    tile_features: dict[str, list[FeatureRecord]] = defaultdict(list)
    with ThreadPoolExecutor(max_workers=config.concurrency) as pool:
        futures = {}
        for refs in iter_package_refs(idx, CHUNK_SIZE):
            paths = idx.package_source_paths(refs)
            for ref, source_path in zip(refs, paths, strict=True):
                feature_json = read_package_feature_json(idx, ref)
                future = pool.submit(
                    _inject_floors,
                    ref,
                    feature_json,
                    source_path,
                    inferenced_floors,
                    party_walls_stage_dir,
                )
                futures[future] = (ref.model_id, source_path)

        for future in as_completed(futures):
            try:
                tile_id, feature_json = future.result()
                _, source_path = futures[future]
                tile_features[tile_id].append(
                    FeatureRecord(feature=feature_json, source_path=source_path)
                )
            except Exception as e:  # noqa: BLE001  # pragma: no cover
                raise RuntimeError(
                    f"Could not inject floors for {futures[future][0]}"
                ) from e

    # Write per-tile cityjsonseq files
    files_written = []
    for tile_id, features in tile_features.items():
        parts = tile_id.split("/")
        out_dir = floors_estimation_dir.joinpath(*parts)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_file = out_dir / f"{parts[-1]}.city.jsonl"
        write_feature_records_as_cityjsonseq(out_file, features)
        files_written.append(out_file)

    idx.close()
    logger.info(
        f"Saved {total} features across {len(files_written)} tiles to {floors_estimation_dir}"
    )
    return files_written, total
