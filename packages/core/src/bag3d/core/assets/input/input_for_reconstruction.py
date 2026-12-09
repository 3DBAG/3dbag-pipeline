from bag3d.common.resources.database import DatabaseResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.database import (
    create_schema,
    load_sql,
    postgrestable_from_query,
)
from bag3d.common.utils.lineage import table_inputs, table_output
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AutomationCondition,
    Output,
    asset,
    get_dagster_logger,
)
from psycopg.sql import SQL

from bag3d.core.assets.input import RECONSTRUCTION_INPUT_SCHEMA

logger = get_dagster_logger("input.input_for_reconstruction")


@asset(
    ins={
        "bag_pandactueelbestaand_filtered": AssetIn(key_prefix="intermediary"),
        "bag_kas_warenhuis": AssetIn(key_prefix="intermediary"),
        "bag_bag_overlap": AssetIn(key_prefix="intermediary"),
        "bag_building_type": AssetIn(key_prefix="intermediary"),
    },
    op_tags={"compute_kind": "sql"},
    automation_condition=AutomationCondition.eager(),
)
def reconstruction_input(
    context: AssetExecutionContext,
    bag_pandactueelbestaand_filtered,
    bag_kas_warenhuis,
    bag_bag_overlap,
    bag_building_type,
    computation_db: DatabaseResource,
) -> Output[PostgresTableIdentifier]:
    """The input for the building reconstruction, where:
    - duplicates are removed
    """
    create_schema(computation_db, RECONSTRUCTION_INPUT_SCHEMA, logger=logger)
    new_table = PostgresTableIdentifier(
        RECONSTRUCTION_INPUT_SCHEMA, "reconstruction_input"
    )
    query = load_sql(
        query_params={
            "bag_pandactueelbestaand": bag_pandactueelbestaand_filtered,
            "bag_kas_warenhuis": bag_kas_warenhuis,
            "bag_bag_overlap": bag_bag_overlap,
            "bag_building_type": bag_building_type,
            "new_table": new_table,
        }
    )
    with table_inputs(
        context,
        computation_db,
        bag_pandactueelbestaand_filtered=bag_pandactueelbestaand_filtered,
        bag_kas_warenhuis=bag_kas_warenhuis,
        bag_bag_overlap=bag_bag_overlap,
        bag_building_type=bag_building_type,
    ) as refs:
        metadata = postgrestable_from_query(
            computation_db, query, new_table, logger=logger
        )
        computation_db.connection.send_query(
            SQL("ALTER TABLE {new_table} ADD PRIMARY KEY (fid)"),
            query_params={"new_table": new_table},
        )
    metadata.update(table_output(context, computation_db, new_table, refs))
    return Output(new_table, metadata=metadata)
