from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.executables import GDALResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.database import (
    create_schema,
    drop_table,
    load_sql,
    postgrestable_from_query,
)
from bag3d.common.utils.geodata import ogr2postgres
from bag3d.common.utils.lineage import input_references, references_metadata
from dagster import (
    AssetExecutionContext,
    AutomationCondition,
    Output,
    asset,
    get_dagster_logger,
)

SCHEMA_PROD = "bgt"

logger = get_dagster_logger("bgt.load")


@asset(automation_condition=AutomationCondition.eager())
def stage_bgt_pand(
    context: AssetExecutionContext,
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_bgt,
) -> Output[PostgresTableIdentifier]:
    """The BGT Pand layer, loaded as-is from the extract."""
    create_schema(computation_db, SCHEMA_PROD, logger=logger)
    xsd = "http://register.geostandaarden.nl/gmlapplicatieschema/imgeo/2.1.1/imgeo-simple.xsd"
    new_table = PostgresTableIdentifier(SCHEMA_PROD, "pand_stage")
    # Need to explicitly drop the table just in case (...couz GDAL...)
    drop_table(computation_db, new_table, logger=logger)
    refs = input_references(context, "extract_bgt")
    metadata = ogr2postgres(
        gdal_runner=gdal.runner,
        dataset="bgt",
        xsd=xsd,
        feature_type="pand",
        extract_path=extract_bgt,
        new_table=new_table,
        where="geometrie2d IS NOT NULL",
        logger=logger,
        computation_db=computation_db,
    )
    metadata.update(references_metadata(refs))
    return Output(new_table, metadata=metadata)


@asset(op_tags={"kind": "sql"}, automation_condition=AutomationCondition.eager())
def bgt_pandactueelbestaand(
    context: AssetExecutionContext, computation_db: DatabaseResource, stage_bgt_pand
) -> Output[PostgresTableIdentifier]:
    """The BGT Pand layer that only contains the current (timely) and physically
    existing objects, and repaired polygons."""
    create_schema(computation_db, SCHEMA_PROD, logger=logger)
    new_table = PostgresTableIdentifier(SCHEMA_PROD, "pandactueelbestaand")
    query = load_sql(query_params={"pand_tbl": stage_bgt_pand, "new_table": new_table})
    refs = input_references(context, "stage_bgt_pand")
    metadata = postgrestable_from_query(computation_db, query, new_table, logger=logger)
    metadata.update(references_metadata(refs))
    return Output(new_table, metadata=metadata)
