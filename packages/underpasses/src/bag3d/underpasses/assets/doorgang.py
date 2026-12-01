"""Pass-through classification of detected underpasses."""

from bag3d.common.resources.database import DatabaseResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.database import create_schema, postgrestable_metadata
from dagster import AssetExecutionContext, AssetIn, AssetKey, Output, asset

from bag3d.underpasses.assets import underpasses
from bag3d.underpasses.doorgang_workflow import run_doorgang


@asset(
    ins={
        "geometries": AssetIn(key=AssetKey(["underpasses", "geometries"])),
        "edges": AssetIn(key=AssetKey(["underpasses", "edges"])),
    },
    op_tags={"compute_kind": "sql"},
)
def doorgang(
    context: AssetExecutionContext,
    computation_db: DatabaseResource,
    geometries: PostgresTableIdentifier,
    edges: PostgresTableIdentifier,
) -> Output[PostgresTableIdentifier]:
    """Whether each underpass passes through a building, from its exterior edges.

    The boolean is stored on the ``b3_overbouw_is_doorgang`` column of the
    ``underpasses.doorgang`` table.
    """
    create_schema(computation_db, underpasses.SCHEMA, logger=context.log)
    target = PostgresTableIdentifier(underpasses.SCHEMA, "doorgang")
    stats = run_doorgang(computation_db.connection.dsn, geometries, edges, target)
    context.log.info(f"Pass-through classification: {stats}")
    return Output(
        target, metadata={**postgrestable_metadata(computation_db, target), **stats}
    )
