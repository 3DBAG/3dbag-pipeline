"""Database orchestration for the pass-through classification of underpasses."""

from bag3d.common.types import PostgresTableIdentifier
from psycopg import connect
from psycopg.sql import SQL, Identifier


def run_passthrough(
    dsn: str,
    geometries: PostgresTableIdentifier,
    edges: PostgresTableIdentifier,
    target: PostgresTableIdentifier,
) -> dict[str, int]:
    """Rebuild the pass-through classification table atomically.

    An underpass is ``doorgaand`` (pass-through) when it has more than one
    exterior boundary edge whose normals vary substantially, rather than a single
    exterior opening. The classification is stored on the ``b3_overbouw_is_doorgang``
    boolean column.
    """
    with connect(dsn) as connection, connection.cursor() as cursor:
        cursor.execute(SQL("DROP TABLE IF EXISTS {}").format(target.id))
        cursor.execute(
            SQL("""
                CREATE TABLE {} AS
                WITH detailed_normals AS (
                    SELECT
                        e.underpass_id,
                        COS(
                            ST_Azimuth(ST_StartPoint(e.geom), ST_EndPoint(e.geom)) + (PI() / 2)
                        ) AS normal_x,
                        SIN(
                            ST_Azimuth(ST_StartPoint(e.geom), ST_EndPoint(e.geom)) + (PI() / 2)
                        ) AS normal_y
                    FROM {} e
                    WHERE e.edge_type = 'exterior'
                        AND ST_GeometryType(e.geom) = 'ST_LineString'
                ),
                normal_stats AS (
                    SELECT
                        underpass_id,
                        COUNT(*) AS exterior_edge_count,
                        SQRT(
                            POWER(STDDEV(normal_x), 2) + POWER(STDDEV(normal_y), 2)
                        ) AS normal_variability
                    FROM detailed_normals
                    GROUP BY underpass_id
                )
                SELECT
                    g.underpass_id,
                    g.identificatie,
                    CASE
                        WHEN ns.exterior_edge_count = 1 THEN FALSE
                        WHEN ns.exterior_edge_count > 1
                            AND ns.normal_variability >= 0.7 THEN TRUE
                        WHEN ns.exterior_edge_count > 1
                            AND ns.normal_variability < 0.7 THEN FALSE
                        ELSE FALSE
                    END AS b3_overbouw_is_doorgang
                FROM {} g
                LEFT JOIN normal_stats ns USING (underpass_id)
            """).format(target.id, edges.id, geometries.id)
        )
        cursor.execute(
            SQL("ALTER TABLE {} ADD PRIMARY KEY (underpass_id)").format(target.id)
        )
        cursor.execute(
            SQL("CREATE INDEX {} ON {} (b3_overbouw_is_doorgang)").format(
                Identifier(f"{target.table.str}_b3_overbouw_is_doorgang_idx"),
                target.id,
            )
        )
        cursor.execute(SQL("SELECT COUNT(*) FROM {}").format(target.id))
        row = cursor.fetchone()
        if row is None:
            raise ValueError(f"Expected a row count for {target}")
        written = row[0]
    return {"written": written}
