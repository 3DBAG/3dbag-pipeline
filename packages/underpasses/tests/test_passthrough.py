"""Pass-through classification integration tests (PostGIS only)."""

import os
from uuid import uuid4

import pytest
from bag3d.common.types import PostgresTableIdentifier
from psycopg import connect
from psycopg.sql import SQL, Identifier

from bag3d.underpasses.passthrough_workflow import run_passthrough

pytestmark = pytest.mark.integration


@pytest.fixture
def passthrough_tables():
    dsn = os.getenv("BAG3D_UNDERPASSES_TEST_DSN")
    if not dsn:
        pytest.skip("Disposable PostGIS DSN not configured")
    schema = "test_passthrough_" + uuid4().hex
    geometries = PostgresTableIdentifier(schema, "geometries")
    edges = PostgresTableIdentifier(schema, "edges")
    target = PostgresTableIdentifier(schema, "passthrough")
    with connect(dsn) as conn:
        conn.execute(SQL("CREATE SCHEMA {}").format(Identifier(schema)))
        conn.execute(
            SQL(
                "CREATE TABLE {} (underpass_id integer PRIMARY KEY, "
                "identificatie text NOT NULL, geom geometry(Polygon, 28992) NOT NULL)"
            ).format(geometries.id)
        )
        conn.execute(
            SQL(
                "CREATE TABLE {} (edge_id serial PRIMARY KEY, underpass_id integer "
                "NOT NULL, identificatie text NOT NULL, edge_type text NOT NULL, "
                "geom geometry(LineString, 28992) NOT NULL)"
            ).format(edges.id)
        )
        # Single exterior edge -> not pass-through.
        conn.execute(
            SQL(
                "INSERT INTO {} VALUES (1, 'one', ST_MakeEnvelope(0,0,10,10,28992))"
            ).format(geometries.id)
        )
        conn.execute(
            SQL(
                "INSERT INTO {} (underpass_id, identificatie, edge_type, geom) "
                "VALUES (1, 'one', 'exterior', "
                "ST_SetSRID(ST_MakeLine(ST_MakePoint(0,0), ST_MakePoint(10,0)), 28992))"
            ).format(edges.id)
        )
        # Perpendicular exterior edges -> high normal variability -> pass-through.
        conn.execute(
            SQL(
                "INSERT INTO {} VALUES (2, 'two', ST_MakeEnvelope(20,0,30,10,28992))"
            ).format(geometries.id)
        )
        conn.execute(
            SQL(
                "INSERT INTO {} (underpass_id, identificatie, edge_type, geom) VALUES "
                "(2, 'two', 'exterior', ST_SetSRID(ST_MakeLine(ST_MakePoint(20,0), ST_MakePoint(30,0)), 28992)), "
                "(2, 'two', 'exterior', ST_SetSRID(ST_MakeLine(ST_MakePoint(20,0), ST_MakePoint(20,10)), 28992))"
            ).format(edges.id)
        )
        # Parallel exterior edges -> low normal variability -> not pass-through.
        conn.execute(
            SQL(
                "INSERT INTO {} VALUES (3, 'three', ST_MakeEnvelope(40,0,50,10,28992))"
            ).format(geometries.id)
        )
        conn.execute(
            SQL(
                "INSERT INTO {} (underpass_id, identificatie, edge_type, geom) VALUES "
                "(3, 'three', 'exterior', ST_SetSRID(ST_MakeLine(ST_MakePoint(40,0), ST_MakePoint(50,0)), 28992)), "
                "(3, 'three', 'exterior', ST_SetSRID(ST_MakeLine(ST_MakePoint(40,10), ST_MakePoint(50,10)), 28992))"
            ).format(edges.id)
        )
    try:
        yield dsn, geometries, edges, target
    finally:
        with connect(dsn) as conn:
            conn.execute(SQL("DROP SCHEMA {} CASCADE").format(Identifier(schema)))


def test_pass_through_classification(passthrough_tables):
    dsn, geometries, edges, target = passthrough_tables
    stats = run_passthrough(dsn, geometries, edges, target)
    assert stats == {"written": 3}
    with connect(dsn) as conn:
        rows = conn.execute(
            SQL(
                "SELECT underpass_id, b3_overbouw_is_doorgang FROM {} "
                "ORDER BY underpass_id"
            ).format(target.id)
        ).fetchall()
    assert rows == [(1, False), (2, True), (3, False)]
