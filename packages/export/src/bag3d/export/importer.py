"""Standalone publication imports. All object names come from the pinned schema."""

import csv
import gzip
import json
import os
import re
import shutil
import subprocess
from collections.abc import Callable, Iterable
from pathlib import Path
from string import Template
from tempfile import TemporaryDirectory
from typing import LiteralString, cast
from uuid import uuid4

import psycopg
from psycopg import sql

ROOT = Path(__file__).parent
SPEC = json.loads((ROOT / "schema.json").read_text())
LODS = ("lod12_2d", "lod13_2d", "lod22_2d")
SCHEMAS = ("webservice", "cjdb")


def _fetch_one(cursor: psycopg.Cursor) -> tuple:
    row = cursor.fetchone()
    if row is None:
        raise ValueError("Expected a row from the publication database")
    return row


def layer_sql(name: str) -> LiteralString:
    template = Template((ROOT / "sqlfiles" / f"webservice_{name}.sql").read_text())
    tables = [*SPEC["layers"], *LODS, "export_index", "validate_compressed_files"]
    statement = template.safe_substitute(
        {k: "webservice_dev." + k for k in tables}, new_table="webservice_dev.tiles"
    )
    # Both the SQL templates and schema names ship with this package.
    return cast(LiteralString, statement)


def load_webservice(
    db: psycopg.Connection, directory: Path, expected_tiles: int
) -> dict:
    """Load verified local files. The connection uses libpq's PG* environment."""
    dataset = f"/vsizip/{{{directory / '3dbag_nl.gpkg.zip'}}}/3dbag_nl.gpkg"
    layers = SPEC["layers"]
    inventory = subprocess.check_output(["ogrinfo", "-ro", "-so", dataset], text=True)
    observed = re.findall(r"^\d+: (.*?)(?: \(.*\))?$", inventory, re.MULTILINE)
    if "using driver `GPKG' successful." not in inventory or sorted(observed) != sorted(
        layers
    ):
        raise ValueError(f"Unexpected GeoPackage inventory: {observed}")
    db.execute(
        "DROP SCHEMA IF EXISTS webservice_dev CASCADE; CREATE SCHEMA webservice_dev"
    )
    for layer, kind in layers.items():
        options = (
            []
            if kind == "hierarchy"
            else ["-lco", "FID=id", "-lco", "GEOMETRY_NAME=geom"]
        )
        subprocess.run(
            [
                "ogr2ogr",
                "-update",
                "-gt",
                "65536",
                "-lco",
                "SPATIAL_INDEX=NONE",
                "-lco",
                "FID64=YES",
                *options,
                "-f",
                "PostgreSQL",
                "PG:active_schema=webservice_dev",
                dataset,
                layer,
                "-nln",
                layer,
            ],
            env={**os.environ, "PG_USE_COPY": "YES"},
            check=True,
        )
    db.execute(layer_sql("lod"))
    db.execute(layer_sql("tiles_intermediary"))
    for name in ("export_index", "validate_compressed_files"):
        with (directory / f"{name}.csv").open("rb") as source:
            columns = next(csv.reader([source.readline().decode()]))
            if columns != SPEC[name]:
                raise ValueError(f"Unexpected columns for {name}")
            statement = sql.SQL("COPY {} ({}) FROM STDIN CSV").format(
                sql.Identifier("webservice_dev", name),
                sql.SQL(",").join(map(sql.Identifier, columns)),
            )
            with db.cursor().copy(statement) as copy:
                while data := source.read(1024 * 1024):
                    copy.write(data)
    db.execute(layer_sql("tiles"))
    for name, column in db.execute(
        "SELECT f_table_name, f_geometry_column FROM geometry_columns WHERE f_table_schema='webservice_dev'"
    ):
        if name not in LODS:
            db.execute(
                sql.SQL("CREATE INDEX ON webservice_dev.{} USING gist ({})").format(
                    sql.Identifier(name), sql.Identifier(column)
                )
            )
    db.execute(
        "GRANT USAGE ON SCHEMA webservice_dev TO bag_geoserver, bag3d_geoserver; GRANT SELECT ON ALL TABLES IN SCHEMA webservice_dev TO bag_geoserver, bag3d_geoserver"
    )
    counts = {
        name: _fetch_one(
            db.execute(
                sql.SQL("SELECT count(*) FROM webservice_dev.{}").format(
                    sql.Identifier(name)
                )
            )
        )[0]
        for name in (*layers, *LODS, "tiles")
    }
    extent, srid, granted = _fetch_one(
        db.execute("""SELECT ST_AsText(ST_Extent(geom)), bool_and(ST_SRID(geom)=28992),
        has_table_privilege('bag_geoserver','webservice_dev.lod22_2d','SELECT')
        FROM webservice_dev.lod22_2d""")
    )
    if not extent or not srid or not granted or counts["tiles"] != expected_tiles:
        raise ValueError(f"Invalid webservice candidate: {counts}, {extent}")
    return {"rows": counts, "extent": extent}


def convert_tile(tile: Path, cjio: str) -> Path:
    plain = tile.with_suffix("")
    with gzip.open(tile, "rb") as source, plain.open("xb") as target:
        shutil.copyfileobj(source, target, 1024 * 1024)
    output = plain.with_suffix(".jsonl")
    subprocess.run([cjio, str(plain), "export", "jsonl", str(output)], check=True)
    return output


def import_tiles(
    tiles: Iterable[str],
    fetch: Callable[[str, Path], Path | None],
    load: Callable[[Path], None],
    cjio: str = "cjio",
) -> None:
    for key in tiles:
        with TemporaryDirectory(prefix="cjdb-") as directory:
            tile = Path(directory) / Path(key).name
            fetch(key, tile)
            load(convert_tile(tile, cjio))


def load_cjdb(
    db: psycopg.Connection,
    tiles: list[str],
    fetch: Callable[[str, Path], Path | None],
    sample: str,
    expected: int,
) -> int:
    from cjdb.modules.importer import Importer
    from sqlalchemy import create_engine

    db.execute("DROP SCHEMA IF EXISTS cjdb_dev CASCADE; CREATE SCHEMA cjdb_dev")
    engine = create_engine("postgresql+psycopg2://")

    def load(path: Path) -> None:
        with Importer(
            engine=engine,
            filepath=str(path),
            db_schema="cjdb_dev",
            input_srid=None,
            indexed_attributes=[],
            partial_indexed_attributes=[],
            ignore_repeated_file=True,
            overwrite=False,
            transform=False,
            clustering=False,
        ) as importer:
            importer.run_import()

    try:
        import_tiles(tiles, fetch, load)
    finally:
        engine.dispose()
    db.execute(
        "GRANT USAGE ON SCHEMA cjdb_dev TO bag3d_cjdb; GRANT SELECT ON ALL TABLES IN SCHEMA cjdb_dev TO bag3d_cjdb"
    )
    count, found, granted = _fetch_one(
        db.execute(
            """SELECT count(*), bool_or(object_id=%s AND type='Building'),
        has_table_privilege('bag3d_cjdb','cjdb_dev.city_object','SELECT')
        FROM cjdb_dev.city_object""",
            (sample,),
        )
    )
    if count != expected or not found or not granted:
        raise ValueError(
            f"CJDB validation failed for {sample} ({count} objects, expected {expected})"
        )
    return count


def installed(db: psycopg.Connection, edition: str) -> bool:
    for name in SCHEMAS:
        if not _fetch_one(
            db.execute("SELECT to_regclass(%s)", (name + "._publication_edition",))
        )[0]:
            return False
        rows = db.execute(
            sql.SQL("SELECT edition FROM {}._publication_edition").format(
                sql.Identifier(name)
            )
        ).fetchall()
        if rows != [(edition,)]:
            return False
    return True


def activate(db: psycopg.Connection, edition: str) -> None:
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtext('3dbag_publication_swap'))")
        if installed(db, edition):
            return
        suffix = uuid4().hex
        for name in SCHEMAS:
            candidate = sql.Identifier(name + "_dev")
            db.execute(
                sql.SQL(
                    "CREATE TABLE {}._publication_edition (edition text NOT NULL)"
                ).format(candidate)
            )
            db.execute(
                sql.SQL("INSERT INTO {}._publication_edition VALUES (%s)").format(
                    candidate
                ),
                (edition,),
            )
            if _fetch_one(db.execute("SELECT to_regnamespace(%s)", (name,)))[0]:
                db.execute(
                    sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(
                        sql.Identifier(name),
                        sql.Identifier(name + "_archive_" + suffix),
                    )
                )
            db.execute(
                sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(
                    candidate, sql.Identifier(name)
                )
            )
