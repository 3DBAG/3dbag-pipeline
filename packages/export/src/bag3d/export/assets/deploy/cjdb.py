"""Load the exported CityJSON features into a candidate cjdb schema.

The API reads the CityJSON database (``cjdb.city_object``) through the
``cjdb`` package's exporter. This asset converts each exported tile
CityJSON file to the JSONL feature stream the ``cjdb`` importer consumes,
imports it into the candidate schema ``cjdb_dev`` with the required indexes,
and grants the reader role access. The candidate is promoted transactionally
with the webservice schemas by the ``release`` job.
"""

import gzip
import shlex
import subprocess
import tempfile
from pathlib import Path

from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.executables import ValidationResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.server_transfer import ServerTransferResource
from bag3d.common.resources.version import read_release_identity
from dagster import AssetIn, AssetKey, MetadataValue, Output, asset, get_dagster_logger

from bag3d.export.assets.deploy.target import (
    open_pg_tunnel,
    quote_ident,
)

logger = get_dagster_logger("deploy.cjdb")

CANDIDATE_SCHEMA = "cjdb_dev"
READER_ROLE = "bag3d_cjdb"


@asset(
    ins={"release_identity": AssetIn(key_prefix="export")},
    deps=[
        AssetKey(("export", "reconstruction_output_cityjson")),
        AssetKey(("export", "compressed_tiles")),
        AssetKey(("export", "export_index")),
        AssetKey(("deploy", "transfer_to_publication")),
    ],
)
def cjdb_publication(
    release_identity: Path,
    file_store: FileStoreResource,
    validation: ValidationResource,
    publication_server: ServerTransferResource,
    publication_db: DatabaseResource,
) -> Output[dict[str, object]]:
    """Import the generated CityJSON tiles into candidate schema ``cjdb_dev``.

    The import runs in this container against the internal publication PostGIS
    through an SSH tunnel via the publication gateway (the gateway is the only
    address that resolves the internal ``postgis`` host).
    """
    identity = read_release_identity(release_identity)
    edition = identity.edition
    export_dir = identity.export_dir(file_store)
    tiles_dir = export_dir / "tiles"
    cityjson_tiles = sorted(tiles_dir.rglob("*.city.json.gz"))
    if not cityjson_tiles:
        raise RuntimeError(f"no *.city.json.gz tiles found under {tiles_dir}")

    cjio = validation.exes["cjio"]
    psql = (
        f"PGPASSWORD={shlex.quote(publication_db.password or '')} psql "
        f"--dbname {publication_db.dbname} --port {publication_db.port} "
        f"--host {publication_db.host} --user {publication_db.user}"
    )

    def run_remote(command: str, operation: str) -> str:
        try:
            with publication_server.connection as connection:
                result = connection.run(command, warn=True, hide=True)
        except Exception as exc:
            raise RuntimeError(f"{operation} failed on the gateway. {exc}") from exc
        if not result.ok:
            raise RuntimeError(
                f"{operation} failed on the gateway (exit {result.exited}): "
                f"{result.stderr.strip()[-1500:]}"
            )
        return result.stdout

    run_remote(
        f"{psql} -c {shlex.quote(f'drop schema if exists {quote_ident(CANDIDATE_SCHEMA)} cascade; create schema {quote_ident(CANDIDATE_SCHEMA)};')}",
        f"Recreate candidate schema {CANDIDATE_SCHEMA}",
    )

    # Convert every tile CityJSON to the JSONL stream the cjdb importer reads.
    jsonl_paths: list[Path] = []
    with tempfile.TemporaryDirectory(prefix="cjdb-import-") as tmp:
        tmp_dir = Path(tmp)
        for tile in cityjson_tiles:
            plain = tmp_dir / tile.name.removesuffix(".gz")
            with gzip.open(tile, "rb") as source, plain.open("wb") as target:
                target.write(source.read())
            jsonl = plain.with_suffix(".jsonl")
            result = subprocess.run(
                [cjio, str(plain), "export", "jsonl", str(jsonl)],
                check=False,
                capture_output=True,
                text=True,
            )
            if result.returncode != 0:
                raise RuntimeError(
                    f"cjio could not convert {tile} to JSONL: {result.stderr[-1000:]}"
                )
            jsonl_paths.append(jsonl)

        tunnel = open_pg_tunnel(publication_server, publication_db)
        try:
            from cjdb.modules.importer import Importer
            from cjdb.modules.utils import get_db_engine

            engine = get_db_engine(
                publication_db.user,
                publication_db.password or "",
                "127.0.0.1",
                15432,
                publication_db.dbname,
            )
            for jsonl in jsonl_paths:
                with Importer(
                    engine=engine,
                    filepath=str(jsonl),
                    db_schema=CANDIDATE_SCHEMA,
                    input_srid=None,
                    indexed_attributes=[],
                    partial_indexed_attributes=[],
                    ignore_repeated_file=True,
                    overwrite=False,
                    transform=False,
                    clustering=False,
                ) as importer:
                    importer.run_import()
                logger.info("Imported %s into %s", jsonl.name, CANDIDATE_SCHEMA)
        finally:
            tunnel.terminate()
            tunnel.wait(timeout=10)

    # Reader grants on the candidate schema.
    grants = (
        f"GRANT USAGE ON SCHEMA {quote_ident(CANDIDATE_SCHEMA)} TO {READER_ROLE}; "
        f"GRANT SELECT ON ALL TABLES IN SCHEMA {quote_ident(CANDIDATE_SCHEMA)} TO {READER_ROLE};"
    )
    run_remote(
        f"{psql} -c {shlex.quote(grants)}", f"Grant {READER_ROLE} on {CANDIDATE_SCHEMA}"
    )

    # Verify: object count and one real BAG identifier from the export.
    count = run_remote(
        f"{psql} -t -A -c {shlex.quote(f'SELECT count(*) FROM {quote_ident(CANDIDATE_SCHEMA)}.city_object')}",
        f"Count {CANDIDATE_SCHEMA}.city_object",
    ).strip()
    features_csv = export_dir / "reconstructed_features.csv"
    import csv as csv_module

    with features_csv.open("r", newline="", encoding="utf-8") as stream:
        first_id = next(csv_module.DictReader(stream))["id"]
    db_object_sql = (
        "SELECT object_id || '|' || type || '|' || "
        "(geometry->>'lod') "
        f"FROM {quote_ident(CANDIDATE_SCHEMA)}.city_object "
        f"WHERE object_id = '{first_id}' LIMIT 1"
    )
    db_object = run_remote(
        f"{psql} -t -A -c {shlex.quote(db_object_sql)}",
        f"Fetch {first_id} from {CANDIDATE_SCHEMA}.city_object",
    ).strip()

    return Output(
        {
            "schema": CANDIDATE_SCHEMA,
            "edition": edition,
            "imported tiles": len(cityjson_tiles),
            "city objects": int(count),
            "shared BAG id": first_id,
            "db object": db_object,
            "reader": READER_ROLE,
        },
        metadata={
            "schema": CANDIDATE_SCHEMA,
            "edition": edition,
            "imported tiles": len(cityjson_tiles),
            "city objects": int(count),
            "shared BAG id": first_id,
            "db object": MetadataValue.text(db_object),
            "reader grants": READER_ROLE,
        },
    )
