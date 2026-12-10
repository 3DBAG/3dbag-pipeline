"""Deploy 3D BAG to the publication server and perform the final steps of the release"""

import csv
import json
import re
import shlex
import tarfile
from tempfile import TemporaryDirectory
from collections.abc import Callable
from pathlib import Path

from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.server_transfer import ServerTransferResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import read_release_identity
from bag3d.common.utils.lineage import (
    INPUTS,
    MaterializationRef,
    artifact_metadata,
    handoff_error,
    select_input,
    sha256_file,
    verify_artifact,
)
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.database import load_sql
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    MetadataValue,
    Output,
    asset,
    get_dagster_logger,
)
from psycopg.conninfo import make_conninfo

from bag3d.export.assets.export.metadata import EXPORT_INDEX_FIELDS
from bag3d.export.assets.export.national_geopackage import GEOPACKAGE_MEMBER
from bag3d.export.assets.export.validate import TileResults
from bag3d.export.lineage import (
    PUBLISHED_ASSETS,
    RELEASE_FILES,
    RETIRED_FILES,
    export_key,
)

logger = get_dagster_logger("deploy")


@asset(
    ins={
        "metadata": AssetIn(key_prefix="export"),
        "release_identity": AssetIn(key_prefix="export"),
    }
)
def compressed_export(
    context: AssetExecutionContext,
    metadata: Path,
    release_identity: Path,
    file_store: FileStoreResource,
) -> Output[Path]:
    """Package the selected release outputs after checking the final publication record."""
    identity = read_release_identity(release_identity)
    export_dir = identity.export_dir(file_store)
    if metadata != export_dir / "metadata.json":
        raise handoff_error(
            context, f"Metadata {metadata} does not belong to {export_dir}"
        )
    # The release inventory is fixed: a staging directory must contain every
    # release file and no retired file (e.g. a stale metadata.gpkg).
    retired_present = sorted(
        name for name in RETIRED_FILES if (export_dir / name).exists()
    )
    if retired_present:
        raise handoff_error(
            context,
            f"Retired files are present in {export_dir}: {retired_present}. "
            "Remove them before packaging the release.",
        )
    missing_release_files = sorted(
        name for name in RELEASE_FILES if not (export_dir / name).is_file()
    )
    if missing_release_files:
        raise handoff_error(
            context,
            f"Missing required release artifacts in {export_dir}: "
            f"{missing_release_files}. Rerun the export stage for this release.",
        )
    coverage_path = export_dir / "validation_coverage.json"
    coverage = json.loads(coverage_path.read_text(encoding="utf-8"))
    publishable_failures = coverage.get("validation failures by format", {})
    if any(publishable_failures.values()):
        logger.warning(
            "Release %s has validation failures that are packaged explicitly in %s: %s",
            identity.edition,
            coverage_path,
            publishable_failures,
        )
    metadata_ref = select_input(context, export_key("metadata"))
    verify_artifact(context, metadata_ref, metadata)
    citation = json.loads(metadata.read_text(encoding="utf-8"))["identificationInfo"][
        "citation"
    ]
    if (citation["edition"], citation["identifier"]) != (
        identity.edition,
        identity.uuid,
    ):
        raise handoff_error(
            context, "Packaged metadata edition or UUID differs from release identity"
        )
    receipt_path = (
        file_store.path / "release-state" / f"metadata-{identity.release_key}.json"
    )
    if not receipt_path.is_file():
        raise handoff_error(
            context, f"Missing finalized release state at {receipt_path}"
        )
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if receipt["metadata sha256"] != sha256_file(metadata):
        raise handoff_error(
            context, f"Final metadata differs from release state at {receipt_path}"
        )
    final_event = metadata_ref.resolve(context.instance).asset_materialization
    assert final_event is not None
    if final_event.metadata[INPUTS].value != receipt["references"]:
        raise handoff_error(
            context, f"Final metadata references differ from {receipt_path}"
        )
    refs = [MaterializationRef(**record) for record in receipt["references"]]
    if {tuple(ref.asset_key) for ref in refs} != {
        ("export", name) for name in PUBLISHED_ASSETS
    }:
        raise handoff_error(context, "Incomplete references in finalized release state")

    # Package the exact selected archive files. The tiles directory can still contain
    # artifacts from earlier exports of a different distribution grid.
    files = set()
    for ref in refs:
        files.update(verify_artifact(context, ref))
    files.update((export_dir / "debug").glob("quadtree_level-*.tsv"))
    flatgeobuf = export_dir / "tile_index.fgb"
    if flatgeobuf.is_file():
        files.add(flatgeobuf)
    if not all(path.is_relative_to(export_dir) for path in files):
        raise handoff_error(context, f"Selected files are outside {export_dir}")

    archive_name = f"export_{identity.staging_key}"
    output_tarfile = export_dir.parent / f"{archive_name}.tar.gz"
    try:
        with TemporaryDirectory(dir=export_dir.parent) as temp:
            temporary = Path(temp) / output_tarfile.name
            with tarfile.open(temporary, "w:gz") as tar:
                tar.add(metadata, arcname=f"{archive_name}/metadata.json")
                for path in sorted(files):
                    tar.add(
                        path,
                        arcname=f"{archive_name}/{path.relative_to(export_dir)}",
                        recursive=False,
                    )
            for ref in [metadata_ref, *refs]:
                verify_artifact(context, ref)
            temporary.replace(output_tarfile)
    except (OSError, tarfile.TarError) as exc:
        raise RuntimeError(
            f"Could not archive release {identity.release_key} from {export_dir}"
        ) from exc
    return Output(
        output_tarfile,
        metadata={
            "size [Gb]": output_tarfile.stat().st_size * 1e-9,
            "artifact path": MetadataValue.path(output_tarfile),
            **artifact_metadata(output_tarfile),
            "source directory": MetadataValue.path(export_dir),
            "release": identity.edition,
            "UUID": identity.uuid,
            "validation coverage": MetadataValue.json(coverage),
        },
    )


def _archived_edition(archive: Path) -> str:
    with tarfile.open(archive, "r|gz") as tar:
        for member in tar:
            path = Path(member.name)
            if (
                member.isfile()
                and len(path.parts) == 2
                and path.name == "metadata.json"
            ):
                stream = tar.extractfile(member)
                assert stream is not None
                with stream:
                    edition = json.load(stream)["identificationInfo"]["citation"][
                        "edition"
                    ]
                if (
                    not isinstance(edition, str)
                    or edition in {".", ".."}
                    or not re.fullmatch(r"[A-Za-z0-9._~-]+", edition)
                ):
                    raise ValueError(f"Invalid edition in {archive}: {edition!r}")
                return edition
    raise ValueError(f"Missing release metadata in {archive}")


def transfer_to_server(
    server: ServerTransferResource,
    compressed_export: Path,
    target_dir: str,
) -> tuple[Path, Path]:
    """Transfer and extract export file to a remote server.

    Args:
        server: SSH connection resource for the target server
        compressed_export: Path to the compressed export file
        target_dir: Base directory on remote server for deployment

    Returns:
        (Path to the deployment directory on the remote server, Path to the compressed export on the remote server)

    Raises:
        RuntimeError: If the connection, transfer or extraction fails.
    """

    version = _archived_edition(compressed_export)
    deploy_dir = Path(target_dir) / version
    compressed_file = Path(target_dir) / compressed_export.name

    operation = "open SSH connection"
    try:
        with server.connection as c:
            c.run("echo connected", hide=True, warn=False)

            operation = f"upload {compressed_export} to {compressed_file}"
            logger.info(
                "Uploading %s to %s:%s", compressed_export, server.host, compressed_file
            )
            c.put(compressed_export, remote=target_dir)

            operation = f"create deployment directory {deploy_dir}"
            c.run(f"mkdir -p {shlex.quote(str(deploy_dir))}", warn=False)

            operation = f"extract {compressed_file} into {deploy_dir}"
            logger.info(
                "Extracting %s into %s on %s", compressed_file, deploy_dir, server.host
            )
            c.run(
                f"tar --strip-components=1 -C {shlex.quote(str(deploy_dir))} -xzf {shlex.quote(str(compressed_file))}",
                warn=False,
            )

            operation = "close SSH connection after extraction"
    except Exception as exc:
        raise RuntimeError(
            f"Could not {operation} on {server.host} for release {version}. {exc}"
        ) from exc
    return deploy_dir, compressed_file


@asset
def transfer_to_publication(
    compressed_export: Path,
    publication_server: ServerTransferResource,
) -> Output[tuple[Path, Path]]:
    """Transfer the 3D BAG export to the publication server for public downloads and webservices."""
    deployment = transfer_to_server(
        publication_server,
        compressed_export,
        publication_server.target_dir,
    )
    deploy_dir, compressed_file = deployment
    return Output(
        deployment,
        metadata={
            "host": publication_server.host,
            "deployment directory": MetadataValue.path(deploy_dir),
            "remote archive": MetadataValue.path(compressed_file),
        },
    )


def _copy_columns(filename: str, header: str) -> list[str]:
    """Validate the CSV header against the single header the export emits.

    The names and their order must match the producer exactly; anything else
    (unknown, duplicate, missing, or reordered columns) is rejected.
    """
    columns = next(csv.reader([header]))
    if filename == "export_index.csv":
        expected = EXPORT_INDEX_FIELDS
    else:
        expected = TileResults().fieldnames()
    if columns != expected:
        raise ValueError(f"Unsupported CSV columns in {filename}: {columns}")
    return columns


def _copy_sql(table: PostgresTableIdentifier, filepath: Path, header: str) -> str:
    columns = ", ".join(_copy_columns(filepath.name, header))
    path_literal = str(filepath).replace("'", "''")
    return rf"\copy {table} ({columns}) FROM '{path_literal}' CSV HEADER"


@asset(
    deps={AssetKey(("deploy", "transfer_to_publication"))},
)
def webservice_publication(
    transfer_to_publication: tuple[Path, Path],
    computation_db: DatabaseResource,
    publication_server: ServerTransferResource,
    publication_db: DatabaseResource,
    specs: Specs3DBAGResource,
) -> Output[tuple[str, str, str, str]]:
    """
    Load the layers for WFS, WMS to the database on the publication server.
    The layers will be loaded into the schema `webservice_dev` and
    will not be published yet by the geoserver. The publication will
    be done in the `release` job.
    """
    schema = "webservice_dev"
    deploy_dir, _ = transfer_to_publication
    archive = deploy_dir / f"{GEOPACKAGE_MEMBER}.zip"
    dataset = f"/vsizip/{{{archive}}}/{GEOPACKAGE_MEMBER}"
    database = f"{publication_db.host}:{publication_db.port}/{publication_db.dbname}"
    psql = [
        "psql",
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "--dbname",
        publication_db.dbname,
        "--port",
        str(publication_db.port),
        "--host",
        publication_db.host,
        "--user",
        publication_db.user,
    ]

    def run_remote(command: str, operation: str, *, hide: bool = False) -> str:
        logger.info(
            "%s on %s for database %s", operation, publication_server.host, database
        )
        try:
            with publication_server.connection as connection:
                return connection.run(command, warn=False, hide=hide).stdout
        except Exception as exc:
            raise RuntimeError(
                f"{operation} failed on {publication_server.host} for database {database}. {exc}"
            ) from exc

    def execute_sql(statement: str, operation: str) -> None:
        run_remote(shlex.join([*psql, "-c", statement]), operation)

    layers = [container.name for container in specs.geopackage.containers]
    inventory = json.loads(
        run_remote(
            shlex.join(
                [
                    "/opt/bin/ogrinfo",
                    "-ro",
                    "-json",
                    "-so",
                    "-al",
                    "-nocount",
                    "-noextent",
                    dataset,
                ]
            ),
            f"Inspect the layer inventory of {archive}",
            hide=True,
        )
    )
    observed = [layer["name"] for layer in inventory["layers"]]
    if inventory["driverShortName"] != "GPKG" or sorted(observed) != sorted(layers):
        raise ValueError(
            f"Publication archive {archive} has layers {sorted(observed)}. "
            f"Expected the GeoPackage projection {sorted(layers)}."
        )

    sql = f"drop schema if exists {schema} cascade; create schema {schema};"
    execute_sql(sql, f"Recreate staging schema {schema}")

    pg_dataset = (
        "PG:"
        + make_conninfo(
            dbname=publication_db.dbname,
            port=publication_db.port,
            host=publication_db.host,
            user=publication_db.user,
        )
        + f" active_schema={schema}"
    )
    for container in specs.geopackage.containers:
        layer = container.name
        layer_options = ["-lco", "FID64=YES"]
        if container.kind != "hierarchy":
            layer_options += ["-lco", "FID=id", "-lco", "GEOMETRY_NAME=geom"]
        cmd = shlex.join(
            [
                "PG_USE_COPY=YES",
                "/opt/bin/ogr2ogr",
                "-update",
                "-gt",
                "65536",
                "-lco",
                "SPATIAL_INDEX=NONE",
                *layer_options,
                "-f",
                "PostgreSQL",
                pg_dataset,
                dataset,
                layer,
            ]
        )
        run_remote(cmd, f"Load {layer} from {archive} into {schema}.{layer}")

    sql = load_sql(
        filename="webservice_lod.sql",
        query_params={
            name: PostgresTableIdentifier(schema, name)
            for name in (
                "semantics",
                "building_multisurface_lod0",
                "cityobject_hierarchy",
                "lod12_2d",
                "lod13_2d",
                "lod22_2d",
            )
        },
    )
    sql = computation_db.connection.print_query(sql)
    execute_sql(sql, f"Build LoD tables in {schema}")

    _load_webservice_tiles(
        deploy_dir,
        schema,
        computation_db,
        execute_sql,
        lambda filepath: run_remote(
            shlex.join(["head", "-n", "1", "--", str(filepath)]),
            f"Read CSV header of {filepath}",
            hide=True,
        ).rstrip("\r\n"),
    )

    grant_usage = f"GRANT USAGE ON SCHEMA {schema} TO bag_geoserver;"
    grant_select = f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO bag_geoserver;"

    execute_sql(grant_usage, f"Grant bag_geoserver usage on {schema}")
    execute_sql(grant_select, f"Grant bag_geoserver read access to tables in {schema}")

    tables = (
        f"{schema}.lod12_2d",
        f"{schema}.lod13_2d",
        f"{schema}.lod22_2d",
        f"{schema}.tiles",
    )
    return Output(
        tables,
        metadata={
            "database": database,
            "schema": schema,
            "tables": MetadataValue.json(list(tables)),
            "source archive": MetadataValue.path(archive),
        },
    )


def _load_webservice_tiles(
    deploy_dir: Path,
    schema: str,
    computation_db: DatabaseResource,
    execute_sql: Callable[[str, str], None],
    read_header: Callable[[Path], str],
) -> None:
    """Load release CSVs and build the public tile layer."""
    # Create the intermediary export_index and validate_compressed_files tables so that they can be populated from the CSV files
    export_index = PostgresTableIdentifier(schema, "export_index")
    validate_compressed_files = PostgresTableIdentifier(
        schema, "validate_compressed_files"
    )
    sql = load_sql(
        filename="webservice_tiles_intermediary.sql",
        query_params={
            "export_index": export_index,
            "validate_compressed_files": validate_compressed_files,
        },
    )
    sql = computation_db.connection.print_query(sql)
    execute_sql(sql, f"Create tile index and validation tables in {schema}")

    # Load the CSV files into the intermediary tables
    for filename, table in (
        ("export_index.csv", export_index),
        ("validate_compressed_files.csv", validate_compressed_files),
    ):
        filepath = deploy_dir / filename
        header = read_header(filepath)
        execute_sql(_copy_sql(table, filepath, header), f"Load {filepath} into {table}")

    # Create the public 'tiles' table
    tiles = PostgresTableIdentifier(schema, "tiles")
    sql = load_sql(
        filename="webservice_tiles.sql",
        query_params={
            "new_table": tiles,
            "export_index": export_index,
            "validate_compressed_files": validate_compressed_files,
        },
    )
    sql = computation_db.connection.print_query(sql)
    execute_sql(sql, f"Build the webservice tiles table {tiles}")
