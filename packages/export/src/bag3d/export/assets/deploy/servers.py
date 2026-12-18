"""Deploy 3D BAG to the publication server and perform the final steps of the release"""

import csv
import json
import re
import shlex
import tarfile
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory

from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.server_transfer import ServerTransferResource
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import read_release_identity
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.database import load_sql
from bag3d.common.utils.lineage import (
    INPUTS,
    MaterializationRef,
    artifact_metadata,
    handoff_error,
    select_input,
    sha256_file,
    verify_artifact,
)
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

from bag3d.export.assets.deploy.target import (
    REQUIRED_RELEASE_DIRS,
    REQUIRED_RELEASE_FILES,
    STAGING_RELEASE_FILES,
    Target,
    candidate_layer_map,
    configure_geoserver_layers,
    edition_slug,
    optional_env,
    quote_ident,
    required_env,
)
from bag3d.export.assets.export.metadata import EXPORT_INDEX_FIELDS
from bag3d.export.assets.export.national_geopackage import GEOPACKAGE_MEMBER
from bag3d.export.assets.export.validate import TileResults
from bag3d.export.lineage import (
    PUBLISHED_ASSETS,
    RELEASE_FILES,
    RETIRED_FILES,
    export_artifact_files,
    export_key,
)

logger = get_dagster_logger("deploy")


def selected_release(
    context: AssetExecutionContext,
    metadata: Path,
    release_identity: Path,
    file_store: FileStoreResource,
) -> tuple[dict[str, Path], dict, list[MaterializationRef]]:
    """Resolve the same finalized lineage for direct upload and hosted SSH."""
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
        files.update(export_artifact_files(context, ref))
    files.update((export_dir / "debug").glob("quadtree_level-*.tsv"))
    files.update(
        path for name in STAGING_RELEASE_FILES if (path := export_dir / name).is_file()
    )
    if not all(path.is_relative_to(export_dir) for path in files):
        raise handoff_error(context, f"Selected files are outside {export_dir}")

    paths = release_paths(export_dir, files | {metadata})
    return paths, coverage, [metadata_ref, *refs]


def release_paths(export_dir: Path, files: set[Path]) -> dict[str, Path]:
    selected = {}
    for path in sorted(files):
        if (
            not path.is_file()
            or path.is_symlink()
            or path.resolve() != export_dir.resolve() / path.relative_to(export_dir)
            or ".." in path.parts
        ):
            raise ValueError(f"Unsafe release file {path}")
        relative = path.relative_to(export_dir)
        if relative.parts[0] == "ogc3dtiles":
            relative = Path("cesium3dtiles", *relative.parts[1:])
        key = relative.as_posix()
        if key in selected:
            raise ValueError(f"Duplicate release key {key}")
        selected[key] = path
    return selected


@asset(
    ins={
        "metadata": AssetIn(key_prefix="export"),
        "release_identity": AssetIn(key_prefix="export"),
    },
    deps=[AssetKey(("deploy", "release_tree"))],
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
    paths, coverage, refs = selected_release(
        context, metadata, release_identity, file_store
    )
    archive_name = f"export_{identity.staging_key}"
    output_tarfile = export_dir.parent / f"{archive_name}.tar.gz"
    try:
        with TemporaryDirectory(dir=export_dir.parent) as temp:
            temporary = Path(temp) / output_tarfile.name
            with tarfile.open(temporary, "w:gz") as tar:
                for relative, path in paths.items():
                    tar.add(path, arcname=f"{archive_name}/{relative}", recursive=False)
            for ref in refs:
                export_artifact_files(context, ref)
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
    edition: str,
) -> Path:
    """Transfer and extract the release tree to a remote staging directory.

    The tree is extracted to ``<target_dir>/releases/<edition>`` on the
    publication gateway, the pipeline manifest is enriched with the services
    revision through ``inject-services-version.sh``. All operations are
    idempotent so a retry of identical bytes converges.

    Args:
        server: SSH connection resource for the target server
        compressed_export: Path to the compressed release tree
        target_dir: Base directory on the remote server for file transfers
        edition: Collision-safe edition slug

    Returns:
        Path to the deployment directory on the remote server
    """
    deploy_dir = Path(target_dir) / "releases" / edition
    compressed_file = Path(target_dir) / compressed_export.name
    digest = required_env("BAG3D_SERVICES_ASSET_SHA256")
    revision = required_env("BAG3D_B3D_REVISION")

    operation = "open SSH connection"
    try:
        with server.connection as c:
            c.run("echo connected", hide=True, warn=False)

            operation = f"upload {compressed_export} to {compressed_file}"
            logger.info(
                "Uploading %s to %s:%s", compressed_export, server.host, compressed_file
            )
            c.put(compressed_export, remote=str(target_dir))

            operation = f"create deployment directory {deploy_dir}"
            c.run(f"mkdir -p {shlex.quote(str(deploy_dir))}", warn=False)

            operation = f"extract {compressed_file} into {deploy_dir}"
            logger.info(
                "Extracting %s into %s on %s", compressed_file, deploy_dir, server.host
            )
            c.run(
                f"tar --strip-components=1 -C {shlex.quote(str(deploy_dir))} "
                f"-xzf {shlex.quote(str(compressed_file))}",
                warn=False,
            )

            operation = f"enrich {deploy_dir}/3dbag-manifest.json with services assets {digest} and b3d {revision}"
            c.run(
                f"inject-services-version.sh {shlex.quote(str(deploy_dir))} {shlex.quote(digest)} {shlex.quote(revision)}",
                warn=False,
            )

            operation = "verify the required release files on the gateway"
            required = " && ".join(
                [
                    f"test -f {shlex.quote(str(deploy_dir / name))}"
                    for name in REQUIRED_RELEASE_FILES
                ]
                + [
                    f"test -d {shlex.quote(str(deploy_dir / name))}"
                    for name in REQUIRED_RELEASE_DIRS
                ]
            )
            c.run(f"sh -c {shlex.quote(required)}", warn=False)

            operation = "close SSH connection after extraction"
    except Exception as exc:
        raise RuntimeError(
            f"Could not {operation} on {server.host} for release {edition}. {exc}"
        ) from exc
    return deploy_dir


@asset(
    ins={"release_identity": AssetIn(key_prefix="export")},
)
def transfer_to_publication(
    compressed_export: Path,
    release_identity: Path,
    file_store: FileStoreResource,
    publication_server: ServerTransferResource,
) -> Output[tuple[Path, str]]:
    """Transfer the 3D BAG release tree to the publication gateway for staging."""
    identity = read_release_identity(release_identity)
    edition = _archived_edition(compressed_export)
    if edition != identity.edition:
        raise ValueError(f"Archive edition {edition} differs from {identity.edition}")
    slug = edition_slug(edition)
    deployment = transfer_to_server(
        publication_server,
        compressed_export,
        publication_server.target_dir,
        slug,
    )
    # Match the archive's file manifest against the enriched gateway copy.
    with publication_server.connection as connection:
        connection.get(
            remote=str(deployment / "3dbag-manifest.json"),
            local=str(identity.export_dir(file_store) / "3dbag-manifest.json"),
        )
    return Output(
        (deployment, slug),
        metadata={
            "host": publication_server.host,
            "deployment directory": MetadataValue.path(deployment),
            "remote archive": MetadataValue.path(
                Path(publication_server.target_dir) / compressed_export.name
            ),
            "edition": slug,
            "metadata edition": edition,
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
    transfer_to_publication: tuple[Path, str],
    computation_db: DatabaseResource,
    publication_server: ServerTransferResource,
    publication_db: DatabaseResource,
    specs: Specs3DBAGResource,
) -> Output[list[str]]:
    """
    Load the layers for WFS, WMS to the database on the publication server.
    The layers will be loaded into the schema `webservice_dev` and
    will not be published yet by the geoserver. The publication will
    be done in the `release` job.
    """
    schema = "webservice_dev"
    deploy_dir, edition = transfer_to_publication
    archive = deploy_dir / f"{GEOPACKAGE_MEMBER}.zip"
    dataset = f"/vsizip/{{{archive}}}/{GEOPACKAGE_MEMBER}"
    database = f"{publication_db.host}:{publication_db.port}/{publication_db.dbname}"
    ogrinfo = optional_env("BAG3D_PUBLICATION_OGRINFO", "/usr/bin/ogrinfo")
    ogr2ogr = optional_env("BAG3D_PUBLICATION_OGR2OGR", "/usr/bin/ogr2ogr")
    pg_env = (
        [f"PGPASSWORD={publication_db.password}"] if publication_db.password else []
    )
    psql = [
        "env",
        *pg_env,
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

    def run_remote(command: str, operation: str) -> str:
        logger.info(
            "%s on %s for database %s", operation, publication_server.host, database
        )
        try:
            with publication_server.connection as connection:
                result = connection.run(command, warn=True, hide=True)
        except Exception as exc:
            raise RuntimeError(
                f"{operation} failed on {publication_server.host} for database {database}. {exc}"
            ) from exc

        if not result.ok:
            raise RuntimeError(
                f"{operation} failed on {publication_server.host} for database "
                f"{database} (exit {result.exited}): {result.stderr.strip()[-1500:]}"
            )
        return result.stdout

    def execute_sql(statement: str, operation: str) -> None:
        run_remote(shlex.join([*psql, "-c", statement]), operation)

    def query_sql(statement: str) -> str:
        return shlex.join([*psql, "-t", "-A", "-c", statement])

    layers = [container.name for container in specs.geopackage.containers]
    inventory = run_remote(
        shlex.join(["LC_ALL=C", ogrinfo, "-ro", "-so", dataset]),
        f"Inspect the layer inventory of {archive}",
    )
    observed = re.findall(r"^\d+: (.*?)(?: \(.*\))?$", inventory, re.MULTILINE)
    if "using driver `GPKG' successful." not in inventory or sorted(observed) != sorted(
        layers
    ):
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
                "env",
                *pg_env,
                "PG_USE_COPY=YES",
                ogr2ogr,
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
                "-nln",
                layer,
            ]
        )
        run_remote(cmd, f"Load {layer} from {archive} into {schema}.{layer}")

    lod_layers = ("lod12_2d", "lod13_2d", "lod22_2d")
    serving_tables = [*layers, *lod_layers, "tiles"]
    sql = load_sql(
        filename="webservice_lod.sql",
        query_params={
            name: PostgresTableIdentifier(schema, name)
            for name in (
                "semantics",
                "building_multisurface_lod0",
                "cityobject_hierarchy",
                *lod_layers,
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
        ).rstrip("\r\n"),
    )

    # The LoD tables already have GiST indexes from webservice_lod.sql.
    indexed_lod = ", ".join(f"'{layer}'" for layer in lod_layers)
    gist_sql = (
        "DO $$ DECLARE r record; BEGIN "
        "FOR r IN SELECT f_table_name AS table_name, f_geometry_column AS column_name "
        f"FROM geometry_columns WHERE f_table_schema = '{schema}' "
        f"AND f_table_name NOT IN ({indexed_lod}) LOOP "
        "EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON %I.%I USING gist(%I)', "
        f"'gix_' || r.table_name || '_' || r.column_name, '{schema}', r.table_name, r.column_name); "
        "END LOOP; END $$;"
    )
    execute_sql(gist_sql, f"Create GIST indexes in {schema}")

    grant_usage = f"GRANT USAGE ON SCHEMA {quote_ident(schema)} TO bag_geoserver;"
    grant_select = (
        f"GRANT SELECT ON ALL TABLES IN SCHEMA {quote_ident(schema)} TO bag_geoserver;"
    )
    execute_sql(grant_usage, f"Grant bag_geoserver usage on {schema}")
    execute_sql(
        grant_select,
        f"Grant bag_geoserver read access to tables in {schema}",
    )

    # Verify the candidate: layer counts, bounds, SRIDs and grants.
    layer_counts: dict[str, int] = {}
    verification: dict[str, object] = {"layers": layer_counts, "grants": []}
    for layer in serving_tables:
        count = run_remote(
            query_sql(
                f"SELECT count(*) FROM {quote_ident(schema)}.{quote_ident(layer)}"
            ),
            f"Count {schema}.{layer}",
        ).strip()
        layer_counts[layer] = int(count)
    geom_layer = "lod22_2d"
    extent = run_remote(
        query_sql(
            f"SELECT ST_AsText(ST_Extent(geom)) FROM {quote_ident(schema)}.{quote_ident(geom_layer)}"
        ),
        f"Extent of {schema}.{geom_layer}",
    ).strip()
    srid = run_remote(
        query_sql(
            f"SELECT ST_SRID(geom) FROM {quote_ident(schema)}.{quote_ident(geom_layer)} LIMIT 1"
        ),
        f"SRID of {schema}.{geom_layer}",
    ).strip()
    grants_sql = (
        "SELECT grantee || ':' || has_table_privilege(grantee, "
        f"'{schema}.{geom_layer}', 'SELECT') FROM (VALUES ('bag_geoserver'), "
        "('bag3d_geoserver')) g(grantee)"
    )
    grants = run_remote(
        query_sql(grants_sql),
        f"Grants on {schema}.{geom_layer}",
    ).strip()
    verification["extent"] = extent
    verification["srid"] = int(srid)
    verification["grants"] = grants.splitlines()

    admin = Target()
    bindings = configure_geoserver_layers(
        admin, "bag3d_pg_dev", schema, candidate_layer_map()
    )

    tables = [f"{schema}.{layer}" for layer in serving_tables]
    return Output(
        tables,
        metadata={
            "database": database,
            "schema": schema,
            "edition": edition,
            "layers": MetadataValue.json(layers),
            "tables": MetadataValue.json(tables),
            "verification": MetadataValue.json(verification),
            "geoserver candidate datastore": "bag3d_pg_dev",
            "layer bindings": MetadataValue.json(bindings),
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
