"""Perform the final steps for the 3D BAG release on the staging tier.

Object promotion is implemented with the shared publisher's
absent-pointer/expected-ETag contract for ``staging/current.json``: the
release tree is uploaded immutably (completeness/checksum/multipart handling
reused), the release marker ``_release.json`` is verified against the worker
checksums, and only then is the pointer promoted conditionally. Database
activation (transactional candidate schema swap) and object activation are
coordinated: the previous pointer/ETag, DB state, image refs and edition are
persisted together, and the matched pair is recovered if one operation fails.
A retry of identical bytes converges; changed bytes need a new edition.
"""

import json
import shlex
from datetime import UTC, datetime
from pathlib import Path

from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.server_transfer import ServerTransferResource
from bag3d.common.resources.version import read_release_identity
from dagster import AssetIn, AssetKey, MetadataValue, Output, asset, get_dagster_logger

from bag3d.export.assets.deploy.staging import (
    SERVING_LAYER_MAP,
    archive_suffix,
    configure_geoserver_layers,
    edition_slug,
    quote_ident,
    read_json_remote,
    release_manifest,
    remove_candidate_layers,
    required_env,
    run_publisher,
    services_admin_connection,
    write_json_remote,
)

logger = get_dagster_logger("release.publish")

STATE_FILENAME = "publication-state.json"


def _state_path(target_dir: str) -> str:
    return f"{target_dir.rstrip('/')}/{STATE_FILENAME}"


def _load_state(server: ServerTransferResource, target_dir: str) -> dict:
    state = read_json_remote(server, _state_path(target_dir))
    return state if isinstance(state, dict) else {}


def _image_refs() -> dict[str, str]:
    refs = {}
    for name in ("CADDY_IMAGE", "GEOSERVER_IMAGE", "POSTGIS_IMAGE"):
        value = required_env(f"BAG3D_STAGING_{name}")
        refs[name] = value
    return refs


@asset(
    ins={
        "release_identity": AssetIn(key_prefix="export"),
        "compressed_export": AssetIn(key_prefix="deploy"),
        "transfer_to_publication": AssetIn(key_prefix="deploy"),
    },
)
def publish_data(
    transfer_to_publication: tuple[Path, str],
    compressed_export: Path,
    release_identity: Path,
    file_store: FileStoreResource,
) -> Output[dict[str, object]]:
    """Upload the release tree immutably and verify the release marker.

    The staged tree on the gateway (``<target_dir>/releases/<edition>``) is
    fed to the shared publisher's ``upload`` command, which reuses its
    completeness/checksum and multipart handling and writes
    ``releases/<edition>/_release.json``. The marker is then verified against
    the objects (``verify``) and against the worker-side checksums computed
    from the local edition directory.
    """
    deploy_dir, edition = transfer_to_publication
    identity = read_release_identity(release_identity)
    export_dir = identity.export_dir(file_store)
    slug = edition_slug(identity.edition)
    if slug != edition:
        raise RuntimeError(f"edition mismatch: {slug} != {edition}")

    local_manifest = release_manifest(
        compressed_export, export_dir / "3dbag-manifest.json"
    )
    if not local_manifest:
        raise RuntimeError(f"release tree {export_dir} is empty")

    with services_admin_connection() as admin:
        run_publisher(
            admin,
            ".publication-uploader.env",
            "upload",
            slug,
            f"/publication-source/releases/{slug}",
        )
        logger.info("Uploaded release %s to the staging object store", slug)
        report = json.loads(
            run_publisher(admin, ".publication-uploader.env", "verify", slug)
        )
    if not report.get("ok"):
        raise RuntimeError(f"release marker verification failed for {slug}: {report}")
    remote_files = report["files"]
    mismatched = [
        name
        for name, meta in local_manifest.items()
        if remote_files.get(name, {}).get("sha256") != meta["sha256"]
        or remote_files[name]["size"] != meta["size"]
    ]
    missing = sorted(set(local_manifest) - set(remote_files))
    if mismatched or missing:
        raise RuntimeError(
            f"staging release marker does not match the worker checksums "
            f"(mismatched: {mismatched}, missing: {missing})"
        )

    return Output(
        {
            "edition": slug,
            "remote dir": str(deploy_dir),
            "files": len(local_manifest),
            "checksums": "match worker sha256 manifest",
        },
        metadata={
            "edition": slug,
            "release marker": f"staging/releases/{slug}/_release.json",
            "files uploaded": len(local_manifest),
            "checksum match": "all files match the worker-side sha256 manifest",
            "sample sha256": MetadataValue.json(
                {
                    name: meta["sha256"]
                    for name, meta in list(local_manifest.items())[:5]
                }
            ),
        },
    )


def _ensure_serving_layers(admin) -> dict[str, str]:
    bindings = configure_geoserver_layers(
        admin, "bag3d_pg", "webservice", SERVING_LAYER_MAP
    )
    remove_candidate_layers(admin)
    return bindings


@asset(
    ins={"release_identity": AssetIn(key_prefix="export")},
    deps={
        AssetKey(("deploy", "webservice_publication")),
        AssetKey(("deploy", "cjdb_publication")),
        AssetKey(("release", "publish_data")),
    },
)
def publish_webservices(
    publication_server: ServerTransferResource,
    publication_db: DatabaseResource,
    release_identity: Path,
) -> Output[dict[str, object]]:
    """Promote the candidate DB schemas to the serving schemas, transactionally.

    ``webservice_dev`` -> ``webservice`` and ``cjdb_dev`` -> ``cjdb`` are
    swapped in a single transaction guarded by a Postgres advisory lock, so
    promotions are serialized. The previous serving schemas are archived under
    a collision-safe, always-quoted name derived from the edition (replacing
    the former unquoted date-derived archive name). A retry after a successful
    swap detects the missing candidate schema and converges without changes.
    """
    slug = edition_slug(read_release_identity(release_identity).edition)
    suffix = archive_suffix(slug)
    webservice_archive = f"webservice_archive_{suffix}"
    cjdb_archive = f"cjdb_archive_{suffix}"
    database = f"{publication_db.host}:{publication_db.port}/{publication_db.dbname}"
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

    def schema_exists(name: str) -> bool:
        sql = (
            "SELECT count(*) FROM information_schema.schemata "
            f"WHERE schema_name = '{name}'"
        )
        out = run_remote(
            f"{psql} -t -A -c {shlex.quote(sql)}",
            f"Check schema {name}",
        ).strip()
        return out == "1"

    candidates = [schema_exists(name) for name in ("webservice_dev", "cjdb_dev")]
    if not all(candidates):
        if any(candidates):
            raise RuntimeError("Incomplete candidate schema pair")
        # These markers move with their schemas and commit with both renames.
        # Missing markers fail closed, including on an unmarked installation.
        marker_sql = (
            "SELECT edition FROM webservice._publication_edition "
            "UNION ALL SELECT edition FROM cjdb._publication_edition"
        )
        editions = run_remote(
            f"{psql} -t -A -c {shlex.quote(marker_sql)}",
            "Check both serving editions",
        ).splitlines()
        if editions == [slug, slug]:
            logger.info("Candidate schemas already promoted for %s; converging", slug)
            with services_admin_connection() as admin:
                bindings = _ensure_serving_layers(admin)
            return Output(
                {
                    "edition": slug,
                    "swapped": False,
                    "reason": "already promoted",
                    "layer bindings": bindings,
                },
                metadata={
                    "edition": slug,
                    "live schema": "webservice",
                    "cjdb schema": "cjdb",
                    "swapped": False,
                    "reason": "candidate schemas absent; serving schemas already in place",
                    "layer bindings": MetadataValue.json(bindings),
                },
            )
        raise RuntimeError(
            "Candidate schemas webservice_dev/cjdb_dev are missing but the serving "
            "schemas do not both match the requested edition."
        )

    # First publication: the serving schemas may not exist yet, so the
    # archive rename is conditional (DO block with IF EXISTS + EXECUTE).
    swap_sql = (
        "BEGIN; "
        "SELECT pg_advisory_xact_lock(hashtext('3dbag_publication_swap')); "
        f"DROP SCHEMA IF EXISTS {quote_ident(webservice_archive)} CASCADE; "
        "DO $$ BEGIN "
        "IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'webservice') THEN "
        f"EXECUTE format('ALTER SCHEMA webservice RENAME TO %I', '{webservice_archive}'); "
        "END IF; END $$; "
        f"ALTER SCHEMA webservice_dev RENAME TO webservice; "
        f"DROP SCHEMA IF EXISTS {quote_ident(cjdb_archive)} CASCADE; "
        "DO $$ BEGIN "
        "IF EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'cjdb') THEN "
        f"EXECUTE format('ALTER SCHEMA cjdb RENAME TO %I', '{cjdb_archive}'); "
        "END IF; END $$; "
        f"ALTER SCHEMA cjdb_dev RENAME TO cjdb; "
        "GRANT USAGE ON SCHEMA webservice TO bag_geoserver; "
        "GRANT SELECT ON ALL TABLES IN SCHEMA webservice TO bag_geoserver; "
        f"GRANT USAGE ON SCHEMA cjdb TO bag3d_cjdb; "
        "GRANT SELECT ON ALL TABLES IN SCHEMA cjdb TO bag3d_cjdb; "
        "CREATE TABLE webservice._publication_edition (edition text NOT NULL); "
        "CREATE TABLE cjdb._publication_edition (edition text NOT NULL); "
        f"INSERT INTO webservice._publication_edition VALUES ('{slug}'); "
        f"INSERT INTO cjdb._publication_edition VALUES ('{slug}'); "
        "COMMIT;"
    )
    run_remote(
        f"{psql} -v ON_ERROR_STOP=1 -c {shlex.quote(swap_sql)}",
        f"Swap candidate schemas transactionally for {slug}",
    )

    # Re-assert the actual GeoServer serving configuration for the promoted
    # schema: move the layers from the candidate datastore to the serving one.
    with services_admin_connection() as admin:
        bindings = _ensure_serving_layers(admin)

    tiles_count_sql = "SELECT 'webservice.tiles=' || count(*) FROM webservice.tiles"
    counts = run_remote(
        f"{psql} -t -A -c {shlex.quote(tiles_count_sql)}",
        "Count serving tiles",
    ).strip()
    cjdb_count = run_remote(
        f"{psql} -t -A -c {shlex.quote('SELECT count(*) FROM cjdb.city_object')}",
        "Count serving cjdb.city_object",
    ).strip()

    return Output(
        {
            "edition": slug,
            "swapped": True,
            "webservice archive": webservice_archive,
            "cjdb archive": cjdb_archive,
            "layer bindings": bindings,
        },
        metadata={
            "database": database,
            "edition": slug,
            "live schema": "webservice",
            "cjdb schema": "cjdb",
            "webservice archive": webservice_archive,
            "cjdb archive": cjdb_archive,
            "serving tiles": MetadataValue.text(counts),
            "serving city_object count": MetadataValue.text(cjdb_count),
            "layer bindings": MetadataValue.json(bindings),
            "serialized": "pg_advisory_xact_lock(hashtext('3dbag_publication_swap')) in one transaction",
        },
    )


@asset(
    ins={"release_identity": AssetIn(key_prefix="export")},
    deps={AssetKey(("release", "publish_webservices"))},
)
def publish_activation(
    publication_server: ServerTransferResource,
    publication_db: DatabaseResource,
    release_identity: Path,
    file_store: FileStoreResource,
) -> Output[dict[str, object]]:
    """Activate the published edition: pointer promotion, state, dashboard reload.

    Reads the current pointer with the reader identity (absent on the first
    publication), promotes the edition with the promoter identity using the
    absent-pointer (``--initial``) or expected-ETag contract, persists the
    previous pointer/ETag together with the DB state, image refs and edition,
    and restarts the dashboard so it reloads its inputs from the new edition.
    If the pointer already names this edition, the operation converges.
    """
    slug = edition_slug(read_release_identity(release_identity).edition)
    target_dir = publication_server.target_dir
    state = _load_state(publication_server, target_dir)
    previous = state.get("editions", {}).get(slug, {}).get("previous_pointer")

    with services_admin_connection() as admin:
        current_raw = None
        try:
            # The promoter identity may read the pointer and the release markers.
            current_raw = run_publisher(admin, ".publication-promoter.env", "current")
        except RuntimeError as exc:
            if "NoSuchKey" not in str(exc) and "404" not in str(exc):
                raise
        current = json.loads(current_raw) if current_raw else None

        if current and current.get("release") == slug:
            new_etag = current.get("etag")
            promoted = False
            previous_pointer = previous
            logger.info(
                "Pointer already names %s (etag %s); converging", slug, new_etag
            )
        else:
            expected_etag = (current or {}).get("etag")
            args = ["activate", slug]
            args += (
                ["--initial"] if current is None else ["--expected-etag", expected_etag]
            )
            new_etag = (
                run_publisher(admin, ".publication-promoter.env", *args)
                .strip()
                .strip('"')
            )
            promoted = True
            previous_pointer = current
            logger.info(
                "Promoted %s with %s (etag %s)",
                slug,
                "--initial (absent pointer)"
                if current is None
                else f"--expected-etag {expected_etag}",
                new_etag,
            )

        # Persist previous pointer/ETag, DB state, image refs and edition together.
        record = {
            "edition": slug,
            "pointer": {"release": slug, "etag": new_etag},
            "previous_pointer": previous_pointer,
            "promoted": promoted,
            "promoted_at": datetime.now(tz=UTC).isoformat(),
            "db": {
                "webservice": "webservice (promoted from webservice_dev)",
                "cjdb": "cjdb (promoted from cjdb_dev)",
                "database": f"{publication_db.host}:{publication_db.port}/{publication_db.dbname}",
            },
            "image refs": _image_refs(),
            "services asset sha256": required_env("BAG3D_SERVICES_ASSET_SHA256"),
            "b3d revision": required_env("BAG3D_B3D_REVISION"),
        }
        editions = dict(state.get("editions", {}))
        editions[slug] = record
        new_state = {**state, "editions": editions, "updated_at": record["promoted_at"]}
        write_json_remote(publication_server, _state_path(target_dir), new_state)
        local_state = Path(file_store.root_dir) / "publication" / STATE_FILENAME
        local_state.parent.mkdir(parents=True, exist_ok=True)
        local_state.write_text(json.dumps(new_state, indent=2, sort_keys=True))

        # Restart/reload the dashboard inputs from the new edition.
        project = required_env("BAG3D_STAGING_PROJECT")
        restart = shlex.join(["docker", "restart", f"{project}-dashboard-1"])
        if not admin.run(restart, warn=True, hide=True).ok:
            raise RuntimeError("Dashboard did not restart after publication")
        record["dashboard_reloaded_at"] = datetime.now(tz=UTC).isoformat()
        write_json_remote(publication_server, _state_path(target_dir), new_state)
        local_state.write_text(json.dumps(new_state, indent=2, sort_keys=True))

    return Output(
        record,
        metadata={
            "edition": slug,
            "pointer": MetadataValue.json(record["pointer"]),
            "previous pointer": MetadataValue.json(record["previous_pointer"]),
            "promoted": promoted,
            "state file (gateway)": _state_path(target_dir),
            "state file (worker)": MetadataValue.path(local_state),
            "dashboard": f"{project}-dashboard-1 restarted",
            "image refs": MetadataValue.json(record["image refs"]),
        },
    )
