"""Candidate publication through the restricted services command."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import subprocess
import tarfile
import time
from pathlib import Path
from typing import overload

from fabric import Connection

from bag3d.common.resources.server_transfer import ServerTransferResource

EDITION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ARCHIVE_SUFFIX_RE = re.compile(r"^[A-Za-z0-9_-]{1,48}$")

STAGING_RELEASE_FILES = (
    "3dbag-manifest.json",
    "tile_index.fgb",
    "validate_compressed_files.parquet",
    "reconstructed_features.parquet",
)
REQUIRED_RELEASE_FILES = (
    "metadata.json",
    "export_index.csv",
    "3dbag_nl.gpkg.zip",
    *STAGING_RELEASE_FILES,
)
REQUIRED_RELEASE_DIRS = ("tiles", "cesium3dtiles")


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing publication target setting {name}")
    return value


@overload
def optional_env(name: str, default: str) -> str: ...
@overload
def optional_env(name: str, default: str | None = None) -> str | None: ...
def optional_env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value else default


def edition_slug(version: str) -> str:
    """Return a collision-safe, S3-key-safe edition slug for a release version."""
    slug = re.sub(r"[^A-Za-z0-9._-]", "-", version.strip())
    if not EDITION_RE.fullmatch(slug) or slug in {"latest", "labs", "api", "health"}:
        raise ValueError(f"invalid edition slug derived from {version!r}: {slug!r}")
    return slug


# Display-name=table pairs published on the GeoServer SERVING datastore
# (bag3d_pg, schema webservice) after promotion.
SERVING_LAYER_MAP = (
    "lod12=lod12_2d lod13=lod13_2d lod22=lod22_2d "
    "multisurface=building_multisurface_lod0 tiles=tiles"
)

# Candidate layers are published on the dev datastore (bag3d_pg_dev, schema
# webservice_dev) with a _dev-suffixed display name: GeoServer layer names are
# workspace-scoped, so unsuffixed names would collide with the live serving
# layers on a retry after promotion.
CANDIDATE_LAYER_SUFFIX = "_dev"


def candidate_layer_map() -> str:
    return " ".join(
        f"{display}{CANDIDATE_LAYER_SUFFIX}={table}"
        for display, table in (pair.split("=", 1) for pair in SERVING_LAYER_MAP.split())
    )


def archive_suffix(slug: str) -> str:
    """Return a valid SQL-identifier fragment for archive schema names.

    Replaces the former unquoted date-derived archive name (``bag3d_<date>``
    contained hyphens and was never quoted): the suffix is restricted to
    ``[A-Za-z0-9_-]`` and always used inside double quotes.
    """
    suffix = re.sub(r"[^A-Za-z0-9_-]", "_", slug)
    if not ARCHIVE_SUFFIX_RE.fullmatch(suffix):
        raise ValueError(f"invalid archive suffix derived from {slug!r}: {suffix!r}")
    return suffix


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def release_manifest(
    archive: Path, enriched_manifest: Path
) -> dict[str, dict[str, object]]:
    """Checksum the selected archive members and the gateway-enriched manifest."""
    files: dict[str, dict[str, object]] = {}
    with tarfile.open(archive, "r|gz") as tar:
        for member in tar:
            if not member.isfile():
                continue
            relative = Path(*Path(member.name).parts[1:]).as_posix()
            if relative == "3dbag-manifest.json":
                files[relative] = {
                    "size": enriched_manifest.stat().st_size,
                    "sha256": sha256_file(enriched_manifest),
                }
                continue
            stream = tar.extractfile(member)
            assert stream is not None
            digest = hashlib.sha256()
            with stream:
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
            files[relative] = {"size": member.size, "sha256": digest.hexdigest()}
    return files


def check_release_tree(root: Path) -> list[str]:
    """Validate the inputs to the publisher's required layout."""
    missing = [name for name in REQUIRED_RELEASE_FILES if not (root / name).is_file()]
    missing += [
        directory
        for directory in REQUIRED_RELEASE_DIRS
        if not any(
            p.is_file()
            for p in (
                root / ("ogc3dtiles" if directory == "cesium3dtiles" else directory)
            ).rglob("*")
        )
    ]
    return missing


def _geoserver_request(
    admin: Target, endpoint: str, *, delete: bool = False
) -> tuple[str, str]:
    result = admin.run("geo-delete" if delete else "geo-read", endpoint)
    body, _, status = result.stdout.rpartition("\n")
    if status not in ({"200", "204", "404"} if delete else {"200", "404"}):
        raise RuntimeError(f"GeoServer request for {endpoint} failed (HTTP {status})")
    return body, status


def configure_geoserver_layers(
    admin: Target, datastore: str, schema: str, layer_map: str
) -> dict[str, str]:
    """Publish and verify the feature types and their native PostGIS tables."""
    pairs = [pair.split("=", 1) for pair in layer_map.split()]
    for display, table in pairs:
        endpoint = f"{datastore}/featuretypes/{display}"
        body, status = _geoserver_request(admin, f"{endpoint}.json")
        if status == "200" and json.loads(body)["featureType"]["nativeName"] != table:
            _geoserver_request(admin, f"{endpoint}?recurse=true", delete=True)

    admin.run("bootstrap", datastore)
    body, status = _geoserver_request(admin, f"{datastore}.json")
    if status != "200" or not any(
        entry.get("@key") == "schema" and entry.get("$") == schema
        for entry in json.loads(body)["dataStore"]["connectionParameters"]["entry"]
    ):
        raise RuntimeError(
            f"GeoServer datastore {datastore} does not use schema {schema}"
        )

    bindings = {}
    for display, table in pairs:
        endpoint = f"{datastore}/featuretypes/{display}.json"
        body, status = _geoserver_request(admin, endpoint)
        if status != "200" or json.loads(body)["featureType"]["nativeName"] != table:
            raise RuntimeError(
                f"GeoServer binding for {datastore}/{display} differs from {table}"
            )
        bindings[display] = f"{datastore}/featuretypes/{display} ({schema}.{table})"
    return bindings


def remove_candidate_layers(admin: Target) -> None:
    for pair in candidate_layer_map().split():
        name, _ = pair.split("=", 1)
        endpoint = f"bag3d_pg_dev/featuretypes/{name}?recurse=true"
        _geoserver_request(admin, endpoint, delete=True)


class Target:
    """Send only structured operations to the forced SSH command."""

    def run(self, *args):
        return subprocess.run(
            ["ssh", "-F", "/run/publication/export.conf", "publisher"],
            input=json.dumps([required_env("BAG3D_PUBLICATION_ID"), *args]),
            text=True,
            capture_output=True,
            check=True,
        )


def run_publisher(connection: Target, *args: str) -> str:
    try:
        return connection.run(*args).stdout.strip()
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(
            f"Object operation {args[0]} failed: {exc.stderr[-1000:]}"
        ) from exc


def _as_connection(server) -> Connection:
    """Accept either a ServerTransferResource or a fabric Connection."""
    return server.connection if hasattr(server, "connection") else server


def open_pg_tunnel(
    server_connection: Connection | ServerTransferResource,
    publication_db,
    local_port: int = 15432,
    timeout: float = 30.0,
) -> subprocess.Popen:
    """Open an SSH local forward from this container to the internal PostGIS.

    Accepts either a fabric ``Connection`` or a ``ServerTransferResource``.
    The tunnel is established through the publication gateway (the only host
    that can resolve the internal ``postgis`` service name), keeping gateway
    SSH and internal PostGIS addressing distinct: SSH targets the gateway
    address, the tunnel forwards to ``<internal pg host>:<port>`` resolved on
    the gateway side.
    """
    connection = _as_connection(server_connection)
    key = required_env("BAG3D_PUBLICATION_KEY_FILENAME")
    known_hosts = optional_env(
        "BAG3D_PUBLICATION_KNOWN_HOSTS", "/root/.ssh/known_hosts"
    )
    target = f"{publication_db.host}:{publication_db.port}"
    command = [
        "ssh",
        "-N",
        "-L",
        f"127.0.0.1:{local_port}:{target}",
        "-p",
        str(connection.port or 22),
        "-i",
        key,
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "BatchMode=yes",
        f"{connection.user}@{connection.host}",
    ]
    process = subprocess.Popen(
        command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        if process.poll() is not None:
            stderr = (
                process.stderr.read().decode(errors="replace") if process.stderr else ""
            )
            raise RuntimeError(f"SSH tunnel to {target} exited early: {stderr[-1000:]}")
        try:
            import socket

            with socket.create_connection(("127.0.0.1", local_port), timeout=1.0):
                return process
        except OSError:
            time.sleep(0.5)
    process.kill()
    raise RuntimeError(f"SSH tunnel to {target} did not come up within {timeout}s")


def read_json_remote(server_connection, remote_path: str) -> dict | None:
    """Read a JSON file from the gateway, returning None when it is absent."""
    with _as_connection(server_connection) as conn:
        result = conn.run(f"cat {shlex.quote(remote_path)}", warn=True, hide=True)
        if not result.ok:
            return None
        return json.loads(result.stdout)


def write_json_remote(server_connection, remote_path: str, data: dict) -> None:
    import tempfile

    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tmp:
        json.dump(data, tmp, indent=2, sort_keys=True)
        local = tmp.name
    try:
        with _as_connection(server_connection) as conn:
            conn.put(local, remote=remote_path)
            conn.run(f"chmod 644 {shlex.quote(remote_path)}", warn=True, hide=True)
    finally:
        os.unlink(local)
