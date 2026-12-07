"""Shared helpers for publishing an edition to an explicit staging target.

The staging target is described by environment variables (carried by the
opt-in publication env file that b3d mounts into the code-location containers):

- Gateway SSH (file/DB transfers): ``BAG3D_PUBLICATION_HOST``/``_PORT``/
  ``_USER``/``_KEY_FILENAME``/``_TARGET_DIR`` via ``ServerTransferResource``.
- Internal PostGIS, only reachable from inside the staging network (the
  gateway shell resolves ``BAG3D_PUBLICATION_PG_HOST``): the publication DB
  resource. Gateway SSH addressing and internal PostGIS addressing are kept
  distinct on purpose.
- Object store: the shared publisher implementation
  (``services/assets/images/publication/publication.py``) is invoked through
  the admin-managed staging deployment with ``docker compose run`` over a
  second, host-level SSH channel (``BAG3D_SERVICES_ADMIN_*``) that can reach
  the staging project's Docker daemon.
"""

import hashlib
import json
import os
import re
import shlex
import subprocess
import time
from pathlib import Path

from fabric import Connection

EDITION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ARCHIVE_SUFFIX_RE = re.compile(r"^[A-Za-z0-9_-]{1,48}$")

# Files the object publisher requires in every release tree.
REQUIRED_RELEASE_FILES = (
    "metadata.json",
    "3dbag-manifest.json",
    "export_index.csv",
    "3dbag_nl.gpkg.zip",
    "tile_index.fgb",
    "validate_compressed_files.parquet",
    "reconstructed_features.parquet",
)
REQUIRED_RELEASE_DIRS = ("tiles", "cesium3dtiles")


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"{name} is not set. The publication env file "
            "(BAG3D_PUBLICATION_ENV_FILE, mounted by b3d) must define it."
        )
    return value


def optional_env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value else default


def edition_slug(version: str) -> str:
    """Return a collision-safe, S3-key-safe edition slug for a release version."""
    slug = re.sub(r"[^A-Za-z0-9._-]", "-", version.strip())
    if not EDITION_RE.fullmatch(slug) or slug in {"latest", "labs", "api", "health"}:
        raise ValueError(f"invalid edition slug derived from {version!r}: {slug!r}")
    return slug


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


def release_manifest(root: Path) -> dict[str, dict[str, object]]:
    """Compute the {relative path: {size, sha256}} manifest of a release tree."""
    files: dict[str, dict[str, object]] = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        relative = path.relative_to(root).as_posix()
        files[relative] = {"size": path.stat().st_size, "sha256": sha256_file(path)}
    return files


def check_release_tree(root: Path) -> list[str]:
    """Validate a release tree against the publisher's required layout."""
    missing = [name for name in REQUIRED_RELEASE_FILES if not (root / name).is_file()]
    missing += [
        directory
        for directory in REQUIRED_RELEASE_DIRS
        if not any(p.is_file() for p in (root / directory).rglob("*"))
    ]
    return missing


def services_admin_connection() -> Connection:
    """Host-level SSH channel to the staging host (Docker access for coordination)."""
    return Connection(
        host=required_env("BAG3D_SERVICES_ADMIN_HOST"),
        port=int(optional_env("BAG3D_SERVICES_ADMIN_PORT", "22")),
        user=required_env("BAG3D_SERVICES_ADMIN_USER"),
        connect_kwargs={"key_filename": required_env("BAG3D_SERVICES_ADMIN_KEY_FILENAME")},
    )


def _compose_prefix() -> str:
    # --project-directory keeps the root-only staging project dir out of the
    # unprivileged cd; compose still loads its .env from the project directory.
    compose_dir = required_env("BAG3D_STAGING_COMPOSE_DIR")
    project = required_env("BAG3D_STAGING_PROJECT")
    files = required_env("BAG3D_STAGING_COMPOSE_FILES").split(",")
    parts = [
        "sudo", "-n", "docker", "compose",
        "--project-directory", compose_dir,
        "-p", project,
    ]
    for name in files:
        name = name.strip()
        if not name.startswith("/"):
            name = f"{compose_dir.rstrip('/')}/{name}"
        parts += ["-f", name]
    return " ".join(shlex.quote(p) if " " in p else p for p in parts)


def run_publisher(
    connection: Connection,
    credentials_env_file: str,
    *args: str,
) -> str:
    """Invoke the shared publisher inside the admin-managed staging deployment.

    The command runs ``python3 /app/publication.py <args>`` in a one-off
    ``publication`` service container. The SSH staging volume (where the
    release tree was transferred) is mounted read-only at /publication-source,
    and the given credentials env file (written into that volume, mode 0600)
    supplies the object-store identity.
    """
    volume = required_env("BAG3D_STAGING_DEPLOY_VOLUME")
    inner = (
        f"set -a; . /publication-source/{credentials_env_file}; "
        f"exec python3 /app/publication.py {' '.join(shlex.quote(a) for a in args)}"
    )
    command = (
        f"{_compose_prefix()} run --rm --no-deps -T "
        f"--user 1000:1000 -v {volume}:/publication-source:ro "
        f"publication sh -c {shlex.quote(inner)}"
    )
    result = connection.run(command, warn=True, hide=True)
    if not result.ok:
        detail = (result.stderr.strip() + "\n" + result.stdout.strip())[-2000:]
        raise RuntimeError(
            f"publisher {' '.join(args)} failed on the staging host "
            f"(exit {result.exited}): {detail}"
        )
    return result.stdout.strip()


def _as_connection(server) -> Connection:
    """Accept either a ServerTransferResource or a fabric Connection."""
    return server.connection if hasattr(server, "connection") else server


def write_remote_credentials(
    server_connection,
    remote_path: str,
    values: dict[str, str],
) -> None:
    """Write a mode-0600 credentials env file into the gateway staging dir."""
    import tempfile

    with tempfile.NamedTemporaryFile("w", suffix=".env", delete=False) as tmp:
        for key, value in values.items():
            tmp.write(f"{key}={value}\n")
        local = tmp.name
    try:
        with _as_connection(server_connection) as conn:
            conn.put(local, remote=remote_path)
            conn.run(f"chmod 600 {shlex.quote(remote_path)}", warn=True, hide=True)
    finally:
        os.unlink(local)


def uploader_credentials() -> dict[str, str]:
    return {
        "AWS_ACCESS_KEY_ID": required_env("BAG3D_PUBLICATION_UPLOADER_ACCESS_KEY_ID"),
        "AWS_SECRET_ACCESS_KEY": required_env("BAG3D_PUBLICATION_UPLOADER_SECRET_ACCESS_KEY"),
    }


def promoter_credentials() -> dict[str, str]:
    return {
        "AWS_ACCESS_KEY_ID": required_env("BAG3D_PUBLICATION_PROMOTER_ACCESS_KEY_ID"),
        "AWS_SECRET_ACCESS_KEY": required_env("BAG3D_PUBLICATION_PROMOTER_SECRET_ACCESS_KEY"),
    }


def open_pg_tunnel(
    server_connection: Connection,
    publication_db,
    local_port: int = 15432,
    timeout: float = 30.0,
) -> subprocess.Popen:
    """Open an SSH local forward from this container to the internal PostGIS.

    The tunnel is established through the publication gateway (the only host
    that can resolve the internal ``postgis`` service name), keeping gateway
    SSH and internal PostGIS addressing distinct: SSH targets the gateway
    address, the tunnel forwards to ``<internal pg host>:<port>`` resolved on
    the gateway side.
    """
    key = required_env("BAG3D_PUBLICATION_KEY_FILENAME")
    known_hosts = optional_env("BAG3D_PUBLICATION_KNOWN_HOSTS", "/root/.ssh/known_hosts")
    target = f"{publication_db.host}:{publication_db.port}"
    command = [
        "ssh", "-N",
        "-L", f"127.0.0.1:{local_port}:{target}",
        "-p", str(server_connection.port or 22),
        "-i", key,
        "-o", "StrictHostKeyChecking=yes",
        "-o", f"UserKnownHostsFile={known_hosts}",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "BatchMode=yes",
        f"{server_connection.user}@{server_connection.host}",
    ]
    process = subprocess.Popen(
        command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        if process.poll() is not None:
            stderr = process.stderr.read().decode(errors="replace") if process.stderr else ""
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


def write_json_remote(
    server_connection, remote_path: str, data: dict
) -> None:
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
