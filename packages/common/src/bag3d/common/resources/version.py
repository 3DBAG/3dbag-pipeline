import json
import os
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from fcntl import LOCK_EX, flock
from pathlib import Path
from subprocess import CalledProcessError, TimeoutExpired, run
from tempfile import TemporaryDirectory
from typing import TextIO
from uuid import UUID, uuid4

from dagster import ConfigurableResource, get_dagster_logger
from pydantic import PrivateAttr

from bag3d.common.resources.files import FileStoreResource
from bag3d.common.utils.lineage import sha256_file

logger = get_dagster_logger()


class ReleaseVersionResource(ConfigurableResource):
    """The configured staging directory and optional release identity overrides."""

    version: str | None = None
    release_key: str | None = None
    edition: str | None = None


class ToolVersionsResource(ConfigurableResource):
    """Extracts and caches tool versions for use in asset code_version.

    This resource is instantiated at module import time (not configure_at_launch)
    to make versions available for code_version decorator parameters.
    """

    # Tool executable paths (same env vars as other resources)
    exe_tyler: str | None = None
    exe_tyler_db: str | None = None
    exe_cjconvert: str | None = None
    exe_roofer: str | None = None
    exe_ogr2ogr: str | None = None
    exe_pdal: str | None = None
    exe_lasindex: str | None = None

    # Cached versions
    _version_cache: dict[str, str] = PrivateAttr(default_factory=dict)

    def _extract_version(
        self, exe_path: str | None, version_flag: str = "--version"
    ) -> str:
        """Extract version by running tool with version flag."""
        if not exe_path:
            return "unknown"

        try:
            result = run(
                [exe_path, version_flag],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            # Return first line of output, sanitized
            return result.stdout.strip().split("\n")[0].replace(",", " ")
        except (TimeoutExpired, CalledProcessError, FileNotFoundError) as e:
            logger.warning(f"Failed to extract version for {exe_path}: {e}")
            return "unknown"

    def get_version(self, tool_name: str) -> str:
        """Get version for a tool, with caching."""
        if tool_name in self._version_cache:
            return self._version_cache[tool_name]

        # Extract version based on tool name
        version = "unknown"
        if tool_name == "tyler":
            version = self._extract_version(self.exe_tyler)
        elif tool_name == "tyler-db":
            version = self._extract_version(self.exe_tyler_db)
        elif tool_name == "cjconvert":
            version = self._extract_version(self.exe_cjconvert)
        elif tool_name == "roofer":
            version = self._extract_version(self.exe_roofer)
        elif tool_name == "ogr2ogr":
            version = self._extract_version(self.exe_ogr2ogr)
        elif tool_name == "pdal":
            version = self._extract_version(self.exe_pdal)
        elif tool_name == "lasindex":
            version = self._extract_version(self.exe_lasindex, "-version")

        self._version_cache[tool_name] = version
        return version


@dataclass(frozen=True)
class ReleaseIdentity:
    release_key: str
    staging_key: str
    edition: str
    uuid: str
    citation_date: str
    legacy_metadata_sha256: str | None = None

    def export_dir(self, file_store: FileStoreResource) -> Path:
        return file_store.path / "stages" / "export" / self.staging_key


def write_atomic(path: Path, writer: Callable[[TextIO], None]) -> None:
    """Write a file atomically: write a temp file in the same directory, then replace.

    A failed write leaves any previous file at ``path`` untouched.
    """
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / path.name
        with temporary.open("w", encoding="utf-8", newline="") as stream:
            writer(stream)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)


def write_json_atomic(path: Path, payload: object) -> None:
    write_atomic(path, lambda stream: json.dump(payload, stream, ensure_ascii=False))


def _path_component(value: str) -> str:
    if value in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9._~-]+", value):
        raise ValueError(f"Invalid release path component {value!r}")
    return value


def read_release_identity(path: Path) -> ReleaseIdentity:
    return ReleaseIdentity(**json.loads(path.read_text(encoding="utf-8")))


def initialize_release_identity(
    file_store: FileStoreResource,
    release_key: str,
    *,
    staging_key: str | None = None,
    edition: str | None = None,
    adopt_metadata_sha256: str | None = None,
    today: date | None = None,
    unique_edition: bool = False,
) -> tuple[ReleaseIdentity, Path]:
    """Claim the staging directory and create or read the release's durable identity."""
    release_key = _path_component(release_key)
    staging_key = _path_component(staging_key or release_key)
    edition = _path_component(edition) if edition is not None else None
    state = file_store.create_subdir("release-state")
    path = state / f"identity-{release_key}.json"
    today = today or datetime.now(UTC).date()
    export_dir = file_store.path / "stages" / "export" / staging_key
    if export_dir.is_symlink():
        raise ValueError(f"Export directory {export_dir} must be a real directory")
    # Serialize claims across release keys as a staging directory can only have one owner.
    with (state / ".identity.lock").open("a", encoding="utf-8") as lock:
        flock(lock, LOCK_EX)
        if path.exists():
            identity = read_release_identity(path)
            if (
                identity.release_key != release_key
                or identity.staging_key != staging_key
                or (edition is not None and edition != identity.edition)
                or (
                    adopt_metadata_sha256 is not None
                    and adopt_metadata_sha256 != identity.legacy_metadata_sha256
                )
            ):
                raise ValueError(
                    f"Conflicting release identity for {release_key}: {path}"
                )
            return identity, path

        for existing in state.glob("identity-*.json"):
            if read_release_identity(existing).staging_key == staging_key:
                raise ValueError(
                    f"Export directory {staging_key} belongs to {existing}"
                )

        citation_date = today.isoformat()
        identifier = str(uuid4())
        if export_dir.exists() and any(export_dir.iterdir()):
            legacy = export_dir / "metadata.json"
            if (
                adopt_metadata_sha256 is None
                or not legacy.is_file()
                or sha256_file(legacy) != adopt_metadata_sha256
            ):
                raise ValueError(
                    f"Unclaimed export directory {export_dir}. Choose a fresh staging key "
                    "or verify the prior metadata and supply its SHA-256 to adopt it."
                )
            citation = json.loads(legacy.read_text(encoding="utf-8"))[
                "identificationInfo"
            ]["citation"]
            legacy_edition = _path_component(citation["edition"])
            if edition is not None and edition != legacy_edition:
                raise ValueError(f"Edition {edition} conflicts with {legacy}")
            edition = legacy_edition
            identifier = str(UUID(citation["identifier"]))
            citation_date = date.fromisoformat(citation["date"]).isoformat()
        elif adopt_metadata_sha256 is not None:
            raise ValueError(f"No prior metadata to adopt at {export_dir}")

        identity = ReleaseIdentity(
            release_key,
            staging_key,
            edition
            or today.strftime("v%Y.%m.%d")
            + (f"-{identifier[:12]}" if unique_edition else ""),
            identifier,
            citation_date,
            adopt_metadata_sha256,
        )
        write_json_atomic(path, asdict(identity))
        return identity, path
