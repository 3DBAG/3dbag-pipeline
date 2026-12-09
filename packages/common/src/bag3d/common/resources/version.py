import random
import string
from subprocess import CalledProcessError, TimeoutExpired, run
from typing import Annotated

from dagster import ConfigurableResource, get_dagster_logger
from pydantic import BeforeValidator, PrivateAttr

logger = get_dagster_logger()


def _make_release_version(v: str | None) -> str:
    return v or "".join(random.choice(string.ascii_letters) for _ in range(8))


class ReleaseVersionResource(ConfigurableResource):
    """A resource for setting up the version release."""

    version: Annotated[str, BeforeValidator(_make_release_version)] = None  # type: ignore[assignment]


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
