from bag3d.common.resources.files import FileStoreResource
from bag3d.common.resources.version import (
    ReleaseVersionResource,
    initialize_release_identity,
)
from bag3d.common.utils.lineage import RELEASE_KEY_TAG
from dagster import AssetExecutionContext, Config, MetadataValue, Output, asset
from pathlib import Path


class ReleaseIdentityConfig(Config):
    release_key: str | None = None
    staging_key: str | None = None
    edition: str | None = None
    adopt_metadata_sha256: str | None = None


@asset
def release_identity(
    context: AssetExecutionContext,
    config: ReleaseIdentityConfig,
    file_store: FileStoreResource,
    version: ReleaseVersionResource,
) -> Output[Path]:
    """Initialize the identity used by all outputs of this release."""
    key = (
        config.release_key
        or context.run.tags.get(RELEASE_KEY_TAG)
        or version.release_key
        or context.run.root_run_id
        or context.run.run_id
    )
    identity, path = initialize_release_identity(
        file_store,
        key,
        staging_key=config.staging_key
        or (f"{version.version}-{key}" if version.version else key),
        unique_edition=True,
        edition=config.edition or version.edition,
        adopt_metadata_sha256=config.adopt_metadata_sha256,
    )
    return Output(
        path,
        metadata={
            "artifact path": MetadataValue.path(path),
            "edition": identity.edition,
            "UUID": identity.uuid,
            "release key": identity.release_key,
            "staging key": identity.staging_key,
        },
    )
