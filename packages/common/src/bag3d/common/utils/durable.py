"""Read durable state written by other pipeline versions.

Files in the file store and metadata in the Dagster event log persist across
deployments, so the reading image may be older or newer than the image that
wrote them.
"""

import logging
from collections.abc import Mapping
from dataclasses import fields
from typing import Any, TypeVar

T = TypeVar("T")

logger = logging.getLogger(__name__)


def from_durable_mapping(cls: type[T], data: Mapping[str, Any], *, source: str) -> T:
    """Build a dataclass from durable JSON, ignoring fields unknown to this version.

    Unknown fields are dropped with a warning so older and newer images can
    read each other's state; missing required fields still raise ``TypeError``
    from the dataclass constructor.
    """
    if not isinstance(data, Mapping):
        raise ValueError(f"Expected an object in {source}, got {type(data).__name__}")
    # fields() is typed against DataclassInstance, which type[T] does not satisfy.
    known = {field.name for field in fields(cls)}  # type: ignore[arg-type]
    unknown = sorted(set(data) - known)
    if unknown:
        logger.warning("Ignoring unknown fields in %s: %s", source, unknown)
    return cls(**{key: value for key, value in data.items() if key in known})
