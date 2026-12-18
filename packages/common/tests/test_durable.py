"""Tests for reading durable state across pipeline versions."""

import logging
from typing import Any, cast
from collections.abc import Mapping

import pytest

from bag3d.common.resources.version import ReleaseIdentity
from bag3d.common.utils.durable import from_durable_mapping
from bag3d.common.utils.lineage import MaterializationRef

IDENTITY = {
    "release_key": "release",
    "staging_key": "stage",
    "edition": "v2026.12.09",
    "uuid": "12345678-1234-5678-1234-567812345678",
    "citation_date": "2026-12-09",
}


def test_from_durable_mapping_ignores_unknown_fields(caplog):
    data = {**IDENTITY, "legacy_metadata_sha256": None}
    with caplog.at_level(logging.WARNING):
        identity = from_durable_mapping(ReleaseIdentity, data, source="test")
    assert identity.release_key == "release"
    assert identity.edition == "v2026.12.09"
    assert "legacy_metadata_sha256" in caplog.text


def test_from_durable_mapping_materialization_ref():
    data = {
        "asset_key": ["export", "metadata"],
        "storage_id": 42,
        "run_id": "run",
        "partition": None,
        "output": {},
        "retired_field": "x",
    }
    ref = from_durable_mapping(MaterializationRef, data, source="test")
    assert ref.asset_key == ["export", "metadata"]
    assert ref.storage_id == 42


def test_from_durable_mapping_rejects_missing_required_fields():
    with pytest.raises(TypeError):
        from_durable_mapping(ReleaseIdentity, {"release_key": "release"}, source="test")


def test_from_durable_mapping_rejects_non_mapping():
    data = cast(Mapping[str, Any], ["not", "a", "mapping"])
    with pytest.raises(ValueError, match="Expected an object"):
        from_durable_mapping(ReleaseIdentity, data, source="test")
