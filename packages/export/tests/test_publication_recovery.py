from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from dagster import AssetsDefinition
from dagster._core.definitions.decorators.op_decorator import DecoratedOpFunction

from bag3d.export.assets.release import publish


def _compute_fn(asset_def: AssetsDefinition) -> Callable[..., Any]:
    compute_fn = asset_def.op.compute_fn
    assert isinstance(compute_fn, DecoratedOpFunction)
    return compute_fn.decorated_fn


@pytest.fixture
def publication(monkeypatch):
    server = MagicMock(target_dir="/transfer")
    db = SimpleNamespace(host="db", port=5432, dbname="bag", user="writer", password="")
    monkeypatch.setattr(
        publish, "read_release_identity", lambda _: SimpleNamespace(edition="subset")
    )
    monkeypatch.setattr(publish, "Target", MagicMock())
    monkeypatch.setattr(publish, "_ensure_serving_layers", lambda _: {})
    return server, db


@pytest.mark.parametrize("markers", ["old\nold\n", "subset\nold\n", "subset\n", ""])
def test_swap_rejects_unrelated_or_incomplete_serving_pair(publication, markers):
    server, db = publication
    server.connection.__enter__.return_value.run.side_effect = [
        SimpleNamespace(ok=True, stdout=text) for text in ("0", "0", markers)
    ]
    with pytest.raises(RuntimeError, match="do not both match"):
        _compute_fn(publish.publish_webservices)(server, db, None)


def test_retry_after_commit_rebinds_without_swapping(publication):
    server, db = publication
    run = server.connection.__enter__.return_value.run
    run.side_effect = [
        SimpleNamespace(ok=True, stdout=text) for text in ("0", "0", "subset\nsubset\n")
    ]
    result = _compute_fn(publish.publish_webservices)(server, db, None)
    assert not result.value["swapped"]
    assert run.call_count == 3


def test_dashboard_failure_after_pointer_write(publication, monkeypatch, tmp_path):
    server, db = publication
    monkeypatch.setattr(publish, "_load_state", lambda *_: {})
    monkeypatch.setattr(publish, "required_env", lambda _: "blue")
    monkeypatch.setattr(publish, "_image_refs", dict)
    monkeypatch.setattr(
        publish, "run_publisher", lambda *_: '{"release":"subset","etag":"abc"}'
    )
    write = MagicMock()
    monkeypatch.setattr(publish, "write_json_remote", write)
    admin = cast(MagicMock, publish.Target).return_value
    admin.run.side_effect = RuntimeError("Dashboard failed")
    with pytest.raises(RuntimeError, match="Dashboard"):
        _compute_fn(publish.publish_activation)(
            server, db, None, SimpleNamespace(root_dir=tmp_path)
        )
    assert "dashboard_reloaded_at" not in write.call_args.args[-1]["editions"]["subset"]


def test_same_day_export_identities_are_distinct_and_retryable(tmp_path):
    from datetime import date
    from bag3d.common.resources.files import FileStoreResource
    from bag3d.common.resources.version import initialize_release_identity

    store = FileStoreResource(root_dir=str(tmp_path))

    def create(key, day):
        return initialize_release_identity(
            store,
            key,
            staging_key=f"test_commit-{key}",
            today=date(2026, 12, day),
            unique_edition=True,
        )[0]

    first = create("first", 1)
    assert create("second", 1).edition != first.edition
    assert create("first", 2) == first
