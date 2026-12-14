from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from bag3d.export.assets.release import publish


@pytest.fixture
def publication(monkeypatch):
    server = MagicMock(target_dir="/transfer")
    db = SimpleNamespace(host="db", port=5432, dbname="bag", user="writer", password="")
    monkeypatch.setattr(
        publish, "read_release_identity", lambda _: SimpleNamespace(edition="subset")
    )
    monkeypatch.setattr(publish, "services_admin_connection", MagicMock())
    monkeypatch.setattr(publish, "_ensure_serving_layers", lambda _: {})
    return server, db


@pytest.mark.parametrize("markers", ["old\nold\n", "subset\nold\n", "subset\n", ""])
def test_swap_rejects_unrelated_or_incomplete_serving_pair(publication, markers):
    server, db = publication
    server.connection.__enter__.return_value.run.side_effect = [
        SimpleNamespace(ok=True, stdout=text) for text in ("0", "0", markers)
    ]
    with pytest.raises(RuntimeError, match="do not both match"):
        publish.publish_webservices.op.compute_fn.decorated_fn(server, db, None)


def test_retry_after_commit_rebinds_without_swapping(publication):
    server, db = publication
    run = server.connection.__enter__.return_value.run
    run.side_effect = [
        SimpleNamespace(ok=True, stdout=text) for text in ("0", "0", "subset\nsubset\n")
    ]
    result = publish.publish_webservices.op.compute_fn.decorated_fn(server, db, None)
    assert not result.value["swapped"]
    assert run.call_count == 3


def test_dashboard_failure_after_pointer_write(publication, monkeypatch, tmp_path):
    server, db = publication
    monkeypatch.setattr(publish, "_load_state", lambda *_: {})
    monkeypatch.setattr(publish, "required_env", lambda _: "blue")
    monkeypatch.setattr(publish, "_image_refs", lambda: {})
    monkeypatch.setattr(
        publish, "run_publisher", lambda *_: '{"release":"subset","etag":"abc"}'
    )
    write = MagicMock()
    monkeypatch.setattr(publish, "write_json_remote", write)
    admin = publish.services_admin_connection.return_value.__enter__.return_value
    admin.run.return_value.ok = False
    with pytest.raises(RuntimeError, match="Dashboard"):
        publish.publish_activation.op.compute_fn.decorated_fn(
            server, db, None, SimpleNamespace(root_dir=tmp_path)
        )
    assert "dashboard_reloaded_at" not in write.call_args.args[-1]["editions"]["subset"]
