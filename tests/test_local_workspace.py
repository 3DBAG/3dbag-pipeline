import subprocess
import sys
import warnings
from pathlib import Path


def test_local_workspace_loads(tmp_path: Path) -> None:
    import pytest

    repo_root = Path(__file__).resolve().parents[1]
    workspace_path = repo_root / "tests" / "dagster_home" / "workspace.yaml"

    # Run the loader with the same Dagster installation as make local_dev.
    result = subprocess.run(
        [
            str(repo_root / ".venv" / "bin" / "python"),
            str(Path(__file__).resolve()),
            str(tmp_path),
            str(workspace_path),
        ],
        cwd=repo_root,
        env={},
        capture_output=True,
        text=True,
        timeout=180,
    )
    if result.returncode:
        pytest.fail(result.stdout + result.stderr, pytrace=False)


def _load_workspace(instance_dir: str, workspace_file: str) -> None:
    from dagster import DagsterInstance, __version__
    from dagster._cli.dev import _optionally_create_temp_workspace
    from dagster._cli.workspace.cli_target import (
        WorkspaceOpts,
        get_workspace_from_cli_opts,
    )

    # Report the stored load errors once, with the names of the affected locations.
    warnings.filterwarnings("ignore", message="Error loading repository location")
    with (
        DagsterInstance.local_temp(
            instance_dir,
            overrides={"code_servers": {"wait_for_local_processes_on_shutdown": True}},
        ) as instance,
        _optionally_create_temp_workspace(
            use_legacy_code_server_behavior=False,
            workspace_opts=WorkspaceOpts(workspace=[workspace_file]),
            instance=instance,
            code_server_log_level="warning",
        ) as (_, proxy_workspace),
        get_workspace_from_cli_opts(
            instance=instance,
            version=__version__,
            workspace_opts=WorkspaceOpts(workspace=[proxy_workspace]),
        ) as workspace,
    ):
        entries = workspace.get_code_location_entries()
        assert entries, "The local Dagster workspace has no code locations"
        errors = []
        for name, entry in entries.items():
            if entry.load_error is not None:
                errors.append(f"{name}: {entry.load_error.to_string()}")
            elif entry.code_location is None:
                errors.append(f"{name}: No code location was loaded")
            else:
                print(f"Loaded {name}")

    if errors:
        sys.exit("\n".join(errors))


if __name__ == "__main__":
    _load_workspace(*sys.argv[1:])
