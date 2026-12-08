"""Show which Tyler steps can still be outstanding when export consumers run."""

from pathlib import Path
from tempfile import TemporaryDirectory

from bag3d.export.code_location import defs
from dagster._core.execution.api import create_execution_plan

OBJ = {f"reconstruction_output_obj_lod{lod}" for lod in ("12", "13", "22")}
TILESETS = {f"reconstruction_output_3dtiles_lod{lod}" for lod in ("12", "13", "22")}
CITYJSON = "reconstruction_output_cityjson"
GPKG = "reconstruction_output_gpkg"
TYLER_STEPS = OBJ | TILESETS | {CITYJSON, GPKG}


def main() -> None:
    with TemporaryDirectory(prefix="pipeline-issue-568-") as directory:
        root = str(Path(directory))
        # Creating a plan validates configuration without initializing resources.
        plan = create_execution_plan(
            defs.resolve_job_def("export"),
            {
                "resources": {
                    "computation_db": {
                        "config": {
                            "dbname": "unused",
                            "host": "localhost",
                            "port": 5432,
                            "user": "unused",
                        },
                    },
                    "file_store": {"config": {"root_dir": root}},
                    "reconstruction_index": {"config": {"dataset_dir": root}},
                },
            },
        )

    dependencies = plan.get_all_step_deps()

    def upstream(step: str) -> set[str]:
        parents = dependencies[step]
        return parents.union(*(upstream(parent) for parent in parents))

    expected_missing = {
        "export_index": OBJ | TILESETS | {CITYJSON},
        "compressed_tiles": OBJ | TILESETS,
        "compressed_tiles_validation": OBJ,
    }
    assert TYLER_STEPS <= dependencies.keys()
    for step, expected in expected_missing.items():
        missing = TYLER_STEPS - upstream(step)
        print(f"{step} parents: {', '.join(sorted(dependencies[step]))}")
        print(
            f"  Tyler steps that can still be outstanding: {', '.join(sorted(missing))}"
        )
        assert missing == expected


if __name__ == "__main__":
    main()
