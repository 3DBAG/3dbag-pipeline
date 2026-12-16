"""IFC tile export."""

import sys
from concurrent.futures import ProcessPoolExecutor
from importlib.metadata import version as package_version
from itertools import batched, islice
from os import getenv, getpid
from pathlib import Path

from bag3d.common.resources.files import TilesDirResource
from bag3d.common.utils.lineage import TOOLS, artifact_metadata, references_metadata
from dagster import (
    AssetExecutionContext,
    AssetIn,
    Config,
    MetadataValue,
    Output,
    asset,
    get_dagster_logger,
)
from pydantic import Field

from bag3d.export.assets.export.convert import distribution_cityjson_tiles
from bag3d.export.ifc.convert import LODS, convert_cityjson_to_ifc
from bag3d.export.lineage import (
    CITYJSON,
    QUADTREE,
    export_inputs,
    export_key,
    quadtree_export_dir,
)

logger = get_dagster_logger("export.ifc")

TILES_PER_WORKER = 10


class IFCConfig(Config):
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_IFC", "1")),
        description="ProcessPoolExecutor max_workers for IFC conversion",
    )
    ignore_duplicate_keys: bool = Field(
        default=False,
        description="Ignore duplicate JSON keys in the CityJSON tiles",
    )


def _resident_memory() -> str:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return f"{int(line.split()[1]) / 1024:.1f} MiB"
    except (OSError, ValueError, IndexError):
        pass
    return "unavailable"


def _convert_tile(args: tuple[Path, bool, int, int]) -> list[Path]:
    cityjson_path, ignore_duplicate_keys, index, total = args
    tile = f"IFC tile {index}/{total} pid={getpid()} path={cityjson_path}"

    def log_progress(status: str) -> None:
        # Spawned workers lack Dagster's log handlers. Flush before native code
        # can abort so the last tile is visible in captured compute logs.
        print(f"{tile} {status} rss={_resident_memory()}", file=sys.stderr, flush=True)

    log_progress("started")
    try:
        files = convert_cityjson_to_ifc(
            cityjson_path, ignore_duplicate_keys=ignore_duplicate_keys
        )
    except Exception:
        log_progress("failed")
        raise
    log_progress("finished" if files else "failed")
    return files


@asset(
    ins={"merged_quadtree": AssetIn(key_prefix="export")},
    deps={export_key(CITYJSON)},
    pool="export_conversion",
)
def reconstruction_output_ifc(
    context: AssetExecutionContext,
    config: IFCConfig,
    merged_quadtree: Path,
    tiles_dir: TilesDirResource,
) -> Output[None]:
    """Tiles for distribution in IFC format.

    Each CityJSON tile is converted to one IFC file per LoD (0, 1.2, 1.3, 2.2).
    The resulting ``.ifc`` files are zipped into a single ``.ifc.zip`` per tile
    by ``compressed_tiles``. Runs after the CityJSON tiles are generated and
    before they are gzipped by ``compressed_tiles``.
    """
    export_dir = quadtree_export_dir(merged_quadtree)
    path_tiles_dir = export_dir / tiles_dir.name
    with export_inputs(context, CITYJSON, **{QUADTREE: merged_quadtree}) as refs:
        cityjson_files = distribution_cityjson_tiles(merged_quadtree, path_tiles_dir)

        logger.info(
            "Converting %d CityJSON tiles under %s to IFC at LoDs %s with %d workers",
            len(cityjson_files),
            path_tiles_dir,
            ", ".join(LODS),
            config.concurrency,
        )
        args = [
            (path, config.ignore_duplicate_keys, index, len(cityjson_files))
            for index, path in enumerate(cityjson_files, start=1)
        ]
        produced = []
        failed: list[Path] = []
        # Python 3.12 can stall when a pool must replace exhausted workers
        # with tasks still queued. Keep each batch within the initial capacity.
        for batch in batched(args, config.concurrency * TILES_PER_WORKER):
            with ProcessPoolExecutor(
                max_workers=config.concurrency, max_tasks_per_child=TILES_PER_WORKER
            ) as executor:
                for (cityjson_path, *_), ifc_files in zip(
                    batch, executor.map(_convert_tile, batch)
                ):
                    if ifc_files:
                        produced.extend(ifc_files)
                    else:
                        failed.append(cityjson_path)

        if failed:
            sample = ", ".join(str(path) for path in islice(failed, 10))
            raise RuntimeError(
                f"IFC conversion produced no files for {len(failed)} of {len(cityjson_files)} "
                f"tiles under {path_tiles_dir}. Check the input CityJSON and write permissions. "
                f"Example inputs: {sample}"
            )
    return Output(
        None,
        metadata={
            "artifact path": MetadataValue.path(path_tiles_dir),
            "CityJSON tiles converted": len(cityjson_files),
            "IFC files written": len(produced),
            **artifact_metadata(path_tiles_dir, produced),
            **references_metadata(refs),
            TOOLS: MetadataValue.json(
                {
                    "IfcOpenShell": package_version("ifcopenshell"),
                    "cjio": package_version("cjio"),
                }
            ),
            "LoDs": ", ".join(LODS),
        },
    )
