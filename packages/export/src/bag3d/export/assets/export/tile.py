import csv
import shlex
from collections import defaultdict
from enum import StrEnum
from os import getenv
from pathlib import Path
from contextlib import nullcontext
from shutil import rmtree
from tempfile import TemporaryDirectory

from bag3d.common.resources import tool_versions
from bag3d.common.resources.executables import TylerResource
from bag3d.common.resources.files import (
    DEFAULT_TILES_DIR_NAME,
    FileStoreResource,
    TilesDirResource,
)
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import read_release_identity
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Config,
    MetadataValue,
    Output,
    asset,
    get_dagster_logger,
)
from pydantic import Field
from shapely import STRtree, from_wkt

from bag3d.common.utils.lineage import (
    FLOORS,
    TOOLS,
    artifact_metadata,
    executing,
    file_selection,
    references_metadata,
    tool_version,
)
from bag3d.export.lineage import CITYJSON, export_inputs, release_floors

logger = get_dagster_logger("export.tile")


class LevelOfDetail(StrEnum):
    lod12 = "lod12"
    lod13 = "lod13"
    lod22 = "lod22"

    @property
    def lod(self) -> str:
        return f"{self.value[3]}.{self.value[4]}"


class TylerOutputFormat(StrEnum):
    OGC3DTILES = "ogc3dtiles"
    CITYJSON = "cityjson"


def generate_tyler_config(
    specs: Specs3DBAGResource,
    data_format: TylerOutputFormat,
    locations: tuple[LevelOfDetail, ...],
    export_dir: Path,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
) -> tuple[list[str], Path]:
    """Generate the CLI parameters for tyler based on the 3DBAG Specifications.

    Args:
        specs: The 3DBAG specifications
        data_format: Tyler output format (multi, ogc3dtiles)
        locations: The data format locations to generate the config for. Can only generate tyler config for ogc3dtiles for one location at a time, because the location contains the Level of Detail and we produce a separate tileset per LoD.
        export_dir:  The location of the export directory where all exported formats are stored.
        tiles_dir_name: Name of the tiles subdirectory under the Tyler output directory.
    Raises:
        ValueError: With `format=='ogc3dtiles'` if `if len(locations) > 1` or `if not isinstance(location, LevelOfDetail)`.
    """
    cli_format = (
        "3dtiles" if data_format == TylerOutputFormat.OGC3DTILES else data_format
    )
    cli_params = [
        f"--format={cli_format}",
        f"--tiles-dir={tiles_dir_name}",
        "--qtree-capacity=280000",
    ]
    output_dir = None
    if data_format == TylerOutputFormat.OGC3DTILES:
        if len(locations) != 1:
            raise ValueError(
                "Tyler ogc3dtiles export requires exactly one level of detail. "
                f"Received {locations!r}. Configure a separate export per LoD."
            )
        location = locations[0]
        if not isinstance(location, LevelOfDetail):
            raise ValueError(
                "Tyler ogc3dtiles export requires a LevelOfDetail value. "
                f"Received {location!r}."
            )
        output_dir = export_dir.joinpath(data_format, str(location))
        cli_params.extend(
            [
                f"--output={output_dir}",
                "--3dtiles-metadata-class=building",
                "--grid-minz=-50",
                "--grid-maxz=400",
                f"--lod-building-part={location.lod}",
                "--object-type=BuildingPart",
                "--include-parent-attributes",
            ]
        )
        projected = specs.tileset(location.value)
        for name in projected.properties:
            # Tyler's CLI vocabulary belongs to the exporter adapter.
            base_type = specs.attributes[name].type.base_type.value
            tyler_type = {
                "date": "string",
                "datetime": "string",
                "array": "string",
            }.get(base_type, base_type)
            cli_params.append(f"--object-attributes={name}:{tyler_type}")
    elif data_format == TylerOutputFormat.CITYJSON:
        output_dir = export_dir
        cli_params.extend(
            [
                f"--output={output_dir}",
                "--debug-dump-grid",
                "--lod-building",
                "0",
                "--lod-building-part",
                "1.2",
                "--lod-building-part",
                "1.3",
                "--lod-building-part",
                "2.2",
            ]
        )
    else:
        raise ValueError(
            f"data_format must be 'cityjson' or 'ogc3dtiles', got {data_format}"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    return cli_params, output_dir


def reconstruction_output_tiles_func(
    data_format: TylerOutputFormat,
    export_dir: Path,
    reconstructed_root_dir: Path,
    specs: Specs3DBAGResource,
    tyler: TylerResource,
    tiles_dir: TilesDirResource,
    *,
    version_3dbag: str,
    rayon_num_threads: int,
    locations: tuple[LevelOfDetail, ...],
    verbose: bool,
) -> Output[Path]:
    """Run Tyler on the reconstruction output directory."""
    cli_params, output_dir = generate_tyler_config(
        specs=specs,
        data_format=data_format,
        locations=locations,
        export_dir=export_dir,
        tiles_dir_name=tiles_dir.name,
    )
    cmd = [
        f"RAYON_NUM_THREADS={rayon_num_threads}",
        f"RUST_LOG={'debug' if verbose else 'info'}",
        "{exe}",
    ]
    # Quote CLI arguments independently of the shell environment assignments.
    cmd.append(shlex.join([*cli_params, str(reconstructed_root_dir)]))
    lods = ", ".join(location.lod for location in locations) or "0, 1.2, 1.3, 2.2"
    operation = (
        f"Tyler {data_format} export for {version_3dbag} (LoD {lods}) "
        f"from {reconstructed_root_dir} to {output_dir}"
    )
    logger.info("Starting %s with %d threads", operation, rayon_num_threads)
    try:
        if data_format == TylerOutputFormat.CITYJSON:
            # Tyler only overwrites the levels it writes. Drop old levels before a rerun.
            for path in (output_dir / "debug").glob("quadtree_level-*.tsv"):
                path.unlink()
            for path in (output_dir / tiles_dir.name).rglob("*.city.json"):
                path.unlink()
        else:
            rmtree(output_dir)
            output_dir.mkdir()
        result = tyler.runner.run(
            " ".join(cmd), exe_name="tyler", cwd=str(output_dir), logger=logger
        )
    except Exception as exc:
        raise RuntimeError(f"Could not run {operation}") from exc
    if not result.success:
        detail = (
            result.stderr.strip() or result.stdout.strip() or "no diagnostic output"
        )
        raise RuntimeError(
            f"{operation} failed (exit {result.returncode}). {detail[-1000:]}"
        )
    files = None
    if data_format == TylerOutputFormat.CITYJSON:
        files = [
            *(output_dir / tiles_dir.name).rglob("*.city.json"),
            *(output_dir / "debug").glob("quadtree_level-*.tsv"),
        ]
    return Output(
        output_dir,
        metadata={
            **artifact_metadata(output_dir, files),
            TOOLS: MetadataValue.json({"tyler": tool_version(tyler.runner, "tyler")}),
            "artifact path": MetadataValue.path(output_dir),
            "input directory": MetadataValue.path(reconstructed_root_dir),
            "format": str(data_format),
            "LoDs": lods,
            "release": version_3dbag,
        },
    )


class TylerConfig(Config):
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_TYLER", "1")),
        description="RAYON_NUM_THREADS for tyler",
    )
    verbose: bool = False


@asset(
    deps={FLOORS},
    code_version=tool_versions.get_version("tyler"),
    pool="tyler",
)
def reconstruction_output_cityjson(
    context: AssetExecutionContext,
    config: TylerConfig,
    release_identity: Path,
    tyler: TylerResource,
    file_store: FileStoreResource,
    specs: Specs3DBAGResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """Tiles for distribution in CityJSON format.
    Generated with tyler."""
    return _tile_release(
        context,
        config,
        release_identity,
        tyler,
        file_store,
        specs,
        tiles_dir,
        data_format=TylerOutputFormat.CITYJSON,
        locations=(),
    )


def _write_quadtree_tsv(debug_dir: Path) -> Path:
    """Merge Tyler's quadtree cell polygons and identify the leaves."""
    level_paths = sorted(debug_dir.glob("quadtree_level-*.tsv"))
    if not level_paths:
        raise FileNotFoundError(
            f"No quadtree_level-*.tsv files in {debug_dir}. "
            "Check the reconstruction_output_cityjson logs for Tyler's --debug-dump-grid output."
        )

    rows_by_level: dict[int, list[dict[str, str]]] = defaultdict(list)
    required_fields = {"node_id", "node_level", "nr_items", "wkt"}
    for level_path in level_paths:
        with level_path.open(encoding="utf-8", newline="") as fo:
            reader = csv.DictReader(fo, delimiter="\t")
            missing = required_fields.difference(reader.fieldnames or ())
            if missing:
                raise ValueError(
                    f"Tyler quadtree {level_path} is missing columns {sorted(missing)}. "
                    "Check the Tyler debug output format."
                )
            for row in reader:
                try:
                    level, _, _ = (int(part) for part in row["node_id"].split("/"))
                except (AttributeError, ValueError) as exc:
                    raise ValueError(
                        f"Invalid node_id {row['node_id']!r} in {level_path} "
                        f"at line {reader.line_num}. Expected level/x/y as integers."
                    ) from exc
                rows_by_level[level].append(row)

    cells_by_level = {
        level: from_wkt([row["wkt"] for row in rows])
        for level, rows in rows_by_level.items()
    }
    internal_ids: set[str] = set()
    for level, parent_cells in cells_by_level.items():
        if level + 1 in cells_by_level:
            # Tyler child cells can share edges with their parent.
            child_index = STRtree(cells_by_level[level + 1])
            parent_indices, _ = child_index.query(parent_cells, predicate="covers")
            internal_ids.update(
                rows_by_level[level][index]["node_id"] for index in parent_indices
            )

    quadtree_path = debug_dir / "quadtree.tsv"
    with TemporaryDirectory(dir=debug_dir) as directory:
        pending_path = Path(directory) / quadtree_path.name
        with pending_path.open("w", encoding="utf-8", newline="") as fo:
            writer = csv.writer(fo, delimiter="\t")
            writer.writerow(["id", "level", "nr_items", "leaf", "wkt"])
            for rows in rows_by_level.values():
                for row in rows:
                    node_id = row["node_id"]
                    writer.writerow(
                        [
                            node_id,
                            row["node_level"],
                            row["nr_items"],
                            str(node_id not in internal_ids).lower(),
                            row["wkt"],
                        ]
                    )
        pending_path.replace(quadtree_path)
    logger.info(
        "Merged %d quadtree nodes from %d TSV files into %s",
        sum(len(rows) for rows in rows_by_level.values()),
        len(level_paths),
        quadtree_path,
    )
    return quadtree_path


@asset(
    ins={
        "reconstruction_output_cityjson": AssetIn(
            key=AssetKey(("export", "reconstruction_output_cityjson"))
        )
    },
)
def merged_quadtree(
    context: AssetExecutionContext, reconstruction_output_cityjson: Path
) -> Output[Path]:
    """Merge Tyler's CityJSON quadtree level files into the distribution layout."""
    with export_inputs(context, **{CITYJSON: reconstruction_output_cityjson}) as refs:
        quadtree_path = _write_quadtree_tsv(reconstruction_output_cityjson / "debug")
    return Output(
        quadtree_path,
        metadata={
            "artifact path": MetadataValue.path(quadtree_path),
            **artifact_metadata(
                quadtree_path,
                [quadtree_path, *quadtree_path.parent.glob("quadtree_level-*.tsv")],
            ),
            **references_metadata(refs),
        },
    )


@asset(
    deps={FLOORS},
    code_version=tool_versions.get_version("tyler"),
    pool="tyler",
)
def reconstruction_output_3dtiles_lod12(
    context: AssetExecutionContext,
    config: TylerConfig,
    release_identity: Path,
    tyler: TylerResource,
    file_store: FileStoreResource,
    specs: Specs3DBAGResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """Tiles for distribution, in Ogc 3D Tiles format, Level of Detail 1.2 buildings.
    Generated with tyler."""
    return _tile_release(
        context,
        config,
        release_identity,
        tyler,
        file_store,
        specs,
        tiles_dir,
        data_format=TylerOutputFormat.OGC3DTILES,
        locations=(LevelOfDetail.lod12,),
    )


@asset(
    deps={FLOORS},
    code_version=tool_versions.get_version("tyler"),
    pool="tyler",
)
def reconstruction_output_3dtiles_lod13(
    context: AssetExecutionContext,
    config: TylerConfig,
    release_identity: Path,
    tyler: TylerResource,
    file_store: FileStoreResource,
    specs: Specs3DBAGResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """Tiles for distribution, in Ogc 3D Tiles format, Level of Detail 1.3 buildings.
    Generated with tyler."""
    return _tile_release(
        context,
        config,
        release_identity,
        tyler,
        file_store,
        specs,
        tiles_dir,
        data_format=TylerOutputFormat.OGC3DTILES,
        locations=(LevelOfDetail.lod13,),
    )


@asset(
    deps={FLOORS},
    code_version=tool_versions.get_version("tyler"),
    pool="tyler",
)
def reconstruction_output_3dtiles_lod22(
    context: AssetExecutionContext,
    config: TylerConfig,
    release_identity: Path,
    tyler: TylerResource,
    file_store: FileStoreResource,
    specs: Specs3DBAGResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """Tiles for distribution, in Ogc 3D Tiles format, Level of Detail 2.2 buildings.
    Generated with tyler."""
    return _tile_release(
        context,
        config,
        release_identity,
        tyler,
        file_store,
        specs,
        tiles_dir,
        data_format=TylerOutputFormat.OGC3DTILES,
        locations=(LevelOfDetail.lod22,),
    )


def _tile_release(
    context: AssetExecutionContext,
    config: TylerConfig,
    release_identity: Path,
    tyler: TylerResource,
    file_store: FileStoreResource,
    specs: Specs3DBAGResource,
    tiles_dir: TilesDirResource,
    *,
    data_format: TylerOutputFormat,
    locations: tuple[LevelOfDetail, ...],
) -> Output[Path]:
    identity = read_release_identity(release_identity)
    root = file_store.stage_dir("floors_estimation")
    refs = [release_floors(context, identity, file_store)] if executing(context) else []
    selection = file_selection(context, root, refs) if refs else nullcontext(root)
    with selection as selected:
        output = reconstruction_output_tiles_func(
            data_format,
            identity.export_dir(file_store),
            selected,
            specs,
            tyler,
            tiles_dir,
            version_3dbag=identity.edition,
            rayon_num_threads=config.concurrency,
            locations=locations,
            verbose=config.verbose,
        )
    return Output(
        output.value,
        metadata={
            **output.metadata,
            **references_metadata(refs),
            "release key": identity.release_key,
        },
    )
