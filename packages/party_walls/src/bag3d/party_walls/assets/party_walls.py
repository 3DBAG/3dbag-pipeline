import json
from collections import defaultdict, deque
from collections.abc import Generator, Iterator
from concurrent.futures import (
    FIRST_COMPLETED,
    Executor,
    Future,
    ProcessPoolExecutor,
    ThreadPoolExecutor,
    wait,
)
from contextlib import closing
from dataclasses import asdict, dataclass, field
from importlib.metadata import version as package_version
from os import getenv
from pathlib import Path
from time import perf_counter
from typing import Any, cast

import cityjson_index
from bag3d.common.resources.cjindex import (
    CityIndexResource,
    iter_package_refs,
    open_ready_index,
    read_package_feature_json,
)
from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.types import PostgresTableIdentifier
from bag3d.common.utils.cityjsonseq import (
    EncodedFeature,
    FeatureRecord,
    write_feature_records_as_cityjsonseq,
)
from bag3d.common.utils.lineage import (
    RECONSTRUCTION,
    TOOLS,
    executing,
    file_selection,
    files_metadata,
    input_selection,
    reconstruction_refs,
    references_metadata,
    selected_tables,
)
from building_surfaces.walls import shared_walls
from dagster import (
    AssetExecutionContext,
    AssetKey,
    Config,
    MetadataValue,
    asset,
    get_dagster_logger,
)
from psycopg import sql as pgsql
from pydantic import Field

logger = get_dagster_logger("party_walls")

_PAGE_SIZE = 1000


def _env_flag(name: str) -> bool:
    return getenv(name, "0").strip().lower() in {"1", "true", "yes", "on"}


class PartyWallsConfig(Config):
    """Configuration for party_walls assets."""

    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_PARTY_WALLS", "4")),
        gt=0,
        description="Number of worker processes for building processing.",
    )
    pending_per_worker: int = Field(
        default=4,
        gt=0,
        description="Maximum number of outstanding building tasks per worker.",
    )
    writer_max_bytes: int = Field(
        default=64 * 1024 * 1024,
        gt=0,
        description="Combined feature payload limit for active and waiting tile writes. Larger tiles write alone.",
    )
    profile: bool = Field(
        default_factory=lambda: _env_flag("BAG3D_PROFILE_BUILDING_SURFACES"),
        description="Write a minimal timing summary for building_surfaces().",
    )


@dataclass(slots=True)
class BuildingTiming:
    pand_id: str
    adjacent_count: int
    load_target_s: float
    load_adjacent_s: float
    shared_walls_s: float
    overhead_s: float
    total_s: float


@dataclass(slots=True)
class BuildingProcessingResult:
    tile_id: str | None
    feature_json: EncodedFeature | None
    timing: BuildingTiming | None
    missing_lod: bool = False


@dataclass(slots=True)
class _Progress:
    context: AssetExecutionContext
    phase: str = "index"
    total: int = 0
    completed: int = 0
    submitted: int = 0
    skipped: int = 0
    missing_lod: int = 0
    tiles: int = 0
    written: int = 0
    started: float = field(default_factory=perf_counter)
    last_report: float = 0
    details: dict[str, float] = field(default_factory=dict)

    def start(self, phase: str, total: int) -> None:
        self.phase = phase
        self.total = total
        self.completed = 0
        self.started = perf_counter()
        self.details.clear()
        self.report("started")

    def report_workers(
        self,
        pending: dict[Future[BuildingProcessingResult], tuple[str, str]],
        buffered: int,
    ) -> None:
        running = awaiting_collection = 0
        for future in pending:
            if future.done():
                awaiting_collection += 1
            elif future.running():
                running += 1
        self.report(
            "running",
            running=running,
            queued=len(pending) - running - awaiting_collection,
            awaiting_collection=awaiting_collection,
            buffered=buffered,
        )

    def report(self, status: str, **extra: object) -> None:
        self.last_report = perf_counter()
        elapsed = self.last_report - self.started
        event = {
            "asset": "building_surfaces",
            "phase": self.phase,
            "status": status,
            "elapsed_s": round(elapsed, 6),
            "total": self.total,
            "completed": self.completed,
            "submitted": self.submitted,
            "skipped": self.skipped,
            "missing_lod": self.missing_lod,
            "failures": int(status == "failed"),
            "tiles_written": self.tiles,
            "features_written": self.written,
            **self.details,
            **extra,
        }
        if self.phase == "workers" and elapsed > 0:
            event["completed_per_s"] = round(self.completed / elapsed, 2)
        self.context.log.info(json.dumps(event))


def _find_building_part_id(feature: dict[str, Any]) -> str | None:
    """Return the BuildingPart object id or fall back to the first CityObject."""
    city_objects = feature.get("CityObjects", {})
    for object_id, city_object in city_objects.items():
        if city_object.get("type") == "BuildingPart":
            return object_id
    return next(iter(city_objects), None)


def _has_lod_geometry(
    feature: dict[str, Any], object_id: str, lod: str = "2.2"
) -> bool:
    """Return whether a CityObject has any geometry at the given LoD.

    Mirrors ``building_surfaces.walls.CityModel``, which drops every geometry
    whose LoD does not match before computing shared walls. A building with no
    matching geometry would otherwise make ``shared_walls()`` raise.
    """
    city_object = feature.get("CityObjects", {}).get(object_id)
    if city_object is None:
        return False
    return any(
        str(geometry.get("lod")) == lod for geometry in city_object.get("geometry", [])
    )


_SURFACE_ATTRIBUTES: tuple[str, ...] = (
    "b3_opp_scheidingsmuur",
    "b3_opp_buitenmuur",
    "b3_opp_grond",
    "b3_opp_dak_plat",
    "b3_opp_dak_schuin",
)


def _set_surface_attributes(
    feature: dict[str, Any], values: dict[str, float | None]
) -> None:
    """Set the ``b3_opp_*`` surface attributes on the feature's Building object."""
    for obj in feature["CityObjects"].values():
        if obj["type"] == "Building":
            obj.setdefault("attributes", {}).update(values)
            return


def _tile_id_from_source_path(
    source_path: str | Path,
    models_root: Path,
) -> str:
    """Derive the output tile id from an indexed feature source path.

    Roofer writes tile-level CityJSONSeq data, but the indexed source path
    remains an implementation detail. This helper relies only on the path
    segments under the stage root, yielding the stable ``z/x/y`` tile id.
    """
    source = Path(source_path)
    try:
        rel_path = source.relative_to(models_root)
    except ValueError:
        rel_path = source

    if len(rel_path.parts) >= 3:
        return "/".join(rel_path.parts[:3])
    if len(rel_path.parts) == 2:
        return rel_path.parts[0]
    return rel_path.stem


_worker_index: cityjson_index.OpenedIndex | None = None


def _init_worker(dataset_dir: str) -> None:
    """Open one index per process. Neighbour references arrive with each task."""
    global _worker_index
    _worker_index = cityjson_index.OpenedIndex.open(dataset_dir)


def _process_building(
    pand_id: str,
    ref: cityjson_index.PackageRef,
    tile_id: str,
    profile: bool,
    neighbours: list[cityjson_index.PackageRef],
) -> BuildingProcessingResult:
    """Process a single building: compute shared_walls and inject attributes.

    Returns the modified feature JSON, tile_id, and optional timing information.
    """
    total_start = perf_counter()
    assert _worker_index is not None

    target_load_start = perf_counter()
    target_feature = read_package_feature_json(_worker_index, ref)
    target_part_id = _find_building_part_id(target_feature)
    load_target_s = perf_counter() - target_load_start
    if target_part_id is None:
        logger.debug("No BuildingPart found in %s, skipping.", pand_id)
        return BuildingProcessingResult(tile_id=None, feature_json=None, timing=None)
    if not _has_lod_geometry(target_feature, target_part_id):
        logger.debug(
            "No LoD 2.2 geometry for %s, writing null surface attributes.", pand_id
        )
        _set_surface_attributes(
            target_feature, {name: None for name in _SURFACE_ATTRIBUTES}
        )
        return BuildingProcessingResult(
            tile_id=tile_id,
            feature_json=EncodedFeature.from_dict(target_feature),
            timing=None,
            missing_lod=True,
        )

    adjacent_args = []
    adjacent_count = 0
    adjacent_load_start = perf_counter()
    for adj_ref in neighbours:
        adj_feature = read_package_feature_json(_worker_index, adj_ref)
        if adj_feature is None:
            continue
        adj_part_id = _find_building_part_id(adj_feature)
        if adj_part_id is not None:
            adjacent_args.append((adj_feature, adj_part_id))
            adjacent_count += 1
    load_adjacent_s = perf_counter() - adjacent_load_start

    shared_walls_start = perf_counter()
    result = shared_walls(
        target=(target_feature, target_part_id),
        adjacent=adjacent_args,
    )
    shared_walls_s = perf_counter() - shared_walls_start

    _set_surface_attributes(
        target_feature,
        {
            "b3_opp_scheidingsmuur": result.area_shared_wall,
            "b3_opp_buitenmuur": result.area_exterior_wall,
            "b3_opp_grond": result.area_ground,
            "b3_opp_dak_plat": result.area_roof_flat,
            "b3_opp_dak_schuin": result.area_roof_sloped,
        },
    )

    timing = None
    if profile:
        total_s = perf_counter() - total_start
        accounted_s = load_target_s + load_adjacent_s + shared_walls_s
        timing = BuildingTiming(
            pand_id=pand_id,
            adjacent_count=adjacent_count,
            load_target_s=load_target_s,
            load_adjacent_s=load_adjacent_s,
            shared_walls_s=shared_walls_s,
            overhead_s=total_s - accounted_s,
            total_s=total_s,
        )

    return BuildingProcessingResult(
        tile_id=tile_id,
        feature_json=EncodedFeature.from_dict(target_feature),
        timing=timing,
    )


def _summarize_building_timings(
    timings: list[BuildingTiming],
    *,
    adjacency_query_s: float,
    adjacency_rows: int,
    features_written: int,
    tiles_written: int,
    index_load_s: float,
    tile_grouping_s: float,
    processing_total_s: float,
    asset_total_s: float,
    max_workers: int,
) -> dict[str, Any]:
    if not timings:
        return {
            "adjacency_query_s": adjacency_query_s,
            "adjacency_rows": adjacency_rows,
            "features_written": features_written,
            "tiles_written": tiles_written,
            "max_workers": max_workers,
            "index_load_s": index_load_s,
            "tile_grouping_s": tile_grouping_s,
            "processing_total_s": processing_total_s,
            "asset_total_s": asset_total_s,
            "buildings_profiled": 0,
            "load_target_total_s": 0.0,
            "load_adjacent_total_s": 0.0,
            "shared_walls_total_s": 0.0,
            "overhead_total_s": 0.0,
            "mean_building_total_s": 0.0,
            "top_slowest_buildings": [],
        }

    total_building_s = sum(item.total_s for item in timings)
    return {
        "adjacency_query_s": adjacency_query_s,
        "adjacency_rows": adjacency_rows,
        "features_written": features_written,
        "tiles_written": tiles_written,
        "max_workers": max_workers,
        "index_load_s": index_load_s,
        "tile_grouping_s": tile_grouping_s,
        "processing_total_s": processing_total_s,
        "asset_total_s": asset_total_s,
        "buildings_profiled": len(timings),
        "load_target_total_s": sum(item.load_target_s for item in timings),
        "load_adjacent_total_s": sum(item.load_adjacent_s for item in timings),
        "shared_walls_total_s": sum(item.shared_walls_s for item in timings),
        "overhead_total_s": sum(item.overhead_s for item in timings),
        "mean_building_total_s": total_building_s / len(timings),
        "top_slowest_buildings": [
            asdict(item)
            for item in sorted(timings, key=lambda item: item.total_s, reverse=True)[
                :10
            ]
        ],
    }


@asset(
    deps=[
        AssetKey(["input", "intermediary", "bag_adjacency"]),
        AssetKey(["input", "tiles"]),
        AssetKey(["reconstruction", "reconstructed_building_models"]),
    ],
)
def building_surfaces(
    context: AssetExecutionContext,
    config: PartyWallsConfig,
    reconstruction_index: CityIndexResource,
    computation_db: DatabaseResource,
    file_store: FileStoreResource,
) -> list[Path]:
    """Feature-based party walls calculation using bag3d-surfaces shared_walls().

    Pages over reconstructed CityJSONFeature references from ``reconstruction_index``,
    queries adjacent building IDs from the row-based bag_adjacency table, and
    computes party walls using shared_walls(). Results are written to
    stages/party_walls/{tile_id}/.
    """
    if not executing(context):
        return _build_surfaces(
            context, config, reconstruction_index, computation_db, file_store
        )

    root = Path(reconstruction_index.dataset_dir).absolute()
    tables = {
        AssetKey(["input", "intermediary", "bag_adjacency"]): PostgresTableIdentifier(
            "reconstruction_input", "bag_adjacency"
        ),
    }
    automatic = RECONSTRUCTION.to_user_string() not in input_selection(context)
    if automatic:
        tables[AssetKey(["input", "tiles"])] = PostgresTableIdentifier(
            "reconstruction_input", "tiles"
        )
    with selected_tables(context, computation_db, tables) as table_refs:
        partitions = []
        if automatic:
            partitions = [
                row[0]
                for row in computation_db.connection.get_query(
                    pgsql.SQL("SELECT tile_id FROM reconstruction_input.tiles")
                )
            ]
        refs = reconstruction_refs(context, partitions)
        with file_selection(context, root, refs) as snapshot:
            paths = _build_surfaces(
                context,
                config,
                CityIndexResource(dataset_dir=str(snapshot)),
                computation_db,
                file_store,
            )
            metadata = files_metadata(paths)
    context.add_output_metadata(
        {
            **metadata,
            **references_metadata([*refs, *table_refs]),
            TOOLS: MetadataValue.json(
                {"building-surfaces": package_version("building-surfaces")}
            ),
        }
    )
    return paths


@dataclass(slots=True)
class _Tile:
    remaining: int
    features: list[FeatureRecord] = field(default_factory=list)
    payload_bytes: int = 0


def _completed_tiles(
    executor: Executor,
    *,
    tiles: dict[str, list[tuple[str, cityjson_index.PackageRef]]],
    config: PartyWallsConfig,
    adjacency: dict[str, list[cityjson_index.PackageRef]],
    source_paths: dict[str, str],
    building_timings: list[BuildingTiming],
    progress: _Progress,
) -> Generator[tuple[str, _Tile]]:
    """Refill on any completion and release each tile as soon as it is complete."""
    tasks = (
        (tile_id, pand_id, ref)
        for tile_id, buildings in tiles.items()
        for pand_id, ref in buildings
    )
    pending: dict[Future[BuildingProcessingResult], tuple[str, str]] = {}
    partial: dict[str, _Tile] = {}
    limit = config.concurrency * config.pending_per_worker
    # Reserve a slot for each submitted building until its tile is released.
    # Two full tiles fit even when one has a straggler. Grouped submission
    # guarantees at least one tile can finish whenever the window fills.
    window = max(limit, 2 * max(map(len, tiles.values()), default=0))
    outstanding = 0

    def refill() -> None:
        nonlocal outstanding
        while len(pending) < limit and outstanding < window:
            task = next(tasks, None)
            if task is None:
                break
            tile_id, pand_id, ref = task
            try:
                future = executor.submit(
                    _process_building,
                    pand_id,
                    ref,
                    tile_id,
                    config.profile,
                    adjacency.get(pand_id, []),
                )
            except Exception as exc:
                raise RuntimeError(f"Error submitting building {pand_id}") from exc
            pending[future] = tile_id, pand_id
            outstanding += 1
            progress.submitted += 1

    try:
        refill()
        while pending:
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            while done:
                future = done.pop()
                tile_id, pand_id = pending.pop(future)
                try:
                    result = future.result()
                except Exception as exc:
                    raise RuntimeError(f"Error processing building {pand_id}") from exc

                if tile_id not in partial:
                    partial[tile_id] = _Tile(len(tiles[tile_id]))
                tile = partial[tile_id]
                tile.remaining -= 1
                progress.completed += 1
                if result.timing is not None:
                    building_timings.append(result.timing)
                if result.missing_lod:
                    progress.missing_lod += 1
                if result.feature_json is None or result.tile_id is None:
                    progress.skipped += 1
                else:
                    if result.tile_id != tile_id:
                        raise RuntimeError(f"Unexpected tile for building {pand_id}")
                    tile.payload_bytes += len(result.feature_json.payload)
                    tile.features.append(
                        FeatureRecord(result.feature_json, source_paths[pand_id])
                    )
                if (
                    progress.completed % 100 == 0
                    and perf_counter() - progress.last_report >= 30
                ):
                    progress.report_workers(pending, outstanding - len(pending))
                if tile.remaining == 0:
                    outstanding -= len(tiles[tile_id])
                    # Keep workers supplied even when the writer applies backpressure.
                    refill()
                    yield tile_id, partial.pop(tile_id)
            refill()
    finally:
        for future in pending:
            future.cancel()


def _write_tile(
    path: Path, features: list[FeatureRecord], previous: Future[float] | None
) -> float:
    # The single writer runs in FIFO order. Never publish past a failed tile.
    if previous is not None:
        previous.result()
    start = perf_counter()
    write_feature_records_as_cityjsonseq(path, features)
    return perf_counter() - start


@dataclass(slots=True)
class _PendingWrite:
    future: Future[float]
    path: Path
    count: int
    size: int


@dataclass(slots=True)
class _TileWriter:
    executor: Executor
    max_bytes: int
    progress: _Progress
    pending: deque[_PendingWrite] = field(default_factory=deque)
    pending_bytes: int = 0
    files: list[Path] = field(default_factory=list)
    features_written: int = 0

    def submit(self, path: Path, features: list[FeatureRecord], size: int) -> None:
        # One active and one waiting tile. An oversized tile must run alone.
        while self.pending and (
            self.pending[0].future.done()
            or len(self.pending) == 2
            or self.pending_bytes + size > self.max_bytes
        ):
            self.collect()
        previous = self.pending[-1].future if self.pending else None
        future = self.executor.submit(_write_tile, path, features, previous)
        self.pending.append(_PendingWrite(future, path, len(features), size))
        self.pending_bytes += size

    def collect(self) -> None:
        write = self.pending.popleft()
        self.progress.phase = "output"
        elapsed = write.future.result()
        self.pending_bytes -= write.size
        self.files.append(write.path)
        self.features_written += write.count
        self.progress.tiles += 1
        self.progress.written += write.count
        details = self.progress.details
        details["write_s"] = details.get("write_s", 0) + elapsed
        self.progress.phase = "workers"


def _write_completed_tiles(
    tiles: Iterator[tuple[str, _Tile]],
    *,
    output_dir: Path,
    writer_max_bytes: int,
    progress: _Progress,
) -> tuple[list[Path], int]:
    with ThreadPoolExecutor(max_workers=1) as executor:
        writer = _TileWriter(executor, writer_max_bytes, progress)
        try:
            for tile_id, tile in tiles:
                if tile.remaining:
                    raise RuntimeError(f"Incomplete results for tile {tile_id}")
                if tile.features:
                    out_dir = output_dir / tile_id
                    out_file = out_dir / f"{out_dir.name}.city.jsonl"
                    writer.submit(out_file, tile.features, tile.payload_bytes)
        finally:
            while writer.pending:
                writer.collect()
    return writer.files, writer.features_written


def _build_surfaces(
    context: AssetExecutionContext,
    config: PartyWallsConfig,
    reconstruction_index: CityIndexResource,
    computation_db: DatabaseResource,
    file_store: FileStoreResource,
) -> list[Path]:
    progress = _Progress(context)
    try:
        return _run_surfaces(
            context, config, reconstruction_index, computation_db, file_store, progress
        )
    except Exception:
        progress.report("failed")
        raise


def _run_surfaces(
    context: AssetExecutionContext,
    config: PartyWallsConfig,
    reconstruction_index: CityIndexResource,
    computation_db: DatabaseResource,
    file_store: FileStoreResource,
    progress: _Progress,
) -> list[Path]:
    asset_start = perf_counter()
    progress.start("index", 1)

    index_load_start = perf_counter()
    idx = open_ready_index(reconstruction_index)
    with closing(idx):
        total = idx.feature_bounds_summary().package_count
        progress.completed = 1
        progress.report("finished", packages=total)
        if total == 0:
            logger.warning("No packages found in reconstruction index, skipping.")
            return []

        models_root = Path(reconstruction_index.dataset_dir)

        # Collect package refs and resolve provenance once per page.
        features_index: dict[str, cityjson_index.PackageRef] = {}
        source_paths: dict[str, str] = {}
        progress.start("references", total)
        times = progress.details
        times.update(pages=0, fetch_s=0, paths_s=0, insert_s=0)
        pages = iter_package_refs(idx, _PAGE_SIZE)
        while True:
            start = perf_counter()
            refs = next(pages, None)
            fetched = perf_counter()
            times["fetch_s"] += fetched - start
            if refs is None:
                break
            paths = idx.package_source_paths(refs)
            resolved = perf_counter()
            times["paths_s"] += resolved - fetched
            for ref, source_path in zip(refs, paths, strict=True):
                features_index[ref.model_id] = ref
                source_paths[ref.model_id] = source_path
            times["insert_s"] += perf_counter() - resolved
            times["pages"] += 1
            progress.completed += len(refs)
            if times["pages"] % 100 == 0:
                progress.report("running")
        progress.report("finished", unique_buildings=len(features_index))
    index_load_s = perf_counter() - index_load_start

    pand_ids = list(features_index.keys())

    # Query bag_adjacency for all pand_ids
    progress.start("adjacency", len(pand_ids))
    adjacency_query_start = perf_counter()
    query = pgsql.SQL(
        """
        SELECT identificatie, adjacent_identificatie
        FROM reconstruction_input.bag_adjacency
        WHERE identificatie = ANY({pand_ids})
        """
    ).format(pand_ids=pgsql.Literal(pand_ids))
    rows = cast(list[dict[str, Any]], computation_db.connection.get_dict(query))
    adjacency_query_s = perf_counter() - adjacency_query_start
    adjacency_rows = len(rows)
    # Resolve across the entire index before grouping by tile. Missing neighbours
    # are outside the reconstruction and cannot contribute a shared wall.
    adjacency: dict[str, list[cityjson_index.PackageRef]] = defaultdict(list)
    for row in rows:
        neighbour = features_index.get(row["adjacent_identificatie"])
        if neighbour is not None:
            adjacency[row["identificatie"]].append(neighbour)
    progress.completed = len(pand_ids)
    progress.report("finished", rows=adjacency_rows, query_s=adjacency_query_s)
    del rows, pand_ids, query

    # Group buildings by tile using the indexed source path, not the per-feature
    # reconstruction file layout.
    progress.start("grouping", len(features_index))
    tile_grouping_start = perf_counter()
    tiles_with_buildings: dict[str, list[tuple[str, cityjson_index.PackageRef]]] = (
        defaultdict(list)
    )
    for pand_id, ref in features_index.items():
        tile_id = _tile_id_from_source_path(source_paths[pand_id], models_root)
        tiles_with_buildings[tile_id].append((pand_id, ref))
    progress.completed = len(features_index)
    progress.report("finished", tiles=len(tiles_with_buildings))
    del features_index
    tile_grouping_s = perf_counter() - tile_grouping_start

    # Process buildings concurrently; workers return modified feature JSON
    output_dir = file_store.stage_dir("party_walls")
    building_timings: list[BuildingTiming] = []
    progress.start("workers", len(source_paths))
    processing_start = perf_counter()
    with ProcessPoolExecutor(
        max_workers=config.concurrency,
        initializer=_init_worker,
        initargs=(reconstruction_index.dataset_dir,),
    ) as executor:
        with closing(
            _completed_tiles(
                executor,
                tiles=tiles_with_buildings,
                config=config,
                adjacency=adjacency,
                source_paths=source_paths,
                building_timings=building_timings,
                progress=progress,
            )
        ) as tiles:
            files_written, features_written = _write_completed_tiles(
                tiles,
                output_dir=output_dir,
                writer_max_bytes=config.writer_max_bytes,
                progress=progress,
            )
    progress.report("finished")
    progress.phase = "output"
    processing_total_s = perf_counter() - processing_start

    metadata: dict[str, Any] = {
        "Nr. features": features_written,
        "Nr. tiles": len(files_written),
        "Path": MetadataValue.path(str(output_dir)),
    }
    if config.profile:
        summary = _summarize_building_timings(
            building_timings,
            adjacency_query_s=adjacency_query_s,
            adjacency_rows=adjacency_rows,
            features_written=features_written,
            tiles_written=len(files_written),
            index_load_s=index_load_s,
            tile_grouping_s=tile_grouping_s,
            processing_total_s=processing_total_s,
            asset_total_s=perf_counter() - asset_start,
            max_workers=config.concurrency,
        )
        profile_path = output_dir / "_profiling" / "building_surfaces_profile.json"
        profile_path.parent.mkdir(parents=True, exist_ok=True)
        profile_path.write_text(
            json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8"
        )
        metadata["Profile"] = MetadataValue.path(str(profile_path))
        metadata["Profile shared_walls total (s)"] = round(
            summary["shared_walls_total_s"], 3
        )
        metadata["Profile asset total (s)"] = round(summary["asset_total_s"], 3)
    context.add_output_metadata(metadata=metadata)
    progress.report("finished", asset_elapsed_s=perf_counter() - asset_start)
    return files_written
