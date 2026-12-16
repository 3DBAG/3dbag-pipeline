"""Assemble and verify the spec-defined national GeoPackage."""

import shlex
import sqlite3
from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from math import isclose, isfinite
from pathlib import Path
from zipfile import ZipFile

from bag3d.common.resources.executables import CommandRunner
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.specs.projections.geopackage import GeoPackageContainer

from bag3d.export.assets.export.inspect_geopackage import (
    _identifier,
    _ogr_json,
    gdal_directory,
    ogr_sql_rows,
)
from bag3d.export.assets.export.geopackage_types import (
    DATE_FORMAT,
    YEAR_FORMATS,
    allowed_declared_types,
    invalid_value_condition,
)

GEOPACKAGE_MEMBER = "3dbag_nl.gpkg"
SRS_ID = 7415
RD_SRS_ID = 28992
GPKG_APPLICATION_ID = 0x47504B47
GEOMETRY_ID = "geometry_id"
SEMANTIC_ID = "semantic_id"
SEMANTICS = "semantics"
SEMANTIC_HIERARCHY = "semantic_hierarchy"
CITYOBJECT_HIERARCHY = "cityobject_hierarchy"

_SURFACE_INDICES = ("solid_ix", "shell_ix", "surface_ix")
_INTEGER = {"id", GEOMETRY_ID, SEMANTIC_ID, "primitive_ix", *_SURFACE_INDICES}
_NULLABLE = {"lod", "geometry_lod", *_SURFACE_INDICES}
_EXTENT_COLUMNS = "min_x, min_y, max_x, max_y"

type Extent = tuple[float, float, float, float]


@dataclass(frozen=True)
class Column:
    storage: str
    nullable: bool
    primary_key: int = 0
    encoding: str | None = None
    boolean: bool = False


@dataclass(frozen=True)
class Layer:
    projection: GeoPackageContainer
    columns: dict[str, Column]
    geometry_type: str | None

    @property
    def name(self) -> str:
        return self.projection.name

    @property
    def registration(self) -> tuple[str, str, int, int, int] | None:
        if self.geometry_type is None:
            return None
        return ("geom", self.geometry_type, SRS_ID, 1, 0)

    @property
    def contents(self) -> tuple[str, int | None]:
        return ("features", SRS_ID) if self.geometry_type else ("attributes", None)


def _layers(specs: Specs3DBAGResource) -> dict[str, Layer]:
    layers = {}
    for projected in specs.geopackage.containers:
        geometry_type = {
            "layer": "MULTIPOLYGON",
            "semantics": "GEOMETRY",
            "hierarchy": None,
        }[projected.kind]
        columns = {}
        for name in projected.structural_columns:
            if name == "geom":
                assert geometry_type is not None
                selector = projected.selector
                columns[name] = Column(
                    geometry_type,
                    nullable=(
                        selector is not None
                        and selector.city_object_type == "BuildingPart"
                        and GEOMETRY_ID in projected.structural_columns
                    ),
                )
            elif projected.kind == "hierarchy":
                columns[name] = Column(
                    "INTEGER" if projected.name == SEMANTIC_HIERARCHY else "TEXT",
                    nullable=False,
                    primary_key=len(columns) + 1,
                )
            else:
                columns[name] = Column(
                    "INTEGER" if name in _INTEGER else "TEXT",
                    nullable=name in _NULLABLE,
                    primary_key=int(name == "id"),
                )
        for name, projected_attribute in projected.attributes.items():
            attribute = specs.attributes[name]
            columns[projected_attribute.column] = Column(
                storage=projected_attribute.type,
                nullable=attribute.nullable,
                encoding=projected_attribute.encoding or attribute.value_format,
                boolean=attribute.type.base_type.value == "bool",
            )
        layers[projected.name] = Layer(projected, columns, geometry_type)
    return layers


def _run_gdal(
    runner: CommandRunner,
    directory: Path,
    executable: str,
    arguments: list[str],
    operation: str,
) -> None:
    result = runner.run(
        "{exe} {args}",
        exe_name=executable,
        kwargs={"args": shlex.join(arguments)},
        local_path=directory,
    )
    if not result.success:
        detail = result.stderr.strip() or result.stdout.strip()
        raise RuntimeError(
            f"{executable} could not {operation} (exit {result.returncode}). {detail[-1000:]}"
        )


def _initialize(runner: CommandRunner, path: Path, layers: Mapping[str, Layer]) -> None:
    seed = path.with_name("seed.geojson")
    seed.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")
    directory = gdal_directory(runner, path.parent)
    _run_gdal(
        runner,
        path.parent,
        "ogr2ogr",
        [
            "-f",
            "GPKG",
            "-dsco",
            "VERSION=1.3",
            "-dsco",
            "CRS_WKT_EXTENSION=YES",
            "-lco",
            "SPATIAL_INDEX=NO",
            "-a_srs",
            f"EPSG:{SRS_ID}",
            "-nlt",
            "MULTIPOLYGONZ",
            str(directory / path.name),
            str(directory / seed.name),
        ],
        f"initialize {path}",
    )
    with closing(sqlite3.connect(path)) as db, db:
        # Keep GDAL's core tables and CRS. Use the converter's structural layout
        # and the pinned attribute projection for the user tables.
        db.execute("DROP TABLE seed")
        db.execute("DELETE FROM gpkg_geometry_columns WHERE table_name = 'seed'")
        db.execute("DELETE FROM gpkg_contents WHERE table_name = 'seed'")
        db.execute("DROP TABLE gpkg_ogr_contents")
        for layer in layers.values():
            fields = [
                f"{_identifier(name)} {column.storage}"
                + (" PRIMARY KEY" if name == "id" else "")
                + (" NOT NULL" if not column.nullable and name != "id" else "")
                for name, column in layer.columns.items()
            ]
            if layer.geometry_type is None:
                fields.append("PRIMARY KEY (parent_id, child_id)")
            db.execute(f"CREATE TABLE {_identifier(layer.name)} ({', '.join(fields)})")
            db.execute(
                "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id) "
                "VALUES (?, ?, ?, ?)",
                (layer.name, layer.contents[0], layer.name, layer.contents[1]),
            )
            if layer.registration is not None:
                db.execute(
                    "INSERT INTO gpkg_geometry_columns VALUES (?, ?, ?, ?, ?, ?)",
                    (layer.name, *layer.registration),
                )


def _issue(location: str, expected: object, observed: object) -> ValueError:
    return ValueError(f"{location}: expected {expected!r}, observed {observed!r}")


def _columns(db: sqlite3.Connection, layer: str) -> dict[str, tuple[str, bool, int]]:
    return {
        name: (storage.upper(), bool(not_null), key)
        for _, name, storage, not_null, _, key in db.execute(
            "SELECT * FROM pragma_table_info(?, 'tile')", (layer,)
        )
    }


def _source_inventory(
    db: sqlite3.Connection, layers: Mapping[str, Layer], tile: str
) -> tuple[dict[str, Extent | None], int, str | None]:
    app_id = db.execute("PRAGMA tile.application_id").fetchone()[0]
    if app_id != GPKG_APPLICATION_ID:
        raise _issue(f"{tile} GeoPackage application ID", GPKG_APPLICATION_ID, app_id)
    tables = {
        name
        for (name,) in db.execute(
            "SELECT name FROM tile.sqlite_schema WHERE type IN ('table', 'view')"
        )
        if not name.startswith(("gpkg_", "sqlite_", "rtree_"))
    }
    contents = {
        name: (kind, srs_id, bbox)
        for name, kind, srs_id, *bbox in db.execute(
            f"SELECT table_name, data_type, srs_id, {_EXTENT_COLUMNS} FROM tile.gpkg_contents"
        )
    }
    geometry = {
        row[0]: row[1:]
        for row in db.execute(
            "SELECT table_name, column_name, geometry_type_name, srs_id, z, m "
            "FROM tile.gpkg_geometry_columns"
        )
    }
    if tables != contents.keys() or tables - layers.keys():
        raise _issue(
            f"{tile} user tables and GeoPackage registrations",
            f"matching inventories from {sorted(layers)}",
            (sorted(tables), sorted(contents)),
        )
    source_srs_id = next(
        (registration[2] for registration in geometry.values()), SRS_ID
    )
    if source_srs_id not in {SRS_ID, RD_SRS_ID}:
        raise _issue(f"{tile} CRS", (SRS_ID, RD_SRS_ID), source_srs_id)
    expected_geometry = {
        name: (*registration[:2], source_srs_id, *registration[3:])
        for name in tables
        if (registration := layers[name].registration) is not None
    }
    if geometry != expected_geometry:
        for name in sorted(geometry.keys() | expected_geometry.keys()):
            if geometry.get(name) != expected_geometry.get(name):
                raise _issue(
                    f"{tile}, layer {name} geometry registration",
                    expected_geometry.get(name),
                    geometry.get(name),
                )
    required = {name for name, layer in layers.items() if not layer.geometry_type}
    if missing := required - tables:
        raise _issue(
            f"{tile} missing hierarchy tables", sorted(required), sorted(missing)
        )

    definition = None
    if geometry:
        crs = db.execute(
            "SELECT organization, organization_coordsys_id, definition_12_063 "
            "FROM tile.gpkg_spatial_ref_sys WHERE srs_id = ?",
            (source_srs_id,),
        ).fetchone()
        wkt_type = "COMPOUNDCRS" if source_srs_id == SRS_ID else "PROJCRS"
        if (
            crs is None
            or crs[:2] != ("EPSG", source_srs_id)
            or not isinstance(crs[2], str)
            or not crs[2].startswith(f"{wkt_type}[")
            or not crs[2].rstrip().endswith(f'ID["EPSG",{source_srs_id}]]')
        ):
            raise _issue(f"{tile} CRS", f"EPSG:{source_srs_id} {wkt_type} WKT", crs)
        if source_srs_id == SRS_ID:
            definition = crs[2]

    extents = {}
    for name, (kind, srs_id, bbox) in contents.items():
        expected_kind, expected_srs = layers[name].contents
        expected = (expected_kind, source_srs_id if expected_srs is not None else None)
        if (kind, srs_id) != expected:
            raise _issue(
                f"{tile}, layer {name} contents registration",
                expected,
                (kind, srs_id),
            )
        if bbox == [None] * 4:
            extents[name] = None
        elif (
            kind == "features"
            and all(
                isinstance(value, (int, float)) and isfinite(value) for value in bbox
            )
            and bbox[0] <= bbox[2]
            and bbox[1] <= bbox[3]
        ):
            extents[name] = (bbox[0], bbox[1], bbox[2], bbox[3])
        else:
            raise _issue(
                f"{tile}, layer {name} extent", "finite XY extent or NULL", bbox
            )
    return extents, source_srs_id, definition


def _invalid_geometry(layer: Layer, source_srs_id: int) -> str:
    # cjconvert writes little-endian ISO WKB with an XYZ envelope for nonempty
    # geometries and no envelope for empty ones. Check the header, CRS and Z type.
    srs = source_srs_id.to_bytes(4, "little").hex().upper()
    geometry_types = (1006,) if layer.projection.kind == "layer" else range(1001, 1008)
    wkb_headers = ", ".join(
        f"'01{code.to_bytes(4, 'little').hex().upper()}'" for code in geometry_types
    )
    return (
        "typeof(geom) <> 'blob' OR length(geom) < 17 OR "
        f"hex(substr(geom, 1, 8)) NOT IN ('47500005{srs}', '47500011{srs}') OR "
        "hex(substr(geom, CASE hex(substr(geom, 4, 1)) WHEN '05' THEN 57 "
        f"ELSE 9 END, 5)) NOT IN ({wkb_headers})"
    )


def _normalize_roofer_date(field: str) -> str:
    # Roofer writes years < 1000 without leading zeros and leaves a trailing T.
    return (
        f"(CASE WHEN typeof({field}) = 'text' AND ("
        f"{field} GLOB '[1-9]-[0-9][0-9]-[0-9][0-9]T' "
        f"OR {field} GLOB '[1-9][0-9]-[0-9][0-9]-[0-9][0-9]T' "
        f"OR {field} GLOB '[1-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T'"
        f") THEN substr('000' || substr({field}, 1, length({field}) - 1), -10) "
        f"ELSE {field} END)"
    )


def _format_sample_value(value: object, kind: str) -> str:
    if isinstance(value, bytes):
        return f"<blob {len(value)} bytes> ({kind})"
    if isinstance(value, str) and len(value) > 80:
        return f"{value[:80]!r}... ({kind})"
    return f"{value!r} ({kind})"


def _invalid_value(
    name: str, field: str, column: Column, layer: Layer, source_srs_id: int
) -> str:
    if name == "geom":
        invalid = _invalid_geometry(layer, source_srs_id)
        return f"geom IS NOT NULL AND ({invalid})" if column.nullable else invalid
    conditions = [
        invalid_value_condition(
            field,
            column.storage,
            encoding=column.encoding,
            boolean=column.boolean,
            nullable=False,
        )
    ]
    if name in _INTEGER - {"id"} or (
        layer.name == SEMANTIC_HIERARCHY and name in {"parent_id", "child_id"}
    ):
        conditions.append(f"{field} < 0")
    selector = layer.projection.selector
    if selector is not None:
        expected = {
            "cityobject_type": selector.city_object_type,
            "geometry_type": selector.geometry_family,
            "lod": selector.lod,
        }.get(name)
        if expected is not None:
            literal = expected.replace("'", "''")
            conditions.append(f"{field} IS NOT '{literal}'")
            return " OR ".join(conditions)
    invalid = " OR ".join(conditions)
    if column.nullable:
        return f"{field} IS NOT NULL AND ({invalid})"
    return invalid


def _source_columns(
    db: sqlite3.Connection,
    layer: Layer,
    tile: str,
    extent: Extent | None,
    source_srs_id: int,
) -> tuple[int, dict[str, str]]:
    observed = _columns(db, layer.name)
    location = f"{tile}, layer {layer.name}"
    if unexpected := observed.keys() - layer.columns.keys():
        raise _issue(f"{location} fields", sorted(layer.columns), sorted(unexpected))
    checks, expressions = {}, {}
    for name, column in layer.columns.items():
        field = _identifier(name)
        if name not in observed:
            if name in layer.projection.structural_columns:
                raise _issue(f"{location}, field {name}", column.storage, "missing")
            checks[name] = "0" if column.nullable else "1"
            expressions[name] = "NULL"
            continue

        storage, not_null, key = observed[name]
        # The shared Table 1 model owns the writer-contract equivalences: a
        # BOOLEAN attribute declared as INTEGER, and a %Y year column declared
        # as INTEGER even though it is projected as TEXT.
        allowed = allowed_declared_types(column.storage, encoding=column.encoding)
        # cjconvert declares an all-NULL attribute as TEXT when inferring its type.
        require_all_null = (
            storage == "TEXT"
            and column.storage in {"INTEGER", "REAL"}
            and column.nullable
            and name not in layer.projection.structural_columns
        )
        if (
            (storage not in allowed and not require_all_null)
            or key != column.primary_key
            or (
                name in layer.projection.structural_columns
                and name != "id"
                # cjconvert declares all feature geometry columns nullable
                # when exporting semantics. LoD0 still requires a value.
                and (name != "geom" or layer.projection.kind != "layer")
                and not column.nullable
                and not not_null
            )
        ):
            raise _issue(
                f"{location}, field {name} declaration (type, required, primary key position)",
                (column.storage, not column.nullable, column.primary_key),
                observed[name],
            )
        if require_all_null:
            checks[name] = f"{field} IS NOT NULL"
            expressions[name] = "NULL"
            continue
        if column.encoding == DATE_FORMAT:
            field = _normalize_roofer_date(field)
        checks[name] = _invalid_value(name, field, column, layer, source_srs_id)
        if name == "attribute__b3_pw_datum":
            # Roofer uses zero when no point-cloud acquisition year is known.
            checks[name] = f"({checks[name]}) AND {field} IS NOT 0"
        if name == "geom" and source_srs_id == RD_SRS_ID:
            # Reconstruction heights are already in NAP. Replace only the header's SRID.
            srs = SRS_ID.to_bytes(4, "little").hex()
            expressions[name] = (
                f"CAST(substr(geom, 1, 4) || X'{srs}' || substr(geom, 9) AS BLOB)"
            )
        elif (
            column.storage == "TEXT"
            and column.encoding in YEAR_FORMATS
            and storage != "TEXT"
        ):
            expressions[name] = f"CAST({field} AS TEXT)"
        else:
            expressions[name] = field

    checks_sql = [
        f"SUM(CASE WHEN {check} THEN 1 ELSE 0 END)" for check in checks.values()
    ]
    nonempty = "MAX(hex(substr(geom, 4, 1)) = '05')" if layer.geometry_type else "0"
    count, has_geometry, *invalid = db.execute(
        f"SELECT COUNT(*), {nonempty}, {', '.join(checks_sql)} "
        f"FROM tile.{_identifier(layer.name)}"
    ).fetchone()
    for name, failures in zip(checks, invalid, strict=True):
        if failures:
            column = layer.columns[name]
            expectation = column.storage + (
                " with " + column.encoding if column.encoding else ""
            )
            if column.boolean:
                expectation += " with Boolean values 0 or 1"
            if not column.nullable:
                expectation += " and non-NULL for every row"
            if name not in observed:
                details = f"missing from a table with {count} rows"
            else:
                details = (
                    f"{failures} incompatible values (including NULL when required)"
                )
                if name != "geom":
                    samples = db.execute(
                        f"SELECT DISTINCT {_identifier(name)}, typeof({_identifier(name)}) "
                        f"FROM tile.{_identifier(layer.name)} "
                        f"WHERE {checks[name]} LIMIT 3"
                    ).fetchall()
                    if samples:
                        formatted = ", ".join(
                            _format_sample_value(value, kind) for value, kind in samples
                        )
                        details += f"; examples: {formatted}"
            raise _issue(f"{location}, field {name}", expectation, details)
    if bool(has_geometry) != (extent is not None):
        raise _issue(
            f"{location} extent",
            "an extent exactly when the layer has nonempty geometries",
            extent,
        )
    return count, expressions


def _allocate_range(
    db: sqlite3.Connection, sources: Sequence[str], next_id: int, tile: str
) -> tuple[int, int]:
    if not sources:
        return 0, next_id
    query = " UNION ALL ".join(sources)
    first, last = db.execute(f"SELECT MIN(lo), MAX(hi) FROM ({query})").fetchone()
    if first is None:
        return 0, next_id
    next_available = next_id + last - first + 1
    if next_available > 2**63:
        raise _issue(tile, "remappable identifiers in SQLite's integer range", last)
    return next_id - first, next_available


def _union_extent(current: Extent | None, incoming: Extent) -> Extent:
    if current is None:
        return incoming
    return (
        min(current[0], incoming[0]),
        min(current[1], incoming[1]),
        max(current[2], incoming[2]),
        max(current[3], incoming[3]),
    )


def _verify_relationships(
    db: sqlite3.Connection,
    layer: str,
    expressions: Mapping[str, str],
    first_row_id: int,
    tile: str,
) -> None:
    name = _identifier(layer)
    if layer == SEMANTICS:
        keys = (
            "cityobject_id",
            GEOMETRY_ID,
            SEMANTIC_ID,
            "primitive_ix",
            *(index for index in _SURFACE_INDICES if index in expressions),
            "geometry_type",
            "geometry_lod",
            "semantic_type",
        )
        expected = ", ".join(expressions[key] for key in keys)
        observed = ", ".join(_identifier(key) for key in keys)
        difference = (
            f"SELECT {expected} FROM tile.{name} EXCEPT "
            f"SELECT {observed} FROM main.{name} WHERE id > {first_row_id} LIMIT 1"
        )
    else:
        difference = (
            f"SELECT 1 FROM tile.{name} AS source WHERE NOT EXISTS "
            f"(SELECT 1 FROM main.{name} AS target "
            f"WHERE target.parent_id = source.{expressions['parent_id']} "
            f"AND target.child_id = source.{expressions['child_id']}) LIMIT 1"
        )
    if db.execute(difference).fetchone() is not None:
        raise _issue(
            f"{tile}, layer {layer}", "preserved relationships", "unmatched rows"
        )


def _copy_tile(
    db: sqlite3.Connection,
    layers: Mapping[str, Layer],
    available: Mapping[str, Extent | None],
    totals: Mapping[str, int],
    geometry_id: int,
    semantic_id: int,
    tile: str,
    source_srs_id: int,
) -> tuple[dict[str, int], int, int]:
    counts = dict.fromkeys(layers, 0)
    expressions_by_layer = {}
    geometry_ranges, semantic_ranges, omitted_geometries = [], [], []
    for name, extent in available.items():
        layer = layers[name]
        counts[name], expressions_by_layer[name] = _source_columns(
            db, layer, tile, extent, source_srs_id
        )
        if layer.projection.kind == "layer" and GEOMETRY_ID in layer.columns:
            table = f"tile.{_identifier(name)}"
            geometry_ranges.append(
                f"SELECT MIN(geometry_id) AS lo, MAX(geometry_id) AS hi FROM {table}"
            )
            if layer.columns["geom"].nullable:
                omitted_geometries.append(
                    f"SELECT geometry_id, cityobject_id, lod FROM {table} WHERE geom IS NULL"
                )

    if omitted_geometries:
        missing_surfaces = " UNION ALL ".join(omitted_geometries)
        if counts[SEMANTICS]:
            missing_surfaces += " EXCEPT SELECT geometry_id, cityobject_id, geometry_lod FROM tile.semantics"
        missing = db.execute(f"{missing_surfaces} LIMIT 1").fetchone()
        if missing is not None:
            raise ValueError(
                f"{tile}: NULL geometry without semantic surfaces for {missing}"
            )

    if counts[SEMANTICS]:
        geometry_ranges.append(
            "SELECT MIN(geometry_id) AS lo, MAX(geometry_id) AS hi FROM tile.semantics"
        )
        semantic_ranges.append(
            "SELECT MIN(semantic_id) AS lo, MAX(semantic_id) AS hi FROM tile.semantics"
        )
        duplicate = db.execute(
            "SELECT geometry_id, primitive_ix FROM tile.semantics "
            "GROUP BY geometry_id, primitive_ix HAVING COUNT(*) > 1 LIMIT 1"
        ).fetchone()
        if duplicate is not None:
            raise _issue(
                f"{tile}, layer {SEMANTICS}",
                "unique geometry and primitive IDs",
                duplicate,
            )
    if counts[SEMANTIC_HIERARCHY]:
        semantic_ranges.extend(
            [
                "SELECT MIN(parent_id) AS lo, MAX(parent_id) AS hi FROM tile.semantic_hierarchy",
                "SELECT MIN(child_id) AS lo, MAX(child_id) AS hi FROM tile.semantic_hierarchy",
            ]
        )
    geometry_offset, next_geometry = _allocate_range(
        db, geometry_ranges, geometry_id, tile
    )
    semantic_offset, next_semantic = _allocate_range(
        db, semantic_ranges, semantic_id, tile
    )

    for name, count in counts.items():
        if not count:
            continue
        layer = layers[name]
        expressions = expressions_by_layer[name]
        if GEOMETRY_ID in expressions:
            expressions[GEOMETRY_ID] = f'"geometry_id" + ({geometry_offset})'
        if name == SEMANTICS:
            expressions[SEMANTIC_ID] = f'"semantic_id" + ({semantic_offset})'
        if name == SEMANTIC_HIERARCHY:
            for endpoint in ("parent_id", "child_id"):
                expressions[endpoint] = f'"{endpoint}" + ({semantic_offset})'
        fields = [field for field in layer.columns if field != "id"]
        columns = ", ".join(map(_identifier, fields))
        values = ", ".join(expressions[field] for field in fields)
        table = _identifier(name)
        order = " ORDER BY id" if layer.geometry_type else ""
        try:
            inserted = db.execute(
                f"INSERT INTO main.{table} ({columns}) SELECT {values} FROM tile.{table}{order}"
            ).rowcount
        except sqlite3.Error as exc:
            raise ValueError(f"{tile}, layer {name}: bulk copy failed: {exc}") from exc
        if inserted != count:
            raise _issue(f"{tile}, layer {name} inserted rows", count, inserted)
        if name in {SEMANTICS, SEMANTIC_HIERARCHY, CITYOBJECT_HIERARCHY}:
            _verify_relationships(db, name, expressions, totals[name], tile)
    return counts, next_geometry, next_semantic


def _merge_tiles(
    path: Path, inputs: Sequence[tuple[str, Path]], layers: Mapping[str, Layer]
) -> tuple[dict[str, int], dict[str, Extent | None]]:
    totals = dict.fromkeys(layers, 0)
    extents: dict[str, Extent | None] = dict.fromkeys(layers)
    definition = None
    geometry_id = semantic_id = 1
    with closing(sqlite3.connect(path, uri=True)) as db:
        # This database is private to the run and can be discarded after a crash.
        db.execute("PRAGMA synchronous = OFF")
        db.execute("PRAGMA foreign_keys = ON")
        for tile_id, tile_path in inputs:
            tile = f"Tile {tile_id} ({tile_path})"
            try:
                db.execute(
                    "ATTACH DATABASE ? AS tile",
                    (f"{tile_path.absolute().as_uri()}?mode=ro",),
                )
                try:
                    db.execute("BEGIN")
                    with db:
                        available, source_srs_id, tile_definition = _source_inventory(
                            db, layers, tile
                        )
                        if tile_definition is not None:
                            if definition is None:
                                definition = tile_definition
                            elif definition != tile_definition:
                                raise _issue(
                                    f"{tile} CRS WKT", definition, tile_definition
                                )
                        counts, geometry_id, semantic_id = _copy_tile(
                            db,
                            layers,
                            available,
                            totals,
                            geometry_id,
                            semantic_id,
                            tile,
                            source_srs_id,
                        )
                finally:
                    db.execute("DETACH DATABASE tile")
            except sqlite3.Error as exc:
                raise ValueError(
                    f"{tile}: could not read or merge the GeoPackage: {exc}"
                ) from exc
            for name, count in counts.items():
                totals[name] += count
                if count and (extent := available[name]) is not None:
                    extents[name] = _union_extent(extents[name], extent)

        with db:
            if definition is not None:
                db.execute(
                    "UPDATE gpkg_spatial_ref_sys SET definition_12_063 = ? WHERE srs_id = ?",
                    (definition, SRS_ID),
                )
            db.executemany(
                "UPDATE gpkg_contents SET min_x = ?, min_y = ?, max_x = ?, max_y = ? "
                "WHERE table_name = ?",
                (
                    (*(extent or (None,) * 4), name)
                    for name, extent in extents.items()
                    if layers[name].registration
                ),
            )
    return totals, extents


def _check_database(
    runner: CommandRunner,
    path: Path,
    layers: Mapping[str, Layer],
    totals: Mapping[str, int],
    extents: Mapping[str, Extent | None],
    *,
    member: str | None = None,
) -> None:
    def rows(sql: str) -> list[dict]:
        return ogr_sql_rows(runner, path, sql, member=member)

    metadata = _ogr_json(runner, path, member=member)
    observed = {layer["name"] for layer in metadata["layers"]}
    if metadata["driverShortName"] != "GPKG" or observed != layers.keys():
        raise _issue(f"{path} GDAL layers", sorted(layers), sorted(observed))
    for entry in metadata["layers"]:
        name = entry["name"]
        geometries = entry["geometryFields"]
        expected = ["geom"] if layers[name].registration else []
        if [field["name"] for field in geometries] != expected:
            raise _issue(f"{path}, layer {name} geometry columns", expected, geometries)
        for field in geometries:
            crs = field.get("coordinateSystem", {}).get("projjson", {}).get("id")
            if crs != {"authority": "EPSG", "code": SRS_ID}:
                raise _issue(f"{path}, layer {name} CRS", f"EPSG:{SRS_ID}", crs)

    inventories = rows(
        "SELECT c.table_name, c.data_type, c.srs_id, g.column_name, g.geometry_type_name, "
        "g.srs_id AS geometry_srs_id, g.z, g.m, c.min_x, c.min_y, c.max_x, c.max_y "
        "FROM gpkg_contents c LEFT JOIN gpkg_geometry_columns g USING (table_name)"
    )
    if {entry["table_name"] for entry in inventories} != layers.keys():
        raise _issue(f"{path} GeoPackage inventory", sorted(layers), inventories)
    for entry in inventories:
        name = entry["table_name"]
        registration = tuple(
            entry[key]
            for key in (
                "column_name",
                "geometry_type_name",
                "geometry_srs_id",
                "z",
                "m",
            )
        )
        expected = (
            layers[name].contents,
            layers[name].registration or (None,) * 5,
        )
        observed_metadata = (
            (entry["data_type"], entry["srs_id"]),
            registration,
        )
        if observed_metadata != expected:
            raise _issue(
                f"{path}, layer {name} registration", expected, observed_metadata
            )
        extent = tuple(entry[key] for key in _EXTENT_COLUMNS.split(", "))
        expected_extent = extents[name] or (None,) * 4
        if not all(
            actual == wanted
            or (
                actual is not None
                and wanted is not None
                and isclose(actual, wanted, rel_tol=0, abs_tol=1e-8)
            )
            for actual, wanted in zip(extent, expected_extent, strict=True)
        ):
            raise _issue(f"{path}, layer {name} extent", expected_extent, extent)

    schema = rows(
        'SELECT c.table_name, p.name, p.type, p."notnull" AS required, p.pk '
        "FROM gpkg_contents c JOIN pragma_table_info(c.table_name) p"
    )
    fields = {
        (entry["table_name"], entry["name"]): (
            entry["type"],
            entry["required"],
            entry["pk"],
        )
        for entry in schema
    }
    expected_fields = {
        (name, field): (
            column.storage,
            int(not column.nullable and field != "id"),
            column.primary_key,
        )
        for name, layer in layers.items()
        for field, column in layer.columns.items()
    }
    for key in sorted(fields.keys() | expected_fields.keys()):
        if fields.get(key) != expected_fields.get(key):
            raise _issue(
                f"{path}, layer {key[0]}, field {key[1]}",
                expected_fields.get(key),
                fields.get(key),
            )

    checked = {}
    for layer in layers.values():
        table = _identifier(layer.name)
        if layer.registration is None:
            checked[layer.name] = rows(f"SELECT COUNT(*) AS total FROM {table}")[0][
                "total"
            ]
            continue
        rtree = f"rtree_{layer.name}_{layer.registration[0]}"
        (registration,) = rows(
            "SELECT "
            f"(SELECT COUNT(*) FROM gpkg_extensions WHERE table_name = '{layer.name}' "
            "AND column_name = 'geom' AND extension_name = 'gpkg_rtree_index' "
            "AND scope = 'write-only') AS registered, "
            f"(SELECT COUNT(*) FROM sqlite_schema WHERE name = '{rtree}' AND type = 'table' "
            "AND lower(sql) LIKE '%using rtree(%') AS indexed, "
            f"(SELECT COUNT(*) FROM sqlite_schema WHERE name IN ('{rtree}_insert', '{rtree}_delete') "
            f"AND tbl_name = '{layer.name}' AND type = 'trigger') AS maintenance"
        )
        if registration != {"registered": 1, "indexed": 1, "maintenance": 2}:
            raise _issue(
                f"{path}, layer {layer.name} spatial index",
                "registered RTree and triggers",
                registration,
            )

        # The writer's header distinguishes empty geometries. Use the same
        # primary-key coverage check on disk and through GDAL's SOZIP reader.
        index = _identifier(rtree)
        (coverage,) = rows(
            "SELECT COUNT(*) AS total, "
            "COUNT(CASE WHEN hex(substr(f.geom, 4, 1)) = '05' THEN 1 END) AS nonempty, "
            "COUNT(CASE WHEN hex(substr(f.geom, 4, 1)) = '05' THEN r.id END) AS covered, "
            f"(SELECT COUNT(*) FROM {index}) AS indexed "
            f"FROM {table} f LEFT JOIN {index} r ON r.id = f.id"
        )
        if not coverage["nonempty"] == coverage["covered"] == coverage["indexed"]:
            raise _issue(
                f"{path}, layer {layer.name} spatial index coverage",
                "all nonempty geometries",
                coverage,
            )
        checked[layer.name] = coverage["total"]
    if checked != totals:
        raise _issue(f"{path} layer row totals", totals, checked)


def build_national_geopackage(
    path: Path,
    archive: Path,
    inputs: Sequence[tuple[str, Path]],
    specs: Specs3DBAGResource,
    runner: CommandRunner,
) -> dict[str, int]:
    """Build and read back a private ZIP before the caller can publish it."""
    layers = _layers(specs)
    _initialize(runner, path, layers)
    totals, extents = _merge_tiles(path, inputs, layers)
    directory = gdal_directory(runner, path.parent)
    for layer in layers.values():
        if layer.registration is None:
            continue
        geometry_column = layer.registration[0]
        _run_gdal(
            runner,
            path.parent,
            "ogrinfo",
            [
                "-sql",
                f"SELECT CreateSpatialIndex('{layer.name}', '{geometry_column}')",
                str(directory / path.name),
            ],
            f"create the spatial index for {layer.name} in {path}",
        )
    _check_database(runner, path, layers, totals, extents)
    gdal_archive = str(directory / archive.name)
    _run_gdal(
        runner,
        path.parent,
        "sozip",
        [
            "--junk-paths",
            "--enable-sozip=yes",
            gdal_archive,
            str(directory / path.name),
        ],
        f"compress {path} into {archive}",
    )
    _run_gdal(
        runner,
        path.parent,
        "sozip",
        ["--validate", gdal_archive],
        f"validate {archive}",
    )
    with ZipFile(archive) as zip_file:
        if zip_file.namelist() != [GEOPACKAGE_MEMBER]:
            raise _issue(f"{archive} members", [GEOPACKAGE_MEMBER], zip_file.namelist())
        if corrupt := zip_file.testzip():
            raise ValueError(f"{archive}: failed ZIP CRC check for {corrupt}")
    _check_database(runner, archive, layers, totals, extents, member=GEOPACKAGE_MEMBER)
    return totals
