"""Inspect an opened GeoPackage using GDAL JSON and SQLite result rows."""

import json
import shlex
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

from bag3d.common.resources.executables import CommandRunner
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.specs.semantic import BaseType

from bag3d.export.assets.export.attributes import (
    AttributeValidationOutcome,
    validate_value,
)
from bag3d.export.assets.export.geopackage_types import invalid_value_condition


def _identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def gdal_directory(runner: CommandRunner, directory: Path) -> Path:
    if runner.with_docker:
        assert runner.container_mount_point is not None
        return runner.container_mount_point
    return directory.absolute()


def _ogr_json(
    runner: CommandRunner,
    path: Path,
    *,
    sql: str | None = None,
    member: str | None = None,
) -> dict:
    options = (
        "-ro -al -so -json"
        if sql is None
        else f"-ro -json -features -dialect SQLite -sql {shlex.quote(sql)}"
    )
    dataset = str(gdal_directory(runner, path.parent) / path.name)
    if member is not None:
        dataset = f"/vsizip/{{{dataset}}}/{member}"
    result = runner.run(
        "{exe} {options} {dataset}",
        exe_name="ogrinfo",
        kwargs={"options": options, "dataset": shlex.quote(dataset)},
        local_path=path.parent,
    )
    if not result.success:
        detail = (
            result.stderr.strip() or result.stdout.strip() or "no diagnostic output"
        )
        raise RuntimeError(
            f"ogrinfo failed for {path} while reading {sql or 'the layer schema'} "
            f"(exit {result.returncode}). {detail[-500:]}"
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"ogrinfo returned invalid JSON for {path} while reading "
            f"{sql or 'the layer schema'}. {exc}"
        ) from exc


def ogr_sql_rows(
    runner: CommandRunner, path: Path, sql: str, *, member: str | None = None
) -> list[dict]:
    result = _ogr_json(runner, path, sql=sql, member=member)
    return [
        feature["properties"]
        for layer in result["layers"]
        for feature in layer.get("features", [])
    ]


@dataclass
class GeoPackageInspection:
    """The result of inspecting one distribution GeoPackage tile.

    Attributes:
        info (dict): The ``ogrinfo`` JSON, enriched with the SQLite declared
            column types (``storageType``, ``notnull``, ``pk`` per field) and the
            ``tables``, ``contents``, ``geometry_columns``, ``spatial_ref_sys``
            and ``integrity`` rows read through stdlib ``sqlite3``.
        counts (dict[str, int | None]): Feature counts and the number of distinct
            invalid LoD0 footprint CityObjects (``nr_invalid_2d_geom``).
        value_errors (dict): Attribute value findings aggregated by layer, column
            and outcome name: ``{layer: {column: {outcome: row count}}}``.
        values_complete (bool): Whether every projected attribute column of every
            expected layer could be value-checked.
        geometry_valid (bool | None): The LoD0 footprint validity result. ``None``
            when the footprint layer is missing or the query failed.
        failures (list[str]): Operational failures of the inspection queries.
    """

    info: dict
    counts: dict[str, int | None] = field(default_factory=dict)
    value_errors: dict[str, dict[str, dict[str, int]]] = field(default_factory=dict)
    values_complete: bool = True
    geometry_valid: bool | None = None
    failures: list[str] = field(default_factory=list)


def _pragma_rows(connection: sqlite3.Connection, table: str) -> list[dict]:
    return [
        {
            "cid": row[0],
            "name": row[1],
            "type": row[2],
            "notnull": bool(row[3]),
            "default": row[4],
            "pk": row[5],
        }
        for row in connection.execute(f"PRAGMA table_info({_identifier(table)})")
    ]


def _metadata_rows(
    connection: sqlite3.Connection, table: str, columns: str
) -> list[dict]:
    if table not in {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }:
        return []
    names = [name.strip() for name in columns.split(",")]
    return [
        dict(zip(names, row, strict=True))
        for row in connection.execute(f"SELECT {columns} FROM {_identifier(table)}")
    ]


def footprint_container(specs: Specs3DBAGResource):
    """The LoD0 footprint layer container used for the 2D validity criterion."""
    return next(
        (
            container
            for container in specs.geopackage.containers
            if container.selector is not None and container.selector.lod == "0"
        ),
        None,
    )


def _value_checks(
    path: Path,
    connection: sqlite3.Connection,
    specs: Specs3DBAGResource,
    observed: dict[str, dict],
    tables: dict[str, list[dict]],
) -> tuple[dict[str, dict[str, dict[str, int]]], bool, list[str]]:
    """Run one aggregate value query per layer and decode the offending rows."""
    value_errors: dict[str, dict[str, dict[str, int]]] = {}
    failures: list[str] = []
    complete = True
    for container in specs.geopackage.containers:
        name = container.name
        if name not in observed or name not in tables:
            if name not in observed:
                complete = False
            continue
        fields = {entry["name"] for entry in observed[name]["fields"]}
        projected = {
            entry.column: (attr_name, entry)
            for attr_name, entry in container.attributes.items()
        }
        if set(projected) - fields:
            # Missing projected columns are schema findings; the value check for
            # them cannot run.
            complete = False
        conditions: dict[str, str] = {}
        for column, (attr_name, entry) in projected.items():
            if column not in fields:
                continue
            definition = specs.attributes[attr_name]
            encoding = entry.encoding or definition.value_format
            boolean = definition.type.base_type == BaseType.BOOL
            values = (
                None if boolean or definition.values is None else set(definition.values)
            )
            array_items = (
                definition.items
                if definition.type.base_type == BaseType.ARRAY
                else None
            )
            conditions[column] = invalid_value_condition(
                _identifier(column),
                entry.type,
                encoding=encoding,
                boolean=boolean,
                nullable=definition.nullable,
                values=values,
                array_items=array_items,
            )
        if not conditions:
            continue
        aggregate = ", ".join(
            f"SUM(CASE WHEN {condition} THEN 1 ELSE 0 END) AS {_identifier(column)}"
            for column, condition in conditions.items()
        )
        sql = f"SELECT {aggregate} FROM {_identifier(name)}"
        try:
            row = connection.execute(sql).fetchone()
        except sqlite3.Error as exc:
            failures.append(
                f"{path.name}: attribute value query failed for layer {name!r} "
                f"({sql}): {exc}"
            )
            complete = False
            continue
        for column, count in zip(conditions, row, strict=True):
            if not count:
                continue
            attr_name, entry = projected[column]
            definition = specs.attributes[attr_name]
            encoding = entry.encoding or definition.value_format
            boolean = definition.type.base_type == BaseType.BOOL
            decode_encoding = "boolean-integer" if boolean else encoding
            try:
                offenders = connection.execute(
                    f"SELECT {_identifier(column)} FROM {_identifier(name)} "
                    f"WHERE {conditions[column]}"
                ).fetchall()
            except sqlite3.Error as exc:
                failures.append(
                    f"{path.name}: offending-row query failed for layer {name!r}, "
                    f"column {column!r}: {exc}"
                )
                complete = False
                continue
            for (value,) in offenders:
                outcome = validate_value(value, definition, decode_encoding)
                if outcome == AttributeValidationOutcome.OK:
                    continue
                column_errors = value_errors.setdefault(name, {}).setdefault(column, {})
                column_errors[outcome.name] = column_errors.get(outcome.name, 0) + 1
    return value_errors, complete, failures


def _geometry_check(
    path: Path,
    runner: CommandRunner,
    specs: Specs3DBAGResource,
    observed: dict[str, dict],
) -> tuple[int | None, bool | None, list[str]]:
    """Count distinct invalid footprint CityObjects in the LoD0 layer.

    GEOS tests polygon topology in XY, where a vertical semantic face collapses
    to a line, so the 2D criterion uses the LoD0 footprint layer only. A present,
    empty footprint layer returns zero. A missing layer or a failed query cannot
    produce a passing result.
    """
    container = footprint_container(specs)
    if container is None:
        return (
            None,
            None,
            [
                f"{path.name}: no LoD0 footprint layer in the pinned specs; "
                f"observed layers: {sorted(observed)}"
            ],
        )
    if container.name not in observed:
        return (
            None,
            None,
            [
                f"{path.name}: LoD0 footprint layer {container.name!r} is missing; "
                f"observed layers: {sorted(observed)}"
            ],
        )
    layer = observed[container.name]
    geometry_fields = layer.get("geometryFields") or []
    geometry_column = geometry_fields[0]["name"] if geometry_fields else "geom"
    sql = (
        f"SELECT COUNT(DISTINCT cityobject_id) AS invalid_count "
        f"FROM {_identifier(container.name)} "
        f"WHERE ST_IsValid({_identifier(geometry_column)}) = 0"
    )
    try:
        rows = ogr_sql_rows(runner, path, sql)
    except Exception as exc:  # noqa: BLE001
        return (
            None,
            None,
            [
                f"{path.name}: footprint validity query failed for layer "
                f"{container.name!r} ({sql}): {exc}"
            ],
        )
    if len(rows) != 1 or type(rows[0].get("invalid_count")) is not int:
        return (
            None,
            None,
            [
                f"{path.name}: empty or invalid aggregate for query {sql!r}; "
                f"observed layers: {sorted(observed)}"
            ],
        )
    invalid_count = rows[0]["invalid_count"]
    return invalid_count, invalid_count == 0, []


def inspect_geopackage(
    path: Path, specs: Specs3DBAGResource, runner: CommandRunner
) -> GeoPackageInspection:
    info = _ogr_json(runner, path)
    failures: list[str] = []
    counts: dict[str, int | None] = {
        "nr_building": None,
        "nr_buildingpart": None,
        "nr_invalid_2d_geom": None,
    }
    building_counts, part_counts = [], []
    observed = {layer["name"]: layer for layer in info["layers"]}
    with sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True) as connection:
        integrity = connection.execute("PRAGMA integrity_check").fetchall()
        tables = {
            row[0]: _pragma_rows(connection, row[0])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        for name in tables - observed.keys():
            if not name.startswith(("sqlite_", "gpkg_", "rtree_")):
                # Include non-spatial user tables even if GDAL omitted them.
                info["layers"].append(
                    {"name": name, "fields": [], "geometryFields": []}
                )
                observed[name] = info["layers"][-1]
        for name, layer in observed.items():
            if name not in tables:
                failures.append(
                    f"{path.name}: GDAL layer {name!r} is absent from SQLite"
                )
                continue
            storage_by_name = {row["name"]: row for row in tables[name]}
            for entry in layer["fields"]:
                if entry["name"] in storage_by_name:
                    row = storage_by_name[entry["name"]]
                    entry["storageType"] = row["type"]
                    entry["notnull"] = row["notnull"]
                    entry["pk"] = row["pk"]
            container = specs.geopackage_container(name)
            if container is None or container.selector is None or name not in tables:
                continue
            selector = container.selector
            try:
                count = connection.execute(
                    f"SELECT COUNT(DISTINCT cityobject_id) FROM {_identifier(name)}"
                ).fetchone()
            except sqlite3.Error as exc:
                failures.append(
                    f"{path.name}: count query failed for layer {name!r}: {exc}"
                )
                continue
            if count is None:
                failures.append(
                    f"{path.name}: empty count query for {name}; observed layers: {sorted(observed)}"
                )
                continue
            if selector.city_object_type == "Building":
                building_counts.append(count[0])
            elif selector.city_object_type == "BuildingPart":
                part_counts.append(count[0])
        value_errors, values_complete, value_failures = _value_checks(
            path, connection, specs, observed, tables
        )
        failures.extend(value_failures)
        info["tables"] = tables
        info["contents"] = _metadata_rows(
            connection, "gpkg_contents", "table_name, data_type, srs_id"
        )
        info["geometry_columns"] = _metadata_rows(
            connection,
            "gpkg_geometry_columns",
            "table_name, column_name, geometry_type_name, srs_id, z, m",
        )
        info["spatial_ref_sys"] = _metadata_rows(
            connection,
            "gpkg_spatial_ref_sys",
            "srs_name, srs_id, organization, organization_coordsys_id",
        )
        info["integrity"] = integrity
    for key, values in (
        ("nr_building", building_counts),
        ("nr_buildingpart", part_counts),
    ):
        if values:
            counts[key] = min(values)
        else:
            failures.append(
                f"{path.name}: no results for {key}; observed layers: {sorted(observed)}"
            )
    invalid_count, geometry_valid, geometry_failures = _geometry_check(
        path, runner, specs, observed
    )
    failures.extend(geometry_failures)
    if invalid_count is not None:
        counts["nr_invalid_2d_geom"] = invalid_count
    return GeoPackageInspection(
        info=info,
        counts=counts,
        value_errors=value_errors,
        values_complete=values_complete,
        geometry_valid=geometry_valid,
        failures=failures,
    )
