"""Validate serialized field sets, physical types and semantic values."""

import json
import math
from collections.abc import Generator, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum

from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.specs.semantic import ArrayItemDefinition, Attribute, BaseType

from bag3d.export.assets.export.geopackage_types import (
    allowed_declared_types,
    geometry_family_types,
    ogr_field_types,
    parse_declared_type,
)

_LOD_ERROR_FIELDS = frozenset(
    {"b3_val3dity_lod12", "b3_val3dity_lod13", "b3_val3dity_lod22"}
)


class AttributeValidationOutcome(Enum):
    """Types of outcomes that can happen during attribute validation.

    Possible outcomes and corresponding error codes:

    - NO_ERROR (0): The attribute complies with the specs.
    - BUILDING_EXTRA_ATTRIBUTES (1): The building object has attributes that is should not have.
    - BUILDING_MISSING_ATTRIBUTES (2): The building object is some attributes that are prescribed by the specs.
    - SURFACE_EXTRA_ATTRIBUTES (3): The surface object has attributes that is should not have.
    - SURFACE_MISSING_ATTRIBUTES (4): The surface object is some attributes that are prescribed by the specs.
    - INCORRECT_DATA_TYPE (5): The data type of the attribute does not match the specs.
    - INCORRECT_NULLABLE (6): The nullability of the attribute does not match the specs.
    """

    OK = 0
    BUILDING_EXTRA_ATTRIBUTES = 1
    BUILDING_MISSING_ATTRIBUTES = 2
    SURFACE_EXTRA_ATTRIBUTES = 3
    SURFACE_MISSING_ATTRIBUTES = 4
    INCORRECT_DATA_TYPE = 5
    INCORRECT_NULLABLE = 6
    INCORRECT_VALUE = 7
    MISSING_CONTAINER = 8
    UNEXPECTED_CONTAINER = 9

    @classmethod
    def is_error(cls, outcome: "AttributeValidationOutcome") -> bool:
        """Whether the AttributeValidationError represents an error or not."""
        return outcome != cls.OK


@dataclass(frozen=True)
class AttributeValidationResultOne:
    """The result of the attribute validation for one attribute.
    Includes the attribute name and the error.

    Attributes:
        attribute_name (str): The name of the attribute.
        outcome (AttributeValidationOutcome): The validation outcome.
    """

    attribute_name: str
    outcome: AttributeValidationOutcome


@dataclass
class AttributeValidationResults:
    """The aggregated result of attribute validations for many attributes.

    Attributes:
        results (dict[str, set[AttributeValidationResultOne]]): Map of attribute name, validation results for the attribute.
    """

    results: dict[str, set[AttributeValidationResultOne]] = field(default_factory=dict)

    def all_ok(self) -> bool:
        """Are there any errors in the results?"""
        return len(self.results) == 0

    def add_error(self, result: AttributeValidationResultOne) -> None:
        """Add a single validation result, only if the result is an error."""
        if AttributeValidationOutcome.is_error(result.outcome):
            # The attribute name can be a comma-separated list of attribute names in
            # case of many missing attributes
            for a_name in result.attribute_name.split(","):
                if validation_res := self.results.get(a_name):
                    validation_res.add(result)
                else:
                    self.results[a_name] = {result}

    def asdict(self) -> dict[str, list[int]]:
        """JSON-serializable map of attribute name to sorted outcome codes."""
        return {
            name: sorted(result.outcome.value for result in results)
            for name, results in self.results.items()
        }

    def __repr__(self):
        def get_value(x: AttributeValidationResultOne) -> int:
            return x.outcome.value

        return f"{ {k: list(map(get_value, v)) for k, v in self.results.items()} }"


def _field_sets(
    expected: set[str], observed: set[str], *, surface: bool = False
) -> Generator[AttributeValidationResultOne, None, None]:
    if extra := observed - expected:
        yield AttributeValidationResultOne(
            ",".join(sorted(extra)),
            AttributeValidationOutcome.SURFACE_EXTRA_ATTRIBUTES
            if surface
            else AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES,
        )
    if missing := expected - observed:
        yield AttributeValidationResultOne(
            ",".join(sorted(missing)),
            AttributeValidationOutcome.SURFACE_MISSING_ATTRIBUTES
            if surface
            else AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES,
        )


def _semantic_value(
    value: object, definition: ArrayItemDefinition
) -> AttributeValidationOutcome:
    if value is None:
        return (
            AttributeValidationOutcome.OK
            if definition.nullable
            else AttributeValidationOutcome.INCORRECT_NULLABLE
        )
    kind = definition.type.base_type
    valid_type = {
        BaseType.INT: type(value) is int,
        BaseType.FLOAT: type(value) in (int, float),
        BaseType.BOOL: type(value) is bool,
        BaseType.STRING: isinstance(value, str),
        BaseType.DATE: isinstance(value, str),
        BaseType.DATETIME: isinstance(value, str),
        BaseType.ARRAY: isinstance(value, list),
    }[kind]
    if not valid_type:
        return AttributeValidationOutcome.INCORRECT_DATA_TYPE
    if kind == BaseType.FLOAT:
        assert isinstance(value, (int, float))
        if not math.isfinite(value):
            return AttributeValidationOutcome.INCORRECT_VALUE
    if definition.values is not None:
        key = str(value).lower() if isinstance(value, bool) else str(value)
        if key not in definition.values:
            return AttributeValidationOutcome.INCORRECT_VALUE
    if kind in (BaseType.DATE, BaseType.DATETIME):
        assert isinstance(value, str)
        # Check the logical calendar type, never the descriptive valueFormat.
        try:
            if kind == BaseType.DATE:
                date.fromisoformat(value)
            else:
                datetime.fromisoformat(value)
        except ValueError:
            return AttributeValidationOutcome.INCORRECT_VALUE
    if kind == BaseType.ARRAY and isinstance(definition, Attribute):
        assert isinstance(value, list)
        items = definition.items
        assert items is not None, "Array attributes require an item definition"
        for item in value:
            outcome = _semantic_value(item, items)
            if outcome != AttributeValidationOutcome.OK:
                return outcome
    return AttributeValidationOutcome.OK


def validate_value(
    value: object, definition: Attribute, encoding: str | None
) -> AttributeValidationOutcome:
    if value is not None and encoding == "json":
        if not isinstance(value, str):
            return AttributeValidationOutcome.INCORRECT_DATA_TYPE
        try:
            value = json.loads(value)
        except ValueError:
            return AttributeValidationOutcome.INCORRECT_VALUE
    if value is not None and encoding == "boolean-integer":
        if type(value) is not int or value not in (0, 1):
            return AttributeValidationOutcome.INCORRECT_VALUE
        value = bool(value)
    if value is not None and encoding in ("%Y", "YYYY"):
        # Year-only dates follow the writer contract: an INTEGER year or a
        # four-digit TEXT year.
        if type(value) is bool or not isinstance(value, (int, str)):
            return AttributeValidationOutcome.INCORRECT_DATA_TYPE
        if isinstance(value, int):
            return (
                AttributeValidationOutcome.OK
                if 1000 <= value <= 9999
                else AttributeValidationOutcome.INCORRECT_VALUE
            )
        return (
            AttributeValidationOutcome.OK
            if len(value) == 4 and value.isdigit() and value != "0000"
            else AttributeValidationOutcome.INCORRECT_VALUE
        )
    return _semantic_value(value, definition)


def lod_error_codes(value: object) -> list[int] | None:
    """Read native error arrays and JSON strings from older reconstruction tiles."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if isinstance(value, list) and all(type(code) is int for code in value):
        return value
    return None


def _cityjson_values(
    specs: Specs3DBAGResource,
    observed: dict,
    projected: Mapping,
    *,
    surface: bool = False,
) -> Generator[AttributeValidationResultOne, None, None]:
    names = {entry.property: name for name, entry in projected.items()}
    yield from _field_sets(set(names), set(observed), surface=surface)
    for physical_name in names.keys() & observed.keys():
        name = names[physical_name]
        entry = projected[name]
        value = observed[physical_name]
        # The pinned Tyler can pass through Roofer's JSON-encoded error arrays.
        if (
            entry.type == "array"
            and name in _LOD_ERROR_FIELDS
            and isinstance(value, str)
        ):
            codes = lod_error_codes(value)
            if codes is not None:
                value = codes
        physical_ok = (
            value is None
            or {
                "string": isinstance(value, str),
                "number": type(value) in (int, float),
                "boolean": type(value) is bool,
                "array": isinstance(value, list),
                "object": isinstance(value, dict),
            }[entry.type]
        )
        outcome = (
            validate_value(value, specs.attributes[name], entry.encoding)
            if physical_ok
            else AttributeValidationOutcome.INCORRECT_DATA_TYPE
        )
        if outcome != AttributeValidationOutcome.OK:
            yield AttributeValidationResultOne(physical_name, outcome)


def cityobject_validate_attributes(
    specs: Specs3DBAGResource, co: dict
) -> Generator[AttributeValidationResultOne, None, None]:
    object_type = co["type"]
    if object_type not in specs.cityjson.objects:
        yield AttributeValidationResultOne(
            object_type, AttributeValidationOutcome.UNEXPECTED_CONTAINER
        )
    else:
        yield from _cityjson_values(
            specs, co.get("attributes", {}), specs.cityjson_attributes(object_type)
        )
    for geometry in co.get("geometry", []):
        lod = geometry.get("lod")
        for surface in geometry.get("semantics", {}).get("surfaces", []):
            surface_type = surface["type"]
            if surface_type not in specs.cityjson.semantic_surfaces:
                yield AttributeValidationResultOne(
                    surface_type, AttributeValidationOutcome.UNEXPECTED_CONTAINER
                )
                continue
            observed = {
                key: value
                for key, value in surface.items()
                if key not in {"type", "parent", "children"}
            }
            projected = specs.cityjson_attributes(surface_type, surface=True)
            applicable = {
                name: entry
                for name, entry in projected.items()
                if entry.lods is None or lod in entry.lods
            }
            yield from _cityjson_values(specs, observed, applicable, surface=True)


def _declared_column(
    info: dict, table: str, column: str
) -> tuple[str | None, dict | None]:
    """The declared SQLite type and PRAGMA row of one column, if the table exists."""
    for row in info.get("tables", {}).get(table, []):
        if row["name"] == column:
            return row["type"], row
    return None, None


def _gpkg_standard_findings(
    info: dict,
) -> Generator[AttributeValidationResultOne, None, None]:
    """OGC 12-128 standard-conformance findings for the whole GeoPackage.

    Every column of every table must be declared with a Table 1 type, the
    mandatory ``gpkg_*`` metadata must be present and consistent, feature tables
    must carry the standard's integer primary key, and ``PRAGMA integrity_check``
    is the physical backstop.
    """
    tables: dict[str, list[dict]] = info.get("tables", {})
    contents: list[dict] = info.get("contents", [])
    geometry_columns: list[dict] = info.get("geometry_columns", [])
    srs_rows: list[dict] = info.get("spatial_ref_sys", [])
    integrity = info.get("integrity")

    def internal(name: str) -> bool:
        return name.startswith(("sqlite_", "rtree_"))

    for table, columns in sorted(tables.items()):
        if internal(table):
            continue
        for column in columns:
            if parse_declared_type(column["type"]) is None:
                yield AttributeValidationResultOne(
                    f"{table}.{column['name']}",
                    AttributeValidationOutcome.INCORRECT_DATA_TYPE,
                )
    if integrity is not None and integrity != [("ok",)]:
        yield AttributeValidationResultOne(
            "PRAGMA integrity_check", AttributeValidationOutcome.INCORRECT_DATA_TYPE
        )
    for required in ("gpkg_spatial_ref_sys", "gpkg_contents", "gpkg_geometry_columns"):
        if required not in tables:
            yield AttributeValidationResultOne(
                required, AttributeValidationOutcome.INCORRECT_DATA_TYPE
            )
    contents_by_name = {row["table_name"]: row for row in contents}
    registrations: dict[str, list[dict]] = {}
    for row in geometry_columns:
        registrations.setdefault(row["table_name"], []).append(row)
    srs_ids = {row["srs_id"] for row in srs_rows}
    feature_srs = {row["srs_id"] for row in contents if row["data_type"] == "features"}
    if len(feature_srs) > 1:
        yield AttributeValidationResultOne(
            "gpkg_contents.srs_id", AttributeValidationOutcome.INCORRECT_DATA_TYPE
        )
    tile_srs = next(iter(feature_srs)) if feature_srs else None
    if tile_srs is not None and tile_srs not in srs_ids:
        yield AttributeValidationResultOne(
            f"gpkg_spatial_ref_sys srs_id={tile_srs}",
            AttributeValidationOutcome.INCORRECT_DATA_TYPE,
        )
    user_tables = {
        name for name in tables if not internal(name) and not name.startswith("gpkg_")
    }
    for table in sorted(user_tables - contents_by_name.keys()):
        yield AttributeValidationResultOne(
            f"gpkg_contents.{table}", AttributeValidationOutcome.INCORRECT_DATA_TYPE
        )
    for row in contents:
        table = row["table_name"]
        if table not in tables:
            yield AttributeValidationResultOne(
                f"gpkg_contents.{table}", AttributeValidationOutcome.INCORRECT_DATA_TYPE
            )
            continue
        if row["data_type"] != "features":
            continue
        columns = tables[table]
        primary_keys = [column for column in columns if column["pk"]]
        parsed_keys = [parse_declared_type(column["type"]) for column in primary_keys]
        if (
            len(primary_keys) != 1
            or parsed_keys[0] is None
            or parsed_keys[0].storage_class != "integer"
        ):
            yield AttributeValidationResultOne(
                f"{table} primary key", AttributeValidationOutcome.INCORRECT_DATA_TYPE
            )
        geometry_columns_of_table = [
            column
            for column in columns
            if (parsed := parse_declared_type(column["type"])) is not None
            and parsed.is_geometry
        ]
        table_registrations = registrations.get(table, [])
        if len(geometry_columns_of_table) != 1 or len(table_registrations) != 1:
            yield AttributeValidationResultOne(
                f"{table} gpkg_geometry_columns",
                AttributeValidationOutcome.INCORRECT_DATA_TYPE,
            )
            continue
        column = geometry_columns_of_table[0]
        registration = table_registrations[0]
        parsed = parse_declared_type(column["type"])
        assert parsed is not None and parsed.is_geometry
        # A declared geometry type without Z/M suffix is registered as 3D (z=1,
        # m=0) by the pinned writer; an explicit suffix must match the flags.
        if parsed.z or parsed.m:
            expected_z, expected_m = int(parsed.z), int(parsed.m)
        else:
            expected_z, expected_m = 1, 0
        if (
            registration["column_name"] != column["name"]
            or str(registration["geometry_type_name"]).upper() != parsed.name
            or registration["srs_id"] != tile_srs
            or int(registration["z"]) != expected_z
            or int(registration["m"]) != expected_m
        ):
            yield AttributeValidationResultOne(
                f"{table}.{column['name']} gpkg_geometry_columns",
                AttributeValidationOutcome.INCORRECT_DATA_TYPE,
            )
    for row in geometry_columns:
        if contents_by_name.get(row["table_name"], {}).get("data_type") != "features":
            yield AttributeValidationResultOne(
                f"gpkg_geometry_columns.{row['table_name']}",
                AttributeValidationOutcome.INCORRECT_DATA_TYPE,
            )


def gpkg_validate_attributes(
    specs: Specs3DBAGResource, info: dict
) -> Generator[AttributeValidationResultOne, None, None]:
    """Validate the schema of an inspected GeoPackage against the specs.

    Runs the OGC 12-128 standard-conformance tier (declared Table 1 types,
    consistent ``gpkg_*`` metadata, integer primary keys, SQLite integrity) and
    the projection-conformance tier (expected layers and columns, declared types
    within the allowed set of each projected type, GDAL cross-check, geometry
    family). Physical nullability is not compared: a physically nullable
    attribute column is allowed even when the specs require a value in every row;
    requiredness is a value-level rule.
    """
    observed = {layer["name"]: layer for layer in info["layers"]}
    expected = {container.name: container for container in specs.geopackage.containers}
    for name in expected.keys() - observed.keys():
        yield AttributeValidationResultOne(
            name, AttributeValidationOutcome.MISSING_CONTAINER
        )
    for name in observed.keys() - expected.keys():
        if not name.startswith(("gpkg_", "rtree_", "sqlite_")):
            yield AttributeValidationResultOne(
                name, AttributeValidationOutcome.UNEXPECTED_CONTAINER
            )
    yield from _gpkg_standard_findings(info)
    contents_by_name = {row["table_name"]: row for row in info.get("contents", [])}
    feature_srs = {
        row["srs_id"]
        for row in info.get("contents", [])
        if row["data_type"] == "features"
    }
    tile_srs = next(iter(feature_srs)) if feature_srs else None
    date_time_names = {BaseType.DATE: "DATE", BaseType.DATETIME: "DATETIME"}
    for name in expected.keys() & observed.keys():
        container = expected[name]
        layer = observed[name]
        fields = {entry["name"]: entry for entry in layer["fields"]}
        projected = {
            entry.column: attr_name for attr_name, entry in container.attributes.items()
        }
        structural = set(container.structural_columns)
        yield from _field_sets(
            set(projected),
            fields.keys() - structural,
            surface=container.kind == "semantics",
        )
        contents_row = contents_by_name.get(name)
        if contents_row is not None:
            geometry_fields = layer.get("geometryFields") or []
            expected_data_type = "features" if geometry_fields else "attributes"
            expected_srs = tile_srs if geometry_fields else None
            if (
                contents_row["data_type"] != expected_data_type
                or contents_row["srs_id"] != expected_srs
            ):
                yield AttributeValidationResultOne(
                    f"gpkg_contents.{name}",
                    AttributeValidationOutcome.INCORRECT_DATA_TYPE,
                )
        for column in projected.keys() & fields.keys():
            attr_name = projected[column]
            entry = container.attributes[attr_name]
            definition = specs.attributes[attr_name]
            observed_field = fields[column]
            encoding = entry.encoding or definition.value_format
            date_time = date_time_names.get(definition.type.base_type)
            allowed = allowed_declared_types(
                entry.type, encoding=encoding, date_time=date_time
            )
            parsed = parse_declared_type(observed_field.get("storageType"))
            if parsed is None or parsed.name not in allowed:
                yield AttributeValidationResultOne(
                    f"{name}.{column}", AttributeValidationOutcome.INCORRECT_DATA_TYPE
                )
                continue
            # Cross-check the Table 1 model against GDAL's own field mapping.
            ogr_types, ogr_subtypes = ogr_field_types(parsed)
            if (
                observed_field["type"] not in ogr_types
                or observed_field.get("subType") not in ogr_subtypes
            ):
                yield AttributeValidationResultOne(
                    f"{name}.{column}", AttributeValidationOutcome.INCORRECT_DATA_TYPE
                )
        geometry_fields = layer.get("geometryFields") or []
        if container.kind in ("layer", "semantics") and geometry_fields:
            geometry_column = geometry_fields[0]["name"]
            declared, _ = _declared_column(info, name, geometry_column)
            parsed = parse_declared_type(declared)
            family = (
                geometry_family_types(container.selector.geometry_family)
                if container.selector is not None
                else None
            )
            if (
                parsed is None
                or not parsed.is_geometry
                or (family is not None and parsed.name not in family)
            ):
                yield AttributeValidationResultOne(
                    f"{name}.{geometry_column}",
                    AttributeValidationOutcome.INCORRECT_DATA_TYPE,
                )


def ifc_validate_attributes(
    specs: Specs3DBAGResource, ifc_property_sets: Mapping[str, Mapping[str, str]]
) -> Generator[AttributeValidationResultOne, None, None]:
    """Validate IFC property sets against the IFC projection.

    Args:
        specs: The 3DBAG specifications resource.
        ifc_property_sets: Observed property sets as
            ``{property_set_name: {property_name: value_type}}``, where
            ``value_type`` is an uppercase IFC simple type such as ``IFCLABEL``.
    """
    observed = set(ifc_property_sets)
    expected = dict(specs.ifc.property_sets)
    for name in expected.keys() - observed:
        yield AttributeValidationResultOne(
            name, AttributeValidationOutcome.MISSING_CONTAINER
        )
    for name in observed - expected.keys():
        yield AttributeValidationResultOne(
            name, AttributeValidationOutcome.UNEXPECTED_CONTAINER
        )
    for name in expected.keys() & observed:
        pset = expected[name]
        projected = set(pset.attributes)
        present = set(ifc_property_sets[name])
        if missing := projected - present:
            yield AttributeValidationResultOne(
                ",".join(sorted(missing)),
                AttributeValidationOutcome.BUILDING_MISSING_ATTRIBUTES,
            )
        if extra := present - projected:
            yield AttributeValidationResultOne(
                ",".join(sorted(extra)),
                AttributeValidationOutcome.BUILDING_EXTRA_ATTRIBUTES,
            )
        for attr_name in projected & present:
            if (
                ifc_property_sets[name][attr_name]
                != pset.attributes[attr_name].value_type
            ):
                yield AttributeValidationResultOne(
                    f"{name}.{attr_name}",
                    AttributeValidationOutcome.INCORRECT_DATA_TYPE,
                )
