"""OGC GeoPackage Encoding Standard (OGC 12-128) Requirement 5 type model.

Single source of truth for the GeoPackage "Table 1" declared column types, their
SQLite storage equivalences, the allowed declared types per projected 3DBAG type,
and the SQL conditions that check stored values. Used by the per-tile validation
(``inspect_geopackage.py``, ``attributes.py``) and by the national merge
(``national_geopackage.py``).

SQLite accepts almost any declared column type because of type affinity, so the
declared type itself is what distinguishes a conforming GeoPackage from a
non-conforming one. The pinned ``cjconvert`` writer contract is recorded here as
well: it declares ``BOOLEAN`` attributes as ``INTEGER`` (stored as 0/1) and the
``%Y`` (year-only) date attribute as ``INTEGER``, while registering 3D geometry
columns under the bare geometry type name with ``z = 1, m = 0``.
"""

import re
from dataclasses import dataclass

from bag3d.specs.semantic import ArrayItemDefinition, BaseType

# OGC 12-128 Requirement 5, Table 1.
SCALAR_TYPES = frozenset(
    {
        "BOOLEAN",
        "TINYINT",
        "SMALLINT",
        "MEDIUMINT",
        "INT",
        "INTEGER",
        "FLOAT",
        "DOUBLE",
        "REAL",
        "TEXT",
        "BLOB",
        "DATE",
        "DATETIME",
    }
)
GEOMETRY_TYPES = frozenset(
    {
        "GEOMETRY",
        "POINT",
        "LINESTRING",
        "POLYGON",
        "MULTIPOINT",
        "MULTILINESTRING",
        "MULTIPOLYGON",
        "GEOMETRYCOLLECTION",
        "CIRCULARSTRING",
        "COMPOUNDCURVE",
        "CURVEPOLYGON",
        "MULTICURVE",
        "MULTISURFACE",
        "CURVE",
        "SURFACE",
        "POLYHEDRALSURFACE",
        "TIN",
        "TRIANGLE",
    }
)
INTEGER_WIDTHS = frozenset({"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER"})
REAL_TYPES = frozenset({"FLOAT", "DOUBLE", "REAL"})
BOUNDED_TYPES = frozenset({"TEXT", "BLOB"})

# Declared geometry types accepted per CityJSON geometry family. The generic
# GEOMETRY type is always allowed.
FAMILY_GEOMETRY_TYPES = {
    "Point": {"POINT"},
    "MultiPoint": {"MULTIPOINT"},
    "LineString": {"LINESTRING"},
    "MultiLineString": {"MULTILINESTRING"},
    "Polygon": {"POLYGON"},
    "MultiSurface": {"MULTISURFACE", "MULTIPOLYGON", "COMPOSITESURFACE"},
    "CompositeSurface": {"COMPOSITESURFACE", "MULTISURFACE", "MULTIPOLYGON"},
    "Solid": {"POLYHEDRALSURFACE", "TIN", "MULTIPOLYGON", "MULTISURFACE"},
    "MultiSolid": {"POLYHEDRALSURFACE", "TIN", "MULTIPOLYGON", "MULTISURFACE"},
    "CompositeSolid": {"POLYHEDRALSURFACE", "TIN", "MULTIPOLYGON", "MULTISURFACE"},
}

# Value formats that encode a bare year.
YEAR_FORMATS = frozenset({"%Y", "YYYY"})
DATE_FORMAT = "%Y-%m-%d"

_BOUND_RE = re.compile(r"^(?P<name>[A-Z]+)\s*\(\s*(?P<bound>\d+)\s*\)$")


@dataclass(frozen=True)
class DeclaredType:
    """A parsed Table 1 declared column type.

    Attributes:
        name: The normalized base type name, e.g. ``TEXT`` or ``MULTIPOLYGON``.
        bound: The ``TEXT(n)`` / ``BLOB(n)`` bound, if declared.
        z: Whether the geometry type carries a ``Z`` suffix.
        m: Whether the geometry type carries an ``M`` suffix.
    """

    name: str
    bound: int | None = None
    z: bool = False
    m: bool = False

    @property
    def is_geometry(self) -> bool:
        return self.name in GEOMETRY_TYPES

    @property
    def storage_class(self) -> str:
        """The SQLite storage class Table 1 fixes for this declared type."""
        if self.name == "BOOLEAN" or self.name in INTEGER_WIDTHS:
            return "integer"
        if self.name in REAL_TYPES:
            return "real"
        if self.name in ("TEXT", "DATE", "DATETIME"):
            return "text"
        return "blob"

    def normalized(self) -> str:
        """The declared type as written, normalized for comparison."""
        text = self.name
        if self.bound is not None:
            text += f"({self.bound})"
        if self.is_geometry:
            if self.z and self.m:
                text += " ZM"
            elif self.z:
                text += " Z"
            elif self.m:
                text += " M"
        return text


def parse_declared_type(declared: str | None) -> DeclaredType | None:
    """Parse a declared column type against the Table 1 whitelist.

    Returns ``None`` when the declared type is not a Table 1 type, e.g.
    ``VARCHAR(20)`` or ``NUMERIC``, which SQLite would still accept.
    """
    if not declared or not declared.strip():
        return None
    text = " ".join(declared.strip().upper().split())
    bound = None
    if match := _BOUND_RE.match(text):
        text, bound = match.group("name"), int(match.group("bound"))
    z = m = False
    for suffix, suffix_z, suffix_m in (
        ("ZM", True, True),
        ("Z", True, False),
        ("M", False, True),
    ):
        base = text[: -len(suffix)].strip() if text.endswith(suffix) else None
        if base is not None and base in GEOMETRY_TYPES:
            text = base
            z, m = suffix_z, suffix_m
            break
    if bound is not None and text not in BOUNDED_TYPES:
        return None
    if text in SCALAR_TYPES:
        if z or m:
            return None
        return DeclaredType(text, bound)
    if text in GEOMETRY_TYPES:
        if bound is not None:
            return None
        return DeclaredType(text, None, z, m)
    return None


def is_table1_type(declared: str | None) -> bool:
    return parse_declared_type(declared) is not None


def storage_classes(
    projected_type: str, *, encoding: str | None = None
) -> tuple[str, ...]:
    """The SQLite storage classes allowed for values of a projected type.

    Table 1 fixes the storage class per declared type; the ``%Y`` year encoding
    follows the writer contract and may be stored as ``INTEGER`` or ``TEXT``.
    """
    if projected_type in ("INTEGER", "BOOLEAN"):
        return ("integer",)
    if projected_type == "REAL":
        return ("integer", "real")
    if projected_type == "TEXT":
        if encoding in YEAR_FORMATS:
            return ("integer", "text")
        return ("text",)
    raise ValueError(f"Not a projected GeoPackage attribute type: {projected_type!r}")


def allowed_declared_types(
    projected_type: str,
    *,
    encoding: str | None = None,
    date_time: str | None = None,
) -> frozenset[str]:
    """The Table 1 declared types allowed for a projected 3DBAG type.

    The sets follow Table 1's own storage equivalences: projected ``INTEGER``
    accepts any integer width, projected ``BOOLEAN`` accepts ``BOOLEAN`` or any
    integer type (the 0/1 restriction is enforced at value level), projected
    ``REAL`` accepts ``FLOAT``/``DOUBLE``/``REAL``, and projected ``TEXT`` accepts
    ``TEXT`` (plus ``DATE``/``DATETIME`` for date/time attributes). The writer
    contract additionally allows integer declarations for a ``%Y`` year column.
    """
    if projected_type in GEOMETRY_TYPES:
        return frozenset({projected_type})
    if projected_type == "INTEGER":
        return INTEGER_WIDTHS
    if projected_type == "BOOLEAN":
        return frozenset({"BOOLEAN"}) | INTEGER_WIDTHS
    if projected_type == "REAL":
        return REAL_TYPES
    if projected_type == "TEXT":
        allowed = {"TEXT"}
        if date_time in ("DATE", "DATETIME"):
            allowed.add(date_time)
        if encoding in YEAR_FORMATS:
            allowed |= INTEGER_WIDTHS
        return frozenset(allowed)
    raise ValueError(f"Not a projected GeoPackage attribute type: {projected_type!r}")


def geometry_family_types(family: str) -> frozenset[str]:
    """The declared geometry type names accepted for a selector geometry family."""
    return frozenset(FAMILY_GEOMETRY_TYPES.get(family, set())) | {"GEOMETRY"}


def ogr_field_types(
    parsed: DeclaredType,
) -> tuple[frozenset[str], frozenset[str | None]]:
    """The OGR field (type, subType) combinations GDAL reports for a declared type.

    Used to cross-check the Table 1 model against GDAL's own declared-type-to-field-type
    mapping reported by ``ogrinfo``.
    """
    if parsed.storage_class == "integer":
        subtypes: set[str | None] = {None, "Int8", "Int16", "Int32"}
        if parsed.name == "BOOLEAN":
            subtypes.add("Boolean")
        return frozenset({"Integer", "Integer64"}), frozenset(subtypes)
    if parsed.storage_class == "real":
        return frozenset({"Real"}), frozenset({None, "Float32"})
    if parsed.name == "DATE":
        return frozenset({"Date"}), frozenset({None})
    if parsed.name == "DATETIME":
        return frozenset({"DateTime"}), frozenset({None})
    if parsed.storage_class == "text":
        return frozenset({"String"}), frozenset({None})
    return frozenset({"Binary"}), frozenset({None})


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _item_json_types(items: ArrayItemDefinition) -> tuple[str, ...]:
    """The ``json_each.type`` names allowed for items of a JSON-encoded array."""
    kind = items.type.base_type
    return {
        BaseType.INT: ("integer",),
        BaseType.BOOL: ("true", "false"),
        BaseType.FLOAT: ("integer", "real"),
        BaseType.STRING: ("text",),
        BaseType.DATE: ("text",),
        BaseType.DATETIME: ("text",),
        BaseType.ARRAY: ("array",),
    }[kind]


_DATETIME_GLOBS = (
    "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]Z",
    "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]Z",
    "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9].[0-9]*Z",
)


def invalid_value_condition(
    field: str,
    projected_type: str,
    *,
    encoding: str | None = None,
    boolean: bool = False,
    nullable: bool = False,
    values: set[str] | None = None,
    array_items: ArrayItemDefinition | None = None,
) -> str:
    """Build a SQL condition that is true when the stored value is invalid.

    The condition encodes the GeoPackage encoding of the declared Table 1 type
    (storage class via ``typeof()``, 0/1 booleans, ``YYYY-MM-DD`` dates,
    ``YYYY-MM-DDTHH:MM[:SS.SSS]Z`` datetimes, JSON text) and the 3DBAG value
    definition (allowed value domains, array item types). A ``NULL`` value is
    invalid unless the attribute is nullable.

    Args:
        field: The quoted column identifier.
        projected_type: The projected 3DBAG type (``INTEGER``, ``BOOLEAN``,
            ``REAL``, ``TEXT``).
        encoding: The value format / projection encoding (``%Y``, ``%Y-%m-%d``,
            ``json``, ...).
        boolean: Whether the semantic attribute is a boolean (stored as 0/1).
        nullable: Whether ``NULL`` values are allowed.
        values: The allowed value domain of the semantic attribute, if any.
        array_items: The item definition of a JSON-encoded array attribute.
    """
    classes = storage_classes(projected_type, encoding=encoding)
    conditions = [
        f"typeof({field}) NOT IN ({', '.join(_sql_string(c) for c in classes)})"
    ]
    if boolean or projected_type == "BOOLEAN":
        conditions.append(f"{field} NOT IN (0, 1)")
    if encoding in YEAR_FORMATS and projected_type == "TEXT":
        conditions.append(
            f"typeof({field}) = 'integer' AND {field} NOT BETWEEN 1000 AND 9999"
        )
        conditions.append(
            f"typeof({field}) = 'text' AND ({field} NOT GLOB '[0-9][0-9][0-9][0-9]' "
            f"OR {field} = '0000')"
        )
    elif encoding == DATE_FORMAT:
        conditions.append(f"date({field}) IS NULL OR date({field}) <> {field}")
    elif encoding is not None and encoding.startswith("%Y-%m-%dT"):
        globs = " OR ".join(f"{field} GLOB '{glob}'" for glob in _DATETIME_GLOBS)
        conditions.append(f"NOT ({globs})")
    elif encoding == "json":
        conditions.append(f"NOT json_valid({field})")
        if array_items is not None:
            item_types = _item_json_types(array_items)
            item_invalid = (
                f"json_each.type NOT IN "
                f"({', '.join(_sql_string(c) for c in item_types)})"
            )
            if not array_items.nullable:
                item_invalid = f"json_each.value IS NULL OR {item_invalid}"
            else:
                item_invalid = f"json_each.value IS NOT NULL AND {item_invalid}"
            conditions.append(
                f"json_type({field}) <> 'array' OR EXISTS "
                f"(SELECT 1 FROM json_each({field}) WHERE {item_invalid})"
            )
    if values is not None and not boolean and projected_type != "BOOLEAN":
        domain = ", ".join(_sql_string(v) for v in sorted(values))
        conditions.append(f"{field} NOT IN ({domain})")
    invalid = " OR ".join(f"({condition})" for condition in conditions)
    if nullable:
        return f"{field} IS NOT NULL AND {invalid}"
    return invalid
