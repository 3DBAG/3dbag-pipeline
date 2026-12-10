"""Tests for the shared OGC 12-128 Table 1 GeoPackage type model."""

import sqlite3

import pytest
from bag3d.specs.semantic import (
    ArrayItemDefinition,
    AttributeType,
    BaseType,
    Translation,
)

from bag3d.export.assets.export.geopackage_types import (
    allowed_declared_types,
    geometry_family_types,
    invalid_value_condition,
    is_table1_type,
    ogr_field_types,
    parse_declared_type,
    storage_classes,
)


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        ("BOOLEAN", ("BOOLEAN", None, False, False)),
        ("tinyint", ("TINYINT", None, False, False)),
        ("MEDIUMINT", ("MEDIUMINT", None, False, False)),
        ("INT", ("INT", None, False, False)),
        ("INTEGER", ("INTEGER", None, False, False)),
        ("FLOAT", ("FLOAT", None, False, False)),
        ("DOUBLE", ("DOUBLE", None, False, False)),
        ("REAL", ("REAL", None, False, False)),
        ("TEXT", ("TEXT", None, False, False)),
        ("TEXT(50)", ("TEXT", 50, False, False)),
        ("text( 12 )", ("TEXT", 12, False, False)),
        ("BLOB", ("BLOB", None, False, False)),
        ("BLOB(1024)", ("BLOB", 1024, False, False)),
        ("DATE", ("DATE", None, False, False)),
        ("DATETIME", ("DATETIME", None, False, False)),
        ("MULTIPOLYGON", ("MULTIPOLYGON", None, False, False)),
        ("MULTIPOLYGONZ", ("MULTIPOLYGON", None, True, False)),
        ("POINT Z", ("POINT", None, True, False)),
        ("POINT ZM", ("POINT", None, True, True)),
        ("GEOMETRY M", ("GEOMETRY", None, False, True)),
        ("POLYHEDRALSURFACE Z", ("POLYHEDRALSURFACE", None, True, False)),
        # Not Table 1 types, although SQLite accepts them.
        ("VARCHAR(20)", None),
        ("NUMERIC", None),
        ("STRING", None),
        ("INT8", None),
        ("TEXT(50) Z", None),
        ("INTEGER(11)", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_declared_type(declared, expected):
    parsed = parse_declared_type(declared)
    if expected is None:
        assert parsed is None
        assert not is_table1_type(declared)
    else:
        assert parsed is not None
        assert is_table1_type(declared)
        assert (parsed.name, parsed.bound, parsed.z, parsed.m) == expected


def test_storage_class_equivalences():
    def storage(declared: str) -> str:
        parsed = parse_declared_type(declared)
        assert parsed is not None
        return parsed.storage_class

    assert storage("BOOLEAN") == "integer"
    for width in ("TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER"):
        assert storage(width) == "integer"
    for real in ("FLOAT", "DOUBLE", "REAL"):
        assert storage(real) == "real"
    for text in ("TEXT", "TEXT(9)", "DATE", "DATETIME"):
        assert storage(text) == "text"
    assert storage("BLOB") == "blob"
    assert storage("MULTIPOLYGONZ") == "blob"


@pytest.mark.parametrize(
    ("projected", "kwargs", "expected"),
    [
        ("INTEGER", {}, {"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER"}),
        (
            "BOOLEAN",
            {},
            {"BOOLEAN", "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER"},
        ),
        ("REAL", {}, {"FLOAT", "DOUBLE", "REAL"}),
        ("TEXT", {}, {"TEXT"}),
        ("TEXT", {"date_time": "DATE"}, {"TEXT", "DATE"}),
        ("TEXT", {"date_time": "DATETIME"}, {"TEXT", "DATETIME"}),
        # Writer contract: the %Y year column is declared INTEGER.
        (
            "TEXT",
            {"encoding": "%Y"},
            {"TEXT", "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER"},
        ),
        ("MULTIPOLYGON", {}, {"MULTIPOLYGON"}),
    ],
)
def test_allowed_declared_types(projected, kwargs, expected):
    assert allowed_declared_types(projected, **kwargs) == expected


def test_geometry_family_types():
    assert "MULTIPOLYGON" in geometry_family_types("MultiSurface")
    assert "MULTIPOLYGON" in geometry_family_types("Solid")
    assert "GEOMETRY" in geometry_family_types("Solid")
    assert "POINT" in geometry_family_types("Point")
    assert "POINT" not in geometry_family_types("MultiSurface")


def test_ogr_field_types_cross_check():
    def parsed(declared: str):
        result = parse_declared_type(declared)
        assert result is not None
        return result

    types, subtypes = ogr_field_types(parsed("INTEGER"))
    assert "Integer64" in types and "Integer" in types
    types, subtypes = ogr_field_types(parsed("BOOLEAN"))
    assert ("Integer", "Boolean") in {(t, s) for t in types for s in subtypes}
    assert ogr_field_types(parsed("TEXT"))[0] == {"String"}
    assert ogr_field_types(parsed("DATE"))[0] == {"Date"}
    assert ogr_field_types(parsed("DATETIME"))[0] == {"DateTime"}
    assert ogr_field_types(parsed("REAL"))[0] == {"Real"}
    assert ogr_field_types(parsed("BLOB"))[0] == {"Binary"}


def _int_item(nullable=False):
    return ArrayItemDefinition(
        type=AttributeType(BaseType.INT),
        semantic_type="errorCode",
        description=Translation(nl="", en=""),
        nullable=nullable,
    )


@pytest.mark.parametrize(
    ("projected", "kwargs", "value", "invalid"),
    [
        ("INTEGER", {}, 3, False),
        ("INTEGER", {}, 3.5, True),
        ("INTEGER", {}, "3", True),
        ("INTEGER", {}, None, True),  # required: NULL fails
        ("BOOLEAN", {"boolean": True}, 0, False),
        ("BOOLEAN", {"boolean": True}, 1, False),
        ("BOOLEAN", {"boolean": True}, 2, True),
        ("BOOLEAN", {"boolean": True, "nullable": True}, None, False),
        ("REAL", {}, 1, False),  # exact reals may be stored as INTEGER
        ("REAL", {}, 1.5, False),
        ("REAL", {}, "x", True),
        ("TEXT", {}, "abc", False),
        ("TEXT", {}, 1, True),
        ("TEXT", {"encoding": "%Y"}, 2023, False),  # writer contract
        ("TEXT", {"encoding": "%Y"}, "2023", False),
        ("TEXT", {"encoding": "%Y"}, 20233, True),
        ("TEXT", {"encoding": "%Y"}, "202", True),
        ("TEXT", {"encoding": "%Y"}, "0000", True),
        ("TEXT", {"encoding": "%Y-%m-%d"}, "2023-01-01", False),
        ("TEXT", {"encoding": "%Y-%m-%d"}, "2023-13-01", True),
        ("TEXT", {"encoding": "%Y-%m-%d"}, "2023-1-1", True),
        ("TEXT", {"encoding": "%Y-%m-%dT%H:%M:%S%.3f"}, "2023-01-01T00:00:00Z", False),
        (
            "TEXT",
            {"encoding": "%Y-%m-%dT%H:%M:%S%.3f"},
            "2023-01-01T00:00:00.123Z",
            False,
        ),
        ("TEXT", {"encoding": "%Y-%m-%dT%H:%M:%S%.3f"}, "2023-01-01 00:00:00", True),
        ("TEXT", {"encoding": "json", "array_items": _int_item()}, "[101,302]", False),
        ("TEXT", {"encoding": "json", "array_items": _int_item()}, "bad", True),
        ("TEXT", {"encoding": "json", "array_items": _int_item()}, '{"a":1}', True),
        ("TEXT", {"encoding": "json", "array_items": _int_item()}, "[true]", True),
        ("TEXT", {"encoding": "json", "array_items": _int_item()}, "[null]", True),
        (
            "TEXT",
            {"encoding": "json", "array_items": _int_item(nullable=True)},
            "[null]",
            False,
        ),
        ("TEXT", {"values": {"a", "b"}}, "a", False),
        ("TEXT", {"values": {"a", "b"}}, "c", True),
        ("TEXT", {"values": {"a", "b"}, "nullable": True}, None, False),
    ],
)
def test_invalid_value_condition_against_sqlite(projected, kwargs, value, invalid):
    condition = invalid_value_condition('"c"', projected, **kwargs)
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (c)")
    con.execute("INSERT INTO t VALUES (?)", (value,))
    (flagged,) = con.execute(
        f"SELECT CASE WHEN {condition} THEN 1 ELSE 0 END FROM t"
    ).fetchone()
    assert bool(flagged) is invalid


def test_storage_classes():
    assert storage_classes("INTEGER") == ("integer",)
    assert storage_classes("BOOLEAN") == ("integer",)
    assert storage_classes("REAL") == ("integer", "real")
    assert storage_classes("TEXT") == ("text",)
    assert storage_classes("TEXT", encoding="%Y") == ("integer", "text")
