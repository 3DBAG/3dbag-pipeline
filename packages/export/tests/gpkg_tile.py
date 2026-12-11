"""Build writer-contract-faithful GeoPackage tiles for validation tests.

The declared column types mirror what the pinned ``cjconvert`` writes
(``sqlite_type_decl`` in the converter's ``gpkg_writer``): booleans and integers
as ``INTEGER``, floats as ``REAL``, everything else as ``TEXT``; a ``%Y`` year
date is stored as ``INTEGER`` even though it is projected as ``TEXT``. Geometry
columns are declared with the bare type name and registered with ``z = 1``.
"""

import re
import sqlite3
import struct
from collections.abc import Sequence
from pathlib import Path

from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.specs.semantic import BaseType

from bag3d.export.assets.export.geopackage_types import (
    ogr_field_types,
    parse_declared_type,
)

SRS_ID = 7415
GPKG_APPLICATION_ID = 0x47504B47
GPKG_USER_VERSION = 10200


def wkb_polygonz(rings: Sequence[Sequence[tuple[float, float, float]]]) -> bytes:
    out = struct.pack("<BI", 1, 1003) + struct.pack("<I", len(rings))
    for ring in rings:
        out += struct.pack("<I", len(ring))
        for x, y, z in ring:
            out += struct.pack("<ddd", x, y, z)
    return out


def wkb_multipolygonz(
    polygons: Sequence[Sequence[Sequence[tuple[float, float, float]]]],
) -> bytes:
    out = struct.pack("<BI", 1, 1006) + struct.pack("<I", len(polygons))
    for polygon in polygons:
        out += wkb_polygonz(polygon)
    return out


def gpkg_blob(
    wkb: bytes, srs: int = SRS_ID, envelope: tuple | None = (0, 0, 0, 10, 10, 0)
) -> bytes:
    if envelope is None:
        flags, env = 1, b""
    else:
        flags, env = 5, struct.pack("<6d", *envelope)
    return b"GP" + bytes([0, flags]) + struct.pack("<i", srs) + env + wkb


def writer_declared_type(entry, definition) -> str:
    """The declared column type the pinned converter writes for an attribute."""
    base = definition.type.base_type
    fmt = entry.encoding or definition.value_format
    if base in (BaseType.INT, BaseType.BOOL):
        return "INTEGER"
    if base == BaseType.FLOAT:
        return "REAL"
    if base == BaseType.DATE and fmt in ("%Y", "YYYY"):
        return "INTEGER"
    return "TEXT"


def valid_value(attr_name: str, entry, definition):
    """A valid stored value for an attribute, following the writer contract."""
    base = definition.type.base_type
    fmt = entry.encoding or definition.value_format
    if base == BaseType.INT:
        return 2023 if fmt in ("%Y", "YYYY") else 1
    if base == BaseType.BOOL:
        return 0
    if base == BaseType.FLOAT:
        return 1.5
    if base == BaseType.DATE:
        return 2023 if fmt in ("%Y", "YYYY") else "2023-01-01"
    if base == BaseType.DATETIME:
        return "2023-01-01T00:00:00Z"
    if base == BaseType.ARRAY:
        return "[101]"
    if definition.values is not None:
        return sorted(definition.values)[0]
    if attr_name == "identificatie":
        return "NL.IMBAG.Pand.0000000000000001"
    return "test"


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def make_tile(
    path: Path,
    specs: Specs3DBAGResource,
    *,
    declared_overrides: dict[str, str] | None = None,
    drop_layers: tuple[str, ...] = (),
    empty_footprint: bool = False,
    footprint_wkb: bytes | None = None,
    row_values: dict[str, object] | None = None,
) -> Path:
    """Create a minimal but writer-contract-faithful GeoPackage tile.

    One building with a valid LoD0 footprint is written to
    ``building_multisurface_lod0``; the other layers stay empty.
    ``declared_overrides`` maps ``"layer.column"`` to a redeclared column type,
    ``row_values`` overrides stored attribute values of the building row, and
    ``drop_layers`` removes layers entirely (table plus metadata rows).
    """
    containers = {c.name: c for c in specs.geopackage.containers}
    declared_overrides = declared_overrides or {}
    row_values = row_values or {}
    con = sqlite3.connect(path)
    con.execute(f"PRAGMA application_id = {GPKG_APPLICATION_ID}")
    con.execute(f"PRAGMA user_version = {GPKG_USER_VERSION}")
    con.execute(
        "CREATE TABLE gpkg_spatial_ref_sys (srs_name TEXT NOT NULL, "
        "srs_id INTEGER NOT NULL PRIMARY KEY, organization TEXT NOT NULL, "
        "organization_coordsys_id INTEGER NOT NULL, definition TEXT NOT NULL, "
        "description TEXT, definition_12_063 TEXT NOT NULL)"
    )
    con.execute(
        "INSERT INTO gpkg_spatial_ref_sys VALUES "
        "('Undefined cartesian', -1, 'NONE', -1, 'undefined', '', 'undefined'), "
        "('Undefined geographic', 0, 'NONE', 0, 'undefined', '', 'undefined'), "
        f"('Amersfoort / RD New + NAP', {SRS_ID}, 'EPSG', {SRS_ID}, "
        "'PROJCRS[\"Amersfoort / RD New + NAP\"]', '', "
        '\'COMPOUNDCRS["Amersfoort / RD New + NAP",ID["EPSG",7415]]\')'
    )
    con.execute(
        "CREATE TABLE gpkg_contents (table_name TEXT NOT NULL PRIMARY KEY, "
        "data_type TEXT NOT NULL, identifier TEXT UNIQUE, description TEXT DEFAULT '', "
        "last_change DATETIME NOT NULL, min_x DOUBLE, min_y DOUBLE, max_x DOUBLE, "
        "max_y DOUBLE, srs_id INTEGER)"
    )
    con.execute(
        "CREATE TABLE gpkg_geometry_columns (table_name TEXT NOT NULL, "
        "column_name TEXT NOT NULL, geometry_type_name TEXT NOT NULL, "
        "srs_id INTEGER NOT NULL, z TINYINT NOT NULL, m TINYINT NOT NULL)"
    )
    for name, container in containers.items():
        if name in drop_layers:
            continue
        geometry_type = {
            "layer": "MULTIPOLYGON",
            "semantics": "GEOMETRY",
            "hierarchy": None,
        }[container.kind]
        columns = []
        if container.kind == "hierarchy":
            id_type = "INTEGER" if name == "semantic_hierarchy" else "TEXT"
            columns = [
                f"parent_id {id_type} NOT NULL",
                f"child_id {id_type} NOT NULL",
                "PRIMARY KEY (parent_id, child_id)",
            ]
        else:
            structural = {
                "id": "INTEGER PRIMARY KEY",
                "cityobject_id": "TEXT NOT NULL",
                "cityobject_type": "TEXT NOT NULL",
                "geometry_type": "TEXT NOT NULL",
                "lod": "TEXT",
                "geometry_id": "INTEGER NOT NULL",
                "semantic_id": "INTEGER NOT NULL",
                "primitive_ix": "INTEGER NOT NULL",
                "solid_ix": "INTEGER",
                "shell_ix": "INTEGER",
                "surface_ix": "INTEGER",
                "geometry_lod": "TEXT",
                "semantic_type": "TEXT NOT NULL",
            }
            for column in container.structural_columns:
                if column == "geom":
                    columns.append(f"geom {geometry_type} NOT NULL")
                else:
                    columns.append(f"{_quoted(column)} {structural[column]}")
        for attr_name, entry in container.attributes.items():
            definition = specs.attributes[attr_name]
            declared = declared_overrides.get(
                f"{name}.{entry.column}", writer_declared_type(entry, definition)
            )
            columns.append(f"{_quoted(entry.column)} {declared}")
        con.execute(f"CREATE TABLE {_quoted(name)} ({', '.join(columns)})")
        if geometry_type is None:
            con.execute(
                "INSERT INTO gpkg_contents (table_name, data_type, identifier, "
                "description, last_change) VALUES (?, 'attributes', ?, '', "
                "'2023-01-01T00:00:00.000Z')",
                (name, name),
            )
        else:
            has_rows = name == "building_multisurface_lod0" and name not in drop_layers
            bbox = "0, 0, 10, 10" if has_rows else "NULL, NULL, NULL, NULL"
            con.execute(
                "INSERT INTO gpkg_contents VALUES (?, 'features', ?, '', "
                f"'2023-01-01T00:00:00.000Z', {bbox}, ?)",
                (name, name, SRS_ID),
            )
            con.execute(
                "INSERT INTO gpkg_geometry_columns VALUES (?, 'geom', ?, ?, 1, 0)",
                (name, geometry_type, SRS_ID),
            )
    footprint = containers["building_multisurface_lod0"]
    if "building_multisurface_lod0" not in drop_layers:
        ring = [(0, 0, 0), (10, 0, 0), (10, 10, 0), (0, 10, 0), (0, 0, 0)]
        if footprint_wkb is None:
            footprint_wkb = wkb_multipolygonz([[ring]]) if not empty_footprint else None
        values = {}
        names = []
        for attr_name, entry in footprint.attributes.items():
            definition = specs.attributes[attr_name]
            if attr_name in row_values:
                value = row_values[attr_name]
            elif definition.nullable:
                # A permitted NULL in an optional attribute.
                value = None
            else:
                value = valid_value(attr_name, entry, definition)
            names.append(entry.column)
            values[entry.column] = value
        if footprint_wkb is None:
            blob = gpkg_blob(wkb_multipolygonz([]), envelope=None)
        else:
            blob = gpkg_blob(footprint_wkb)
        con.execute(
            f"INSERT INTO building_multisurface_lod0 (id, cityobject_id, geometry_id, "
            f"cityobject_type, geometry_type, lod, geom, "
            f"{', '.join(_quoted(n) for n in names)}) "
            f"VALUES (1, 'NL.IMBAG.Pand.0000000000000001', 0, 'Building', 'MultiSurface', "
            f"'0', ?, {', '.join('?' for _ in names)})",
            (blob, *(values[n] for n in names)),
        )
    con.commit()
    con.close()
    return path


def ogr_json_for(path: Path) -> dict:
    """The ``ogrinfo -ro -al -so -json`` structure GDAL reports for the tile."""
    con = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    try:
        contents = con.execute(
            "SELECT table_name FROM gpkg_contents ORDER BY rowid"
        ).fetchall()
        layers = []
        for (table,) in contents:
            pragma = con.execute(f"PRAGMA table_info({_quoted(table)})").fetchall()
            fields = []
            geometry_fields = []
            for _, name, declared, notnull, _, pk in pragma:
                parsed = parse_declared_type(declared)
                if parsed is not None and parsed.is_geometry:
                    ogr_geom = parsed.name.title()
                    if parsed.z:
                        ogr_geom += "Z"
                    if parsed.m:
                        ogr_geom += "M"
                    geometry_fields.append(
                        {"name": name, "type": ogr_geom, "nullable": not notnull}
                    )
                    continue
                types, _ = ogr_field_types(parsed) if parsed else ({"String"}, {None})
                sub = None
                if parsed is not None:
                    if parsed.name == "BOOLEAN":
                        sub = "Boolean"
                    elif parsed.name == "SMALLINT":
                        sub = "Int16"
                    elif parsed.name == "TINYINT":
                        sub = "Int8"
                    elif parsed.name == "FLOAT":
                        sub = "Float32"
                fields.append(
                    {
                        "name": name,
                        "type": min(types),
                        "subType": sub,
                        "nullable": not notnull,
                    }
                )
            layers.append(
                {
                    "name": table,
                    "geometryFields": geometry_fields,
                    "fields": fields,
                    "fidColumnName": "id"
                    if any(f["name"] == "id" for f in fields)
                    else None,
                }
            )
        return {"driverShortName": "GPKG", "layers": layers}
    finally:
        con.close()


def fake_ogr_sql_rows(
    runner, path: Path, sql: str, *, member: str | None = None
) -> list[dict]:
    """Answer the footprint ``ST_IsValid`` aggregate with shapely (GEOS)."""
    from shapely import wkb as shapely_wkb

    match = re.search(
        r"FROM\s+\"([^\"]+)\"\s+WHERE\s+ST_IsValid\(\"([^\"]+)\"\)\s*=\s*0", sql
    )
    assert match is not None, f"unexpected SQL: {sql}"
    table, geom_column = match.group(1), match.group(2)
    con = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    try:
        invalid = set()
        for cityobject_id, blob in con.execute(
            f"SELECT cityobject_id, {_quoted(geom_column)} FROM {_quoted(table)}"
        ):
            if blob is None:
                continue
            # Skip the GeoPackage header: magic(2) version(1) flags(1) srs(4),
            # then an optional envelope before the WKB.
            raw = bytes(blob)
            envelope = (raw[3] >> 1) & 0x07
            offset = 8 + {0: 0, 1: 32, 2: 48, 3: 48, 4: 64}[envelope]
            geometry = shapely_wkb.loads(raw[offset:])
            if not geometry.is_valid:
                invalid.add(cityobject_id)
        return [{"invalid_count": len(invalid)}]
    finally:
        con.close()
