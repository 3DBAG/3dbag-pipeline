"""Custom types, custom Dagster types"""

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from dagster import PythonObjectDagsterType, make_python_type_usable_as_dagster_type
from pgutils import PostgresTableIdentifier

LocalPath = PythonObjectDagsterType(
    python_type=Path, name="LocalPath", description="A path in the local filesystem."
)
make_python_type_usable_as_dagster_type(Path, LocalPath)

PostgresTable = PythonObjectDagsterType(
    python_type=PostgresTableIdentifier,
    name="PostgresTable",
    description="PostgreSQL database table.",
)
make_python_type_usable_as_dagster_type(
    python_type=PostgresTableIdentifier, dagster_type=PostgresTable
)


@dataclass
class ExportResult:
    """Result of the tile export with *tyler* for a single tile.

    Args:
        tile_id (str): Tile ID
        cityjson_path (Path): Path to the cityjson file
        gpkg_path (Path): Path to the geopackage file
        ifc_path (Path): Path to the IFC zip file
        obj_paths (Sequence[Path]): Paths to the OBJ files
        wkt (str): Tile WKT
        ifc_paths (Sequence[Path]): Expected per-LoD IFC files before compression
    """

    tile_id: str
    cityjson_path: Path
    gpkg_path: Path
    ifc_path: Path
    obj_paths: Sequence[Path]
    wkt: str
    ifc_paths: Sequence[Path] = ()

    @property
    def has_cityjson(self) -> bool:
        """Has an existing CityJSON file"""
        return self.cityjson_path is not None and self.cityjson_path.exists()

    @property
    def has_gpkg(self) -> bool:
        """Has an existing GeoPackage file"""
        return self.gpkg_path is not None and self.gpkg_path.exists()

    @property
    def has_ifc(self) -> bool:
        """Has the IFC archive or the four IFC LoDs awaiting compression."""
        return (self.ifc_path is not None and self.ifc_path.exists()) or (
            len(self.ifc_paths) == 4 and all(path.is_file() for path in self.ifc_paths)
        )

    @property
    def has_obj(self) -> bool:
        """Has all the OBJ files and they exist"""
        return len(self.obj_paths) == 3 and all(p.exists() for p in self.obj_paths)

    def __iter__(self):
        for key in self.__dir__():
            if key[:2] != "__":
                yield key, getattr(self, key)
