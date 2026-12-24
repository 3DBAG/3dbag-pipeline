import csv
import gzip
import hashlib
import json
import re
import shlex
import shutil
import zipfile
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from enum import StrEnum
from itertools import batched
from os import getenv
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from urllib.parse import quote

from bag3d.common.resources.executables import (
    CommandResult,
    CommandRunner,
    GDALResource,
    ValidationResource,
)
from bag3d.common.resources.files import (
    DEFAULT_TILES_DIR_NAME,
    FileStoreResource,
    TilesDirResource,
)
from bag3d.common.resources.specs import Specs3DBAGResource
from bag3d.common.resources.version import (
    read_release_identity,
    write_atomic,
    write_json_atomic,
)
from bag3d.common.utils.lineage import (
    TOOLS,
    artifact_metadata,
    references_metadata,
    tool_version,
)
from bag3d.common.utils.files import read_nonempty_quadtree_leaves, tile_basename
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

from bag3d.export.assets.export.attributes import (
    AttributeValidationResults,
    cityobject_validate_attributes,
    gpkg_validate_attributes,
    ifc_validate_attributes,
    lod_error_codes,
)
from bag3d.export.assets.export.inspect_geopackage import inspect_geopackage
from bag3d.export.assets.export.inspect_tiles import inspect_tileset
from bag3d.export.assets.export.metadata import (
    read_indexed_tile_ids,
)

from bag3d.export.lineage import ARCHIVES, INDEX, QUADTREE, TILESETS, export_inputs

logger = get_dagster_logger("export.validate")
CESIUM_VALIDATOR = "3d-tiles-validator"
TILES_PER_WORKER = 10

# Declared validation criteria (fixed): every tile must carry all these LoDs in
# every format. An absent LoD is always a failure, never a pass.
LOD_SUFFIXES = {"1.2": "12", "1.3": "13", "2.2": "22"}
REQUIRED_LODS = frozenset(LOD_SUFFIXES)
LOD_BY_SUFFIX = {suffix: lod for lod, suffix in LOD_SUFFIXES.items()}


class FormatStatus(StrEnum):
    """Validation outcome of one distribution format for a single tile.

    Attributes:
        OK: archive valid and all declared content checks pass.
        CORRUPT: the archive is present but unreadable or failed its integrity check.
        MISSING: a required artifact or LoD is absent from the export although it
            is available in the source tile (export error).
        INVALID: present but failed a schema, attribute or geometry check.
        MISSING_SOURCE_LOD: a required LoD is absent and was already unavailable in
            the source tile (reconstruction / missing-data error).
    """

    OK = "ok"
    CORRUPT = "corrupt"
    MISSING = "missing"
    INVALID = "invalid"
    MISSING_SOURCE_LOD = "missing_source_lod"


def _lod_failure_status(
    missing_lods: set[str] | frozenset[str], source_lods: set[str] | None
) -> FormatStatus:
    """Classify absent LoDs: unavailable in the source tile vs lost in the export."""
    if source_lods is not None and missing_lods.isdisjoint(source_lods):
        return FormatStatus.MISSING_SOURCE_LOD
    return FormatStatus.MISSING


def _ifc_lods() -> tuple[str, ...]:
    from bag3d.export.ifc.convert import LODS

    return tuple(LODS)


def _json_or_none(value: object) -> str | None:
    """Serialize a structured CSV field as JSON text; None stays empty."""
    return json.dumps(value) if value is not None else None


@dataclass
class CityJSONFileResults:
    """Results of the compressed CityJSON file validation for a single tile.

    Attributes:
        status (FormatStatus): The validation outcome; ok / corrupt / missing /
            invalid / missing_source_lod.
        zip_ok (bool): Whether the file is successfully compressed.
        file_ok (bool): Whether the CityJSON file itself is valid.
        nr_building (int): Number of building features.
        nr_buildingpart (int): Number of building part features.
        nr_checked_building (int): Distinct buildings with reported 3D geometry.
        nr_checked_footprint (int): LoD 0 geometries checked, including buildings
            without 3D geometry.
        nr_invalid_footprint (int): LoD 0 geometries with val3dity errors.
        errors_lod0 (list[int]): Distinct footprint error codes for this tile.
        nr_checked_buildingpart_lod12 (int): LoD1.2 geometries checked.
        nr_checked_buildingpart_lod13 (int): LoD1.3 geometries checked.
        nr_checked_buildingpart_lod22 (int): LoD2.2 geometries checked.
        nr_invalid_building (int): Number of invalid building features. If any of the
            building part geometries is invalid, the building feature is invalid.
        nr_invalid_buildingpart_lod12 (int): Number of invalid LoD1.2 geometries.
        nr_invalid_buildingpart_lod13 (int): Number of invalid LoD1.3 geometries.
        nr_invalid_buildingpart_lod22 (int): Number of invalid LoD2.2 geometries.
        errors_lod12 (list[int]): List of val3dity error codes of the LoD1.2 geometries.
        errors_lod13 (list[int]): List of val3dity error codes of the LoD1.3 geometries.
        errors_lod22 (list[int]): List of val3dity error codes of the LoD2.2 geometries.
        nr_mismatch_errors_lod12 (int): Number of LoD1.2 buildings that have a
            different set of val3dity error codes compared to the `b3_val3dity_lod12`
            attribute.
        nr_mismatch_errors_lod13 (int): Number of LoD1.3 buildings that have a
            different set of val3dity error codes compared to the `b3_val3dity_lod13`
            attribute.
        nr_mismatch_errors_lod22 (int): Number of LoD2.2 buildings that have a
            different set of val3dity error codes compared to the `b3_val3dity_lod22`
            attribute.
        lod (list[str]): List of LoDs in the CityJSON file.
        schema_valid (bool): Whether or not the schema of the CityJSON is valid.
        schema_warnings (bool): Whether or not the schema of the CityJSON has warnings.
        attributes_with_errors (AttributeValidationResults): List of attribute names with the error codes that they have.
        download (str): The URL of the file download.
        sha256 (str): The SHA256 of the zipfile.
    """

    status: FormatStatus | None = None
    zip_ok: bool | None = None
    file_ok: bool | None = None
    nr_building: int | None = None
    nr_buildingpart: int | None = None
    nr_checked_building: int | None = None
    nr_checked_footprint: int | None = None
    nr_invalid_footprint: int | None = None
    errors_lod0: list[int] | None = None
    nr_checked_buildingpart_lod12: int | None = None
    nr_checked_buildingpart_lod13: int | None = None
    nr_checked_buildingpart_lod22: int | None = None
    nr_invalid_building: int | None = None
    nr_invalid_buildingpart_lod12: int | None = None
    nr_invalid_buildingpart_lod13: int | None = None
    nr_invalid_buildingpart_lod22: int | None = None
    errors_lod12: list[int] | None = None
    errors_lod13: list[int] | None = None
    errors_lod22: list[int] | None = None
    nr_mismatch_errors_lod12: int | None = None
    nr_mismatch_errors_lod13: int | None = None
    nr_mismatch_errors_lod22: int | None = None
    lod: list[str] | None = None
    schema_valid: bool | None = None
    schema_warnings: bool | None = None
    attributes_with_errors: AttributeValidationResults = field(
        default_factory=AttributeValidationResults
    )
    download: str | None = None
    sha256: str | None = None

    def asdict(self) -> dict:
        result = {f"cj_{k}": v for k, v in self.__dict__.items()}
        for key in (
            "lod",
            "errors_lod0",
            "errors_lod12",
            "errors_lod13",
            "errors_lod22",
        ):
            result[f"cj_{key}"] = _json_or_none(getattr(self, key))
        result["cj_attributes_with_errors"] = json.dumps(
            self.attributes_with_errors.asdict()
        )
        return result


@dataclass
class OBJFileResults:
    """Results of the compressed OBJ files validation for a single tile.

    Attributes:
        status (FormatStatus): The validation outcome; ok / corrupt / missing /
            invalid / missing_source_lod.
        zip_ok (bool): Whether the archive is valid and contains the three LoD
            members.
        file_ok (bool): Whether the OBJ file itself is valid.
        nr_building (int): Number of building features.
        nr_buildingpart (int): Number of building part features.
        nr_checked_building (int): Distinct buildings with reported 3D geometry.
        nr_checked_buildingpart_lod12 (int): LoD1.2 geometries checked.
        nr_checked_buildingpart_lod13 (int): LoD1.3 geometries checked.
        nr_checked_buildingpart_lod22 (int): LoD2.2 geometries checked.
        nr_invalid_building (int): Number of invalid building features. If any of the
            building part geometries is invalid, the building feature is invalid.
        nr_invalid_buildingpart_lod12 (int): Number of invalid LoD1.2 geometries.
        nr_invalid_buildingpart_lod13 (int): Number of invalid LoD1.3 geometries.
        nr_invalid_buildingpart_lod22 (int): Number of invalid LoD2.2 geometries.
        errors_lod12 (list[int]): List of val3dity error codes of the LoD1.2 geometries.
        errors_lod13 (list[int]): List of val3dity error codes of the LoD1.3 geometries.
        errors_lod22 (list[int]): List of val3dity error codes of the LoD2.2 geometries.
        download (str): The URL of the file download.
        sha256 (str): The SHA256 of the zipfile.
    """

    status: FormatStatus | None = None
    zip_ok: bool | None = None
    file_ok: bool | None = None
    nr_building: int | None = None
    nr_buildingpart: int | None = None
    nr_checked_building: int | None = None
    nr_checked_buildingpart_lod12: int | None = None
    nr_checked_buildingpart_lod13: int | None = None
    nr_checked_buildingpart_lod22: int | None = None
    nr_invalid_building: int | None = None
    nr_invalid_buildingpart_lod12: int | None = None
    nr_invalid_buildingpart_lod13: int | None = None
    nr_invalid_buildingpart_lod22: int | None = None
    errors_lod12: list[int] | None = None
    errors_lod13: list[int] | None = None
    errors_lod22: list[int] | None = None
    download: str | None = None
    sha256: str | None = None

    def asdict(self) -> dict:
        result = {f"obj_{k}": v for k, v in self.__dict__.items()}
        for key in ("errors_lod12", "errors_lod13", "errors_lod22"):
            result[f"obj_{key}"] = _json_or_none(getattr(self, key))
        return result


@dataclass
class GPKGFileResults:
    """Results of the compressed GPKG file validation for a single tile.

    Attributes:
        status (FormatStatus): The validation outcome; ok / corrupt / missing /
            invalid / missing_source_lod.
        zip_ok (bool): Whether the file is successfully compressed.
        file_ok (bool): Whether the GeoPackage file itself is valid. True only when
            the schema, attribute-value and geometry checks all pass and the
            required inspection queries succeed.
        nr_building (int): Number of building features.
        nr_buildingpart (int): Number of building part features.
        nr_invalid_2d_geom (int): Number of distinct invalid LoD0 footprint
            CityObjects. From this change forward this counts the footprint layer
            only; older releases can also reflect the semantic layer.
        schema_valid (bool | None): GeoPackage-standard and projection schema
            conformance. None when it could not be determined.
        values_valid (bool | None): Attribute-value conformance in the projected
            columns. None when it could not be fully determined.
        geometry_valid (bool | None): LoD0 footprint validity. None when the
            footprint layer is missing or the query failed.
        value_errors (dict | None): Value findings aggregated by layer, column and
            error code, serialized as JSON text in the CSV.
        attributes_with_errors (AttributeValidationResults): Schema findings with
            the error codes that they have.
        download (str): The URL of the file download.
        sha256 (str): The SHA256 of the zipfile.
    """

    status: FormatStatus | None = None
    zip_ok: bool | None = None
    file_ok: bool | None = None
    nr_building: int | None = None
    nr_buildingpart: int | None = None
    nr_invalid_2d_geom: int | None = None
    schema_valid: bool | None = None
    values_valid: bool | None = None
    geometry_valid: bool | None = None
    value_errors: dict | None = None
    attributes_with_errors: AttributeValidationResults = field(
        default_factory=AttributeValidationResults
    )
    download: str | None = None
    sha256: str | None = None

    def asdict(self) -> dict:
        result = {f"gpkg_{k}": v for k, v in self.__dict__.items()}
        result["gpkg_value_errors"] = _json_or_none(self.value_errors)
        result["gpkg_attributes_with_errors"] = json.dumps(
            self.attributes_with_errors.asdict()
        )
        return result


@dataclass
class IFCFileResults:
    """Results of the IFC archive validation for a single tile.

    Attributes:
        status (FormatStatus): The validation outcome; ok / corrupt / missing /
            invalid / missing_source_lod.
        zip_ok (bool): Whether the archive is valid and contains the expected
            number of IFC files (one per LoD).
        nr_ifc_files (int): Number of IFC files in the archive.
        nr_building (int): Number of building features. Counted as the distinct
            IfcBuilding entities without a PARTIAL composition across the IFC
            files, because each LoD file only contains the objects with geometry
            for that LoD.
        nr_buildingpart (int): Number of building part features. Counted as the
            distinct IfcBuilding entities with a PARTIAL composition across the
            IFC files.
        attributes_with_errors (AttributeValidationResults): Attribute names with
            the error codes that they have.
        download (str): The URL of the file download.
        sha256 (str): The SHA256 of the zipfile.
    """

    status: FormatStatus | None = None
    zip_ok: bool | None = None
    nr_ifc_files: int | None = None
    nr_building: int | None = None
    nr_buildingpart: int | None = None
    attributes_with_errors: AttributeValidationResults = field(
        default_factory=AttributeValidationResults
    )
    download: str | None = None
    sha256: str | None = None

    def asdict(self) -> dict:
        result = {f"ifc_{k}": v for k, v in self.__dict__.items()}
        result["ifc_attributes_with_errors"] = json.dumps(
            self.attributes_with_errors.asdict()
        )
        return result


@dataclass
class TileResults:
    """Results of the validation of each compressed file for the given tile.

    Attributes:
        tile_id (str): The tile ID.
        cityjson (CityJSONFileResults): CityJSON file validation results.
        obj (OBJFileResults): OBJ file validation results.
        gpkg (GPKGFileResults): GPKG file validation results.
        ifc (IFCFileResults): IFC archive validation results.
    """

    tile_id: str | None = None
    cityjson: CityJSONFileResults = field(default_factory=CityJSONFileResults)
    obj: OBJFileResults = field(default_factory=OBJFileResults)
    gpkg: GPKGFileResults = field(default_factory=GPKGFileResults)
    ifc: IFCFileResults = field(default_factory=IFCFileResults)

    def fieldnames(self) -> list[str]:
        return [
            "tile_id",
            *self.cityjson.asdict().keys(),
            *self.obj.asdict().keys(),
            *self.gpkg.asdict().keys(),
            *self.ifc.asdict().keys(),
        ]

    def asdict(self) -> dict:
        return {
            "tile_id": self.tile_id,
            **self.cityjson.asdict(),
            **self.obj.asdict(),
            **self.gpkg.asdict(),
            **self.ifc.asdict(),
        }


def _record_cityjson_report(
    results: CityJSONFileResults,
    report: dict,
    cityobjects: dict,
) -> None:
    """Join val3dity's flat geometry error IDs to the source CityJSON LoDs."""
    checked = Counter()
    invalid = Counter()
    mismatches = Counter()
    tile_codes: dict[str, set[int]] = defaultdict(set)
    results.nr_checked_building = 0
    results.nr_invalid_building = 0
    for feature in report["features"]:
        if feature["type"] != "Building":
            continue
        fid = feature["id"]
        building = cityobjects[fid]
        attrs = building.get("attributes", {})
        # Shell/face errors identify one geometry. BuildingPart overlap identifies both.
        geometry_errors: dict[tuple[str, int], set[int]] = defaultdict(set)
        for error in feature["errors"]:
            for oid, index in re.findall(r"coid=([^|]+)\|geom=(\d+)", error["id"]):
                geometry_errors[oid, int(index)].add(error["code"])

        building_codes: dict[str, set[int]] = defaultdict(set)
        for oid in (fid, *building.get("children", [])):
            for index, geom in enumerate(cityobjects[oid].get("geometry", [])):
                lod = str(geom["lod"]).removesuffix(".0")
                codes = geometry_errors[oid, index]
                checked[lod] += 1
                invalid[lod] += bool(codes)
                tile_codes[lod].update(codes)
                if lod in LOD_SUFFIXES:
                    building_codes[lod].update(codes)

        # Footprint-only buildings contribute to LoD 0 but not the 3D totals.
        if not building_codes:
            continue
        results.nr_checked_building += 1
        results.nr_invalid_building += int(not feature["validity"])
        if not attrs:
            continue
        for lod, expected in building_codes.items():
            field = f"b3_val3dity_lod{LOD_SUFFIXES[lod]}"
            reported = lod_error_codes(attrs.get(field))
            if reported is None or set(reported) != expected:
                mismatches[lod] += 1

    results.nr_checked_footprint = checked["0"]
    results.nr_invalid_footprint = invalid["0"]
    results.errors_lod0 = sorted(tile_codes["0"])
    for lod, suffix in LOD_SUFFIXES.items():
        setattr(results, f"nr_checked_buildingpart_lod{suffix}", checked[lod])
        setattr(results, f"nr_invalid_buildingpart_lod{suffix}", invalid[lod])
        setattr(results, f"errors_lod{suffix}", sorted(tile_codes[lod]))
        setattr(results, f"nr_mismatch_errors_lod{suffix}", mismatches[lod])


def _command_diagnostic(result: CommandResult) -> str:
    detail = result.stderr.strip() or result.stdout.strip() or "no diagnostic output"
    return f"exit {result.returncode}. {detail[-500:]}"


def _require_success(result: CommandResult, command: str, path: Path) -> None:
    if not result.success:
        raise RuntimeError(
            f"{command} failed for {path} ({_command_diagnostic(result)})"
        )


def _read_val3dity_report(
    runner: CommandRunner, path: Path, report_path: Path
) -> tuple[CommandResult, dict]:
    cmd = shlex.join(["{exe}", "--report", str(report_path), str(path)])
    result = runner.run(cmd, exe_name="val3dity", local_path=path.parent)
    try:
        with report_path.open() as stream:
            return result, json.load(stream)
    except (OSError, ValueError) as exc:
        raise RuntimeError(
            f"Could not read val3dity report {report_path} for {path} "
            f"({_command_diagnostic(result)})."
        ) from exc


def cityjson(
    system: CommandRunner,
    validation_runner: CommandRunner,
    dirpath: Path,
    file_id: str,
    url_root: str,
    version: str,
    specs: Specs3DBAGResource,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
) -> CityJSONFileResults:
    """Validate a single CityJSON archive.

    Never raises: the outcome is reported in ``CityJSONFileResults.status``.

    Args:
        system: CommandRunner for system tools
        validation_runner: CommandRunner for validation tools
        dirpath: Directory with the compressed cityjson file
        file_id: File name without extension
        url_root: 3DBAG download page url root
        version: 3DBAG version
        specs: 3DBAG specifications resource

    Returns: The aggregated validation results. See ``CityJSONFileResults`` for details.
    """
    results = CityJSONFileResults()
    inputzipfile = dirpath.joinpath(file_id).with_suffix(".city.json.gz")
    if not inputzipfile.is_file():
        results.status = FormatStatus.MISSING
        logger.error("CityJSON archive %s is missing.", inputzipfile)
        return results

    # test zip
    result = None
    try:
        cmd = shlex.join(["gunzip", "-t", str(inputzipfile)])
        result = system.run(cmd, cwd=str(dirpath))
        results.zip_ok = bool(result.success and len(result.stdout) == 0)
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Could not run gunzip -t for CityJSON archive %s. %s", inputzipfile, exc
        )
        results.zip_ok = False
    if not results.zip_ok:
        results.file_ok = False
        results.status = FormatStatus.CORRUPT
        detail = (
            _command_diagnostic(result)
            if result is not None
            else "gunzip -t did not run"
        )
        logger.error(
            "CityJSON archive %s failed the gunzip integrity check (%s). "
            "Check the compressed tile.",
            inputzipfile,
            detail,
        )
        return results

    # The raw tile path is never touched: extraction goes to a private directory.
    with TemporaryDirectory(prefix=f".validate-{file_id}-", dir=dirpath) as temporary:
        workdir = Path(temporary)
        inputfile = workdir / f"{file_id}.city.json"

        # unzip
        try:
            with (
                gzip.open(inputzipfile, "rb") as source,
                inputfile.open("wb") as target,
            ):
                shutil.copyfileobj(source, target)
        except (OSError, EOFError, zlib.error) as exc:
            results.file_ok = False
            results.status = FormatStatus.CORRUPT
            logger.error(
                "Could not extract CityJSON archive %s to %s. %s",
                inputzipfile,
                inputfile,
                exc,
            )
            return results

        # download link and sha256
        try:
            cmd = shlex.join(["sha256sum", str(inputzipfile)])
            result = system.run(cmd, cwd=str(dirpath))
            _require_success(result, "sha256sum", inputzipfile)
            results.sha256 = result.stdout.split(" ")[0]
            results.download = create_download_link(
                url_root=url_root,
                format="cityjson",
                file_id=file_id,
                version=version,
                tiles_dir_name=tiles_dir_name,
            )
        except Exception as exc:  # noqa: BLE001
            results.file_ok = False
            results.status = FormatStatus.CORRUPT
            logger.error(
                "Could not record the SHA-256 or download link for CityJSON archive %s. %s",
                inputzipfile,
                exc,
            )
            return results

        try:
            with inputfile.open("r", encoding="utf-8") as fo:
                cm = json.load(fo)
            cityobjects = cm["CityObjects"]
        except (OSError, ValueError, KeyError, TypeError) as exc:
            results.file_ok = False
            results.status = FormatStatus.INVALID
            logger.error(
                "Could not parse the CityJSON tile %s from %s. %s",
                inputfile,
                inputzipfile,
                exc,
            )
            return results

        try:
            results.nr_building = sum(
                co["type"] == "Building" for co in cityobjects.values()
            )
            results.nr_buildingpart = sum(
                co["type"] == "BuildingPart" for co in cityobjects.values()
            )
            results.lod = sorted(
                {
                    str(g["lod"])
                    for co in cityobjects.values()
                    for g in co.get("geometry", [])
                    if "lod" in g
                }
            )
            for co in cityobjects.values():
                for outcome in cityobject_validate_attributes(specs, co):
                    results.attributes_with_errors.add_error(outcome)
        except Exception as exc:  # noqa: BLE001
            results.file_ok = False
            logger.error(
                "Could not read the CityObjects of %s from %s. %s",
                inputfile,
                inputzipfile,
                exc,
            )

        # val3dity & attribute validation
        reportfile = workdir / "report.json"
        logfile = workdir / "val3dity.log"
        try:
            result, report = _read_val3dity_report(
                validation_runner, inputfile, reportfile
            )
            results.file_ok = result.success and report["validity"]
            _record_cityjson_report(results, report, cityobjects)
        except Exception as exc:  # noqa: BLE001
            results.file_ok = False
            logger.error(
                "Could not validate CityJSON geometry in %s with val3dity. %s",
                inputfile,
                exc,
            )
        finally:
            reportfile.unlink(missing_ok=True)
            logfile.unlink(missing_ok=True)

        # cjval
        try:
            cmd = shlex.join(["{exe}", str(inputfile), "-v"])
            result = validation_runner.run(cmd, exe_name="cjval", local_path=workdir)
            pos = result.stdout.find("SUMMARY")
            summary = result.stdout[pos:]
            results.schema_valid = (
                result.success and pos >= 0 and summary.find("valid") > 0
            )
            results.schema_warnings = summary.find("warnings") > 0
            if pos < 0 or not result.success:
                logger.error(
                    "cjval did not complete a successful schema check for %s (%s). "
                    "Check the CityJSON file and the cjval executable.",
                    inputfile,
                    _command_diagnostic(result),
                )
        except Exception as exc:  # noqa: BLE001
            results.schema_valid = False
            logger.error("Could not run cjval on CityJSON tile %s. %s", inputfile, exc)

        results.file_ok = bool(
            results.file_ok
            and results.schema_valid
            and results.attributes_with_errors.all_ok()
        )

    missing_lods = REQUIRED_LODS.difference(results.lod or ())
    if missing_lods:
        # The tile's own CityJSON is the source for the other formats: a LoD absent
        # here was already unavailable in the source (reconstruction / missing data).
        results.status = FormatStatus.MISSING_SOURCE_LOD
        logger.error(
            "CityJSON tile %s from %s has no geometry for LoDs %s.",
            file_id,
            inputzipfile,
            sorted(missing_lods),
        )
    elif results.file_ok:
        results.status = FormatStatus.OK
    else:
        results.status = FormatStatus.INVALID
    return results


def obj(
    system: CommandRunner,
    validation_runner: CommandRunner,
    dirpath: Path,
    file_id: str,
    url_root: str,
    version: str,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
    source_lods: set[str] | None = None,
) -> OBJFileResults:
    """Validate a single OBJ archive. Never raises: the outcome is in ``status``."""
    results = OBJFileResults()
    inputzipfile = dirpath / f"{file_id}-obj.zip"
    obj_names = {
        "12": f"{file_id}-lod12.obj",
        "13": f"{file_id}-lod13.obj",
        "22": f"{file_id}-lod22.obj",
    }
    if not inputzipfile.is_file():
        results.status = _lod_failure_status(REQUIRED_LODS, source_lods)
        logger.error(
            "OBJ archive %s is missing (%s). Every tile must have all of LoDs %s.",
            inputzipfile,
            results.status,
            sorted(REQUIRED_LODS),
        )
        return results

    # download link and sha256
    try:
        cmd = shlex.join(["sha256sum", str(inputzipfile)])
        result = system.run(cmd, cwd=str(dirpath))
        _require_success(result, "sha256sum", inputzipfile)
        results.sha256 = result.stdout.split(" ")[0]
        results.download = create_download_link(
            url_root=url_root,
            format="obj",
            file_id=file_id,
            version=version,
            tiles_dir_name=tiles_dir_name,
        )
    except Exception as exc:  # noqa: BLE001
        results.status = FormatStatus.CORRUPT
        logger.error(
            "Could not record the SHA-256 or download link for OBJ archive %s. %s",
            inputzipfile,
            exc,
        )
        return results

    with TemporaryDirectory(prefix=f".validate-{file_id}-", dir=dirpath) as temporary:
        workdir = Path(temporary)
        try:
            with zipfile.ZipFile(inputzipfile) as archive:
                names = set(archive.namelist())
                missing_names = sorted(set(obj_names.values()) - names)
                bad_member = archive.testzip()
                if bad_member is not None:
                    results.zip_ok = False
                    results.file_ok = False
                    results.status = FormatStatus.CORRUPT
                    logger.error(
                        "Corrupt OBJ archive %s at member %s.", inputzipfile, bad_member
                    )
                    return results
                for name in obj_names.values():
                    if name in names:
                        archive.extract(name, workdir)
        except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
            results.zip_ok = False
            results.file_ok = False
            results.status = FormatStatus.CORRUPT
            logger.error("Could not read OBJ archive %s. %s", inputzipfile, exc)
            return results

        results.zip_ok = True
        present_suffixes = {
            suffix for suffix, name in obj_names.items() if name in names
        }
        _validate_obj_geometry(
            validation_runner,
            workdir,
            inputzipfile,
            obj_names,
            present_suffixes,
            results,
        )

    missing_lods = REQUIRED_LODS.difference(
        LOD_BY_SUFFIX[suffix] for suffix in present_suffixes
    )
    if missing_lods:
        results.zip_ok = False
        results.file_ok = False
        results.status = _lod_failure_status(missing_lods, source_lods)
        logger.error(
            "OBJ archive %s is missing LoD files %s (%s).",
            inputzipfile,
            sorted(missing_names),
            results.status,
        )
    elif results.file_ok:
        results.status = FormatStatus.OK
    else:
        results.status = FormatStatus.INVALID
    return results


def _validate_obj_geometry(
    validation_runner: CommandRunner,
    dirpath: Path,
    inputzipfile: Path,
    obj_names: dict[str, str],
    present_suffixes: set[str],
    results: OBJFileResults,
) -> None:
    """Validate the present LoD files; totals count distinct IDs across all LoDs."""
    reportfile = dirpath / "report.json"
    logfile = dirpath / "val3dity.log"
    building_ids: set[str] = set()
    buildingpart_ids: set[str] = set()
    checked_building_ids: set[str] = set()
    invalid_building_ids: set[str] = set()
    results.file_ok = True
    for current_lod, name in obj_names.items():
        if current_lod not in present_suffixes:
            continue
        inputfile = dirpath / name
        try:
            with inputfile.open("r", encoding="utf-8") as obj_file:
                for line in obj_file:
                    match = re.search(r"(?<=o )NL\.IMBAG\.Pand\.\d{16}(-\d+)?", line)
                    if match is None:
                        continue
                    object_id = match.group(0)
                    building_ids.add(object_id.partition("-")[0])
                    if "-" in object_id:
                        buildingpart_ids.add(object_id)
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Could not read building and building part IDs from %s in archive %s. %s",
                inputfile,
                inputzipfile,
                exc,
            )
            results.file_ok = False
            continue
        try:
            result, report = _read_val3dity_report(
                validation_runner, inputfile, reportfile
            )
            results.file_ok = results.file_ok and result.success and report["validity"]
            # Each OBJ object is one report feature, including repeated building IDs.
            features = report["features"]
            checked_building_ids.update(f["id"].partition("-")[0] for f in features)
            setattr(results, f"nr_checked_buildingpart_lod{current_lod}", len(features))
            invalid_parts = [f for f in features if not f["validity"]]
            invalid_building_ids.update(
                f["id"].partition("-")[0] for f in invalid_parts
            )
            codes = {error["code"] for f in invalid_parts for error in f["errors"]}
            setattr(
                results,
                f"nr_invalid_buildingpart_lod{current_lod}",
                len(invalid_parts),
            )
            setattr(results, f"errors_lod{current_lod}", sorted(codes))
        except Exception as exc:  # noqa: BLE001
            results.file_ok = False
            logger.error(
                "Could not validate OBJ geometry in %s from %s with val3dity. %s",
                inputfile,
                inputzipfile,
                exc,
            )
        finally:
            reportfile.unlink(missing_ok=True)
            logfile.unlink(missing_ok=True)
    if building_ids or buildingpart_ids:
        results.nr_building = len(building_ids)
        results.nr_buildingpart = len(buildingpart_ids)
        results.nr_checked_building = len(checked_building_ids)
        results.nr_invalid_building = len(invalid_building_ids)
    else:
        results.file_ok = False
        logger.error(
            "OBJ archive %s produced no geometry counts. Check the LoD files and val3dity reports.",
            inputzipfile,
        )


def gpkg(
    system: CommandRunner,
    gdal_runner: CommandRunner,
    dirpath: Path,
    file_id: str,
    url_root: str,
    version: str,
    specs: Specs3DBAGResource,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
    source_lods: set[str] | None = None,
) -> GPKGFileResults:
    """Validate a single GeoPackage archive. Never raises: the outcome is in ``status``."""
    results = GPKGFileResults()
    archive = dirpath / f"{file_id}.gpkg.gz"
    if not archive.is_file():
        results.status = _lod_failure_status(REQUIRED_LODS, source_lods)
        logger.error(
            "GeoPackage archive %s is missing (%s). Every tile must have the per-LoD "
            "layers for LoDs %s.",
            archive,
            results.status,
            sorted(REQUIRED_LODS),
        )
        return results
    results.download = create_download_link(
        url_root, "gpkg", file_id, version, tiles_dir_name=tiles_dir_name
    )
    try:
        with archive.open("rb") as stream:
            results.sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
    except OSError as exc:
        results.status = FormatStatus.CORRUPT
        logger.error("Could not read GeoPackage archive %s. %s", archive, exc)
        return results
    # A private directory avoids clobbering an uncompressed export on retries.
    with TemporaryDirectory(prefix=f".validate-{file_id}-", dir=dirpath) as temporary:
        path = Path(temporary) / f"{file_id}.gpkg"
        try:
            with gzip.open(archive, "rb") as source, path.open("wb") as target:
                shutil.copyfileobj(source, target)
        except (OSError, EOFError, zlib.error) as exc:
            results.zip_ok = False
            results.file_ok = False
            results.status = FormatStatus.CORRUPT
            logger.error("Could not extract GeoPackage archive %s. %s", archive, exc)
            return results
        results.zip_ok = True
        try:
            inspection = inspect_geopackage(path, specs, gdal_runner)
        except Exception as exc:  # noqa: BLE001
            results.file_ok = False
            results.status = FormatStatus.INVALID
            logger.error("Could not inspect GeoPackage archive %s. %s", archive, exc)
            return results
        schema_outcomes = list(gpkg_validate_attributes(specs, inspection.info))
        for outcome in schema_outcomes:
            results.attributes_with_errors.add_error(outcome)
        results.schema_valid = not schema_outcomes
        results.value_errors = inspection.value_errors
        if inspection.value_errors:
            results.values_valid = False
        else:
            results.values_valid = True if inspection.values_complete else None
        results.geometry_valid = inspection.geometry_valid
        for key, count in inspection.counts.items():
            setattr(results, key, count)
        for failure in inspection.failures:
            logger.error(
                "GeoPackage archive %s failed validation. %s", archive, failure
            )
        results.file_ok = (
            not inspection.failures
            and results.schema_valid is True
            and results.values_valid is True
            and results.geometry_valid is True
        )
        # Per-LoD layer coverage against the declared criteria.
        lod_layers = {
            container.selector.lod: container.name
            for container in specs.geopackage.containers
            if container.selector is not None
            and container.selector.lod in REQUIRED_LODS
        }
        observed = {layer["name"] for layer in inspection.info.get("layers", [])}
        missing_lods = {lod for lod, name in lod_layers.items() if name not in observed}
        if missing_lods:
            results.file_ok = False
            results.status = _lod_failure_status(missing_lods, source_lods)
            logger.error(
                "GeoPackage archive %s has no layers for LoDs %s (%s).",
                archive,
                sorted(missing_lods),
                results.status,
            )
        elif results.file_ok:
            results.status = FormatStatus.OK
        else:
            results.status = FormatStatus.INVALID
    return results


@dataclass
class _IFCFileContents:
    """Property sets and building object names read from one IFC file.

    Attributes:
        property_sets (dict[str, dict[str, str]]): Property set name mapped to
            property name and value type.
        buildings (set[str]): Names of the IfcBuilding entities that are not a
            building part.
        buildingparts (set[str]): Names of the IfcBuilding entities with a
            PARTIAL composition, i.e. the building parts.
    """

    property_sets: dict[str, dict[str, str]] = field(default_factory=dict)
    buildings: set[str] = field(default_factory=set)
    buildingparts: set[str] = field(default_factory=set)


def _read_ifc_contents(path: Path) -> _IFCFileContents:
    """Aggregate the property sets, buildings and building parts of an IFC file."""
    import ifcopenshell

    model = ifcopenshell.open(path)
    contents = _IFCFileContents()
    for building in model.by_type("IfcBuilding"):
        if building.Name is not None:
            # Building parts are exported as IfcBuilding with CompositionType
            # PARTIAL, regular buildings as IfcBuilding without it.
            names = (
                contents.buildingparts
                if building.CompositionType == "PARTIAL"
                else contents.buildings
            )
            names.add(building.Name)
        for rel in building.IsDefinedBy:
            if not rel.is_a("IfcRelDefinesByProperties"):
                continue
            definition = rel.RelatingPropertyDefinition
            if not definition.is_a("IfcPropertySet"):
                continue
            properties = contents.property_sets.setdefault(definition.Name, {})
            for prop in definition.HasProperties:
                if not prop.is_a("IfcPropertySingleValue"):
                    continue
                value = prop.NominalValue
                if value is not None and prop.Name not in properties:
                    properties[prop.Name] = value.is_a().upper()
    return contents


def ifc(
    system: CommandRunner,
    dirpath: Path,
    file_id: str,
    url_root: str,
    version: str,
    specs: Specs3DBAGResource,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
    source_lods: set[str] | None = None,
) -> IFCFileResults:
    """Validate a single IFC archive. Never raises: the outcome is in ``status``.

    Args:
        system: CommandRunner for system tools
        dirpath: Directory with the IFC archive
        file_id: File name without extension
        url_root: 3DBAG download page url root
        version: 3DBAG version
        specs: 3DBAG specifications resource

    Returns: The aggregated validation results. See ``IFCFileResults`` for details.
    """
    results = IFCFileResults()
    inputzipfile = dirpath / f"{file_id}-ifc.zip"
    ifc_lods = _ifc_lods()
    if not inputzipfile.is_file():
        results.status = _lod_failure_status(set(ifc_lods), source_lods)
        logger.error(
            "IFC archive %s is missing (%s). Every tile must have the LoD files %s.",
            inputzipfile,
            results.status,
            list(ifc_lods),
        )
        return results

    # test zip
    test_failed = False
    try:
        cmd = shlex.join(["unzip", "-t", str(inputzipfile)])
        result = system.run(cmd, cwd=str(dirpath))
        entries_ok = result.stdout.count("OK")
        results.zip_ok = result.success and entries_ok == len(ifc_lods)
        if not result.success:
            test_failed = True
        if not results.zip_ok:
            logger.error(
                "IFC archive %s has %d of %d expected entries passing unzip -t (%s). "
                "Check the IFC export for LoDs %s.",
                inputzipfile,
                entries_ok,
                len(ifc_lods),
                _command_diagnostic(result),
                list(ifc_lods),
            )
    except Exception as exc:  # noqa: BLE001
        logger.error("Could not run unzip -t for IFC archive %s. %s", inputzipfile, exc)
        results.zip_ok = False
        test_failed = True

    # download link and sha256
    try:
        cmd = shlex.join(["sha256sum", str(inputzipfile)])
        result = system.run(cmd, cwd=str(dirpath))
        _require_success(result, "sha256sum", inputzipfile)
        results.sha256 = result.stdout.split(" ")[0]
        results.download = create_download_link(
            url_root=url_root,
            format="ifc",
            file_id=file_id,
            version=version,
            tiles_dir_name=tiles_dir_name,
        )
    except Exception as exc:  # noqa: BLE001
        results.status = FormatStatus.CORRUPT
        logger.error(
            "Could not record the SHA-256 or download link for IFC archive %s. %s",
            inputzipfile,
            exc,
        )
        return results

    # number of IFC files and property set validation
    names: list[str] = []
    corrupt = False
    try:
        with (
            zipfile.ZipFile(inputzipfile) as zf,
            TemporaryDirectory(prefix=f".validate-ifc-{file_id}-", dir=dirpath) as temp,
        ):
            names = zf.namelist()
            results.nr_ifc_files = len(names)
            if (bad_member := zf.testzip()) is not None:
                corrupt = True
                logger.error(
                    "Corrupt IFC archive %s at member %s.", inputzipfile, bad_member
                )
            else:
                zf.extractall(temp)
                property_sets: dict[str, dict[str, str]] = {}
                buildings: set[str] = set()
                buildingparts: set[str] = set()
                for member in names:
                    if not member.lower().endswith(".ifc"):
                        continue
                    contents = _read_ifc_contents(Path(temp) / member)
                    buildings |= contents.buildings
                    buildingparts |= contents.buildingparts
                    for name, properties in contents.property_sets.items():
                        aggregated = property_sets.setdefault(name, {})
                        for prop_name, value_type in properties.items():
                            aggregated.setdefault(prop_name, value_type)
                results.nr_building = len(buildings)
                results.nr_buildingpart = len(buildingparts)
                for outcome in ifc_validate_attributes(specs, property_sets):
                    results.attributes_with_errors.add_error(outcome)
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Could not list or validate the files in IFC archive %s. %s",
            inputzipfile,
            exc,
        )
        results.status = FormatStatus.INVALID
        return results

    present_lods = {
        lod for lod in ifc_lods if any(name.endswith(f"-{lod}.ifc") for name in names)
    }
    missing_lods = set(ifc_lods).difference(present_lods)
    if corrupt or test_failed:
        results.zip_ok = False
        results.status = FormatStatus.CORRUPT
    elif missing_lods:
        results.zip_ok = False
        results.status = _lod_failure_status(missing_lods, source_lods)
        logger.error(
            "IFC archive %s is missing the LoD files for LoDs %s (%s).",
            inputzipfile,
            sorted(missing_lods),
            results.status,
        )
    elif not results.zip_ok:
        results.status = FormatStatus.CORRUPT
    elif (
        results.nr_ifc_files == len(ifc_lods)
        and results.attributes_with_errors.all_ok()
    ):
        results.status = FormatStatus.OK
    else:
        results.status = FormatStatus.INVALID
    return results


def create_download_link(
    url_root: str,
    format: str,
    file_id: str,
    version: str,
    *,
    tiles_dir_name: str = DEFAULT_TILES_DIR_NAME,
) -> str:
    tile_dir = tile_basename(Path(tiles_dir_name), file_id.replace("-", "/")).parent
    version_stripped = version.replace(".", "")
    if format == "cityjson":
        filename = f"{file_id}.city.json.gz"
    elif format == "gpkg":
        filename = f"{file_id}.gpkg.gz"
    elif format == "obj":
        filename = f"{file_id}-obj.zip"
    elif format == "ifc":
        filename = f"{file_id}-ifc.zip"
    else:
        raise ValueError(
            f"Cannot build a download link for tile {file_id} in release {version} "
            f"with format {format!r}. Use cityjson, obj, gpkg, or ifc."
        )
    relative_path = quote((tile_dir / filename).as_posix(), safe="/")
    return f"{url_root}/{version_stripped}/{relative_path}"


def _check_formats(inputs) -> TileResults:
    """Worker function - no Dagster context available. Never raises: each format
    worker reports its own explicit status instead of aborting the whole run."""
    (
        validation_runner,
        gdal_runner,
        path_tiles_dir,
        tile_id,
        url_root,
        version,
        tiles_dir_name,
    ) = inputs

    # System tools runner (no configured exes needed)
    system = CommandRunner()

    specs = Specs3DBAGResource()
    basename = tile_basename(path_tiles_dir, tile_id)
    dirpath = basename.parent
    file_id = basename.name
    cj_results = cityjson(
        system=system,
        validation_runner=validation_runner,
        dirpath=dirpath,
        file_id=file_id,
        url_root=url_root,
        version=version,
        specs=specs,
        tiles_dir_name=tiles_dir_name,
    )
    # The tile's own CityJSON carries the source LoDs used to classify absent LoDs
    # in the other formats (source unavailable vs lost in the export).
    source_lods = set(cj_results.lod) if cj_results.lod is not None else None
    obj_results = obj(
        system,
        validation_runner,
        dirpath,
        file_id,
        url_root=url_root,
        version=version,
        tiles_dir_name=tiles_dir_name,
        source_lods=source_lods,
    )
    gpkg_results = gpkg(
        system,
        gdal_runner,
        dirpath,
        file_id,
        url_root=url_root,
        version=version,
        specs=specs,
        tiles_dir_name=tiles_dir_name,
        source_lods=source_lods,
    )
    ifc_results = ifc(
        system,
        dirpath,
        file_id,
        url_root=url_root,
        version=version,
        specs=specs,
        tiles_dir_name=tiles_dir_name,
        source_lods=source_lods,
    )
    return TileResults(tile_id, cj_results, obj_results, gpkg_results, ifc_results)


class ValidationConfig(Config):
    concurrency: int = Field(
        default_factory=lambda: int(getenv("BAG3D_CONCURRENCY_TOOL_VALIDATION", "4")),
        description="ProcessPoolExecutor max_workers for validation",
    )


@asset(
    ins={
        "export_index": AssetIn(key_prefix="export"),
        "merged_quadtree": AssetIn(key_prefix="export"),
        "release_identity": AssetIn(key_prefix="export"),
        "reconstruction_output_3dtiles_lod12": AssetIn(key_prefix="export"),
        "reconstruction_output_3dtiles_lod13": AssetIn(key_prefix="export"),
        "reconstruction_output_3dtiles_lod22": AssetIn(key_prefix="export"),
    },
    deps=[AssetKey(("export", "compressed_tiles"))],
    pool="validation",
)
def compressed_tiles_validation(
    context: AssetExecutionContext,
    config: ValidationConfig,
    export_index: Path,
    merged_quadtree: Path,
    release_identity: Path,
    reconstruction_output_3dtiles_lod12: Path,
    reconstruction_output_3dtiles_lod13: Path,
    reconstruction_output_3dtiles_lod22: Path,
    file_store: FileStoreResource,
    gdal: GDALResource,
    validation: ValidationResource,
    tiles_dir: TilesDirResource,
) -> Output[Path]:
    """Validates the compressed distribution tiles, for each format.
    Save the validation results to a CSV, written atomically so a failed run leaves
    the previous report untouched.
    Validation is done concurrently per tile; one bad tile never aborts the run —
    every indexed tile gets a row with an explicit per-format status.
    A machine-readable coverage summary is written to validation_coverage.json.

    Validation:

    - check if the archive is valid
    - compute the SHA-256 of the archive
    - add the download links per format
    - number of buildings and building parts per format
    - run val3dity on the CityJSON and OBJ formats and record the number of invalids
        and the error codes per LoD
    - compare the CityJSON validity attribute error codes to those computed from the
        file directly
    - CityJSON schema validation
    - CityJSON LoD-s present in the file
    - Cesium validation and 3DBAG metadata checks for all three 3D Tiles exports

    The computed attributes are described at the members of the TileResults class.
    """
    identity = read_release_identity(release_identity)
    tilesets = {
        "lod12": reconstruction_output_3dtiles_lod12,
        "lod13": reconstruction_output_3dtiles_lod13,
        "lod22": reconstruction_output_3dtiles_lod22,
    }
    paths = dict(zip(TILESETS, tilesets.values(), strict=True))
    with export_inputs(
        context, ARCHIVES, **{INDEX: export_index, QUADTREE: merged_quadtree, **paths}
    ) as refs:
        path_export_dir = identity.export_dir(file_store)
        path_tiles_dir = path_export_dir / tiles_dir.name
        url_root = "https://data.3dbag.nl"
        version_str = identity.edition
        validation_runner = validation.runner
        gdal_runner = gdal.runner
        # Keep each attempt's reports available, including failed validations.
        cesium_report_dir = Path(
            mkdtemp(prefix="validate_3dtiles_", dir=path_export_dir)
        )
        cesium_reports = {}
        failures = []
        for lod, directory in tilesets.items():
            tileset = directory / "tileset.json"
            report_path = cesium_report_dir / f"{lod}.json"
            try:
                result = validation_runner.run_executable(
                    CESIUM_VALIDATOR,
                    ["--tilesetFile", str(tileset), "--reportFile", str(report_path)],
                )
                _require_success(result, CESIUM_VALIDATOR, tileset)
                report = json.loads(report_path.read_text(encoding="utf-8"))
                errors, warnings = report["numErrors"], report["numWarnings"]
            except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                failures.append(f"{lod} ({report_path}): {exc}")
                continue
            if type(errors) is not int or errors != 0:
                failures.append(f"{lod}: numErrors={errors!r} in {report_path}")
            cesium_reports[lod] = {
                "errors": errors,
                "warnings": warnings,
                "path": str(report_path),
            }
        if failures:
            raise RuntimeError(
                "Cesium 3D Tiles validation failed:\n" + "\n".join(failures)
            )

        expected_tile_ids = [
            tile_id for tile_id, _ in read_nonempty_quadtree_leaves(merged_quadtree)
        ]
        tile_ids = read_indexed_tile_ids(export_index)
        inputs = (
            (
                validation_runner,
                gdal_runner,
                path_tiles_dir,
                tile_id,
                url_root,
                version_str,
                tiles_dir.name,
            )
            for tile_id in tile_ids
        )
        logger.info(
            "Validating release %s using %d tiles under %s indexed in %s and 3D Tiles under %s",
            version_str,
            len(tile_ids),
            path_tiles_dir,
            export_index,
            path_export_dir,
        )
        if not tile_ids:
            logger.warning(
                "No compressed tiles to validate. Check the tile_id rows in %s.",
                export_index,
            )

        specs = Specs3DBAGResource()
        tileset_report = path_export_dir / "validate_3dtiles.csv"
        tileset_findings = {}
        feature_rows = {}

        def write_tileset_report(stream) -> None:
            writer = csv.writer(stream)
            writer.writerow(["lod", "attribute", "outcome"])
            for lod, directory in tilesets.items():
                try:
                    outcomes, feature_rows[lod] = inspect_tileset(directory, lod, specs)
                except Exception as exc:
                    raise RuntimeError(
                        f"Could not inspect 3D Tiles metadata for {lod} under {directory}. {exc}"
                    ) from exc
                tileset_findings[lod] = len(outcomes)
                if outcomes:
                    logger.warning(
                        "%d 3D Tiles metadata findings for %s under %s. "
                        "See %s for the content files, attribute names, and outcomes.",
                        len(outcomes),
                        lod,
                        directory,
                        tileset_report,
                    )
                    writer.writerows(
                        (lod, result.attribute_name, result.outcome.name)
                        for result in sorted(
                            outcomes,
                            key=lambda result: (
                                result.attribute_name,
                                result.outcome.value,
                            ),
                        )
                    )
                else:
                    writer.writerow([lod, "", "OK"])

        write_atomic(tileset_report, write_tileset_report)

        output_path = path_export_dir.joinpath("validate_compressed_files.csv")
        coverage_path = path_export_dir.joinpath("validation_coverage.json")
        format_names = ("CityJSON", "OBJ", "GeoPackage", "IFC")
        failed_formats: dict[str, int] = dict.fromkeys(format_names, 0)
        missing_artifacts: dict[str, list[str]] = {name: [] for name in format_names}
        first_failed = {}
        validated_tiles = 0
        tiles_failing = []

        def write_validation_report(stream) -> None:
            nonlocal validated_tiles
            csvwriter = csv.DictWriter(
                stream,
                quoting=csv.QUOTE_NONNUMERIC,
                fieldnames=TileResults().fieldnames(),
            )
            csvwriter.writeheader()
            # Recycle native allocations between batches. Keeping each batch
            # within the initial pool capacity avoids a Python 3.12 stall.
            for batch in batched(inputs, config.concurrency * TILES_PER_WORKER):
                with ProcessPoolExecutor(
                    max_workers=config.concurrency, max_tasks_per_child=TILES_PER_WORKER
                ) as executor:
                    for result in executor.map(_check_formats, batch):
                        csvwriter.writerow(result.asdict())
                        validated_tiles += 1
                        if result.tile_id is None:
                            continue
                        format_results = (
                            ("CityJSON", result.cityjson),
                            ("OBJ", result.obj),
                            ("GeoPackage", result.gpkg),
                            ("IFC", result.ifc),
                        )
                        if any(
                            fmt.status != FormatStatus.OK for _, fmt in format_results
                        ):
                            tiles_failing.append(result.tile_id)
                        for data_format, fmt in format_results:
                            if fmt.status != FormatStatus.OK:
                                failed_formats[data_format] += 1
                                first_failed.setdefault(data_format, result.tile_id)
                            if fmt.status in (
                                FormatStatus.MISSING,
                                FormatStatus.MISSING_SOURCE_LOD,
                            ):
                                missing_artifacts[data_format].append(result.tile_id)

        write_atomic(output_path, write_validation_report)
        for data_format, tile_id in first_failed.items():
            logger.warning(
                "%d of %d tiles did not pass the %s checks (example tile %s). "
                "See %s for the tile IDs and per-format statuses.",
                failed_formats[data_format],
                len(tile_ids),
                data_format,
                tile_id,
                output_path,
            )
        coverage = {
            "expected tiles": len(expected_tile_ids),
            "indexed tiles": len(tile_ids),
            "validated tiles": validated_tiles,
            "tiles missing from the index": sorted(
                set(expected_tile_ids).difference(tile_ids)
            ),
            "missing artifacts by format": {
                name: sorted(tile_ids_) for name, tile_ids_ in missing_artifacts.items()
            },
            "validation failures by format": failed_formats,
            "tiles failing validation": sorted(tiles_failing),
        }
        write_json_atomic(coverage_path, coverage)
    return Output(
        output_path,
        metadata={
            "artifact path": MetadataValue.path(output_path),
            **artifact_metadata(
                output_path,
                [
                    output_path,
                    tileset_report,
                    coverage_path,
                    *(Path(report["path"]) for report in cesium_reports.values()),
                ],
            ),
            **references_metadata(refs),
            TOOLS: MetadataValue.json(
                {
                    "gdal": tool_version(gdal.runner, "ogrinfo"),
                    "val3dity": tool_version(validation.runner, "val3dity"),
                    CESIUM_VALIDATOR: tool_version(validation_runner, CESIUM_VALIDATOR),
                }
            ),
            "release key": identity.release_key,
            "3D Tiles report": MetadataValue.path(tileset_report),
            "coverage summary": MetadataValue.path(coverage_path),
            "export index": MetadataValue.path(export_index),
            "release": version_str,
            "tiles checked": len(tile_ids),
            "tiles failing checks by format": MetadataValue.json(failed_formats),
            "validation coverage": MetadataValue.json(coverage),
            "3D Tiles findings by LoD": MetadataValue.json(tileset_findings),
            "3D Tiles feature rows by LoD": MetadataValue.json(feature_rows),
            "Cesium 3D Tiles reports by LoD": MetadataValue.json(cesium_reports),
        },
    )
