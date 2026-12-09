import tempfile
import zipfile
from copy import deepcopy
from datetime import UTC, datetime
from logging import Logger
from typing import LiteralString
from uuid import uuid4

from bag3d.common.resources.database import DatabaseResource
from bag3d.common.resources.executables import GDALResource
from bag3d.common.resources.files import FileStoreResource
from bag3d.common.types import Path, PostgresTableIdentifier
from bag3d.common.utils.database import (
    create_schema,
    drop_table,
    postgrestable_metadata,
)
from bag3d.common.utils.files import unzip
from bag3d.common.utils.geodata import bbox_from_wkt
from bag3d.common.utils.requests import download_file
from bag3d.common.utils.lineage import (
    TOOLS,
    extract_input,
    files_metadata,
    table_output,
    tool_version,
)
from dagster import (
    AssetExecutionContext,
    AutomationCondition,
    Config,
    DataVersion,
    Output,
    asset,
    get_dagster_logger,
)
from lxml import objectify  # type: ignore[attr-defined]
from dagster import MetadataValue
from psycopg.sql import SQL, Identifier
from pydantic import Field

logger = get_dagster_logger("bag.download")


def _extract_bag_snapshot(archive: Path, root: Path) -> tuple[Path, dict, str]:
    """Publish a complete, isolated snapshot without changing earlier extracts."""
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".extract-", dir=root) as staging:
        extract = Path(staging) / "extract"
        unzip(archive, extract, remove=False)
        metadata, shortdate = bagextract_metadata(logger, extract)
        snapshot = root / f"{shortdate}-{uuid4().hex}"
        extract.rename(snapshot)
    return snapshot, metadata, shortdate


_EMPTY_BAG_COLUMNS: dict[str, tuple[tuple[LiteralString, LiteralString], ...]] = {
    "pand": (
        ("ogc_fid", "BIGINT"),
        ("oorspronkelijkbouwjaar", "INTEGER"),
        ("identificatie", "TEXT"),
        ("status", "TEXT"),
        ("geconstateerd", "TEXT"),
        ("documentdatum", "DATE"),
        ("documentnummer", "TEXT"),
        ("voorkomenidentificatie", "TEXT"),
        ("begingeldigheid", "TIMESTAMPTZ"),
        ("eindgeldigheid", "TIMESTAMPTZ"),
        ("tijdstipregistratie", "TIMESTAMPTZ"),
        ("eindregistratie", "TIMESTAMPTZ"),
        ("tijdstipinactief", "TIMESTAMPTZ"),
        ("tijdstipregistratielv", "TIMESTAMPTZ"),
        ("tijdstipeindregistratielv", "TIMESTAMPTZ"),
        ("tijdstipinactieflv", "TIMESTAMPTZ"),
        ("tijdstipnietbaglv", "TIMESTAMPTZ"),
        ("wkb_geometry", "geometry(Polygon, 28992)"),
    ),
    "verblijfsobject": (
        ("ogc_fid", "BIGINT"),
        ("gebruiksdoel", "TEXT[]"),
        ("oppervlakte", "INTEGER"),
        ("hoofdadresnummeraanduidingref", "TEXT[]"),
        ("nevenadresnummeraanduidingref", "TEXT[]"),
        ("pandref", "TEXT[]"),
        ("identificatie", "TEXT"),
        ("status", "TEXT"),
        ("geconstateerd", "TEXT"),
        ("documentdatum", "DATE"),
        ("documentnummer", "TEXT"),
        ("voorkomenidentificatie", "TEXT"),
        ("begingeldigheid", "TIMESTAMPTZ"),
        ("eindgeldigheid", "TIMESTAMPTZ"),
        ("tijdstipregistratie", "TIMESTAMPTZ"),
        ("eindregistratie", "TIMESTAMPTZ"),
        ("tijdstipinactief", "TIMESTAMPTZ"),
        ("tijdstipregistratielv", "TIMESTAMPTZ"),
        ("tijdstipeindregistratielv", "TIMESTAMPTZ"),
        ("tijdstipinactieflv", "TIMESTAMPTZ"),
        ("tijdstipnietbaglv", "TIMESTAMPTZ"),
        ("wkb_geometry", "geometry(Polygon, 28992)"),
    ),
}


def _create_empty_bag_layer(computation_db, table, layer):
    definition = SQL(", ").join(
        Identifier(name) + SQL(f" {sql_type}")
        for name, sql_type in _EMPTY_BAG_COLUMNS[layer]
    )
    computation_db.connection.send_query(
        SQL("CREATE TABLE {} ({})").format(table.id, definition)
    )


class BagDownloadConfig(Config):
    """Configuration for BAG download/stage assets."""

    geofilter: str | None = Field(
        default=None,
        description="WKT of the polygonal extent. Will be converted to a BBOX.",
    )
    with_parallel: bool = Field(
        default=True,
        description="Use GNU Parallel with ogr2ogr for loading the XML files from the LVBAG Extract.",
    )


# TODO: The LVBAG schemas are at
#  https://developer.kadaster.nl/schemas/lvbag-extract-v20200601.zip. We can extract
#  all the object and field descriptions from these schemas and integrate it into the
#  3D BAG (eg viewer).


@asset(automation_condition=AutomationCondition.on_cron("0 0 9 * *"))
def extract_bag(file_store: FileStoreResource) -> Output[tuple[Path, dict, str]]:
    """Download the latest LVBAG extract from PDOK.

    Extract URL: https://service.pdok.nl/kadaster/adressen/atom/v1_0/downloads/lvbag-extract-nl.zip

    The lvbag-extract-nl.zip is a nested zip, and it is uncompressed one level into
    a unique snapshot directory under `lvbag-extract`, yielding the following tree:

    ```
    .
    ├── 9999InOnderzoek08102022.zip
    ├── 9999Inactief08102022.zip
    ├── 9999LIG08102022.zip
    ├── 9999NUM08102022.zip
    ├── 9999NietBag08102022.zip
    ├── 9999OPR08102022.zip
    ├── 9999PND08102022.zip
    ├── 9999STA08102022.zip
    ├── 9999VBO08102022.zip
    ├── 9999WPL08102022.zip
    ├── GEM-WPL-RELATIE-08102022.zip
    └── Leveringsdocument-BAG-Extract.xml
    ```
    """
    extract_url = "https://service.pdok.nl/kadaster/adressen/atom/v1_0/downloads/lvbag-extract-nl.zip"
    with tempfile.TemporaryDirectory(
        prefix="bag-download-", dir=file_store.path
    ) as temp:
        extract_zip = Path(temp) / "lvbag-extract-nl.zip"
        download_file(extract_url, extract_zip, chunk_size=1024 * 1024)
        extract_dir, metadata, shortdate = _extract_bag_snapshot(
            extract_zip, file_store.path / "lvbag-extract"
        )

    extract_dir_size = 0
    for child in extract_dir.iterdir():
        extract_dir_size += child.stat().st_size / 1e6

    meta_ext = deepcopy(metadata)
    meta_ext.update(
        files_metadata(path for path in extract_dir.rglob("*") if path.is_file())
    )
    meta_ext["Extract Size [Mb]"] = round(extract_dir_size, 2)
    return Output(
        (extract_dir, metadata, shortdate),
        metadata=meta_ext,
        data_version=DataVersion(metadata["Timeliness"]),
    )


@asset(automation_condition=AutomationCondition.eager())
def stage_bag_woonplaats(
    config: BagDownloadConfig,
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_bag,
) -> Output[PostgresTableIdentifier]:
    """Load the Woonplaats layer from the BAG extract."""
    extract_dir, metadata, shortdate = extract_bag
    new_schema = "lvbag"
    layer = "woonplaats"
    metadata, new_table = stage_bag_layer(
        computation_db=computation_db,
        gdal=gdal,
        layer=layer,
        new_schema=new_schema,
        metadata=metadata,
        shortdate=shortdate,
        extract_dir=extract_dir,
        with_parallel=config.with_parallel,
        geofilter=config.geofilter,
    )
    return Output(new_table, metadata=metadata)


@asset(automation_condition=AutomationCondition.eager())
def stage_bag_verblijfsobject(
    context: AssetExecutionContext,
    config: BagDownloadConfig,
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_bag,
) -> Output[PostgresTableIdentifier]:
    """Load the Verblijfsobject layer from the BAG extract."""
    extract_dir, metadata, shortdate = extract_bag
    new_schema = "lvbag"
    layer = "verblijfsobject"
    with extract_input(context, "extract_bag", extract_dir) as refs:
        metadata, new_table = stage_bag_layer(
            computation_db=computation_db,
            gdal=gdal,
            layer=layer,
            new_schema=new_schema,
            metadata=metadata,
            shortdate=shortdate,
            extract_dir=extract_dir,
            with_parallel=config.with_parallel,
            geofilter=config.geofilter,
        )
    metadata.update(table_output(context, computation_db, new_table, refs))
    metadata[TOOLS] = MetadataValue.json({"gdal": tool_version(gdal.runner, "ogr2ogr")})
    return Output(new_table, metadata=metadata)


@asset(automation_condition=AutomationCondition.eager())
def stage_bag_pand(
    context: AssetExecutionContext,
    config: BagDownloadConfig,
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_bag,
) -> Output[PostgresTableIdentifier]:
    """Load the Pand layer from the BAG extract."""
    extract_dir, metadata, shortdate = extract_bag
    new_schema = "lvbag"
    layer = "pand"
    with extract_input(context, "extract_bag", extract_dir) as refs:
        metadata, new_table = stage_bag_layer(
            computation_db=computation_db,
            gdal=gdal,
            layer=layer,
            new_schema=new_schema,
            metadata=metadata,
            shortdate=shortdate,
            extract_dir=extract_dir,
            with_parallel=config.with_parallel,
            geofilter=config.geofilter,
        )
    metadata.update(table_output(context, computation_db, new_table, refs))
    metadata[TOOLS] = MetadataValue.json({"gdal": tool_version(gdal.runner, "ogr2ogr")})
    return Output(new_table, metadata=metadata)


@asset(automation_condition=AutomationCondition.eager())
def stage_bag_openbareruimte(
    config: BagDownloadConfig,
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_bag,
) -> Output[PostgresTableIdentifier]:
    """Load the Openbareruimte layer from the BAG extract."""
    extract_dir, metadata, shortdate = extract_bag
    new_schema = "lvbag"
    layer = "openbareruimte"
    metadata, new_table = stage_bag_layer(
        computation_db=computation_db,
        gdal=gdal,
        layer=layer,
        new_schema=new_schema,
        metadata=metadata,
        shortdate=shortdate,
        extract_dir=extract_dir,
        with_parallel=config.with_parallel,
        geofilter=config.geofilter,
    )
    return Output(new_table, metadata=metadata)


@asset(automation_condition=AutomationCondition.eager())
def stage_bag_nummeraanduiding(
    config: BagDownloadConfig,
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_bag,
) -> Output[PostgresTableIdentifier]:
    """Load the Nummeraanduiding layer from the BAG extract."""
    extract_dir, metadata, shortdate = extract_bag
    new_schema = "lvbag"
    layer = "nummeraanduiding"
    metadata, new_table = stage_bag_layer(
        computation_db=computation_db,
        gdal=gdal,
        layer=layer,
        new_schema=new_schema,
        metadata=metadata,
        shortdate=shortdate,
        extract_dir=extract_dir,
        with_parallel=config.with_parallel,
        geofilter=config.geofilter,
    )
    return Output(new_table, metadata=metadata)


def stage_bag_layer(
    computation_db: DatabaseResource,
    gdal: GDALResource,
    layer: str,
    new_schema: str,
    metadata: dict,
    shortdate: str,
    extract_dir: Path,
    with_parallel: bool = False,
    geofilter: str | None = None,
):
    create_schema(computation_db, new_schema, logger=logger)
    new_table = PostgresTableIdentifier(new_schema, f"{layer}_stage")
    drop_table(computation_db, new_table, logger=logger)
    _ = load_bag_layer(
        computation_db=computation_db,
        gdal=gdal,
        extract_dir=extract_dir,
        layer=layer,
        shortdate=shortdate,
        new_table=new_table,
        with_parallel=with_parallel,
        geofilter=geofilter,
    )
    _m = postgrestable_metadata(computation_db, new_table)
    metadata.update(_m)
    return metadata, new_table


def load_bag_layer(
    computation_db: DatabaseResource,
    gdal: GDALResource,
    extract_dir: Path,
    layer: str,
    shortdate: str,
    new_table: PostgresTableIdentifier,
    with_parallel: bool = False,
    geofilter: str | None = None,
) -> bool:
    """Load a single LVBAG Extract 2.0 layer into a PostgreSQL table with ogr2ogr.
    This function expects that the LVBAG Extract is uncompressed one level deep, as it
    is done by `extract_bag()`.
    Parallel loading expands the layer in a temporary sibling directory and cleans
    it up after loading, including on failure. The source snapshot is preserved.

    Requires:
    - gnu parallel (if `with_parallel` is True)

    Args:
        computation_db: Database resource for PostgreSQL connection.
        gdal: GDAL resource for ogr2ogr execution.
        extract_dir: Path to the directory with the extract.
        layer: Name of the layer to load (e.g. `Pand`).
        shortdate: Date of the LVBAG Extract, as it is stored in the `StandTechnischeDatum` of the Extract metadata, for example `08102022`.
        new_table: Name of the target database table.
        with_parallel: Use GNU Parallel with ogr2ogr for loading.
        geofilter: WKT of the polygonal extent. Will be converted to a BBOX.

    Returns:
        True on success, False otherwise.
    """
    layername_map = {
        "inactief": "inactief",
        "inonderzoek": "inonderzoek",
        "ligplaats": "lig",
        "nietbag": "nietbag",
        "nummeraanduiding": "num",
        "openbareruimte": "opr",
        "pand": "pnd",
        "standplaats": "sta",
        "verblijfsobject": "vbo",
        "woonplaats": "wpl",
    }
    layer_id = layername_map[layer.lower()].upper()
    layer_zip = Path(f"{extract_dir}/9999{layer_id}{shortdate}.zip")
    if layer_zip.is_file() and zipfile.is_zipfile(layer_zip):
        with zipfile.ZipFile(layer_zip) as archive:
            if not archive.namelist():
                logger.info("BAG layer archive is empty; creating an empty table")
                _create_empty_bag_layer(computation_db, new_table, layer.lower())
                return True
    kwargs = {
        "layer_dir": layer_id,
        "shortdate": shortdate,
        "new_table": new_table,
        "dsn": computation_db.connection.dsn,
    }

    # Create the ogr2ogr command. The order of parameters is important!
    if with_parallel:
        with tempfile.TemporaryDirectory(
            prefix=f"bag-stage-{layer_id}-", dir=extract_dir.parent
        ) as staging:
            # Decompress the layer archive
            layer_dir = Path(staging)
            unzip(layer_zip, layer_dir, remove=False)
            # Create an empty layer for appending
            cmd = [
                "{exe}",
                "-limit 0",
                "-overwrite",
                "-nln {new_table}",
                "-lco UNLOGGED=ON",
                "-lco SPATIAL_INDEX=NONE",
            ]
            cmd.append("-f PostgreSQL PG:'{dsn}'")
            cmd.append("'{local_path}'")
            cmd = " ".join(cmd)
            result = gdal.runner.run(
                cmd,
                exe_name="ogr2ogr",
                kwargs=kwargs,
                local_path=layer_dir,
                logger=logger,
            )
            if not result.success:
                return False
            # Parallel insert
            cmd = [
                'parallel --jobs 50% "{exe}',
                "--config PG_USE_COPY=YES",
                "-append",
                "-nln {new_table}",
                "-lco UNLOGGED=ON",
                "-lco SPATIAL_INDEX=NONE",
            ]
            if geofilter:
                bbox = bbox_from_wkt(geofilter)
                if bbox is not None:
                    cmd.append("-spat {bbox}")
                    kwargs["bbox"] = " ".join(map(str, bbox))
            cmd.append("-f PostgreSQL PG:'{dsn}'")
            cmd.append('{{}}"')
            cmd.append("::: '{local_path}'/*.xml")
            cmd = " ".join(cmd)
            result = gdal.runner.run(
                cmd,
                exe_name="ogr2ogr",
                kwargs=kwargs,
                local_path=layer_dir,
                logger=logger,
            )
            return result.success
    else:
        if geofilter is not None:
            logger.error(
                "Must use parallel if geofilter is set for loading a BAG layer."
            )
        cmd = [
            "{exe}",
            "--config PG_USE_COPY=YES",
            "-overwrite",
            "-nln {new_table}",
            "-lco UNLOGGED=ON",
            "-lco SPATIAL_INDEX=NONE",
        ]
        cmd.append('-f PostgreSQL PG:"{dsn}"')
        cmd.append("/vsizip/{local_path}/9999{layer_dir}{shortdate}.zip")
        cmd = " ".join(cmd)

    # Execute
    result = gdal.runner.run(
        cmd,
        exe_name="ogr2ogr",
        kwargs=kwargs,
        local_path=extract_dir,
        logger=logger,
    )
    return result.success


def bagextract_metadata(logger: Logger, extract_dir: Path) -> tuple[dict, str]:
    """Determine what type of LVBAG extract do we have, Gemeente or Nederland.

    LVBAG schema version: 20200601

    Args:
        logger:
        extract_dir: Path to the BAG Extract Leveringsdocument xml file directory.

    Returns:
        A dict with the reported date of the extract ('StandTechnischeDatum') and the
        extract area ('Gebied'). The latter is either 'GEM' for Gemeente or 'NLD' for
        Nederland.
    """
    # This is a standard doc containing main info on what the extract contains
    implemented_schema_version = "20200601"

    extract_metadata = "Leveringsdocument-BAG-Extract.xml"
    extract_metadata_out = Path(extract_dir / extract_metadata)

    metadata = {}

    with extract_metadata_out.open("r") as fo:
        lvdoc = objectify.parse(fo)

    nsmap = lvdoc.getroot().nsmap

    versie = str(lvdoc.getroot().SchemaInfo.versie)
    if versie != implemented_schema_version:  # pragma: no cover
        logger.error(
            f"The version of the schema of the extract is different than "
            f"what is implemented. Implemented: "
            f"{implemented_schema_version}. Extract: {versie}."
        )

    LVC_Extract = lvdoc.getroot().SelectieGegevens.find(
        f"{{{nsmap['selecties-extract']}}}LVC-Extract"
    )
    if LVC_Extract is None:  # pragma: no cover
        raise ValueError(
            "The LVBAG extract is not of the type 'LVC-Extract' "
            "(Levenscyclus en LevenscyclusVanaf)."
        )
    Gebied_Registratif = lvdoc.getroot().SelectieGegevens.find(
        f"{{{nsmap['selecties-extract']}}}Gebied-Registratief"
    )

    metadata["StandTechnischeDatum"] = datetime.strptime(
        str(LVC_Extract.StandTechnischeDatum), "%Y-%m-%d"
    ).replace(tzinfo=UTC)

    for g in Gebied_Registratif.getchildren():
        if g.tag == f"{{{nsmap['selecties-extract']}}}Gebied-GEM":  # pragma: no cover
            metadata["Gebied"] = "GEM"
            gem_id = str(g.GemeenteCollectie.Gemeente.GemeenteIdentificatie)
            # Need to 0-pad the ID, because lxml converts them to int-s...
            metadata["GemeenteIdentificatie"] = (
                f"0{gem_id}" if len(gem_id) == 3 else gem_id
            )
        elif g.tag == f"{{{nsmap['selecties-extract']}}}Gebied-NLD":
            metadata["Gebied"] = "NLD"
        else:  # pragma: no cover
            logger.error(f"Unrecognized tag: {g.tag}")

    shortdate = metadata["StandTechnischeDatum"].strftime("%d%m%Y")
    metadata["Timeliness"] = metadata["StandTechnischeDatum"].date().isoformat()
    del metadata["StandTechnischeDatum"]

    return metadata, shortdate
