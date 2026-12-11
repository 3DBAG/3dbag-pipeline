"""Extract a read-only staging snapshot and save its comparison inputs."""

import argparse
import csv
import gzip
import hashlib
import json
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from datetime import UTC, date, datetime
from pathlib import Path, PurePosixPath
from urllib.parse import urlencode
from urllib.request import urlopen

HERE = Path(__file__).parent
AMSTERDAM = "https://api.data.amsterdam.nl/v1"
EP_FIELDS = (
    "bagVerblijfsobjectId",
    "bagPandIds",
    "gebouwklasse",
    "gebouwtype",
    "gebouwsubtype",
    "registratiedatum",
    "metingGeldigTot",
    "berekeningstype",
)
BAG_PLUS_FIELDS = (
    "identificatie",
    "aantalBouwlagen",
    "hoogsteBouwlaag",
    "laagsteBouwlaag",
    "liggingOmschrijving",
    "typeWoonobject",
    "oorspronkelijkBouwjaar",
    "documentdatum",
    "statusOmschrijving",
)
ESRI = "https://www.arcgis.com/home/item.html?id=6b6cc363a3414e659a10764e2249dff1"
MARKER = b"__BAG3D_QUALITY_EXTRACT__ "
REFERENCE_FILES = (
    "ep-amsterdam.csv.gz",
    "amsterdam-bag-plus.csv.gz",
    "esri-sample.csv",
)


def ssh(host: str, command: str) -> list[str]:
    return [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        "--",
        host,
        command,
    ]


def release_id(host: str, project: str) -> str:
    command = shlex.join(
        [
            "docker",
            "exec",
            f"{project}-core",
            "sh",
            "-c",
            'printf "%s" "$BAG3D_RELEASE_VERSION"',
        ]
    )
    result = subprocess.run(
        ssh(host, command), check=True, capture_output=True, text=True
    )
    release = result.stdout.strip()
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+", release) or release in (".", ".."):
        raise ValueError(f"Unable to identify a release for {project}-core.")
    return release


def extract_database(
    host: str, project: str, target: Path, floors: bool, timeout: int
) -> None:
    psql = shlex.join(
        [
            "docker",
            "exec",
            "-i",
            f"{project}-data-postgresql",
            "sh",
            "-c",
            'exec psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        ]
    )
    extracts = {
        f"{name}.csv.gz": (HERE / f"{name}.sql").read_text(encoding="utf-8")
        for name in ("footprints", "residential-links")
    }
    if floors:
        extracts["floor-features.csv.gz"] = (HERE / "floor-features.sql").read_text(
            encoding="utf-8"
        )
    extracts["database.csv.gz"] = (
        "COPY (SELECT current_database() AS database, version() AS postgres, "
        "postgis_full_version() AS postgis) TO STDOUT WITH (FORMAT CSV, HEADER);\n"
    )
    command = shlex.join(["bash", "-o", "pipefail", "-c", f"{psql} | gzip -1"])
    with tempfile.TemporaryFile() as instructions, tempfile.TemporaryFile() as response:
        instructions.write(
            (
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n"
                f"SET LOCAL statement_timeout = '{timeout}s';\n"
                "SET LOCAL lock_timeout = '3s';\n"
            ).encode()
        )
        for name, query in extracts.items():
            instructions.write(b"\\echo " + MARKER + name.encode() + b"\n")
            instructions.write(query.encode() + b"\n")
        instructions.write(b"ROLLBACK;\n")
        instructions.seek(0)
        subprocess.run(
            ssh(host, command), stdin=instructions, stdout=response, check=True
        )
        response.seek(0)
        with gzip.GzipFile(fileobj=response) as stream, ExitStack() as stack:
            output = None
            seen = set()
            for line in stream:
                if line.startswith(MARKER):
                    name = line[len(MARKER) :].decode().strip()
                    if name not in extracts or name in seen:
                        raise ValueError(f"Unexpected database extract {name!r}.")
                    seen.add(name)
                    output = stack.enter_context(
                        gzip.open(target / name, "wb", compresslevel=1)
                    )
                elif output is not None:
                    output.write(line)
                elif line.strip():
                    raise ValueError(
                        f"Unexpected data before first extract: {line[:100]!r}"
                    )
        if seen != set(extracts):
            raise ValueError(
                f"Missing database extracts: {sorted(set(extracts) - seen)}"
            )


def fetch_csv(url: str, fields: tuple[str, ...], target: Path) -> str:
    query = urlencode({"_format": "csv", "_fields": ",".join(fields)})
    url = f"{url}?{query}"
    with (
        urlopen(url, timeout=60) as response,
        gzip.open(target, "wb", compresslevel=1) as output,
    ):
        header = response.readline()
        actual = next(csv.reader([header.decode("utf-8-sig")]))
        if not set(fields).issubset(actual):
            raise ValueError(f"Unexpected CSV fields from {url}: {actual}")
        output.write(header)
        shutil.copyfileobj(response, output)
    return url


def municipality_prefixes(target: Path) -> list[str]:
    with gzip.open(
        target / "footprints.csv.gz", "rt", encoding="utf-8", newline=""
    ) as stream:
        return sorted(
            {row["pand_id"].rsplit(".", 1)[-1][:4] for row in csv.DictReader(stream)}
        )


def fetch_archive(host: str, archive: str, target: Path) -> None:
    args = shlex.join(["python3", "-", archive, *municipality_prefixes(target)])
    command = shlex.join(["bash", "-o", "pipefail", "-c", f"{args} | gzip -1"])
    with (
        (HERE / "extract-ep-archive.py").open("rb") as program,
        (target / "ep-2023.csv.gz").open("wb") as output,
    ):
        subprocess.run(ssh(host, command), stdin=program, stdout=output, check=True)


def retrieve_file(host: str, args: list[str], path: Path) -> None:
    with path.open("wb") as output:
        subprocess.run(ssh(host, shlex.join(args)), stdout=output, check=True)


def extract_tile(
    host: str, project: str, release: str, tile: str, target: Path
) -> None:
    if not re.fullmatch(r"[0-9]+/[0-9]+/[0-9]+", tile):
        raise ValueError("--tile must look like 3/12/4.")
    prefix = (
        PurePosixPath("/data/volume/stages/export")
        / release
        / "tiles"
        / tile
        / tile.replace("/", "-")
    )
    command = ["docker", "exec", f"{project}-export", "cat"]
    cityjson = target / "tile.city.json.gz"
    retrieve_file(host, [*command, f"{prefix}.city.json.gz"], cityjson)
    with gzip.open(cityjson, "rt", encoding="utf-8") as stream:
        objects = json.load(stream)["CityObjects"]
    with (target / "cityjson-buildings.csv").open(
        "w", encoding="utf-8", newline=""
    ) as stream:
        writer = csv.writer(stream)
        for identifier, cityobject in objects.items():
            if cityobject["type"] == "Building":
                attrs = cityobject.get("attributes", {})
                writer.writerow(
                    (
                        identifier,
                        attrs.get("b3_gebouwpositie"),
                        attrs.get("b3_aantal_vbo"),
                        attrs.get("b3_bouwlagen"),
                    )
                )
    gpkg = target / "tile.gpkg.gz"
    retrieve_file(host, [*command, f"{prefix}.gpkg.gz"], gpkg)
    with gzip.open(gpkg, "rb") as stream, (target / "tile.gpkg").open("wb") as output:
        shutil.copyfileobj(stream, output)
    cityjson.unlink()
    gpkg.unlink()


def fetch_aerial(target: Path) -> str:
    params = urlencode(
        {
            "SERVICE": "WMS",
            "VERSION": "1.3.0",
            "REQUEST": "GetMap",
            "LAYERS": "2026_orthoHR",
            "STYLES": "",
            "CRS": "EPSG:28992",
            "BBOX": "119752,484025,119794,484063",
            "WIDTH": 840,
            "HEIGHT": 760,
            "FORMAT": "image/jpeg",
        }
    )
    url = f"https://service.pdok.nl/hwh/luchtfotorgb/wms/v1_0?{params}"
    with (
        urlopen(url, timeout=30) as response,
        (target / "aerial-case.png").open("wb") as output,
    ):
        if response.headers.get_content_type() != "image/jpeg":
            raise ValueError("The PDOK aerial service did not return a JPEG.")
        shutil.copyfileobj(response, output)
    return url


def fingerprints(target: Path) -> dict:
    files = {}
    for path in sorted(target.iterdir()):
        with path.open("rb") as stream:
            files[path.name] = {
                "bytes": path.stat().st_size,
                "sha256": hashlib.file_digest(stream, "sha256").hexdigest(),
            }
    return files


def main(args: argparse.Namespace) -> None:
    output = args.snapshot.absolute()
    if output.exists():
        raise ValueError(
            f"{output} already exists. Use a new directory or reuse that snapshot."
        )
    output.parent.mkdir(parents=True, exist_ok=True)
    release = release_id(args.host, args.project)
    if args.release is not None and release != args.release:
        raise ValueError(f"Expected {args.release}, found {release} on {args.host}.")
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        target = Path(temp) / "snapshot"
        target.mkdir()
        print(f"Extracting {release} from {args.host}", flush=True)
        extract_database(
            args.host, args.project, target, args.floors, args.statement_timeout
        )
        if args.floors:
            retrieve_file(
                args.host,
                [
                    "docker",
                    "exec",
                    f"{args.project}-floors-estimation",
                    "sh",
                    "-c",
                    'exec cat "$BAG3D_FLOORS_ESTIMATION_MODEL"',
                ],
                target / "floor-model.joblib",
            )
        if args.tile:
            extract_tile(args.host, args.project, release, args.tile, target)
        if release_id(args.host, args.project) != release:
            raise ValueError("The staging release changed during extraction.")
        print("Collecting the reference snapshots", flush=True)
        if args.reference_dir:
            reference = args.reference_dir.absolute()
            for name in REFERENCE_FILES:
                shutil.copyfile(reference / name, target / name)
            archive = reference / "ep-2023.csv.gz"
            if archive.is_file():
                shutil.copyfile(archive, target / archive.name)
            sources = {"reused_reference_snapshot": str(reference)}
            metadata = reference / "sources.json"
            if metadata.is_file():
                sources["original_reference_sources"] = json.loads(
                    metadata.read_text(encoding="utf-8")
                ).get("references", {})
        else:
            sources = {
                "amsterdam_ep": fetch_csv(
                    f"{AMSTERDAM}/duurzaamheid/energielabel/",
                    EP_FIELDS,
                    target / "ep-amsterdam.csv.gz",
                ),
                "amsterdam_bag_plus": fetch_csv(
                    f"{AMSTERDAM}/bag/v1/panden/",
                    BAG_PLUS_FIELDS,
                    target / "amsterdam-bag-plus.csv.gz",
                ),
                "esri": ESRI,
                "esri_sample_per_class": args.esri_sample_per_class,
                "collected_at": datetime.now(UTC).isoformat(),
            }
            subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(HERE / "sample-esri.py"),
                    str(target),
                    "--sample-per-class",
                    str(args.esri_sample_per_class),
                ],
                check=True,
            )
            if args.ep_archive:
                fetch_archive(args.host, args.ep_archive, target)
                sources["ep_archive"] = args.ep_archive
        if args.aerial:
            sources["aerial"] = fetch_aerial(target)
        metadata = {
            "release": release,
            "host": args.host,
            "compose_project": args.project,
            "as_of": args.as_of.isoformat(),
            "archive_as_of": args.archive_as_of.isoformat(),
            "tile": args.tile,
            "created_at": datetime.now(UTC).isoformat(),
            "references": sources,
            "files": fingerprints(target),
        }
        (target / "sources.json").write_text(
            json.dumps(metadata, indent=2) + "\n", encoding="utf-8"
        )
        target.rename(output)
    print(f"Saved {output}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("snapshot", type=Path)
    cli.add_argument(
        "--as-of", type=date.fromisoformat, required=True, metavar="YYYY-MM-DD"
    )
    cli.add_argument("--host", default="gilfoyle")
    cli.add_argument("--project", default="b3d-stg")
    cli.add_argument("--release", help="Assert that this release is running")
    cli.add_argument("--statement-timeout", type=int, default=120, metavar="SECONDS")
    cli.add_argument(
        "--floors",
        action="store_true",
        help="Extract floor features and the deployed model",
    )
    cli.add_argument(
        "--tile", help="Collect built CityJSON and GeoPackage for an export comparison"
    )
    cli.add_argument(
        "--aerial",
        action="store_true",
        help="Fetch the aerial image for the two issue cases",
    )
    cli.add_argument("--esri-sample-per-class", type=int, default=500)
    cli.add_argument(
        "--archive-as-of", type=date.fromisoformat, default=date(2023, 11, 1)
    )
    refs = cli.add_mutually_exclusive_group()
    refs.add_argument(
        "--reference-dir",
        type=Path,
        help="Reuse public reference files from a frozen snapshot",
    )
    refs.add_argument(
        "--ep-archive",
        help="Path on the SSH host to a November 2023-style EP-Online CSV",
    )
    options = cli.parse_args()
    if options.statement_timeout < 1 or options.esri_sample_per_class < 1:
        cli.error("--statement-timeout and --esri-sample-per-class must be positive")
    main(options)
