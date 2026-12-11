"""Replay housing classifiers, compare them with references, and write a Markdown report."""

import argparse
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
from datetime import date
from pathlib import Path

from benchmark import Evaluation
from benchmark import main as benchmark
from report import write_report

HERE = Path(__file__).parent


def read_snapshot(path: Path) -> dict:
    manifest = path / "sources.json"
    if not manifest.is_file():
        return {}
    metadata = json.loads(manifest.read_text(encoding="utf-8"))
    for name, info in metadata["files"].items():
        if Path(name).name != name or name in (".", ".."):
            raise ValueError(f"Invalid snapshot filename: {name}")
        file = path / name
        if not file.is_file() or file.stat().st_size != info["bytes"]:
            raise ValueError(f"Missing or incomplete snapshot file: {file}")
        with file.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != info["sha256"]:
                raise ValueError(f"Snapshot checksum differs: {file}")
    return metadata


def main(args: argparse.Namespace) -> None:
    source, output = args.snapshot.absolute(), args.output.absolute()
    if output.exists():
        raise ValueError(f"{output} already exists. Choose a new output directory.")
    metadata = read_snapshot(source)
    as_of = args.as_of or (
        date.fromisoformat(metadata["as_of"]) if metadata.get("as_of") else None
    )
    if as_of is None:
        raise ValueError("--as-of is required for extracts without sources.json.")
    archive_as_of = args.archive_as_of or date.fromisoformat(
        metadata.get("archive_as_of", "2023-11-01")
    )
    bbox = tuple(args.bbox) if args.bbox else None
    settings = Evaluation(as_of, archive_as_of, bbox, args.baseline)
    if args.baseline:
        read_snapshot(args.baseline)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        results = Path(temp) / "results"
        results.mkdir()
        print("Replaying the housing classifiers", flush=True)
        command = [
            args.geometry_python,
            "-B",
            str(HERE / "replay.py"),
            str(source),
            str(results),
        ]
        if args.experiments:
            command.append("--experiments")
        subprocess.run(command, check=True)
        print("Comparing the classifications with reference datasets", flush=True)
        benchmark(source, results, settings)
        replay_summary = json.loads(
            (results / "replay-summary.json").read_text(encoding="utf-8")
        )
        if (source / "aerial-case.png").is_file() and len(replay_summary["cases"]) == 2:
            subprocess.run(
                [
                    args.geometry_python,
                    "-B",
                    str(HERE / "plot-cases.py"),
                    str(source),
                    str(results),
                ],
                env={**os.environ, "MPLCONFIGDIR": str(Path(temp) / "matplotlib")},
                check=True,
            )
        if metadata:
            (results / "sources.json").write_text(
                json.dumps(metadata, indent=2) + "\n", encoding="utf-8"
            )
        write_report(results, metadata)
        results.rename(output)
    print(f"Report: {output / 'report.md'}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("snapshot", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("--as-of", type=date.fromisoformat, metavar="YYYY-MM-DD")
    cli.add_argument("--archive-as-of", type=date.fromisoformat, metavar="YYYY-MM-DD")
    cli.add_argument(
        "--bbox",
        nargs=4,
        type=float,
        metavar=("WEST", "SOUTH", "EAST", "NORTH"),
        help="Optional scoring bounds in RD (EPSG:28992); replay keeps all input neighbors",
    )
    cli.add_argument(
        "--baseline", type=Path, help="Previous snapshot for a paired comparison"
    )
    cli.add_argument(
        "--experiments",
        action="store_true",
        help="Include the exploratory neighbor rules",
    )
    cli.add_argument(
        "--geometry-python",
        default=sys.executable,
        help="Python with Shapely/SciPy, if using separate project environments",
    )
    args = cli.parse_args()
    if args.bbox:
        west, south, east, north = args.bbox
        if not all(map(math.isfinite, args.bbox)) or west >= east or south >= north:
            cli.error(
                "--bbox requires finite WEST SOUTH EAST NORTH with positive width and height"
            )
    main(args)
