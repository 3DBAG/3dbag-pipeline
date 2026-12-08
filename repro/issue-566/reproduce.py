"""Reproduce the empty archive and compare OBJ validation before and after the fix."""

import argparse
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

from bag3d.common.resources.executables import CommandResult, CommandRunner
from bag3d.export.assets.export import validate
from bag3d.export.assets.export.archive import compress_files

FIXTURES = Path(__file__).resolve().parent.parent / "issue-566-reproduction.zip"
TILE = "3-20-16"


def reproduce_empty_archive(root: Path, fixtures: ZipFile) -> None:
    tiles_dir = root / "tiles"
    tile_dir = tiles_dir / "3" / "0"
    tile_dir.mkdir(parents=True)
    missing = compress_files(("3/0/12", tiles_dir))
    produced = tile_dir / "3-0-12-obj.zip"
    assert "OBJ" in missing
    assert produced.read_bytes() == fixtures.read("input/staging-3-0-12-obj.zip")
    with ZipFile(produced) as archive:
        assert archive.namelist() == []
    print("Compression emitted a 22-byte zero-member ZIP matching staging.")


def reproduce_validation(root: Path, fixtures: ZipFile, baseline: bool) -> None:
    def fake_val3dity(runner, path, report_path):
        checked_names.append(path.name)
        assert path.is_file()
        report_path.touch()
        return CommandResult(0, ""), {"features": [], "validity": True}

    runner = CommandRunner()
    checked_names = []
    validation_root = root / "validation"
    validation_root.mkdir()
    target = validation_root / f"{TILE}-obj.zip"
    with (
        ZipFile(BytesIO(fixtures.read(f"input/{TILE}-obj.zip"))) as fixture,
        ZipFile(target, "w") as archive,
    ):
        for name in fixture.namelist():
            if name.endswith(".obj"):
                archive.writestr(name, fixture.read(name))

    raw_obj = validation_root / f"{TILE}-lod12.obj"
    raw_obj.write_text("raw output\n", encoding="utf-8")
    with patch.object(validate, "_read_val3dity_report", fake_val3dity):
        result = validate.obj(
            runner, runner, validation_root, TILE, "https://example.invalid", "mre"
        )

    leftovers = sorted(p.name for p in validation_root.glob("*.obj"))
    print(f"zip_ok={result.zip_ok}, file_ok={result.file_ok}, checked={checked_names}")
    print(f"Raw OBJ names after validation: {leftovers}")
    expected = [f"{TILE}-lod{lod}.obj" for lod in ("12", "13", "22")]
    if baseline:
        assert result.zip_ok is False and result.file_ok is None
        assert not checked_names
        assert leftovers == expected
        assert raw_obj.read_text(encoding="utf-8") != "raw output\n"
    else:
        assert result.zip_ok is True and result.file_ok is True
        assert checked_names == expected
        assert leftovers == [raw_obj.name]
        assert raw_obj.read_text(encoding="utf-8") == "raw output\n"

        with ZipFile(target, "w") as archive:
            archive.writestr(f"{TILE}-lod22.obj", "")
            archive.writestr(f"{TILE}-LoD12-3D.obj", "")
            archive.writestr(f"{TILE}-LoD13-3D.obj", "")
        with patch.object(validate, "_read_val3dity_report", fake_val3dity):
            result = validate.obj(
                runner, runner, validation_root, TILE, "https://example.invalid", "mre"
            )
        assert result.zip_ok is False and result.file_ok is None
        assert result.sha256 and result.download
        assert checked_names == expected
        assert sorted(p.name for p in validation_root.iterdir()) == sorted(
            (raw_obj.name, target.name)
        )
        print("Legacy names cannot satisfy the required OBJ filenames.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline", action="store_true", help="Expect the original behavior"
    )
    args = parser.parse_args()
    with (
        TemporaryDirectory(prefix="pipeline-issue-566-") as directory,
        ZipFile(FIXTURES) as fixtures,
    ):
        root = Path(directory)
        reproduce_empty_archive(root, fixtures)
        reproduce_validation(root, fixtures, args.baseline)


if __name__ == "__main__":
    main()
