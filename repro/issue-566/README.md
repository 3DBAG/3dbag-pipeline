# OBJ archive validation and empty ZIP reproduction

Run from the pipeline checkout with the export package installed.

```sh
uv run --project packages/export --locked python repro/issue-566/reproduce.py
```

The reproduction reads the original issue attachment beside this directory. It compares
the production compressor's 22-byte empty ZIP against the copy from staging tile
`3/0/12`. It also builds a three-member OBJ archive using the fixture's current Tyler
filenames and runs the production validator with a stand-in for val3dity.
It then replaces two entries with legacy names and verifies that the archive
fails validation. The fixed validator preserves a pre-existing raw tile
file and leaves no extracted files behind.

To reproduce the original validation failure with the same input, put the original export
sources on `PYTHONPATH` and pass `--baseline`.

```sh
baseline=$(mktemp -d)
git archive 6b730076a242e1f65494d0197bdaa12a24449c1b packages/export/src | tar -x -C "$baseline"
PYTHONPATH="$baseline/packages/export/src" \
  uv run --project packages/export --locked python repro/issue-566/reproduce.py --baseline
```

The script uses `sha256sum` and the baseline uses `unzip`.

## Staging replay

The staging run `9f27a260-dc86-4cc4-bc2b-141795983c01` produced 71 OBJ archives.
Of those, 31 were empty, 32 contained one OBJ, three contained two, and five contained
three. None contained materials. Staging compression started at 00:31:38 UTC,
after all three OBJ steps finished at 00:18:12 UTC.

Tyler 1.0.0-alpha3 from the pinned pipeline image reproduced the exact inventory
of 96 distinct OBJ filenames on a private copy of the staging reconstruction
input. Replay the following command separately for `lod` values `1.2`, `1.3`,
and `2.2`, setting `suffix` to `lod12`, `lod13`, and `lod22` respectively.

```sh
tyler --format=obj --tiles-dir=tiles --qtree-capacity=280000 \
  --object-type=BuildingPart --lod-building-part="$lod" --output-suffix="$suffix" \
  --debug-dump-grid --output="$scratch/$suffix" "$copied_floors_estimation"
```

Tyler wrote 22, 25, and 49 OBJ files and reported zero failures in each run.
None of the 31 empty archives had a matching OBJ filename in any replay.
All three LoDs wrote tile `2/0/8`, whose bounding box covers `3/0/12`.
The compressor opens the indexed tile's archive in append mode even when its
sidecar scan returns no paths, which creates a ZIP with zero entries.
