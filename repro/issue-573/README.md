# Tyler quadtree leaf classification reproduction

```sh
DAGSTER_DEPLOYMENT=default uv run --project packages/export --locked \
  python repro/issue-573/reproduce.py
```

The two TSVs contain three node rows from Tyler's staging GeoPackage debug dumps.
The level-4 node `4/16/8` is geographically inside `3/16/8`. The old merge
assigned it to the distant node `3/8/4` by doubling the parent offsets.

The script calls the production merger and index in order. It supplies empty
GeoPackage files at both true leaves because the index only checks for existence.
It checks that `3/16/8` is internal and that `3/8/4` and `4/16/8` are leaves
present in the index. The test only uses the fixture TSVs and placeholder files.
