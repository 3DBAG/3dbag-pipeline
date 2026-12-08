# Tyler quadtree leaf classification reproduction

```sh
DAGSTER_DEPLOYMENT=default uv run --project packages/export --locked \
  python repro/issue-573/reproduce.py
```

The two TSVs contain three node rows from Tyler's staging GeoPackage debug dumps.
The level-4 node `4/16/8` is geographically inside `3/16/8`. The current pipeline
merge assigns it to the distant node `3/8/4`, which is an actual leaf.

The script calls the production merger and index in order. It supplies empty
GeoPackage files at both true leaves because the index only checks for existence.
It prints the reversed flags and demonstrates that `3/8/4` is filtered out with
its file already present. No reconstruction or database is required.
