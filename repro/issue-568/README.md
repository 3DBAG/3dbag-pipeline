# Export execution order reproduction

Run from the checkout with the export package installed.

```sh
DAGSTER_DEPLOYMENT=default uv run --project packages/export --locked \
  python repro/issue-568/reproduce.py
```

This compiles the production Dagster job and prints the Tyler steps missing
from each consumer's upstream execution plan. The configuration is used only
to build a plan. The reproduction needs no database, staging files, or export tools.

| Consumer | Tyler steps that can still be outstanding |
|---|---|
| `export_index` | CityJSON, all OBJ LoDs, all 3D Tiles LoDs |
| `compressed_tiles` | All OBJ LoDs, all 3D Tiles LoDs |
| `compressed_tiles_validation` | All OBJ LoDs |

The original ZIP beside this directory isolates the filesystem effect by
calling the real index twice before and after OBJ files appear on two synthetic
leaves. Its IDs resemble staging IDs, but the synthetic rows omit the child
nodes present on staging.

On staging, the index finished just before the first OBJ step started.
Compression waited for IFC and started after all OBJ steps happened to finish.
The plan has no edge requiring that sequence. Validation already waits for all
three 3D Tiles assets and for compression. GeoPackage is upstream of all three
consumers and CityJSON is already upstream of compression through IFC.
