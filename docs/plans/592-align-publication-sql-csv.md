# Align publication SQL and CSV schemas with the export — plan for issue #592

[Issue #592](https://github.com/3DBAG/3dbag-pipeline/issues/592) (parent [#586](https://github.com/3DBAG/3dbag-pipeline/issues/586)) originates from [review finding 6 on #537](https://github.com/3DBAG/3dbag-pipeline/issues/537#issuecomment-7554478098): at `d53d54d3` the positional `\copy` commands in publication expected 5 export-index columns and 42 validation columns while the export wrote 6 and 47, and the SQL loader resolved `bag3d.export.sqlfiles` while the scripts lived in `bag3d.core.sqlfiles`. The issue asks to load SQL from a package available in the export deployment image, and to make the CSV producers and consumers agree on names, order, and field handling, including IFC fields.

Scope decisions for this branch:

- **#595 is already in.** The branch is rebased on `develop`, which includes #595 as PR #604 (`595a8a19`; `67a23293` is an ancestor of HEAD). No rebase is needed; #595's changes are the base and are kept, not overwritten or reimplemented.
- **Minimal fix, no legacy code.** `_copy_columns()` accepts exactly one header per CSV — the current one. All legacy-header acceptance (the pre-IFC/49-column variants and the export-index 5-column variant) is deleted. Export and publication deploy from the same release, so only the current header must be accepted.
- **No in-repo import regression test.** Importing populated export CSVs through the publication path is covered by the separate integration testing; this change adds only offline unit tests.

## Base: #595 landed on `develop` (done)

PR #604 (`595a8a19`, commits `67a23293` + `c859986b`) brought, all kept intact:

- The four `gpkg_*` check columns in `packages/export/src/bag3d/export/sqlfiles/webservice_tiles_intermediary.sql` (49 → 53 validation columns) and the matching four `GPKGFileResults` fields in `packages/export/src/bag3d/export/assets/export/validate.py`, so `TileResults().fieldnames()` is 53 columns.
- The JSON serialization of `gpkg_value_errors` in `asdict()` — the field-handling precedent for structured columns (step 3 below).
- `_copy_columns()` (`servers.py:248`) accepting **three** `validate_compressed_files.csv` headers (53-column new, 49-column with-IFC, 42-column pre-IFC) and two `export_index.csv` headers (6 and 5 columns).
- New modules and tests (`geopackage_types.py`, `inspect_geopackage.py`, `attributes.py`, `test_validate.py`, `test_geopackage_types.py`, `gpkg_tile.py`, `test_national_geopackage.py`, `docs/data_flow.md`).

The only #595 code this branch touches is `_copy_columns()`, where the multi-header acceptance is reduced to the single current header (step 1) — its feature columns and validation behavior stay untouched. The other `develop` commit in between, `9eb10199` (#599 archiving), does not touch the CSV publication surface.

## Current state (verified on HEAD)

- **SQL loading is already correct, no change or new test needed.** The publication scripts live in `bag3d.export.sqlfiles` (`packages/export/src/bag3d/export/sqlfiles/webservice_{lod,tiles_intermediary,tiles}.sql`, moved in `ef965fb8`). `load_sql()` resolves `<caller package>.sqlfiles` (`packages/common/src/bag3d/common/utils/database.py:41`); all three `load_sql` call sites in `servers.py` (lines 407, 472, 493) are in `bag3d.export.assets.deploy`, so they resolve `bag3d.export.sqlfiles`. `packages/export/pyproject.toml:72` ships `"*.sql"` as package data and `docker/pipeline/bag3d-export.dockerfile` installs `bag3d-export` editable, so the SQL is present in the export deployment image. The existing header test already reads the DDL via `importlib.resources.files("bag3d.export.sqlfiles")`, which exercises this resolution; image-level packaging is verified by the image build and the separate integration testing, not by a unit test.
- **COPY is name-based, not positional.** `_copy_sql()` (`servers.py:287`) builds `\copy <table> (<columns>) FROM '<path>' CSV HEADER` with the column list taken from the CSV header after `_copy_columns()` (`servers.py:248`) validates it.
- **Producers and DDL agree as sets and in order** (script-verified on HEAD): `TileResults().fieldnames()` (53) == the 53 `text` columns of `${validate_compressed_files}` in `webservice_tiles_intermediary.sql`, in the same order; the DDL's `${export_index}` == the header written by the `export_index` asset (`metadata.py:399`: `tile_id, has_cityjson, has_gpkg, has_ifc, has_obj, wkt`).
- **Producers.** `export_index.csv`: `csv.DictWriter` (default quoting) in `metadata.py:392`. `validate_compressed_files.csv`: `csv.DictWriter(quoting=QUOTE_NONNUMERIC, fieldnames=TileResults().fieldnames())` in `validate.py:1144-1156`. The only other consumer, `read_indexed_tile_ids()` (`metadata.py:87`), reads by column name.
- **Public projection.** `webservice_tiles.sql` casts the all-text staging columns and builds `tiles` via `JOIN ... USING (tile_id)`; `ifc_*` and `has_*` are intentionally not projected (unchanged by #595).

## Changes

1. **Aggressive legacy cleanup in `_copy_columns()`** (`servers.py:248`): delete the `accepted`/`with_ifc`/`pre_ifc`/`legacy` variants. Accept exactly one header per file, compared as an **ordered list**: `export_index.csv` must equal `["tile_id", "has_cityjson", "has_gpkg", "has_ifc", "has_obj", "wkt"]`; `validate_compressed_files.csv` must equal `TileResults().fieldnames()`. Anything else — unknown, duplicate, missing, or reordered columns — raises `ValueError`. Names and order are then enforced at import time, with `TileResults().fieldnames()` and the `export_index` fieldnames as the single source of truth (no third hand-maintained list).
2. **Tests** in `packages/export/tests/test_data_flow.py` — remove the redundant ones, keep one lean agreement test:
   - **Remove `test_webservice_copy_uses_the_emitted_csv_header`** (`test_data_flow.py:865`, both parametrizations). Half of it re-asserts that each producer column name appears somewhere in the DDL text — subsumed by the ordered agreement test below. The other half asserts exact string equality of `_copy_sql()`'s output, which only pins f-string formatting (`\copy <table> (<cols>) FROM '<path>' CSV HEADER`); the real `\copy` execution against a database is covered by the separate integration testing, so this is a test for the sake of a test.
   - **Remove `test_webservice_copy_accepts_the_new_current_and_pre_ifc_headers`** (`test_data_flow.py:915`) — it tests the legacy-header acceptance that step 1 deletes.
   - **Add one agreement test**: parse `webservice_tiles_intermediary.sql` and assert ordered equality for both CSVs — DDL column order == producer header order (`TileResults().fieldnames()`; the 6-column `export_index` list) == the header `_copy_columns()` accepts — and that `_copy_columns()` rejects unknown, duplicate, missing, and reordered columns.
   - **Keep** `test_export_index_reads_quadtree` (`test_data_flow.py:233`, pins the producer's CSV header and row serialization) and the `validate_compressed_files.csv` row-content assertions in `test_validate.py` (real producer output: download URLs, flags, counts, IFC fields). `test_webservice_rejects_legacy_archive_before_recreating_schema` (`test_data_flow.py:984`) is not CSV-related (GeoPackage layer guard) and stays.
3. **Field-handling contract** (producers and consumers agree, including IFC fields): serialize structured fields explicitly as JSON in the `FileResults.asdict()` methods (`validate.py`) — integer/string lists (`errors_lod*`, `lod`) and `AttributeValidationResults` maps via `json.dumps`, same as #595's `gpkg_value_errors` — and parse them in `webservice_tiles.sql` with `jsonb` functions, replacing the `string_to_array(replace(...))` casts, uniformly for `cj_`/`obj_`/`gpkg_`/`ifc_` columns. Booleans stay `True`/`False` (accepted by `::boolean`); `None` stays empty in the text staging tables and becomes NULL in `tiles` via the existing `length() = 0` rule.
4. **Docs:** update the `export_index.csv` / `validate_compressed_files.csv` rows in `docs/data_flow.md` if step 3 changes the serialization (coordinate with #595's edit of the same file).

## Verification

- `make test` — offline unit tests (`-m 'not integration'`) for all packages, especially `packages/export`.
- #595's suite (`test_validate.py`, `test_geopackage_types.py`, `test_national_geopackage.py`) must pass unchanged; the only test edits in `test_data_flow.py` are the removals and the one new agreement test from step 2.
- `make lint` — `ruff format --check` and `ruff check` on `./packages`.
- Importing populated export CSVs through `_load_webservice_tiles()` (`servers.py:459`) into a database is exercised by the separate integration testing, not by this change.
