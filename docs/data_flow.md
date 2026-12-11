# Data flow

The main pipeline stages pass data through the file system via **stage directories** (`stages/<stage_name>/`). Reconstruction, party-wall, and floor-estimation stages exchange tile-level CityJSONSeq files; individual features are discovered through a `cityjson-index` SQLite index.

## Stage directory pipeline

```
streetlidar manifest + LAS/LAZ directories
        |
        v
streetlidar/tile_index (PostGIS, active EPSG:7415 datasets)
        |
        v
underpasses.heights (streetlidar catalog + terrain/ahn_filled NAP rasters)
        |
        |  Roofer reconstruction with underpass carving
        v
stages/reconstruction/{z}/{x}/{y}/<tile>.city.jsonl
        |
        |  party_walls.building_surfaces (opens/refreshes the cityjson-index index; pages PackageRefs with keyset cursors; reads package CityModels and DB: bag_adjacency)
        v
stages/party_walls/{tile_id}/{tile_leaf}.city.jsonl          <-- adds shared_walls geometry
        |
        |  floors_estimation.bag3d_features       (opens/refreshes the cityjson-index index; pages PackageRefs with keyset cursors; extracts attributes into DB table)
        |  floors_estimation.save_cjfiles         (opens/refreshes the cityjson-index index; pages PackageRefs with keyset cursors; merges floor predictions back into files)
        v
stages/floors_estimation/{tile_id}/{tile_leaf}.city.jsonl    <-- adds b3_bouwlagen attribute
        |
        |  Tyler CityJSON and 3D Tiles export assets
        v
stages/export/{version}/
    +-- tiles/{level}/{x}/{y}/                          <-- CityJSON and converted tiles
    +-- ogc3dtiles/lod{12,13,22}/                        <-- Tyler
    +-- debug/quadtree.tsv                               <-- merged Tyler output
        |
        |  archive, compression, validation assets
        v
stages/export/{version}/
    +-- tiles/{level}/{x}/{y}/                          <-- distribution archives
    +-- 3dbag_nl.gpkg.zip                                <-- national GeoPackage
```

## Stage details

### Reconstruction

The `reconstructed_building_models_nl` asset (partitioned by tile) runs Roofer and writes tile-level CityJSONSeq data below `stages/reconstruction/{z}/{x}/{y}/`. The index exposes individual package references without requiring consumers to know the source file layout.

### Underpasses

The `terrain_ahn` job prepares the `terrain/ahn_filled` manifest and native 5 m
RD/NAP rasters independently of reconstruction. The underpasses job precedes
Roofer: detect polygons, classify/offset edges, and estimate ceiling elevations.
Roofer carves LoD 2.2 during reconstruction. Height results live in `underpasses.heights`; the
reconstructed model corpus lives in `stages/reconstruction/` and is exposed through
`reconstruction_index`. Underpass heights are prepared before reconstruction.
Roofer consumes measured NAP ceiling elevations and uses 2.5 m above the floor
for NULL estimates. This requires Roofer's updated NULL-height fallback support.

### Party walls

Party walls selects one reconstruction materialization for each requested partition. Workers open a `cityjson-index` over the recorded CityJSONSeq files, page through their features, and look up neighbors in `bag_adjacency`. The stage writes one CityJSONSeq file per tile to `stages/party_walls/{tile_id}/`.

### Floors estimation

`bag3d_features` indexes the files recorded by the selected party walls materialization. The feature preparation and inference assets carry that selection through the database and pandas handoffs. `save_cjfiles` uses that same selection when it injects `b3_bouwlagen` and records the output files under `stages/floors_estimation/`.

### Export

Tyler reads the files from the pinned floor estimation handoff. It writes the
multi-LoD CityJSON tiles and three 3D Tiles tilesets to the release staging directory.
The CityJSON quadtree defines the distribution leaves. The OBJ, GeoPackage, and IFC
assets convert those leaves in parallel. The export index records their availability
before compression, and the national GeoPackage merges those same per-tile GeoPackages.
Feature evaluation compares the selected reconstruction partition files against the
reconstruction input table and records coverage, LoDs, and contributing AHN sources.

#### Release identity and input selection

Use `BAG3D_RELEASE_KEY` or the `3dbag/release_key` run tag to carry a release
attempt across launches. A Dagster export run and its re-executions otherwise use
the root run ID. `BAG3D_RELEASE_VERSION` selects the staging directory and
`BAG3D_RELEASE_EDITION` selects the public edition. The release key supplies the
directory name by default and the edition defaults to `vYYYY.MM.DD` on first initialization.
A launcher can also call `initialize_release_identity` with its existing release key.
The identity, pinned floor estimation event, and packaging references are under
`$BAG3D_FILESTORE/release-state/`.

To select existing inputs, pass the `3dbag/input_events` run tag with a JSON
object mapping asset keys to event storage IDs. At party walls use a nested mapping
from reconstruction partition keys to event IDs. For example,
`{"reconstruction/reconstructed_building_models":{"10/434/716":123,"10/434/717":124}}`
selects two partition outputs. At export, `{"floors_estimation/save_cjfiles":456}`
pins an existing floor output and its recorded ancestry. An automatic party walls run
uses the partition set in `reconstruction_input.tiles`. Selection records the Dagster
event and the output paths. Runs read the current files and tables at the paths and
table names used by the assets.

To adopt an in-flight legacy export, verify the existing `metadata.json` belongs
to that release and supply its digest as `adopt_metadata_sha256` in the
`release_identity` op configuration. The selected upstream and export materializations
must establish the original lineage before metadata can be regenerated. Use a fresh
release key and staging directory when the original handoffs cannot be established.

Public `metadata.json` describes the production stages in order, from input
preparation through export and validation. Each contributing stage has a
description and a completion date. Reconstruction reports its partition count
in a single step. The corresponding `release-state/metadata-<release-key>.json`
records the exact Dagster asset, event, run, and partition for every contributing
materialization.

#### Export artifact inventory

Paths below are relative to the versioned export directory. The inventory explains what each file contains and which steps read it. For the actual path from a run, open the producer's materialization in Dagster.

| File | Dagster producer | Contents and consumers | Dagster materialization metadata key |
| --- | --- | --- | --- |
| `debug/quadtree.tsv` | `export/merged_quadtree` | Merged Tyler grid and leaf flags. Tile conversions, the national GeoPackage, and the export index use the nonempty leaves. | `artifact path` |
| `export_index.csv` | `export/export_index` | Distribution tile IDs, footprints, and format availability before compression. Used by compression, archive validation, and the webservice loader. Supplies footprints for the FlatGeobuf index. | `artifact path` |
| `validate_compressed_files.csv` | `export/compressed_tiles_validation` | Per-tile archive checks, hashes, and download URLs after compression. GeoPackage tiles additionally record the OGC 12-128 schema result (`gpkg_schema_valid`), the projected attribute-value result (`gpkg_values_valid`, with findings aggregated by layer, column and error code in the JSON text of `gpkg_value_errors`), and the LoD0 footprint geometry result (`gpkg_geometry_valid`); `gpkg_file_ok` is true only when all three pass and the inspection queries succeed. `gpkg_nr_invalid_2d_geom` counts distinct invalid footprint CityObjects in the LoD0 layer from this change forward; older releases can also reflect the semantic layer because the previous metric took the maximum of the per-layer counts. Structured fields — the `errors_lod*` error-code lists, the `lod` list, the `*_attributes_with_errors` maps, and `gpkg_value_errors` — are serialized as JSON text in the CSV; the webservice loader parses them as `jsonb`. Used by webservice publication and quality dashboard preparation. Supplies download information for the FlatGeobuf index. | `artifact path` |
| `validate_3dtiles.csv` | `export/compressed_tiles_validation` | 3D Tiles metadata findings by LoD and attribute. Used to investigate export validation findings. | `3D Tiles report` |
| `validate_3dtiles_*/lod{12,13,22}.json` | `export/compressed_tiles_validation` | Per-attempt Cesium reports for the complete tilesets. Validation fails if any report contains errors or if the validator cannot produce a readable report. | `Cesium 3D Tiles reports by LoD` |
| `reconstructed_features.csv` | `export/feature_evaluation` | Reconstruction status, LoDs, and selected attributes by CityObject. Filtering by `not_reconstructed` yields the missing input building IDs. Used by quality dashboard preparation. | `artifact path` |
| `tiles/{level}/{x}/{y}/` | `export/compressed_tiles` | Distribution archives for the indexed CityJSON, GeoPackage, OBJ, and IFC tiles. | `artifact path` |
| `ogc3dtiles/lod12/`, `ogc3dtiles/lod13/`, `ogc3dtiles/lod22/` | `export/reconstruction_output_3dtiles_lod12`, `export/reconstruction_output_3dtiles_lod13`, `export/reconstruction_output_3dtiles_lod22` | Tilesets and their content for each LoD. | `artifact path` |
| `3dbag_nl.gpkg.zip` | `export/geopackage` | National GeoPackage used by downloads and webservice publication. | `artifact path` |
| `metadata.json` | `export/metadata` | Published dataset record with the saved citation, contributing sources, and a description of each processing stage. Written after validation and read by packaging. | `artifact path` |
| `tile_index.fgb` | `deploy/tile_index` on `deploy-publish` | Public spatial download index used by the viewer and GIS clients. [Issue #584](https://github.com/3DBAG/3dbag-pipeline/issues/584) moves generation to export and combines footprints with validated download information. | `artifact path` |

The national `3dbag_nl.gpkg.zip` remains part of the export. New archives exclude
the retired root-level `metadata.gpkg` and `not_reconstructed_buildings.txt`, including
when those files exist in staging. Historical release archives retain their original
contents. See [issue #578](https://github.com/3DBAG/3dbag-pipeline/issues/578).

For files written by an asset, record the absolute path with `MetadataValue.path()` in its output metadata. Use `artifact path` for the primary file and a descriptive key for each additional file. For example, `export/compressed_tiles_validation` lists both `/data/volume/stages/export/<version>/validate_compressed_files.csv` and `/data/volume/stages/export/<version>/validate_3dtiles.csv` when `/data/volume` is the configured file store. Keep run-specific counts next to those paths when they help explain the result. Add a URL separately when an artifact is served over HTTP. [Dagster asset metadata](https://docs.dagster.io/guides/build/assets/metadata-and-tags)

## Database as side channel

The `floors_estimation` workflow uses PostgreSQL as an intermediate store: `bag3d_features` extracts attributes from the `.city.jsonl` files into a database table, the ML pipeline runs entirely in DB/pandas, and `save_cjfiles` writes the predictions back into the files. The `building_surfaces` asset reads the row-based `bag_adjacency` table to determine which buildings are adjacent.

## Directory structure

```
stages/
+-- reconstruction/
|   +-- {z}/{x}/{y}/
|       +-- {tile}.city.jsonl
|       +-- roofer.toml
+-- underpasses/
|   +-- {z}/{x}/{y}/
|       +-- {tile}.city.jsonl
+-- party_walls/
|   +-- {tile_id}/
|       +-- {tile_leaf}.city.jsonl
+-- floors_estimation/
|   +-- {tile_id}/
|       +-- {tile_leaf}.city.jsonl
+-- export/
    +-- {version}/
        +-- tiles/{level}/{x}/{y}/
        |   +-- {level}-{x}-{y}.city.json.gz
        |   +-- {level}-{x}-{y}.gpkg.gz
        |   +-- {level}-{x}-{y}-obj.zip
        |   +-- {level}-{x}-{y}-ifc.zip
        +-- ogc3dtiles/
        |   +-- lod12/
        |   +-- lod13/
        |   +-- lod22/
        +-- 3dbag_nl.gpkg.zip
```
