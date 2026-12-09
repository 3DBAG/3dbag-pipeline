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

`building_surfaces` opens (or refreshes) a `cityjson-index` SQLite index over `stages/reconstruction/` directly. Stage handoff remains file-based, while feature discovery and reads use paged `PackageRef` objects. The asset queries the `bag_adjacency` database table, computes shared walls per building via multiprocessing, and writes one strict CityJSONSeq file per tile to `stages/party_walls/{tile_id}/`. Each worker opens its own index instance.

### Floors estimation

`bag3d_features` and `save_cjfiles` each open (or refresh) a `cityjson-index` index over `stages/party_walls/` directly. The ML sub-chain (`bag3d_features` -> `external_features` -> `all_features` -> `preprocessed_features` -> `inferenced_floors` -> `predictions_table`) operates in the database and pandas. Both assets page over `PackageRef` objects instead of consuming a `{id: path}` mapping. `save_cjfiles` reads package CityModels from the CityJSONSeq files, merges `b3_bouwlagen`, and writes strict CityJSONSeq output to `stages/floors_estimation/`.

### Export

Tyler reads from `stages/floors_estimation/` and writes the multi-LoD CityJSON
tiles and three 3D Tiles tilesets to `stages/export/{version}/`. The CityJSON
quadtree defines the distribution leaves. The OBJ, GeoPackage, and IFC assets
convert those leaves in parallel. The export index records their availability
before compression, and the national GeoPackage merges the per-tile
GeoPackages from the same leaves.

`feature_evaluation` reads the `reconstruction_index` and compares its building IDs with the reconstruction input table. It reports CityObject coverage, including which LoDs are present.

#### Export artifact inventory

Paths below are relative to the versioned export directory. The inventory explains what each file contains and which steps read it. For the actual path from a run, open the producer's materialization in Dagster.

| File | Dagster producer | Contents and consumers | Dagster materialization metadata key |
| --- | --- | --- | --- |
| `debug/quadtree.tsv` | `export/merged_quadtree` | Merged Tyler grid and leaf flags. Tile conversions, the national GeoPackage, and the export index use the nonempty leaves. | `artifact path` |
| `export_index.csv` | `export/export_index` | Distribution tile IDs, footprints, and format availability before compression. Used by compression, archive validation, and the webservice loader. Supplies footprints for the FlatGeobuf index. | `artifact path` |
| `validate_compressed_files.csv` | `export/compressed_tiles_validation` | Per-tile archive checks, hashes, and download URLs after compression. Used by webservice publication and quality dashboard preparation. Supplies download information for the FlatGeobuf index. | `artifact path` |
| `validate_3dtiles.csv` | `export/compressed_tiles_validation` | 3D Tiles metadata findings by LoD and attribute. Used to investigate export validation findings. | `3D Tiles report` |
| `reconstructed_features.csv` | `export/feature_evaluation` | Reconstruction coverage, LoDs, and selected attributes by CityObject. Used by quality dashboard preparation. | `artifact path` |
| `not_reconstructed_buildings.txt` | `export/feature_evaluation` | Input building IDs absent from the reconstruction output. Scheduled for removal once the feature CSV records `reconstruction_status` and can supply the same IDs. | `unreconstructed building IDs` |
| `metadata.json` | `export/metadata` | Published dataset record. Tiling and validation currently read its edition, and deployment uses it to identify the release. [ADR 0006](adr/0006-release-identity-and-lineage.md) moves generation after validation. | `artifact path` |
| `tile_index.fgb` | `deploy/tile_index` on `deploy-publish` | Public spatial download index used by the viewer and GIS clients. [Issue #584](https://github.com/3DBAG/3dbag-pipeline/issues/584) moves generation to export and combines footprints with validated download information. | `artifact path` |

Older Tyler GeoPackage exports also produced `metadata.gpkg` as a spatial tile overview. See [issue #578](https://github.com/3DBAG/3dbag-pipeline/issues/578).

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
