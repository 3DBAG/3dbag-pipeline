# FlatGeobuf publication review for issue 584

The `deploy-publish` branch already packages and transfers `tile_index.fgb`. Complete [#584](https://github.com/3DBAG/3dbag-pipeline/issues/584) on the publication branch or as a focused follow-up after it merges. Reuse its FlatGeobuf writer and release-tree checks.

## Findings at `5da0f962`

- `deploy/tile_index` reads `export_index.csv` and runs after `export/compressed_tiles`. Its VRT reads tile IDs and WKT but has no dependency on `export/compressed_tiles_validation`, so the FGB omits the download URLs and hashes. The viewer reads the hash fields by name. `packages/export/src/bag3d/export/assets/deploy/release_tree.py`, `packages/export/src/bag3d/export/jobs.py`. [Viewer format definitions](https://github.com/3DBAG/3dbag-viewer/blob/main/src/utils/manifest.js)
- The release tree waits for `deploy/tile_index`, the archive includes the release tree, and the gateway checks for the FGB after extraction. The existing read-back checks the feature count against the CSV. These checks cover file presence and row count. `packages/export/src/bag3d/export/assets/deploy/release_tree.py`, `packages/export/src/bag3d/export/assets/deploy/servers.py`.
- The branch stages and publishes under a slug derived from `version.version`. Validation builds URLs using the dotted citation edition from `metadata.json` with the dots removed, at a hardcoded production host. Verify the served URLs before copying them into the FGB. Staging and production need their own publication base URL and the edition path selected by the publisher. `packages/export/src/bag3d/export/assets/deploy/servers.py`, `packages/export/src/bag3d/export/assets/export/validate.py`.

## Changes for #584

1. Move the writer into the `export` job and give it explicit inputs from `export/export_index` and `export/compressed_tiles_validation`. Build one row per indexed tile in EPSG:28992. Join by `tile_id` and keep missing formats without a URL or hash. Verify the existing CityJSON, GeoPackage, and OBJ field names and include IFC where published.
2. Have the publication tree depend on the export asset. Keep the existing package and gateway checks for `tile_index.fgb` at the release root.
3. Extend the read-back and staging check to compare tile IDs and footprints with the export index and to fetch an available tile archive through its indexed URL and compare its SHA-256. Include an unavailable format in the fixture to check that it has no download link.
