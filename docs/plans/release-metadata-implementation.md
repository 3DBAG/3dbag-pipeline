# Release metadata implementation plan

Implement [#570](https://github.com/3DBAG/3dbag-pipeline/issues/570) and the agreed [#567](https://github.com/3DBAG/3dbag-pipeline/issues/567) changes in one PR. Resolve [#578](https://github.com/3DBAG/3dbag-pipeline/issues/578) by retiring the old `metadata.gpkg` overview from new releases. The FlatGeobuf writer and its publication URL contract belong to [#584](flatgeobuf-publication-review.md), the follow-up to `deploy-publish`.

## 1. Initialize the release identity

- Add `export/release_identity` to the export job. Store a small record outside the packaged export tree, keyed by an identifier that is unique to a release and stable across its runs. Keep the staging directory key and public edition explicit. The current `BAG3D_RELEASE_VERSION` can identify a deployment or revision, so verify uniqueness before using it as the release key. Check that the selected export directory belongs to that release before reusing it. Make the same initialization available to the launcher before export when it already owns a release record.
- Persist the public edition, UUID, and citation date on first initialization. Prefer an explicitly supplied edition and retain the current `vYYYY.MM.DD` convention for date-derived editions. Use a single create-or-read operation that handles concurrent retries, and reject conflicting identity values for an existing key. Report the edition and record path in Dagster.
- Update the CityJSON export, the three 3D Tiles assets, and `compressed_tiles_validation` to consume the early identity. Keep the current edition-based download paths for the existing publisher. Packaging receives the finalized `metadata.json` and checks its edition and UUID against the early record. Transfer and promotion can continue reading the edition from the packaged record, including for previously exported releases.

Main changes are in the common version resource, `packages/export/src/bag3d/export/jobs.py`, and the export `tile.py`, `validate.py`, and deploy `servers.py` modules. See [ADR 0006](../adr/0006-release-identity-and-lineage.md).

## 2. Capture the materializations that supplied each release

- Define the reference stored at a stage handoff. Keep the Dagster asset key, event storage ID, run ID, partition key where applicable, and the identifier of the output the next stage reads. Record the references when the input is selected. Reuse Dagster input event pointers for dependencies where they identify the loaded data. For inputs read through a shared table, filesystem directory, or `cityjson-index`, bind the reference to the actual table revision or indexed files. Verify those identifiers against the selected inputs at the handoff so a newer write to the same location cannot silently substitute different data.
- Start with BAG and TOP10NL extracts and reconstruction input, the reconstruction partitions, party walls, and floor estimation through `save_cjfiles`. For file-based fan-in, record the selected partition set and retain one exact reference per consumed partition. The file set read by the consumer must match that selection, including when a staging directory contains leftover files. Carry reused source references forward even when those inputs predate the release runs. Capture the export, archive, and validation materializations from the outputs selected for packaging, including the national GeoPackage and the reconstruction evaluation.
- Reuse existing counts and versions on producer materializations and add fields where the producing step can supply them. Use BAG and TOP10NL versions from the selected extract events. Use the `b3_pw_bron` values already read by feature evaluation as evidence of which point clouds contributed to the reconstructed models, including AHN6 when present. Record a tool or library version at the step that uses it so metadata regeneration can describe the original run.
- Persist the references with the release's internal state. Resolve them by exact event ID and validate the asset and partition before finalizing. Surface missing required references with the consuming stage and release key so the operator can repair or rerun that handoff. Represent unavailable optional counts or versions as unknown. Cover automatic job launch and manual export against explicitly selected existing inputs with the same contract.

The first implementation checkpoint is a two-partition handoff that proves which files party walls consumed and which upstream events produced them. Use that result to validate the reference format before wiring the rest of the lineage.

## 3. Materialize `metadata.json` after validation

- Keep `export/metadata` and the public `metadata.json` schema. Change the asset to depend on the early identity, the selected upstream references, and the completed export and validation outputs it documents. Replace the latest-per-asset lookup and late tool probes with the captured references and measurements.
- Render the citation from the saved identity. Keep existing process-step fields and include enough partition or run references to resolve each contributing materialization. Write atomically after validation and before `deploy/compressed_export`. Record `MetadataValue.path()` for the final file and add the edition, UUID, and lineage counts to the materialization.
- For an in-flight export being resumed, adopt its existing edition and UUID only when the old `metadata.json` is verified to belong to that release. Supply the original input references before regenerating its metadata. Use a fresh release attempt if those references cannot be established.

## 4. Consolidate the export reports

- In `export/feature_evaluation`, add `reconstruction_status` to `reconstructed_features.csv`. Set it to `not_reconstructed` for input building IDs absent from the reconstruction index and `reconstructed` for rows from its models, including rows with no geometry. Keep the existing columns and counts. Stop writing `not_reconstructed_buildings.txt` and remove its path from the materialization. Check that the dashboard's CSV-to-Parquet step accepts the added column.
- Confirm the release configuration and known consumers use the FlatGeobuf index for tile lookup, then exclude stale root-level `not_reconstructed_buildings.txt` and `metadata.gpkg` when packaging a reused export directory. The current `cjconvert` path already produces the tiled GeoPackages directly. Preserve `3dbag_nl.gpkg.zip` and historical releases. Document the retirement in #578 and record any confirmed need for a legacy index in #584.
- Reconcile the current webservice CSV load with the emitted headers. `export_index.csv` includes `has_ifc` and `validate_compressed_files.csv` includes IFC fields that the positional SQL loader lacks. Map supported columns by header, or supply an explicit matching staging column list for each supported header. Verify current and pre-IFC CSVs and preserve the existing public webservice fields.
- Update the [export artifact inventory](../data_flow.md#export-artifact-inventory) to reflect the files shipped by this PR. Keep the existing names and use the producer's `Output` metadata for the absolute file paths. The current `artifact path` and `3D Tiles report` keys already show how to expose the primary and secondary files from one asset.

## 5. Verify the release path

| Check | Expected result |
| --- | --- |
| Initialize the same release concurrently and repeat after a date boundary | One edition, UUID, and citation date. A distinct release has its own identity. |
| Consume one BAG extract and two reconstruction partitions, then materialize a newer BAG extract and retry one partition | Lineage resolves to exactly the inputs used. A changed file or missing partition reference is diagnosed at the handoff. |
| Run fixtures with and without AHN6 and regenerate metadata with a different installed tool version | Source inventory matches the contributing data. The document retains the versions reported by the original run. |
| Resolve the Dagster graph and run export through archive creation | Tiling and validation depend on the early identity. Final metadata follows validation and precedes packaging. Validation URLs and the published edition agree. |
| Evaluate reconstructed models with and without geometry and an input missing from reconstruction | Filtering the CSV by `not_reconstructed` yields the old missing-ID set. The CSV path and counts appear in Dagster. |
| Package a reused export directory and exercise the webservice CSV load | The two retired files are absent from the archive, the national GeoPackage remains available, and both CSV schemas load with the expected fields. |

Extend the existing export data-flow, validation, and code-location tests, and add focused coverage at producer handoffs where the existing tests do not exercise lineage. Run `make test` and `make lint`, then run one small-area export and deploy rehearsal through archive creation and the webservice load. Check the materialization paths in Dagster and inspect the archive and `metadata.json` from that run.
