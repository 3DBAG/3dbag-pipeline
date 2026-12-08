# Changelog
All notable changes to the 3dbag-pipeline are documented in this file.
For the changes in the 3DBAG data set, see the [3DBAG release notes](https://docs.3dbag.nl/en/overview/release_notes/).

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [2026.12.08]

Pipeline update with integration-data fixes, new reconstruction inputs and attributes, and updated tooling.

### Added
- **[#469](https://github.com/3DBAG/3dbag-pipeline/pull/469)** - Add the underpasses package and 3D underpass processing.
- **[#508](https://github.com/3DBAG/3dbag-pipeline/pull/508)** - Integrate IFC export into the pipeline.
- **[#521](https://github.com/3DBAG/3dbag-pipeline/pull/521)** - Add terrain file-store and integration-data support.
- **[#547](https://github.com/3DBAG/3dbag-pipeline/pull/547)** - Add the `b3_woningtypering` attribute.
- **[#548](https://github.com/3DBAG/3dbag-pipeline/pull/548)** - Add underpass-related reconstruction attributes, including `b3_overbouw_is_doorgang`.
- Add streetlidar data management and integration-data support.

### Changed
- **[#520](https://github.com/3DBAG/3dbag-pipeline/pull/520)** - Stream roofer output through val3dity and add the building quality indicator.
- **[#525](https://github.com/3DBAG/3dbag-pipeline/pull/525)** - Update to the split 3dbag-specs packages.
- **[#534](https://github.com/3DBAG/3dbag-pipeline/pull/534)** - Tune roofer reconstruction parameters.
- **[#535](https://github.com/3DBAG/3dbag-pipeline/pull/535)** - Update 3dbag-surfaces and building-surface processing.
- **[#554](https://github.com/3DBAG/3dbag-pipeline/pull/554)** - Split AHN3, AHN4, and AHN5 into separate partitioning systems.
- **[#559](https://github.com/3DBAG/3dbag-pipeline/pull/559)** - Update AHN6 attributes, rename elevation attributes from `h` to `z`, and add `h_gebouw`.
- **[#560](https://github.com/3DBAG/3dbag-pipeline/pull/560)** - Update cityjson-rs to v0.12.1.
- **[#569](https://github.com/3DBAG/3dbag-pipeline/pull/569)** - Update the roofer image and rebuild the pipeline tools image.

### Fixed
- **[#498](https://github.com/3DBAG/3dbag-pipeline/pull/498)** - Fix BAG processing.
- **[#529](https://github.com/3DBAG/3dbag-pipeline/pull/529)** - Fix Tyler tile file naming and improve export logging.
- **[#541](https://github.com/3DBAG/3dbag-pipeline/pull/541)** - Fix integration-data resource configuration conflicts at launch.
- **[#551](https://github.com/3DBAG/3dbag-pipeline/pull/551)** - Preserve whole, unclipped BGT and TOP10NL features that are fully contained in the AOI.
- **[#552](https://github.com/3DBAG/3dbag-pipeline/pull/552)** - Handle empty BGT integration-data extracts.
- **[#555](https://github.com/3DBAG/3dbag-pipeline/pull/555)** - Fix BGT integration-data cropping and source-field preservation.
- Fix IFC export for buildings without a BuildingPart.

### Other Updates
- Improve CI checks, integration merge-queue validation, and image-publication workflows.
- Update 3dbag-specs, tool versions, and integration test fixtures.

### Docker images

The docker images for this release:
- `3dgi/3dbag-pipeline-dagster:2026.12.08`
- `3dgi/3dbag-pipeline-core:2026.12.08`
- `3dgi/3dbag-pipeline-export:2026.12.08`
- `3dgi/3dbag-pipeline-floors-estimation:2026.12.08`
- `3dgi/3dbag-pipeline-party-walls:2026.12.08`
- `3dgi/3dbag-pipeline-terrain:2026.12.08`
- `3dgi/3dbag-pipeline-underpasses:2026.12.08`

## [2025.11.18]

Minor update.

- **[#324](https://github.com/3DBAG/3dbag-pipeline/pull/354)** - Add lasinfo exe and update lastools to v2.0.4

### Other Updates
- Docker image updates and tool version bumps

### Docker images

The docker images for this release:
- `3dgi/3dbag-pipeline-dagster:2025.11.18`
- `3dgi/3dbag-pipeline-core:2025.11.18`
- `3dgi/3dbag-pipeline-floors-estimation:2025.11.18`
- `3dgi/3dbag-pipeline-party-walls:2025.11.18`

## [2025.09.03]

Release that produced the 3DBAG data set version 2025.09.03.

- **[#324](https://github.com/3DBAG/3dbag-pipeline/pull/324)** - Fix dagster concurrency: Refactored AHN LAZ file download concurrency management using Dagster's tag-based concurrency limits
- **[#316](https://github.com/3DBAG/3dbag-pipeline/pull/316)** - Updated Docker base images and improved projection data handling
- **[#247](https://github.com/3DBAG/3dbag-pipeline/pull/247)** - Deployment and release improvements with Docker-based deployment
- **[#205](https://github.com/3DBAG/3dbag-pipeline/pull/205)** - Added connection and transfer to podzilla server
- GH Action docker startup failure.
- **[#255](https://github.com/3DBAG/3dbag-pipeline/pull/255)** - Remove AHN 200m tiles from pipeline: Major rework to use whole indexed AHN tiles instead of 200m tiles for roofer
- **[#293](https://github.com/3DBAG/3dbag-pipeline/pull/293)** - Updated AHN5 checksums using Het Waterschapshuis index
- **[#273](https://github.com/3DBAG/3dbag-pipeline/pull/273)** - Fixed AHN5 PDAL issue by storing filename even when PDAL fails
- **[#278](https://github.com/3DBAG/3dbag-pipeline/pull/278)** - Fixed metadata storage for tiles without hash matched
- **[#297](https://github.com/3DBAG/3dbag-pipeline/pull/297)** - Refactored and optimized lasindex behavior
- **[#211](https://github.com/3DBAG/3dbag-pipeline/pull/211)** - Added global attribute specifications and validation using 3dbag-specs
- **[#203](https://github.com/3DBAG/3dbag-pipeline/pull/203)** - Added GPKG validation with GEOS
- **[#193](https://github.com/3DBAG/3dbag-pipeline/pull/193)** - Filter "Pand ten onrechte opgevoerd" from BAG
- **[#221](https://github.com/3DBAG/3dbag-pipeline/pull/221)** - Automated 3D Tiles generation with tyler
- **[#231](https://github.com/3DBAG/3dbag-pipeline/pull/231)** - Test and deploy 3dtiles, fix roofer config and validation
- **[#295](https://github.com/3DBAG/3dbag-pipeline/pull/295)** - Improved failing behavior for AHN assets
- **[#261](https://github.com/3DBAG/3dbag-pipeline/pull/261)** - Fixed partition mismatch between AHN and reconstruction assets
- **[#257](https://github.com/3DBAG/3dbag-pipeline/pull/257)** - Handle requests.exceptions.ChunkedEncodingError
- **[#200](https://github.com/3DBAG/3dbag-pipeline/pull/200)** - Allow different thread count per job
- **[#192](https://github.com/3DBAG/3dbag-pipeline/pull/192)** - Fix exe version reporting
- **[#174](https://github.com/3DBAG/3dbag-pipeline/pull/174)** - Updated copyrights and licenses
- **[#197](https://github.com/3DBAG/3dbag-pipeline/pull/197)** - Test that code locations load successfully
- **[#269](https://github.com/3DBAG/3dbag-pipeline/pull/269)** - Updated test data
- **[#148](https://github.com/3DBAG/3dbag-pipeline/pull/148)** - Added reference date configuration for BAG

### Other Updates
- Multiple Docker image updates and tool version bumps
- Formatting, logging improvements, and minor fixes
- Documentation updates
- Dependency upgrades
- Small bug fixes and typo corrections
- Configuration adjustments

### Docker images

The docker images for this release:
- `3dgi/3dbag-pipeline-dagster:2025.09.03`
- `3dgi/3dbag-pipeline-core:2025.09.03`
- `3dgi/3dbag-pipeline-floors-estimation:2025.09.03`
- `3dgi/3dbag-pipeline-party-walls:2025.09.03`

## [2024.12.16]

Release that produced the 3DBAG data set version 2024.12.16.

### Added
- Documentation for deploying the 3dbag-pipeline, contributor guidelines and the project layout.
- Docker-based deployment.
- CI pipeline for testing and docker image builds.

### Changed
- Major refactoring of the project structure for easier maintenance and deployment.

### Docker images

The docker images for this release:
- `3dgi/3dbag-pipeline-dagster:2024.12.16`
- `3dgi/3dbag-pipeline-core:2024.12.16`
- `3dgi/3dbag-pipeline-floors-estimation:2024.12.16`
- `3dgi/3dbag-pipeline-party-walls:2024.12.16`
