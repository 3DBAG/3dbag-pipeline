# Docker

The sample docker compose file (`docker/compose.yaml`) contains a multi-container setup for running the 3dbag-pipeline in a dockerized environment.
The setup contains:

- multiple dagster services (prefix `dagster_`), 
- one service for each workflow package (prefix `bag3d_`), 
- a database for pipeline generated data (prefix `data_`),
- external, named volumes that store the data for the pipeline,
- a network.

The tests that are run on GitHub Actions use this configuration.

## Docker images

All Docker image versions and external tool-image digests are declared in
[`3dbag-manifest.json`](../3dbag-manifest.json). The Compose Make targets resolve
their image references from that file; image-tag overrides are not supported.

[`3dgi/3dbag-pipeline-tools`](https://hub.docker.com/r/3dgi/3dbag-pipeline-tools)

The 3dbag-pipeline calls several tools in a subprocess, e.g. roofer, tyler, gdal, pdal etc.
We maintain a builder image in `docker/tools/Dockerfile` with all of these tools installed,
and use it as a base image for building the images of the workflow packages (`core`, `floors_estimation`, `party_walls`).

If you need to add a new tool to be used in the pipeline you can one of the following : 

1. If there is a image available for the tool you can make sure it is used when building the `3dbag-pipeline-tools` image by making the necessary modifications in the `docker/tools/Dockerfile` (as it is done for example for tyler)
2. If no image is available, you should update the `tools-build.sh` and `tools-test.sh` files which are used when building the `3dbag-pipeline-tools` image. You should also modify the command in `docker/tools/Dockerfile` to ensure the new tools are installed.

To change any tools-image input, update the relevant manifest entry and assign a new
`images.tools.version` (use `YYYY.MM.DD.N` when more than one tools image is released
on a day). Dispatch **Build Tools Candidate** from `develop` with the full commit
SHA and its same-repository branch ref. The workflow requires an unused candidate tag for the build fingerprint.
Pin the digest from the successful run summary
with `python3 scripts/manifest_versions.py set-tools-image-digest DIGEST --expected-version VERSION`
and commit it in the tools-changing PR.

Integration validates the exact develop merge-queue SHA and reports the tools
image it deploys. If a queue combination changes the tools inputs, dispatch the
candidate workflow with that queue ref and SHA, then update the PR pin. To rerun
integration manually before promotion, dispatch **Test Integration** with the
current queue ref and its exact SHA. Compose and pipeline builds pull by
`repository@digest`.

For rollout, configure the GitHub `tools-candidate` environment for deployments
from protected `develop` only. Put the candidate repository's write credentials
in the environment as `TOOLS_CANDIDATE_DOCKER_HUB_USERNAME` and
`TOOLS_CANDIDATE_DOCKER_HUB_ACCESS_TOKEN`. Restrict registry writers and make
candidate and release tags immutable. After the candidate passes Gilfoyle
integration against freshly generated tiles, enable `TOOLS_IMAGE_PROMOTION=true`.
Use **Publish Images Tools** on `develop` to promote a tested pin that merged
while promotion was disabled. Keep previous digests available and revert
coupled pipeline changes and their tools pins together.

The build fingerprint includes the tools Dockerfile, its local copy sources
(including the embedded smoke-test script), the context ignore rules, effective
build arguments, the target platform, and base and source image digests.
Integration's deployment trigger also includes Python code, manifests, and
other Docker configuration because those changes can affect the deployed
pipeline. Those triggers can schedule an integration run without a tools build.


[`3dgi/3dbag-pipeline-core`](https://hub.docker.com/r/3dgi/3dbag-pipeline-core) 

Contains the `core` package, based on `3dgi/3dbag-pipeline-tools`. 
The image contains all build dependencies for installing the python project, so that it is possible to develop the code in a container.
The Dockerfile is `docker/pipeline/bag3d-core.dockerfile`.

[`3dgi/3dbag-pipeline-floors-estimation`](https://hub.docker.com/r/3dgi/3dbag-pipeline-floors-estimation) 

Contains the `floors_estimation` package, based on `3dgi/3dbag-pipeline-tools`. 
The image contains all build dependencies for installing the python project, so that it is possible to develop the code in a container.
The Dockerfile is `docker/pipeline/bag3d-floors-estimation.dockerfile`.

[`3dgi/3dbag-pipeline-party-walls`](https://hub.docker.com/r/3dgi/3dbag-pipeline-party-walls)

Contains the `party_walls` package, based on `3dgi/3dbag-pipeline-tools`. 
The image contains all build dependencies for installing the python project, so that it is possible to develop the code in a container.
The Dockerfile is `docker/pipeline/bag3d-party-walls.dockerfile`.

[`3dgi/3dbag-pipeline-dagster`](https://hub.docker.com/r/3dgi/3dbag-pipeline-dagster)

Image for running the dagster webserver and daemon.
The Dockerfile is `docker/dagster/Dockerfile`.

The `terrain` workflow runs in its own `bag3d-terrain` code-server service on
port 4005, using `docker/pipeline/bag3d-terrain.dockerfile`. It is included in
`make docker_dev` and the Docker workspace, with source mounts for live editing.
The webserver and daemon mount `docker/dagster/workspace.yaml` directly so a
previously created Dagster-home volume cannot retain an outdated location list.

## How to run the services

To run the services in `docker/compose.yaml`, do the following steps.

Download the test data files.

```shell
make download
```

Create the docker volumes and copy the test data file into the volumes.

```shell
make docker_volume_create
```

Build the docker images and start the services.

```shell
make docker_up
```

To only start the postgres database with the test data, run:

```shell
make docker_up_postgres
```

Finally, remove the volumes, containers and images created in previous steps.

```shell
make docker_down_rm
```

Rebuild the images, volumes and restart the services.

~~~shell
make docker_restart
~~~

## Running with integration fixtures

The branch provides an opt-in integration-data mode that runs against a validated,
read-only snapshot instead of downloading source datasets. The snapshot is generated
by the `integration_data` job and consumed by fixture adapter assets.

Set `BAG3D_INTEGRATION_DATA_HOST_DIR` to the directory containing the snapshot, then
start the stack with the integration overlay:

~~~shell
export BAG3D_INTEGRATION_DATA_HOST_DIR=/path/to/integration-data
docker compose \
  -f docker/compose.yaml \
  -f docker/compose.integration-data.yaml up -d
~~~

The overlay sets `BAG3D_INPUT_MODE=integration_data` and mounts the snapshot at
`/data/volume/integration-data` as read-only. The Dagster schedule
`integration_data_monthly` is installed but stopped by default; enable it only when
the snapshot should be refreshed.

## Live streetlidar

Production sets `BAG3D_STREETLIDAR_DIR=/data/pointcloud/streetlidar` in its environment
file. The existing `/data:/data` mount exposes the directory to core and
underpasses, alongside AHN's `/data/pointcloud`; no dedicated overlay is needed.
For other deployments, configure the source path in ordinary deployment storage
and set `BAG3D_STREETLIDAR_DIR` accordingly. Fixture deployments use their
snapshot instead. See [streetlidar datasets](../docs/streetlidar.md).
