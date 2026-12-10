# These required image references are injected from 3dbag-manifest.json.
# `scratch` keeps the Dockerfile valid for static checks when they are omitted.
ARG UV_IMAGE=scratch
ARG TYLER_IMAGE=scratch
ARG CJCONVERT_IMAGE=scratch
ARG TYLER_DB_IMAGE=scratch
ARG ROOFER_IMAGE=scratch
ARG CJVAL_IMAGE=scratch

FROM ${UV_IMAGE} AS uv-source
FROM ${TYLER_IMAGE} AS tyler-source
FROM ${CJCONVERT_IMAGE} AS cjconvert-source
FROM ${TYLER_DB_IMAGE} AS tyler-db-source
FROM ${ROOFER_IMAGE} AS roofer-source
FROM ${CJVAL_IMAGE} AS cjval-source

FROM node:24.15.0-bookworm-slim AS cesium-validator-source

WORKDIR /validator
RUN apt-get update && apt-get install -y --no-install-recommends python3 make g++ && \
    rm -rf /var/lib/apt/lists/*
COPY docker/tools/3d-tiles-validator/package*.json ./
RUN --mount=type=cache,target=/root/.npm \
    npm_config_nodedir=/usr/local npm ci --omit=dev --no-audit --no-fund

FROM ubuntu:24.04 AS dependencies

ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

RUN --mount=target=/var/lib/apt/lists,type=cache,sharing=locked \
    --mount=target=/var/cache/apt,type=cache,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean && \
    apt-get -y update && \
    apt-get -y install \
      bash make ninja-build gcc g++ cmake git wget \
      libxinerama-dev libxcursor-dev xorg-dev libglu1-mesa-dev pkg-config \
      autoconf-archive autoconf libtool curl unzip zip bzip2 tar

RUN --mount=target=/var/lib/apt/lists,type=cache,sharing=locked \
    --mount=target=/var/cache/apt,type=cache,sharing=locked \
    rm -f /etc/apt/apt.conf.d/docker-clean && \
    apt-get -y install libgeos-dev libgeos++-dev sqlite3 \
    libsqlite3-dev libtiff-dev libproj-dev libproj25 libpq5 libpq-dev libpqxx-dev \
    libgeotiff-dev nlohmann-json3-dev openssh-client openssl ca-certificates \
    libxml++2.6-dev parallel libeigen3-dev libcgal-dev build-essential libboost-all-dev\
    libspatialite-dev libspatialite8t64 spatialite-bin \
    pipx

COPY --from=uv-source /uv /bin/uv
RUN uv python install 3.12

RUN mkdir -p $BAG3D_PIPELINE_LOCATION/tools


FROM dependencies AS tools
ARG JOBS=4
ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

COPY ./tools-build.sh $BAG3D_PIPELINE_LOCATION
WORKDIR $BAG3D_PIPELINE_LOCATION/tools

ARG PROJ_VERSION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-build.sh \
    --dir $BAG3D_PIPELINE_LOCATION/tools \
    --build-proj \
    --jobs $JOBS \
    --clean

ARG GDAL_VERSION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-build.sh \
    --dir $BAG3D_PIPELINE_LOCATION/tools \
    --build-gdal \
    --jobs $JOBS \
    --clean

ARG PDAL_VERSION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-build.sh \
    --dir $BAG3D_PIPELINE_LOCATION/tools \
    --build-pdal \
    --jobs $JOBS \
    --clean

ARG LASTOOLS_VERSION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-build.sh \
    --dir $BAG3D_PIPELINE_LOCATION/tools \
    --build-lastools \
    --jobs $JOBS \
    --clean

ARG VAL3DITY_VERSION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-build.sh \
    --dir $BAG3D_PIPELINE_LOCATION/tools \
    --build-val3dity \
    --jobs $JOBS \
    --clean

ARG CJIO_VERSION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-build.sh \
    --dir $BAG3D_PIPELINE_LOCATION/tools \
    --build-cjio \
    --clean

ENV GDAL_DATA=$BAG3D_PIPELINE_LOCATION/tools/share/gdal
ENV PROJ_DATA=$BAG3D_PIPELINE_LOCATION/tools/share/proj
RUN echo $BAG3D_PIPELINE_LOCATION/tools/lib >> /etc/ld.so.conf.d/3dbag-pipeline-tools.conf && \
    ldconfig && \
    apt-get -y remove \
      make ninja-build gcc g++ cmake wget autoconf-archive autoconf libtool curl && \
    apt-get -y clean && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/* $HOME/.cache/*


FROM tools AS dagster

ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

# Activate the virtual environment
ENV VIRTUAL_ENV=$BAG3D_PIPELINE_LOCATION/venv
ENV PATH=$VIRTUAL_ENV/bin:$PATH
# Set DAGSTER_HOME, because the dagster grpc server needs it
ENV DAGSTER_HOME=/opt/dagster/dagster_home/

RUN mkdir -p $DAGSTER_HOME && \
    touch $DAGSTER_HOME/dagster.yaml

# Create a virtual environment, otherwise python complains
RUN uv venv --python 3.12 $VIRTUAL_ENV
# Install packages into the virtual environment
COPY docker/tools/requirements.txt .
RUN --mount=type=cache,mode=0755,target=/root/.cache/uv uv pip install -r requirements.txt


FROM dagster AS tyler
ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

COPY --from=tyler-source /lib/ /tyler/lib/
COPY --from=tyler-source /lib64/ /tyler/lib64/
COPY --from=tyler-source /usr/ /tyler/usr/
COPY --from=tyler-source /usr/local/bin/tyler $BAG3D_PIPELINE_LOCATION/tools/bin/tyler
# Include Dutch transformation grids
COPY --from=tyler-source /usr/local/share/proj/nl_nsgi_nlgeo2018.tif $PROJ_DATA/nl_nsgi_nlgeo2018.tif
COPY --from=tyler-source /usr/local/share/proj/nl_nsgi_rdtrans2018.tif $PROJ_DATA/nl_nsgi_rdtrans2018.tif

COPY --from=tyler-db-source /lib/ /tyler/lib/
COPY --from=tyler-db-source /lib64/ /tyler/lib64/
COPY --from=tyler-db-source /usr/ /tyler/usr/
COPY --from=tyler-db-source /usr/local/bin/tyler-db $BAG3D_PIPELINE_LOCATION/tools/bin/tyler-db

RUN echo /tyler/usr/local/lib >> /etc/ld.so.conf.d/tyler.conf; \
    echo /tyler/lib >> /etc/ld.so.conf.d/tyler.conf; \
    echo /tyler/lib64 >> /etc/ld.so.conf.d/tyler.conf; \
    ldconfig


FROM tyler AS cjval

ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

COPY --from=cjval-source /usr/local/bin/cjval $BAG3D_PIPELINE_LOCATION/tools/bin/cjval


FROM cjval AS cjconvert

ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

COPY --from=cjconvert-source /usr/local/bin/cjconvert $BAG3D_PIPELINE_LOCATION/tools/libexec/cjconvert
COPY --from=cjconvert-source /usr/local/share/proj/ $BAG3D_PIPELINE_LOCATION/tools/share/cjconvert/proj/

RUN printf '%s\n' '#!/bin/sh' 'tools_dir=$(dirname "$0")/..' \
      'unset PROJ_LIB' 'export PROJ_DATA="$tools_dir/share/cjconvert/proj"' 'exec "$tools_dir/libexec/cjconvert" "$@"' \
      > "$BAG3D_PIPELINE_LOCATION/tools/bin/cjconvert" && chmod +x "$BAG3D_PIPELINE_LOCATION/tools/bin/cjconvert"

COPY --from=cesium-validator-source /usr/local/bin/node $BAG3D_PIPELINE_LOCATION/tools/libexec/node
COPY --from=cesium-validator-source /validator/node_modules $BAG3D_PIPELINE_LOCATION/tools/libexec/3d-tiles-validator/node_modules
RUN printf '%s\n' '#!/bin/sh' 'tools_dir=$(dirname "$0")/..' \
      'exec "$tools_dir/libexec/node" "$tools_dir/libexec/3d-tiles-validator/node_modules/3d-tiles-validator/build/main" "$@"' \
      > "$BAG3D_PIPELINE_LOCATION/tools/bin/3d-tiles-validator" && \
    chmod +x "$BAG3D_PIPELINE_LOCATION/tools/bin/3d-tiles-validator"
ENV EXE_PATH_3D_TILES_VALIDATOR=$BAG3D_PIPELINE_LOCATION/tools/bin/3d-tiles-validator


FROM cjconvert AS roofer
ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

# Roofer's Nix loader and runtime dependencies require this exact store path.
COPY --from=roofer-source /nix/store/ /nix/store/
COPY --from=roofer-source /bin/roofer $BAG3D_PIPELINE_LOCATION/tools/bin/roofer-nix

# Keep Roofer's bundled GDAL/PROJ resources separate from the Ubuntu tools.
RUN printf '%s\n' '#!/bin/sh' \
      'unset PROJ_DATA PROJ_LIB GDAL_DATA GDAL_DRIVER_PATH LD_LIBRARY_PATH' \
      'exec "$(dirname "$0")/roofer-nix" "$@"' \
      > "$BAG3D_PIPELINE_LOCATION/tools/bin/roofer" && \
    chmod +x "$BAG3D_PIPELINE_LOCATION/tools/bin/roofer"


FROM roofer AS test-tools
ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

COPY ./tools-test.sh $BAG3D_PIPELINE_LOCATION
RUN bash $BAG3D_PIPELINE_LOCATION/tools-test.sh --dir $BAG3D_PIPELINE_LOCATION/tools

# Apply the mutable tools-image version label last so bumping it never busts build cache.
ARG VERSION=latest
LABEL org.opencontainers.image.authors="Balázs Dukai <balazs.dukai@3dgi.nl>"
LABEL org.opencontainers.image.vendor="3DBAG"
LABEL org.opencontainers.image.title="3dbag-pipeline-tools"
LABEL org.opencontainers.image.description="Builder image for building the 3dbag-pipeline workflow images, also containing all the external tools that are required by the pipeline (roofer, GDAL etc.). Plus, it contains the dagster packages and the virtual environment for running a dagster grpc server for the workflow packages."
LABEL org.opencontainers.image.version=$VERSION
LABEL org.opencontainers.image.licenses="(MIT OR Apache-2.0)"
