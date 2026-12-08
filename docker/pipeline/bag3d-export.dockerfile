ARG TOOLS_IMAGE=scratch
FROM rust:1.97.1-bookworm AS rust-toolchain

FROM ${TOOLS_IMAGE} AS cjconvert-build
ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline
# Source revision of the Tyler image pinned in 3dbag-manifest.json.
ARG CJCONVERT_TYLER_REV=282966047c4d3e816474aad9e58c5f8ee3d0fea7

COPY --from=rust-toolchain /usr/local/cargo /usr/local/cargo
COPY --from=rust-toolchain /usr/local/rustup /usr/local/rustup
ENV CARGO_HOME=/usr/local/cargo RUSTUP_HOME=/usr/local/rustup
ENV PATH=/usr/local/cargo/bin:$PATH
ENV PKG_CONFIG_PATH=$BAG3D_PIPELINE_LOCATION/tools/lib/pkgconfig

RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    apt-get update && apt-get install -y --no-install-recommends build-essential cmake pkg-config

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo install --locked --git https://github.com/3DGI/tyler.git \
    --rev "$CJCONVERT_TYLER_REV" cityjson-convert --bin cjconvert --root /opt/cjconvert

FROM ${TOOLS_IMAGE} AS develop
ARG VERSION=develop
ARG BAG3D_PIPELINE_LOCATION=/opt/3dbag-pipeline

LABEL org.opencontainers.image.authors="Balázs Dukai <balazs.dukai@3dgi.nl>"
LABEL org.opencontainers.image.vendor="3DBAG"
LABEL org.opencontainers.image.title="3dbag-pipeline-export"
LABEL org.opencontainers.image.description="The export workflow package of the 3dbag-pipeline. Image for building the pipeline packages."
LABEL org.opencontainers.image.version=$VERSION
LABEL org.opencontainers.image.licenses="(MIT OR Apache-2.0)"

WORKDIR $BAG3D_PIPELINE_LOCATION

ENV UV_PROJECT_ENVIRONMENT=$VIRTUAL_ENV
ENV BAG3D_MANIFEST_PATH=$BAG3D_PIPELINE_LOCATION/3dbag-manifest.json
ENV EXE_PATH_CJCONVERT=$BAG3D_PIPELINE_LOCATION/tools/bin/cjconvert

COPY --from=cjconvert-build /opt/cjconvert/bin/cjconvert $EXE_PATH_CJCONVERT
RUN "$EXE_PATH_CJCONVERT" --version

COPY ./3dbag-manifest.json $BAG3D_PIPELINE_LOCATION/

# Install only third-party dependencies (layer cached by lock/pyproject content)
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=./packages/export/uv.lock,target=$BAG3D_PIPELINE_LOCATION/packages/export/uv.lock \
    --mount=type=bind,source=./packages/export/pyproject.toml,target=$BAG3D_PIPELINE_LOCATION/packages/export/pyproject.toml \
    --mount=type=bind,source=./packages/common/pyproject.toml,target=$BAG3D_PIPELINE_LOCATION/packages/common/pyproject.toml \
    uv sync \
    --frozen \
    --all-extras \
    --no-install-project \
    --no-install-package bag3d-common \
    --project $BAG3D_PIPELINE_LOCATION/packages/export \
    --python $VIRTUAL_ENV/bin/python

COPY packages/common $BAG3D_PIPELINE_LOCATION/packages/common
COPY packages/export $BAG3D_PIPELINE_LOCATION/packages/export

# Install the workflow package and the bag3d-common package in editable mode
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync \
    --frozen \
    --all-extras \
    --project $BAG3D_PIPELINE_LOCATION/packages/export \
    --python $VIRTUAL_ENV/bin/python

# Run dagster gRPC server on port 4003
EXPOSE 4003

# CMD allows this to be overridden from run launchers or executors that want
# to run other commands against your repository
CMD ["dagster", "code-server", "start", "-h", "0.0.0.0", "-p", "4003", "-m", "bag3d.export.code_location"]
