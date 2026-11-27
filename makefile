SHELL := /bin/bash
.SHELLFLAGS := -ec

.DEFAULT_GOAL := help

include docker/.env

export COMPOSE_PROJECT_NAME := $(if $(COMPOSE_PROJECT_NAME),$(COMPOSE_PROJECT_NAME),bag3d-dev)

define newline


endef

MANIFEST_ENV := $(shell python3 scripts/manifest_versions.py env | tr '\n' ';')
$(eval $(subst ;,$(newline),$(MANIFEST_ENV)))
export BAG3D_PIPELINE_VERSION BAG3D_TOOLS_IMAGE BAG3D_TOOLS_IMAGE_TAG BAG3D_CORE_IMAGE \
	BAG3D_FLOORS_ESTIMATION_IMAGE BAG3D_PARTY_WALLS_IMAGE BAG3D_TERRAIN_IMAGE BAG3D_EXPORT_IMAGE \
	BAG3D_DAGSTER_IMAGE

.PHONY: help \
	docker_up docker_up_postgres docker_up_nobuild docker_dev docker_build docker_build_tools \
	docker_restart docker_restart_containers docker_down docker_down_rm docker_prune_cache \
	docker_volume_create docker_volume_create_data_postgresql docker_volume_create_data_pipeline \
	docker_volume_create_dagster_home docker_volume_create_dagster_postgresql \
	docker_volume_rm docker_volume_recreate \
	test test_coverage test_local_workspace test_report lint lint_fix \
	local_install_uv local_venv local_dev lock lock_upgrade \
	sync_versions

help:
	@echo "3dbag-pipeline - Available targets:"
	@echo ""
	@echo "Docker Management:"
	@echo "  docker_up                    Start all Docker services with build"
	@echo "  docker_up_postgres           Start only PostgreSQL (faster for small tests)"
	@echo "  docker_up_nobuild            Start services without rebuilding images"
	@echo "  docker_dev                   Start services with dev overrides"
	@echo "  docker_build                 Rebuild all Docker images without cache"
	@echo "  docker_build_tools           Build the manifest-pinned tools image"
	@echo "  docker_restart               Stop, recreate volumes, and start fresh"
	@echo "  docker_restart_containers    Restart running containers (keep volumes)"
	@echo "  docker_down                  Stop all services"
	@echo "  docker_down_rm               Stop and remove volumes/images"
	@echo "  docker_prune_cache           Prune Docker builder cache"
	@echo ""
	@echo "Testing:"
	@echo "  test                         Run unit tests (fast, offline, no Docker)"
	@echo "  test_coverage                Run tests with coverage report per package"
	@echo "  test_local_workspace         Load the local Dagster workspace in pytest"
	@echo "  test_report                  Parse and summarize test results"
	@echo ""
	@echo "Code Quality:"
	@echo "  lint                         Check formatting, style, and types"
	@echo "  lint_fix                     Apply automatic formatting and fixes"
	@echo ""
	@echo "Development:"
	@echo "  local_install_uv             Install uv package manager"
	@echo "  local_venv                   Create virtualenvs for all packages"
	@echo "  local_dev                    Start Dagster dev server locally (no Docker)"
	@echo "  lock                         Refresh package lockfiles"
	@echo "  lock_upgrade                 Upgrade dependencies in package lockfiles"
	@echo "  sync_versions                Synchronize package metadata from 3dbag-manifest.json"
	@echo ""

docker_volume_create_data_postgresql:
	docker volume create $(BAG3D_DOCKER_VOLUME_DATA_POSTGRESQL)
	docker run -d --name $(TEMP_CONTAINER) --mount source=$(BAG3D_DOCKER_VOLUME_DATA_POSTGRESQL),target=/data busybox sleep infinity
	docker exec $(TEMP_CONTAINER) mkdir -p /data/pgdata /data/pglog
	docker rm -f $(TEMP_CONTAINER)

docker_volume_create_data_pipeline:
	docker volume create $(BAG3D_DOCKER_VOLUME_DATA_PIPELINE)

docker_volume_create_dagster_home:
	docker volume create $(BAG3D_DOCKER_VOLUME_DAGSTER_HOME)
	docker run -d --name $(TEMP_CONTAINER) --mount source=$(BAG3D_DOCKER_VOLUME_DAGSTER_HOME),target=/opt/dagster/dagster_home busybox sleep infinity
	docker cp docker/dagster/dagster.yaml $(TEMP_CONTAINER):/opt/dagster/dagster_home/
	docker cp docker/dagster/workspace.yaml $(TEMP_CONTAINER):/opt/dagster/dagster_home/
	docker rm -f $(TEMP_CONTAINER)

docker_volume_create_dagster_postgresql:
	docker volume create $(BAG3D_DOCKER_VOLUME_DAGSTER_POSTGRESQL)

docker_volume_create: docker_volume_create_dagster_home docker_volume_create_dagster_postgresql docker_volume_create_data_postgresql docker_volume_create_data_pipeline

docker_volume_rm:
	docker volume rm -f $(BAG3D_DOCKER_VOLUME_DATA_POSTGRESQL)
	docker volume rm -f $(BAG3D_DOCKER_VOLUME_DATA_PIPELINE)
	docker volume rm -f $(BAG3D_DOCKER_VOLUME_DAGSTER_HOME)
	docker volume rm -f $(BAG3D_DOCKER_VOLUME_DAGSTER_POSTGRESQL)

docker_volume_recreate: docker_volume_rm docker_volume_create

docker_up_postgres:
	docker compose -p $(COMPOSE_PROJECT_NAME) -f docker/compose.yaml up -d --wait data-postgresql

docker_up:
	docker compose -p $(COMPOSE_PROJECT_NAME) -f docker/compose.yaml up -d

docker_up_nobuild:
	docker compose -p $(COMPOSE_PROJECT_NAME) -f docker/compose.yaml up -d --no-build

docker_dev:
	docker compose -p $(COMPOSE_PROJECT_NAME) -f docker/compose.yaml -f docker/compose.dev.yaml up -d

docker_build:
	docker compose -p $(COMPOSE_PROJECT_NAME) -f docker/compose.yaml build --no-cache

docker_build_tools:
	docker build \
		$$(python3 scripts/manifest_versions.py build-args | sed 's/^/--build-arg /') \
		--build-arg VERSION=$$(python3 scripts/manifest_versions.py value tools) \
		--tag $(BAG3D_TOOLS_IMAGE_TAG) \
		--file docker/tools/Dockerfile \
		.

docker_restart: docker_down docker_volume_recreate docker_up

docker_restart_containers:
	docker compose -p $(COMPOSE_PROJECT_NAME) -f docker/compose.yaml restart


docker_down:
	docker compose -p $(COMPOSE_PROJECT_NAME) down --remove-orphans

docker_down_rm:
	docker compose -p $(COMPOSE_PROJECT_NAME) down --volumes --remove-orphans --rmi local

docker_prune_cache:
	docker builder prune --filter type=exec.cachemount

test:
	@set -o pipefail; \
	FAILED=0; \
	uv --project packages/common run --locked pytest -m 'not integration' packages/common/tests/ -v || FAILED=1; \
	uv --project packages/core run --locked pytest -m 'not integration' packages/core/tests/ -v || FAILED=1; \
	uv --project packages/export run --locked pytest -m 'not integration' packages/export/tests/ -v || FAILED=1; \
	uv --project packages/floors_estimation run --locked pytest -m 'not integration' packages/floors_estimation/tests/ -v || FAILED=1; \
	uv --project packages/party_walls run --locked pytest -m 'not integration' packages/party_walls/tests/ -v || FAILED=1; \
	uv --project packages/terrain run --locked pytest -m 'not integration' packages/terrain/tests/ -v || FAILED=1; \
	uv --project packages/underpasses run --locked pytest -m 'not integration' packages/underpasses/tests/ -v || FAILED=1; \
	exit $$FAILED

test_coverage:
	@set -o pipefail; \
	FAILED=0; \
	uv --project packages/common run --locked coverage run --source=packages/common/src --data-file=.coverage.common -m pytest -m 'not integration' packages/common/tests/ -v || FAILED=1; \
	uv --project packages/core run --locked coverage run --source=packages/core/src --data-file=.coverage.core -m pytest -m 'not integration' packages/core/tests/ -v || FAILED=1; \
	uv --project packages/export run --locked coverage run --source=packages/export/src --data-file=.coverage.export -m pytest -m 'not integration' packages/export/tests/ -v || FAILED=1; \
	uv --project packages/floors_estimation run --locked coverage run --source=packages/floors_estimation/src --data-file=.coverage.floors_estimation -m pytest -m 'not integration' packages/floors_estimation/tests/ -v || FAILED=1; \
	uv --project packages/party_walls run --locked coverage run --source=packages/party_walls/src --data-file=.coverage.party_walls -m pytest -m 'not integration' packages/party_walls/tests/ -v || FAILED=1; \
	uv --project packages/terrain run --locked coverage run --source=packages/terrain/src --data-file=.coverage.terrain -m pytest -m 'not integration' packages/terrain/tests/ -v || FAILED=1; \
	uv --project packages/underpasses run --locked coverage run --source=packages/underpasses/src --data-file=.coverage.underpasses -m pytest -m 'not integration' packages/underpasses/tests/ -v || FAILED=1; \
	echo ""; \
	echo "=== Coverage per package ==="; \
	echo ""; \
	echo "--- common ---"; \
	uv --project packages/common run --locked coverage report --data-file=.coverage.common; \
	echo ""; \
	echo "--- core ---"; \
	uv --project packages/core run --locked coverage report --data-file=.coverage.core; \
	echo ""; \
	echo "--- export ---"; \
	uv --project packages/export run --locked coverage report --data-file=.coverage.export; \
	echo ""; \
	echo "--- floors_estimation ---"; \
	uv --project packages/floors_estimation run --locked coverage report --data-file=.coverage.floors_estimation; \
	echo ""; \
	echo "--- party_walls ---"; \
	uv --project packages/party_walls run --locked coverage report --data-file=.coverage.party_walls; \
	echo ""; \
	echo "--- terrain ---"; \
	uv --project packages/terrain run --locked coverage report --data-file=.coverage.terrain; \
	echo "--- underpasses ---"; \
	uv --project packages/underpasses run --locked coverage report --data-file=.coverage.underpasses; \
	exit $$FAILED

test_report:
	python3 scripts/parse_test_log.py

lint:
	@set -e; set -o pipefail; \
	echo "Manifest version check"; \
	python3 scripts/manifest_versions.py check; \
	echo "Format check"; \
	uv run --locked --only-group lint ruff format --check ./packages; \
	echo "Syntax and style"; \
	uv run --locked --only-group lint ruff check ./packages; \
	FAILED=0; \
	echo "Type check: common"; \
	uv --project packages/common run --locked pyright packages/common || FAILED=1; \
	echo "Type check: core"; \
	uv --project packages/core run --locked pyright packages/core || FAILED=1; \
	echo "Type check: export"; \
	uv --project packages/export run --locked pyright packages/export || FAILED=1; \
	echo "Type check: floors_estimation"; \
	uv --project packages/floors_estimation run --locked pyright packages/floors_estimation || FAILED=1; \
	echo "Type check: party_walls"; \
	uv --project packages/party_walls run --locked pyright packages/party_walls || FAILED=1; \
	echo "Type check: terrain"; \
	uv --project packages/terrain run --locked pyright --project packages/terrain || FAILED=1; \
	echo "Type check: underpasses"; \
	uv --project packages/underpasses run --locked pyright packages/underpasses || FAILED=1; \
	exit $$FAILED

lint_fix:
	uv run --locked --only-group lint ruff format ./packages
	uv run --locked --only-group lint ruff check --fix ./packages

local_install_uv:
	curl -LsSf https://astral.sh/uv/install.sh | sh

local_venv:
	uv sync
	uv --project packages/common sync
	uv --project packages/core sync
	uv --project packages/export sync
	uv --project packages/floors_estimation sync
	uv --project packages/party_walls sync
	uv --project packages/terrain sync
	uv --project packages/underpasses sync

test_local_workspace:
	uv --project packages/core run --no-sync python -m pytest --confcutdir=tests -v tests/test_local_workspace.py

local_dev:
	uv run dagster dev -w tests/dagster_home/workspace.yaml

lock_upgrade: UV_LOCK_FLAGS := --upgrade
lock lock_upgrade:
	for package in common core export floors_estimation party_walls terrain underpasses; do \
		uv --project packages/$$package lock $(UV_LOCK_FLAGS); \
	done

sync_versions:
	python3 scripts/manifest_versions.py sync
