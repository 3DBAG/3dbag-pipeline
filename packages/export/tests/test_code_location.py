import os
import subprocess
import sys

import pytest
from bag3d.common.resources.files import TilesDirResource
from pydantic import ValidationError


@pytest.mark.parametrize("name", ["", ".", "..", "tile/subdir", "/tiles", "a b"])
def test_tiles_dir_rejects_names_tyler_cannot_use(name):
    with pytest.raises(ValidationError, match="Use a tiles directory name"):
        TilesDirResource(name=name)


def test_code_location_import_fresh_process():
    """Ensure the export job resolves without DagsterInvalidDefinitionError.

    Uses a subprocess to avoid conftest.py side-effects that pre-register Dagster types,
    masking import-order conflicts.
    """
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
from dagster import AssetKey, RunConfig, asset, materialize
from bag3d.common.resources import resource_defs
from bag3d.common.resources.executables import CjconvertResource
from bag3d.export.code_location import defs
from bag3d.common.resources.files import TilesDirResource

graph = defs.resolve_asset_graph()
quadtree_key = AssetKey(('export', 'merged_quadtree'))
cityjson_key = AssetKey(('export', 'reconstruction_output_cityjson'))
gpkg_key = AssetKey(('export', 'reconstruction_output_gpkg'))
obj_key = AssetKey(('export', 'reconstruction_output_obj'))
ifc_key = AssetKey(('export', 'reconstruction_output_ifc'))
assert graph.get(quadtree_key).parent_keys == {cityjson_key}
assert graph.get(AssetKey(('export', 'geopackage'))).parent_keys == {quadtree_key, gpkg_key}
for conversion in (gpkg_key, obj_key, ifc_key):
    assert graph.get(conversion).parent_keys == {quadtree_key, cityjson_key}
    assert defs.get_assets_def(conversion).op.pool == 'export_conversion'
assert defs.get_assets_def(cityjson_key).op.pool == 'tyler'
for conversion in (gpkg_key, obj_key):
    assert 'cjconvert' in defs.get_assets_def(conversion).required_resource_keys
lods = ('lod12', 'lod13', 'lod22')
tilesets = {AssetKey(('export', f'reconstruction_output_3dtiles_{lod}')) for lod in lods}
index_parents = graph.get(AssetKey(('export', 'export_index'))).parent_keys
assert index_parents == {quadtree_key, cityjson_key, gpkg_key, obj_key, ifc_key}
assert tilesets <= graph.get(AssetKey(('export', 'compressed_tiles_validation'))).parent_keys
identity_key = AssetKey(('export', 'release_identity'))
metadata_key = AssetKey(('export', 'metadata'))
validation_key = AssetKey(('export', 'compressed_tiles_validation'))
for consumer in (cityjson_key, validation_key, *tilesets):
    assert identity_key in graph.get(consumer).parent_keys
    assert metadata_key not in graph.get(consumer).parent_keys
assert validation_key in graph.get(metadata_key).parent_keys
tree = AssetKey(("bundle", "release_tree"))
assert {metadata_key, identity_key, AssetKey(("bundle", "tile_index")), AssetKey(("bundle", "dashboard_inputs"))} <= graph.get(tree).parent_keys
assert graph.get(AssetKey(("bundle", "upload_bundle"))).parent_keys == {tree, identity_key}
assert {key.path[0] for key in graph.materializable_asset_keys} == {"export", "bundle"}
assert {"publication_server", "publication_db"}.isdisjoint(defs.resources)
repo = defs.get_repository_def()
repo.load_all_definitions()
assert {job.name for job in repo.get_all_jobs() if not job.name.startswith("__")} == {"export", "bundle"}
bundle = defs.resolve_job_def("bundle")
assert {node.name for node in bundle.nodes} == {"upload_bundle", "dashboard_inputs", "tile_index", "release_tree"}
job = defs.resolve_job_def('export')
assert job.executor_def.name == 'multi_or_in_process_executor'

@asset
def directory_name(tiles_dir: TilesDirResource) -> str:
    return tiles_dir.name

assert defs.resources['tiles_dir'] is resource_defs['tiles_dir']
resources = {'tiles_dir': resource_defs['tiles_dir']}
result = materialize([directory_name], resources=resources)
assert result.output_for_node('directory_name') == 'tiles'
result = materialize(
    [directory_name],
    resources=resources,
    run_config=RunConfig(resources={'tiles_dir': TilesDirResource(name='t')}),
)
assert result.output_for_node('directory_name') == 't'

@asset
def converter_path(cjconvert: CjconvertResource) -> str:
    return cjconvert.exe_cjconvert

result = materialize(
    [converter_path],
    resources={'cjconvert': resource_defs['cjconvert']},
    run_config=RunConfig(resources={'cjconvert': CjconvertResource(exe_cjconvert='/custom/cjconvert')}),
)
assert result.output_for_node('converter_path') == '/custom/cjconvert'
""",
        ],
        env={**os.environ, "DAGSTER_DEPLOYMENT": "default"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, (
        f"Importing bag3d.export.code_location failed:\n{result.stderr}"
    )
