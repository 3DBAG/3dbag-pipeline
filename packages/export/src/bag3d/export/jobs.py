from dagster import AssetSelection, define_asset_job

from bag3d.export.asset_groups import BUNDLE

job_export = define_asset_job(
    name="export",
    description="Export the Netherlands distribution tiles and 3D Tiles after floors estimation.",
    selection=AssetSelection.assets(["export", "feature_evaluation"])
    | AssetSelection.assets(["export", "export_index"])
    | AssetSelection.assets(["export", "release_identity"])
    | AssetSelection.assets(["export", "metadata"])
    | AssetSelection.assets(["export", "reconstruction_output_cityjson"])
    | AssetSelection.assets(["export", "reconstruction_output_ifc"])
    | AssetSelection.assets(["export", "reconstruction_output_gpkg"])
    | AssetSelection.assets(["export", "merged_quadtree"])
    | AssetSelection.assets(["export", "reconstruction_output_obj"])
    | AssetSelection.assets(["export", "geopackage"])
    | AssetSelection.assets(["export", "compressed_tiles"])
    | AssetSelection.assets(["export", "compressed_tiles_validation"])
    | AssetSelection.assets(["export", "reconstruction_output_3dtiles_lod12"])
    | AssetSelection.assets(["export", "reconstruction_output_3dtiles_lod13"])
    | AssetSelection.assets(["export", "reconstruction_output_3dtiles_lod22"]),
)

job_bundle = define_asset_job(
    name="bundle",
    description="Upload the selected edition without acquiring staging.",
    selection=AssetSelection.groups(BUNDLE),
)
