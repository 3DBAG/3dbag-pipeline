from dagster import AssetSelection, define_asset_job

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

job_deploy = define_asset_job(
    name="deploy",
    description="Deploy the Netherland data.",
    selection=AssetSelection.assets(["deploy", "release_tree"])
    | AssetSelection.assets(["deploy", "tile_index"])
    | AssetSelection.assets(["deploy", "dashboard_inputs"])
    | AssetSelection.assets(["deploy", "compressed_export"])
    | AssetSelection.assets(["deploy", "transfer_to_publication"])
    | AssetSelection.assets(["deploy", "webservice_publication"])
    | AssetSelection.assets(["deploy", "cjdb_publication"]),
)


job_release = define_asset_job(
    name="release",
    description="Perform the final steps for the 3DBAG release.",
    selection=AssetSelection.assets(["release", "publish_data"])
    | AssetSelection.assets(["release", "publish_webservices"])
    | AssetSelection.assets(["release", "publish_activation"]),
)


job_bundle = define_asset_job(
    name="bundle",
    description="Upload the selected edition without acquiring staging.",
    selection=AssetSelection.assets(
        *[
            ["deploy", name]
            for name in (
                "tile_index",
                "dashboard_inputs",
                "release_tree",
                "upload_bundle",
            )
        ]
    ),
)
