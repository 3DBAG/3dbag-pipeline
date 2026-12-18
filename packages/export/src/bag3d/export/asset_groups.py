from dagster import load_assets_from_package_module

from bag3d.export.assets import bundle, export

EXPORT = "export"
BUNDLE = "bundle"

all_assets = [
    *load_assets_from_package_module(export, key_prefix=EXPORT, group_name=EXPORT),
    *load_assets_from_package_module(bundle, key_prefix=BUNDLE, group_name=BUNDLE),
]
