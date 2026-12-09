# Independent LoD tile layouts

This fixture contains two synthetic buildings. Both have a flat roof at LoDs
1.2 and 1.3 and a roof with an extra peak vertex at LoD 2.2. The script runs
Tyler with a small grid cell size and quadtree capacity so the effect can be
seen with two features. Its input copy and all outputs live in a temporary directory.

Run from the repository root using the Tyler image pinned for the staging replay.

```sh
docker run --rm --network none -v "$PWD/repro/issue-574:/mre:ro" \
  docker.io/3dgi/tyler@sha256:cf0858cdb4d0facb2c13007a1c24997a0567ca5021d5044f08155b638ae07192 \
  sh /mre/reproduce.sh
```

With the same Tyler executable on `PATH`, run `sh repro/issue-574/reproduce.sh`.

| Format and LoD selection | Written tile IDs |
|---|---|
| OBJ 1.2 and 1.3, independently | `1-0-0`, `1-2-2` |
| OBJ 2.2 | `2-0-0`, `2-3-3` |
| 3D Tiles 1.2, 1.3 and 2.2, independently | Same IDs as the corresponding OBJ run |
| CityJSON and GeoPackage, all LoDs in one run per format | `2-0-0`, `2-3-3` |

The OBJ LoD 1.2 tree counted 12 vertices at its root, and LoD 2.2 counted 14.
The finer subdivision keeps both buildings exportable at LoD 2.2 but gives
them different tile IDs. 3D Tiles has the same layout differences and
publishes a manifest per LoD. The distribution groups OBJ files by the same
tile ID, so a change in ID affects which LoDs end up together. CityJSON and
GeoPackage use the same multi-LoD filters. The pipeline converts IFC from
CityJSON and retains those tile IDs without building another tree.
