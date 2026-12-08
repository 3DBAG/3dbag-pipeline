#!/bin/sh
set -eu

fixture=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
cp -R "$fixture/input" "$scratch/input"

run_tyler() {
    output=$1
    shift
    tyler --qtree-capacity=6 --grid-cellsize=20 --tiles-dir=tiles \
        --output="$scratch/$output" --debug-dump-grid "$@" "$scratch/input"
}

for lod in 1.2 1.3 2.2; do
    suffix=lod${lod%.*}${lod#*.}
    run_tyler "obj-$suffix" --format=obj --object-type=BuildingPart \
        --lod-building-part="$lod" --output-suffix="$suffix"
    run_tyler "3dtiles-$suffix" --format=3dtiles --object-type=BuildingPart \
        --lod-building-part="$lod" --include-parent-attributes
done

run_tyler cityjson --format=cityjson --lod-building=0 \
    --lod-building-part=1.2 --lod-building-part=1.3 --lod-building-part=2.2
run_tyler gpkg --format=gpkg --gpkg-split-lod --gpkg-include-semantics \
    --gpkg-include-hierarchy --lod-building=0 --lod-building-part=1.2 \
    --lod-building-part=1.3 --lod-building-part=2.2

for output in obj-lod12 obj-lod13 obj-lod22 3dtiles-lod12 3dtiles-lod13 3dtiles-lod22 cityjson gpkg; do
    find "$scratch/$output/tiles" -type f -print | sed -nE \
        's#.*/([0-9]+-[0-9]+-[0-9]+)(-lod(12|13|22))?\.(obj|glb|city\.json|gpkg)$#\1#p' \
        | LC_ALL=C sort > "$scratch/$output.ids"
    printf '%-14s %s\n' "$output" "$(paste -sd ' ' "$scratch/$output.ids")"
done

cmp "$scratch/obj-lod12.ids" "$scratch/obj-lod13.ids"
if cmp -s "$scratch/obj-lod12.ids" "$scratch/obj-lod22.ids"; then
    printf '%s\n' "Expected LoD 2.2 to generate different tiles" >&2
    exit 1
fi
cmp "$scratch/cityjson.ids" "$scratch/gpkg.ids"
for suffix in lod12 lod13 lod22; do
    cmp "$scratch/obj-$suffix.ids" "$scratch/3dtiles-$suffix.ids"
done
