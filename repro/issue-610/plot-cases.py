"""Plot the reported BAG footprints over the 2026 PDOK aerial image."""

import csv
import gzip
import sys
from pathlib import Path

from matplotlib import image
from matplotlib import pyplot as plt
from shapely import box, from_wkb
from shapely.ops import nearest_points

BOUNDS = (119752, 484025, 119794, 484063)
CASES = {
    "0363100012108961": ("…08961", "#f7e847", (7, -21)),
    "0363100012148793": ("…48793", "#7cf2ff", (11, 12)),
}


def main(source: Path, output: Path) -> None:
    scene = box(*BOUNDS)
    footprints = {}
    with gzip.open(
        source / "footprints.csv.gz", "rt", encoding="utf-8", newline=""
    ) as stream:
        for row in csv.DictReader(stream):
            geometry = from_wkb(bytes.fromhex(row["footprint_wkb"]))
            if geometry.intersects(scene):
                footprints[row["pand_id"].rsplit(".", 1)[-1]] = geometry

    fig, ax = plt.subplots(figsize=(6, 5.7), layout="constrained")
    west, south, east, north = BOUNDS
    ax.imshow(
        image.imread(source / "aerial-case.png", format="jpeg"),
        extent=(west, east, south, north),
    )
    for pand, geometry in footprints.items():
        color = CASES[pand][1] if pand in CASES else "#ffffff"
        for member in (
            geometry.geoms if geometry.geom_type == "MultiPolygon" else (geometry,)
        ):
            ax.plot(
                *member.exterior.xy,
                color=color,
                linewidth=1.6 if pand in CASES else 0.6,
            )
    for pand, (label, color, offset) in CASES.items():
        center = footprints[pand].centroid
        ax.annotate(
            label,
            (center.x, center.y),
            xytext=offset,
            textcoords="offset points",
            color=color,
            fontsize=11,
            weight="bold",
            bbox={
                "boxstyle": "round,pad=0.25",
                "facecolor": "#142128",
                "edgecolor": "none",
            },
        )
    a, b = nearest_points(*(footprints[pand] for pand in CASES))
    ax.annotate(
        f"{a.distance(b) * 100:.1f} cm BAG gap",
        xy=((a.x + b.x) / 2, (a.y + b.y) / 2),
        xytext=(-87, 12),
        textcoords="offset points",
        color="white",
        fontsize=9,
        arrowprops={"arrowstyle": "->", "color": "white"},
        bbox={
            "boxstyle": "round,pad=0.25",
            "facecolor": "#142128",
            "edgecolor": "none",
        },
    )
    ax.plot([west + 2, west + 7], [south + 2, south + 2], color="white", lw=2)
    ax.text(west + 4.5, south + 2.45, "5 m", color="white", ha="center", size=8)
    ax.text(
        east - 1,
        south + 1.5,
        "PDOK / Beeldmateriaal 2026 · BAG staging",
        color="white",
        ha="right",
        size=7,
        backgroundcolor="#142128",
    )
    ax.set(xlim=(west, east), ylim=(south, north))
    ax.set_axis_off()
    fig.savefig(output / "reported-buildings.png", dpi=180)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
