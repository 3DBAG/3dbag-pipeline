"""Replay housing-type rules on the exported staging footprints."""

import argparse
import csv
import gzip
import json
from collections import Counter
from pathlib import Path

import numpy as np
import shapely
from scipy.sparse import coo_array
from scipy.sparse.csgraph import connected_components
from shapely import STRtree

DETACHED = "vrijstaand"
SEMI = "twee-onder-een-kap"
END = "hoek"
MID = "tussen"
APARTMENT = "appartement"
CASES = (
    "NL.IMBAG.Pand.0363100012108961",
    "NL.IMBAG.Pand.0363100012148793",
)


def read_extract(path: Path) -> list[dict[str, str]]:
    with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def pairs(geometries: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    left, right = STRtree(geometries).query(geometries, predicate="intersects")
    keep = left < right
    return left[keep], right[keep]


def pair_keys(edges: tuple[np.ndarray, np.ndarray], count: int) -> np.ndarray:
    return edges[0] * count + edges[1]


def classify(
    cluster_edges: tuple[np.ndarray, np.ndarray],
    degree_edges: tuple[np.ndarray, np.ndarray],
    scope: np.ndarray,
    residential_vbos: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    size = len(scope)
    left, right = cluster_edges
    keep = scope[left] & scope[right]
    graph = coo_array(
        (np.ones(keep.sum(), dtype=np.int8), (left[keep], right[keep])),
        shape=(size, size),
    ).tocsr()
    _, component = connected_components(graph, directed=False, return_labels=True)
    cluster_size = np.bincount(component)[component]

    left, right = degree_edges
    keep = scope[left] & scope[right]
    degree = np.bincount(np.concatenate((left[keep], right[keep])), minlength=size)
    labels = np.select(
        [cluster_size == 1, cluster_size == 2, degree == 1, degree > 1],
        [DETACHED, SEMI, END, MID],
        default="",
    ).astype(object)
    labels[residential_vbos == 0] = ""
    return labels, cluster_size, degree


def boundary_contacts(
    footprints: np.ndarray,
    edge: tuple[np.ndarray, np.ndarray],
    buffer_m: float = 0.10,
) -> tuple[np.ndarray, np.ndarray]:
    left, right = edge
    a, b = footprints[left], footprints[right]
    near_a = shapely.length(
        shapely.intersection(
            shapely.boundary(a), shapely.buffer(b, buffer_m, quad_segs=8)
        )
    )
    near_b = shapely.length(
        shapely.intersection(
            shapely.boundary(b), shapely.buffer(a, buffer_m, quad_segs=8)
        )
    )
    overlap = shapely.area(shapely.intersection(a, b))
    smaller_area = np.minimum(shapely.area(a), shapely.area(b))
    return np.minimum(near_a, near_b), overlap <= 0.10 * smaller_area


def select_edges(
    edges: tuple[np.ndarray, np.ndarray],
    keep: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    return edges[0][keep], edges[1][keep]


def compute_replay(
    footprints: np.ndarray,
    filtered: np.ndarray,
    vbos: np.ndarray,
    experiments: bool = False,
) -> tuple[
    dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]], dict[str, int], np.ndarray
]:
    exact = pairs(footprints)
    buffered = pairs(shapely.buffer(footprints, 0.10, quad_segs=8))
    all_pands = np.ones(len(footprints), dtype=bool)
    residential = vbos > 0
    contact, overlap_ok = boundary_contacts(footprints, buffered)
    close_wall = select_edges(buffered, (contact >= 1.0) & overlap_ok)
    long_wall = select_edges(buffered, (contact >= 3.0) & overlap_ok)
    close_5cm = pairs(shapely.buffer(footprints, 0.025, quad_segs=8))
    close_10cm = pairs(shapely.buffer(footprints, 0.05, quad_segs=8))
    policies = {
        "staging_replay": (buffered, exact, filtered),
        "raw_all_mixed": (buffered, exact, all_pands),
        "raw_residential_mixed": (buffered, exact, residential),
        "original_report": (exact, exact, residential),
        "residential_buffered_groups_wall_count": (buffered, close_wall, residential),
        "filtered_exact": (exact, exact, filtered),
        "buffer_5cm": (close_5cm, close_5cm, filtered),
        "buffer_10cm": (close_10cm, close_10cm, filtered),
        "buffer_20cm": (buffered, buffered, filtered),
        "wall_filtered": (close_wall, close_wall, filtered),
        "wall_residential": (close_wall, close_wall, residential & filtered),
        "residential_wall_1m": (close_wall, close_wall, residential),
        "residential_wall_3m": (long_wall, long_wall, residential),
    }
    if experiments:
        opened = shapely.intersection(
            footprints,
            shapely.buffer(
                shapely.buffer(footprints, -1.5, join_style="mitre"),
                1.5,
                join_style="mitre",
            ),
        )
        trimmed = np.where(shapely.is_empty(opened), footprints, opened)
        trim_contact, trim_overlap = boundary_contacts(trimmed, buffered)
        trim_wall = select_edges(buffered, (trim_contact >= 1.0) & trim_overlap)
        a, b = STRtree(footprints).query(footprints, predicate="dwithin", distance=0.35)
        wider = select_edges((a, b), a < b)
        wide_contact, wide_overlap = boundary_contacts(footprints, wider, 0.35)
        wide_wall = select_edges(wider, (wide_contact >= 3.0) & wide_overlap)
        policies.update(
            residential_count_3m=(buffered, long_wall, residential),
            residential_trim_1m=(trim_wall, trim_wall, residential),
            residential_wall_35cm_3m=(wide_wall, wide_wall, residential),
        )

    left, right = buffered
    both_filtered = filtered[left] & filtered[right]
    newly_connected = ~np.isin(
        pair_keys(buffered, len(footprints)), pair_keys(exact, len(footprints))
    )
    both_residential = residential[left] & residential[right]
    ex_left, ex_right = exact
    contact = shapely.intersection(footprints[ex_left], footprints[ex_right])
    point_only = (shapely.length(contact) == 0) & (shapely.area(contact) == 0)
    both_filtered_exact = filtered[ex_left] & filtered[ex_right]
    wall_left, wall_right = close_wall
    exact_walls = (
        residential[wall_left]
        & residential[wall_right]
        & np.isin(
            pair_keys(close_wall, len(footprints)), pair_keys(exact, len(footprints))
        )
    )
    exact_wall_counts = np.bincount(
        np.concatenate((wall_left[exact_walls], wall_right[exact_walls])),
        minlength=len(footprints),
    )
    diagnostics = {
        "exact_edges_filtered": int(np.count_nonzero(both_filtered_exact)),
        "point_only_exact_edges_filtered": int(
            np.count_nonzero(both_filtered_exact & point_only)
        ),
        "buffered_only_edges_filtered": int(
            np.count_nonzero(both_filtered & newly_connected)
        ),
        "buffered_only_edges_both_residential_filtered": int(
            np.count_nonzero(both_filtered & newly_connected & both_residential)
        ),
        "wall_edges_filtered": int(
            np.count_nonzero(filtered[wall_left] & filtered[wall_right])
        ),
    }
    results = {
        name: classify(cluster, degree, scope, vbos)
        for name, (cluster, degree, scope) in policies.items()
    }
    if experiments:
        labels, size, degree = results["residential_buffered_groups_wall_count"]
        left, right = buffered
        is_pair = (labels[left] == SEMI) & (labels[right] == SEMI)
        a, b = select_edges(buffered, is_pair)
        areas = shapely.area(footprints)
        dissimilar = np.minimum(areas[a], areas[b]) < (2 / 3) * np.maximum(
            areas[a], areas[b]
        )
        a, b = select_edges((a, b), dissimilar)
        abstained = labels.copy()
        abstained[np.concatenate((a, b))] = ""
        results["residential_semi_area_gate"] = (abstained, size, degree)
    return results, diagnostics, exact_wall_counts


def main(source: Path, output: Path, experiments: bool = False) -> None:
    rows = read_extract(source / "footprints.csv.gz")
    links = read_extract(source / "residential-links.csv.gz")
    counts = Counter(pand for pand, _ in {(r["pand_id"], r["vbo_id"]) for r in links})
    ids = [row["pand_id"] for row in rows]
    if len(set(ids)) != len(ids):
        raise ValueError("The classifier replay requires unique BAG Pand IDs.")
    vbos = np.array([counts[pand_id] for pand_id in ids], dtype=int)
    filtered = np.array([row["in_filtered"] == "t" for row in rows])
    in_reconstruction = np.array([row["in_reconstruction"] == "t" for row in rows])
    staged_position = np.array([row["staged_position"] for row in rows], dtype=object)
    reconstructed_position = np.array(
        [row["reconstruction_position"] for row in rows], dtype=object
    )
    staged_counts = np.array([int(row["staged_vbo_count"] or -1) for row in rows])
    reconstructed_counts = np.array(
        [int(row["reconstruction_vbo_count"] or -1) for row in rows]
    )
    footprints = shapely.from_wkb([bytes.fromhex(row["footprint_wkb"]) for row in rows])
    if not np.all(shapely.is_valid(footprints)):
        raise ValueError("The footprint extract contains invalid geometry.")
    result, diagnostics, exact_wall_counts = compute_replay(
        footprints, filtered, vbos, experiments
    )
    positions_3m = result["residential_wall_3m"][0]
    normalized_position = np.where(staged_position == "rij", MID, staged_position)
    position_mismatches = np.count_nonzero(
        filtered & (positions_3m != normalized_position)
    )
    # Dwelling references and the floor model group multi-dwelling buildings.
    stored = np.where(staged_counts > 1, APARTMENT, normalized_position)
    result = {
        name: (np.where(vbos > 1, APARTMENT, position), size, degree)
        for name, (position, size, degree) in result.items()
    }
    compare = in_reconstruction & (vbos > 0)
    summary = {
        "shapely": shapely.__version__,
        "geos": shapely.geos_version_string,
        "raw_pands": len(ids),
        "filtered_pands": int(filtered.sum()),
        "reconstruction_pands": int(in_reconstruction.sum()),
        "residential_pands_in_reconstruction": int(compare.sum()),
        "single_vbo_pands_in_reconstruction": int((compare & (vbos == 1)).sum()),
        "raw_residential_pands_excluded": int(np.count_nonzero(~filtered & (vbos > 0))),
        "eligible_pands_with_null_type": int(
            np.count_nonzero(compare & (staged_position == ""))
        ),
        "nonresidential_pands_with_type": int(
            np.count_nonzero(in_reconstruction & (vbos == 0) & (staged_position != ""))
        ),
        "position_replay_mismatches": int(position_mismatches),
        "vbo_count_replay_mismatches": int(
            np.count_nonzero(filtered & (staged_counts != vbos))
        ),
        "reconstruction_mismatches": int(
            np.count_nonzero(
                in_reconstruction
                & (
                    (staged_position != reconstructed_position)
                    | (staged_counts != reconstructed_counts)
                )
            )
        ),
        "counts": dict(Counter(stored[in_reconstruction])),
        "reconstruction_bbox_rd": [
            float(value)
            for value in shapely.total_bounds(footprints[in_reconstruction])
        ],
        "edges": diagnostics,
        "changes": {
            name: int(np.count_nonzero(compare & (values[0] != stored)))
            for name, values in result.items()
        },
        "missing_labels": {
            name: int(np.count_nonzero(compare & (values[0] == "")))
            for name, values in result.items()
        },
        "isolated_changes": {
            step: int(
                np.count_nonzero(compare & (result[before][0] != result[after][0]))
            )
            for step, before, after in (
                ("include_filtered_out_footprints", "staging_replay", "raw_all_mixed"),
                (
                    "only_residential_neighbors",
                    "raw_all_mixed",
                    "raw_residential_mixed",
                ),
                ("use_exact_clustering", "raw_residential_mixed", "original_report"),
            )
        },
        "cases": {
            pand_id: {
                "deployed": {"type": stored[index]},
                **{
                    name: {
                        "type": label[index],
                        "size": int(size[index]),
                        "degree": int(degree[index]),
                    }
                    for name, (label, size, degree) in result.items()
                },
            }
            for pand_id in CASES
            if pand_id in ids
            for index in (ids.index(pand_id),)
        },
    }
    centroids = shapely.centroid(footprints)
    with gzip.open(
        output / "replay.csv.gz", "wt", encoding="utf-8", newline=""
    ) as stream:
        writer = csv.writer(stream)
        writer.writerow(
            [
                "pand_id",
                "x",
                "y",
                "construction_year",
                "residential_vbos",
                "reconstruction",
                "residential_1m_neighbors",
                "residential_1m_intersecting_neighbors",
                "staged_position",
                "staged_vbo_count",
                "staged_type",
                *result,
            ]
        )
        for i, row in enumerate(rows):
            writer.writerow(
                [
                    ids[i],
                    centroids[i].x,
                    centroids[i].y,
                    row["construction_year"],
                    vbos[i],
                    int(in_reconstruction[i]),
                    result["residential_buffered_groups_wall_count"][2][i],
                    exact_wall_counts[i],
                    staged_position[i],
                    row["staged_vbo_count"],
                    stored[i],
                    *(values[0][i] for values in result.values()),
                ]
            )
    (output / "replay-summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--experiments", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    main(args.source, args.output, args.experiments)
