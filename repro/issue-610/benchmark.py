"""Compare replayed labels with independently sourced dwelling and floor labels."""

import json
import sqlite3
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
from joblib import load

CLASSES = (
    "vrijstaand",
    "twee-onder-een-kap",
    "hoek",
    "tussen",
    "appartement",
)
DETACHED, SEMI, END, MID, APARTMENT = CLASSES
REPLAY_METADATA = {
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
}
EP_TYPES = {
    "vrijstaande woning": DETACHED,
    "twee-onder-één-kap": SEMI,
    "rijwoning hoek": END,
    "rijwoning tussen": MID,
    APARTMENT: APARTMENT,
    "flatwoning (overig)": APARTMENT,
    "maisonnette": APARTMENT,
    "galerijwoning": APARTMENT,
    "portiekwoning": APARTMENT,
}
ESRI_TYPES = {
    "vrijstaande woning": DETACHED,
    SEMI: SEMI,
    "twee-onder-één-kap": SEMI,
    "2-onder-1-kapwoning": SEMI,
    "hoekwoning": END,
    "tussen- of geschakelde woning": MID,
    "tussenwoning": MID,
    "tussenwoning/geschakeld": MID,
    APARTMENT: APARTMENT,
}
BAG_PLUS_TYPES = {
    "Vrijstaand gebouw": DETACHED,
    "Half vrijstaand gebouw": SEMI,
    "Kopgebouw": END,
    "Tussengebouw": MID,
}
TYPE_CODES = {SEMI: 0, DETACHED: 1, APARTMENT: 2, END: 3, MID: 4}
CASES = ("0363100012108961", "0363100012148793")


@dataclass(frozen=True)
class Evaluation:
    as_of: date
    archive_as_of: date
    bbox: tuple[float, float, float, float] | None = None
    baseline: Path | None = None


def read_strings(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def digits(series: pd.Series) -> pd.Series:
    return series.str.rsplit(".", n=1).str[-1]


def load_ep(
    source: Path, links: pd.DataFrame, archive: bool, as_of: date
) -> tuple[pd.DataFrame, dict]:
    if archive:
        ref = read_strings(source / "ep-2023.csv.gz")
        ref.columns = ["ep_pand", "vbo", "use", "type", "registered", "expires"]
    else:
        raw = read_strings(source / "ep-amsterdam.csv.gz")
        ref = raw[
            [
                "bagPandIds",
                "bagVerblijfsobjectId",
                "gebouwklasse",
                "gebouwtype",
                "registratiedatum",
                "metingGeldigTot",
            ]
        ].copy()
        ref.columns = ["ep_pand", "vbo", "use", "type", "registered", "expires"]
        ref["subtype"] = raw["gebouwsubtype"]
        if "berekeningstype" in raw:
            ref["nta8800"] = raw["berekeningstype"].str.contains(
                r"NTA\s*8800", case=False
            )
    cutoff = as_of.strftime("%Y%m%d")
    candidate = links.merge(ref, on="vbo", validate="one_to_many")
    candidate = candidate[
        (candidate["registered"].str.replace("-", "") <= cutoff)
        & (candidate["expires"].str.replace("-", "") >= cutoff)
        & candidate["registered"].ne("")
        & candidate["use"].eq("W")
    ].copy()
    candidate["exact"] = candidate["ep_pand"] == candidate["pand"]
    allowed = candidate["exact"] | candidate["ep_pand"].eq("")
    rejected_pand_link = int((~allowed).sum())
    candidate = candidate[allowed].copy()
    latest = candidate.groupby("vbo")["registered"].transform("max")
    candidate = candidate[candidate["registered"] == latest].copy()
    candidate["reference"] = candidate["type"].str.strip().str.casefold().map(EP_TYPES)
    unmapped = (
        candidate.loc[candidate["reference"].isna(), "type"].value_counts().to_dict()
    )
    conflicting_vbo = candidate.groupby("vbo")["type"].transform("nunique") > 1
    if "nta8800" in candidate:
        candidate["nta8800"] = candidate.groupby("vbo")["nta8800"].transform("min")
    valid = candidate[candidate["reference"].notna() & ~conflicting_vbo].copy()
    valid = valid.sort_values("exact", ascending=False).drop_duplicates("vbo")
    audit = {
        "nonmatching_or_multiple_pand_rows": rejected_pand_link,
        "vbos_with_conflicting_latest_rows": int(
            candidate.loc[conflicting_vbo, "vbo"].nunique()
        ),
        "unmapped_latest_dwellings_by_source_class": unmapped,
        "valid_exact_vbos": int(valid["exact"].sum()),
        "valid_vbo_only": int((~valid["exact"]).sum()),
    }
    if "subtype" in candidate:
        audit["combined_type_subtypes"] = (
            candidate.loc[
                candidate["type"].eq("Twee-onder-een-kap / rijwoning hoek"), "subtype"
            ]
            .value_counts()
            .to_dict()
        )
    return valid, audit


def collapse_ep(valid: pd.DataFrame, strict: bool) -> tuple[pd.DataFrame, int]:
    selected = valid.loc[valid["exact"]] if strict else valid
    distinct = selected.groupby("pand")["reference"].nunique()
    conflicting = distinct[distinct > 1].index
    return (
        selected.loc[
            ~selected["pand"].isin(conflicting), ["pand", "reference"]
        ].drop_duplicates("pand"),
        len(conflicting),
    )


def bootstrap_rate(
    match: pd.DataFrame,
    mask: np.ndarray,
    positive: np.ndarray,
    weights: np.ndarray,
) -> tuple[float, float]:
    count = np.bincount(match["block"], weights=mask * weights)
    totals = np.bincount(
        match["block"], weights=positive * weights, minlength=len(count)
    )
    present = count > 0
    count, totals = count[present], totals[present]
    if len(count) < 5:
        return (np.nan, np.nan)
    samples = np.random.default_rng(610).integers(
        0, len(count), size=(1000, len(count))
    )
    scores = totals[samples].sum(axis=1) / count[samples].sum(axis=1)
    return tuple(np.quantile(scores, [0.025, 0.975]))


def score(
    name: str,
    match: pd.DataFrame,
    policies: list[str],
) -> tuple[list[dict], list[dict], list[dict]]:
    scores, class_scores, matrix = [], [], []
    labels = match["reference"].to_numpy()
    weights = match["weight"].to_numpy() if "weight" in match else np.ones(len(match))
    all_rows = np.ones(len(match), dtype=bool)
    single = match["residential_vbos"].to_numpy() == 1
    multi = match["residential_vbos"].to_numpy() > 1
    baseline_correct = (match["staged_type"].to_numpy() == labels).astype(int)
    for policy in policies:
        predicted = match[policy].to_numpy()
        correct = predicted == labels
        change = correct.astype(int) - baseline_correct
        for group, mask in (
            ("all", all_rows),
            ("one_vbo", single),
            ("multiple_vbos", multi),
        ):
            if not np.any(mask):
                continue
            lower, upper = bootstrap_rate(match, mask, correct & mask, weights)
            delta_lower, delta_upper = bootstrap_rate(
                match, mask, change * mask, weights
            )
            scores.append(
                {
                    "reference": name,
                    "policy": policy,
                    "group": group,
                    "matched_pands": int(mask.sum()),
                    "correct_pands": int((correct & mask).sum()),
                    "gained_matches_vs_deployment": int(((change == 1) & mask).sum()),
                    "lost_matches_vs_deployment": int(((change == -1) & mask).sum()),
                    "missing_predictions": int(((predicted == "") & mask).sum()),
                    "agreement": np.average(correct[mask], weights=weights[mask]),
                    "ci_low": lower,
                    "ci_high": upper,
                    "delta_vs_staged": np.average(change[mask], weights=weights[mask]),
                    "delta_ci_low": delta_lower,
                    "delta_ci_high": delta_upper,
                }
            )
        for label in CLASSES:
            true_class, predicted_class = labels == label, predicted == label
            true_positive = true_class & predicted_class
            for metric, denominator in (
                ("recall", true_class),
                ("precision", predicted_class),
            ):
                if not np.any(denominator):
                    continue
                lower, upper = bootstrap_rate(
                    match, denominator, true_positive, weights
                )
                class_scores.append(
                    {
                        "reference": name,
                        "policy": policy,
                        "type": label,
                        "metric": metric,
                        "n": int(denominator.sum()),
                        "correct_pands": int(true_positive.sum()),
                        "rate": np.average(
                            true_positive[denominator], weights=weights[denominator]
                        ),
                        "ci_low": lower,
                        "ci_high": upper,
                    }
                )
        transitions = pd.DataFrame(
            {"ref": labels, "predicted": predicted, "weight": weights}
        )
        for (ref, prediction), group in transitions.groupby(["ref", "predicted"]):
            matrix.append(
                {
                    "reference": name,
                    "policy": policy,
                    "reference_type": ref,
                    "predicted_type": prediction,
                    "pands": len(group),
                    "weighted_pands": group["weight"].sum(),
                }
            )
    return scores, class_scores, matrix


def evaluate_floors(
    source: Path,
    replay: pd.DataFrame,
    bag_plus: pd.DataFrame,
    output: Path,
    policies: list[str],
    published_tile: pd.DataFrame | None,
) -> dict:
    features = pd.read_csv(source / "floor-features.csv.gz")
    ids = digits(features.pop("identificatie"))
    features.index = pd.Index(ids, name="pand")
    if not features.index.is_unique:
        raise ValueError("Floor model inputs must have one row per Pand.")
    types = replay.set_index("pand").reindex(features.index)
    in_cohort = types["staged_type"].notna()
    expected_codes = types["staged_type"].map(TYPE_CODES)
    mismatched_codes = int(
        (
            in_cohort
            & expected_codes.fillna(-1).ne(features["buildingtype"].fillna(-1))
        ).sum()
    )

    model = load(source / "floor-model.joblib")
    predictions = pd.DataFrame(
        {"staged_type": model.predict(features)}, index=features.index
    )
    for policy in policies[1:]:
        changed_type = types[policy].ne(types["staged_type"]) & types[policy].notna()
        changed_features = features.loc[changed_type].copy()
        changed_features["buildingtype"] = types.loc[changed_type, policy].map(
            TYPE_CODES
        )
        predictions[policy] = predictions["staged_type"]
        if not changed_features.empty:
            predictions.loc[changed_type, policy] = model.predict(changed_features)

    counts = bag_plus.set_index("pand")
    counts = counts.reindex(features.index)
    documented_count = pd.to_numeric(counts["aantalBouwlagen"], errors="coerce")
    highest = pd.to_numeric(counts["hoogsteBouwlaag"], errors="coerce")
    lowest = pd.to_numeric(counts["laagsteBouwlaag"], errors="coerce")
    documented_year = pd.to_numeric(counts["oorspronkelijkBouwjaar"], errors="coerce")
    comparable = (
        in_cohort
        & documented_count.gt(0)
        & counts["statusOmschrijving"].str.startswith("Pand in gebruik", na=False)
        & documented_year.eq(features["construction_year"])
    )
    above_ground = comparable & lowest.eq(0) & documented_count.eq(highest + 1)
    rows = []
    for policy in policies:
        raw = predictions[policy]
        rounded = raw.round()
        changed = types[policy].ne(types["staged_type"]) & types[policy].notna()
        for group, mask in (
            ("all_positive_same_year", comparable),
            ("ground_to_top_same_year", above_ground),
            ("ground_to_top_1_to_5", above_ground & documented_count.le(5)),
            ("type_changed_ground_to_top", above_ground & changed),
        ):
            error = (rounded - documented_count)[mask]
            baseline_error = (predictions["staged_type"].round() - documented_count)[
                mask
            ]
            rows.append(
                {
                    "policy": policy,
                    "group": group,
                    "matched_pands": int(mask.sum()),
                    "rounded_mae": error.abs().mean(),
                    "baseline_rounded_mae": baseline_error.abs().mean(),
                    "exact": (error == 0).mean(),
                    "within_one": (error.abs() <= 1).mean(),
                    "continuous_mae": (raw - documented_count)[mask].abs().mean(),
                    "rounded_predictions_changed_total": int(
                        (rounded != predictions["staged_type"].round()).sum()
                    ),
                    "published_values_changed_total": int(
                        (
                            rounded.where(rounded <= 5, -1)
                            != predictions["staged_type"]
                            .round()
                            .where(predictions["staged_type"].round() <= 5, -1)
                        ).sum()
                    ),
                    "model_input_types_changed_total": int(changed.sum()),
                    "error_decreased": int((error.abs() < baseline_error.abs()).sum()),
                    "error_increased": int((error.abs() > baseline_error.abs()).sum()),
                }
            )
    pd.DataFrame(rows).to_csv(output / "floor-comparison.csv", index=False)
    summary = {
        "model_rows": len(features),
        "model_rows_in_cohort": int(in_cohort.sum()),
        "mismatched_input_codes": mismatched_codes,
        "positive_municipal_count_same_year": int(comparable.sum()),
        "ground_to_top_count_same_year": int(above_ground.sum()),
        "cases": {
            pand: {
                "documented": int(documented_count.at[pand])
                if pd.notna(documented_count.at[pand])
                else None,
                "raw_predictions": predictions.loc[pand].round(5).to_dict(),
            }
            for pand in CASES
            if pand in features.index
        },
    }
    if published_tile is not None:
        archived = published_tile.join(predictions["staged_type"], on="pand")
        rounded = archived["staged_type"].round()
        published = rounded.where(rounded <= 5)
        summary["cityjson_tile_buildings"] = len(archived)
        summary["cityjson_tile_floor_mismatches"] = int(
            published.fillna(-1).ne(archived["published_floors"].fillna(-1)).sum()
        )
    return summary


def load_bag_plus(source: Path) -> pd.DataFrame:
    bag = read_strings(source / "amsterdam-bag-plus.csv.gz").rename(
        columns={"identificatie": "pand"}
    )
    frequency = bag.groupby("pand")["pand"].transform("size")
    return bag.loc[frequency == 1].copy()


def read_exports(
    source: Path,
    replay: pd.DataFrame,
) -> tuple[pd.DataFrame | None, dict | None]:
    csv_path = source / "cityjson-buildings.csv"
    geopackage = source / "tile.gpkg"
    if not csv_path.is_file() and not geopackage.is_file():
        return None, None
    if not csv_path.is_file() or not geopackage.is_file():
        raise ValueError(
            "An export comparison requires both the CityJSON extract and GeoPackage."
        )
    cityjson = pd.read_csv(
        csv_path,
        header=None,
        names=["pand", "position", "vbo_count", "published_floors"],
        dtype={"pand": str, "vbo_count": "Int64", "published_floors": "Int64"},
    )
    cityjson["pand"] = digits(cityjson["pand"])
    with sqlite3.connect(
        f"{geopackage.absolute().as_uri()}?immutable=1", uri=True
    ) as db:
        gpkg = pd.read_sql_query(
            """SELECT attribute__identificatie AS pand,
                      attribute__b3_gebouwpositie AS position,
                      attribute__b3_aantal_vbo AS vbo_count,
                      attribute__b3_bouwlagen AS published_floors
               FROM building_multisurface_lod0""",
            db,
            dtype={"vbo_count": "Int64", "published_floors": "Int64"},
        )
    gpkg["pand"] = digits(gpkg["pand"])
    formats = cityjson.merge(
        gpkg.drop_duplicates(),
        on="pand",
        how="outer",
        suffixes=("_cityjson", "_gpkg"),
        indicator=True,
        validate="one_to_one",
    )
    position_mismatch = (
        formats["position_cityjson"].fillna("").ne(formats["position_gpkg"].fillna(""))
    )
    count_mismatch = (
        formats["vbo_count_cityjson"]
        .fillna(-1)
        .ne(formats["vbo_count_gpkg"].fillna(-1))
    )
    floor_mismatch = (
        formats["published_floors_cityjson"]
        .fillna(-1)
        .ne(formats["published_floors_gpkg"].fillna(-1))
    )
    db_labels = cityjson.merge(
        replay[["pand", "staged_position", "staged_vbo_count"]],
        on="pand",
        how="left",
        indicator=True,
    )
    return cityjson, {
        "pands": len(formats),
        "cityjson_pands": len(cityjson),
        "without_both_formats": int(formats["_merge"].ne("both").sum()),
        "position_disagreements_between_formats": int(position_mismatch.sum()),
        "vbo_count_disagreements_between_formats": int(count_mismatch.sum()),
        "floor_disagreements_between_formats": int(floor_mismatch.sum()),
        "cityjson_pands_missing_in_database": int(db_labels["_merge"].ne("both").sum()),
        "cityjson_positions_differing_from_database": int(
            db_labels["position"]
            .fillna("")
            .ne(db_labels["staged_position"].fillna(""))
            .sum()
        ),
        "cityjson_vbo_counts_differing_from_database": int(
            db_labels["vbo_count"]
            .fillna(-1)
            .ne(
                pd.to_numeric(db_labels["staged_vbo_count"], errors="coerce").fillna(-1)
            )
            .sum()
        ),
    }


def main(source: Path, output: Path, settings: Evaluation) -> None:
    replay = read_strings(output / "replay.csv.gz")
    policies = [name for name in replay if name not in REPLAY_METADATA]
    replay["pand"] = digits(replay["pand_id"])
    replay["residential_vbos"] = replay["residential_vbos"].astype(int)
    replay[["x", "y"]] = replay[["x", "y"]].astype(float)
    block_xy = (replay[["x", "y"]] // 1000).astype(int).astype(str)
    replay["block"] = pd.factorize(block_xy["x"] + "/" + block_xy["y"])[0]
    cohort = replay.loc[
        replay["reconstruction"].eq("1") & replay["residential_vbos"].gt(0)
    ]
    if settings.bbox:
        west, south, east, north = settings.bbox
        cohort = cohort.loc[
            cohort["x"].between(west, east) & cohort["y"].between(south, north)
        ]
    cohort_before_baseline = len(cohort)
    if settings.baseline:
        previous = read_strings(settings.baseline / "footprints.csv.gz")
        previous = previous.loc[
            previous["in_reconstruction"].eq("t"),
            [
                "pand_id",
                "construction_year",
                "staged_position",
                "staged_vbo_count",
            ],
        ].copy()
        previous["residential_vbos"] = previous.pop("staged_vbo_count").astype(int)
        previous["baseline_deployed"] = (
            previous.pop("staged_position")
            .replace("rij", MID)
            .mask(previous["residential_vbos"].gt(1), APARTMENT)
        )
        cohort = cohort.merge(
            previous,
            on=["pand_id", "construction_year", "residential_vbos"],
            validate="one_to_one",
        )
        policies.append("baseline_deployed")
    if cohort.empty:
        raise ValueError("No residential Pand records in the scoring cohort.")
    links = read_strings(source / "residential-links.csv.gz")
    links["pand"] = digits(links["pand_id"])
    links["vbo"] = digits(links["vbo_id"])
    links = links.loc[
        links["pand_refs"].eq("1") & links["pand"].isin(cohort["pand"]), ["pand", "vbo"]
    ].drop_duplicates()
    links = links.loc[~links["vbo"].duplicated(keep=False)]

    audits, refs, case_refs = {}, {}, {}
    ep_sources = [(f"EP Amsterdam {settings.as_of.year}", False, settings.as_of)]
    if (source / "ep-2023.csv.gz").is_file():
        ep_sources.append(
            (f"EP archive {settings.archive_as_of.year}", True, settings.archive_as_of)
        )
    for name, archive, as_of in ep_sources:
        valid, audit = load_ep(source, links, archive, as_of)
        for strict in (True, False):
            collapsed, conflicts = collapse_ep(valid, strict)
            method = "paired IDs" if strict else "including VBO-only"
            ref_name = f"{name}, {method}"
            refs[ref_name] = collapsed
            audit[f"conflicting_pands_{method}"] = conflicts
        if "nta8800" in valid:
            nta, conflicts = collapse_ep(valid.loc[valid["nta8800"]], strict=True)
            refs[f"{name}, NTA 8800, paired IDs"] = nta
            audit["conflicting_nta8800_pands_paired_IDs"] = conflicts
        case_refs[name] = valid.loc[
            valid["pand"].isin(CASES), ["pand", "reference", "exact", "registered"]
        ].to_dict("records")
        audits[name] = audit

    bag_plus = load_bag_plus(source)
    bag = cohort[["pand", "construction_year"]].merge(
        bag_plus, on="pand", validate="one_to_one"
    )
    bag = bag[bag["construction_year"].eq(bag["oorspronkelijkBouwjaar"])].copy()
    bag["reference"] = bag["liggingOmschrijving"].map(BAG_PLUS_TYPES)
    bag.loc[bag["typeWoonobject"].eq("Meerdere woningen"), "reference"] = APARTMENT
    bag_valid = bag["typeWoonobject"].isin(("Eén woning", "Meerdere woningen"))
    refs["Amsterdam BAG Plus"] = bag.loc[
        bag_valid & bag["reference"].notna(), ["pand", "reference"]
    ]
    municipality_labels = refs["Amsterdam BAG Plus"].set_index("pand")["reference"]
    case_refs["Amsterdam BAG Plus"] = bag.loc[
        bag["pand"].isin(CASES),
        ["pand", "reference", "liggingOmschrijving", "typeWoonobject"],
    ].to_dict("records")

    esri = read_strings(source / "esri-sample.csv")
    esri["weight"] = esri["sample_weight"].astype(float)
    esri["reference"] = (
        esri["Woningtypering"].str.strip().str.casefold().map(ESRI_TYPES)
    )
    esri = esri.rename(columns={"identificatie": "pand"})
    esri_sample = esri[esri["weight"].gt(0)].copy()
    unrecognized = esri_sample.loc[
        esri_sample["reference"].isna(), "Woningtypering"
    ].value_counts()
    esri_single = esri_sample.drop_duplicates("pand", keep=False)
    esri_join = esri_single.merge(
        cohort[["pand", "construction_year"]], on="pand", validate="one_to_one"
    )
    esri_valid = esri_join["reference"].notna() & esri_join["bouwjaar"].eq(
        esri_join["construction_year"]
    )
    refs["Esri stratified sample"] = esri_join.loc[
        esri_valid, ["pand", "reference", "weight"]
    ]
    audits["Esri"] = {
        "sample_pands": int(esri_sample["pand"].nunique()),
        "duplicate_pands": int(
            esri_sample.loc[
                esri_sample["pand"].duplicated(keep=False), "pand"
            ].nunique()
        ),
        "sample_pands_without_mapped_type_by_source_label": unrecognized.to_dict(),
        "same_year_mapped_pands": int(esri_valid.sum()),
        "weighted_match_coverage": (
            float(esri_join.loc[esri_valid, "weight"].sum() / esri_join["weight"].sum())
            if not esri_join.empty
            else None
        ),
    }
    case_refs["Esri"] = esri.loc[
        esri["pand"].isin(CASES), ["pand", "Woningtypering"]
    ].to_dict("records")

    scores, class_scores, matrix = [], [], []
    coverage, disagreements = {}, []
    for name, ref in refs.items():
        match = cohort.merge(ref, on="pand", validate="one_to_one")
        coverage[name] = {
            "pands": len(match),
            "spatial_blocks": int(match["block"].nunique()),
            "one_vbo": int(match["residential_vbos"].eq(1).sum()),
            "multiple_vbo": int(match["residential_vbos"].gt(1).sum()),
            "by_staged_class": match["staged_type"].value_counts().to_dict(),
        }
        if match.empty:
            continue
        source_scores, source_classes, source_matrix = score(name, match, policies)
        scores.extend(source_scores)
        class_scores.extend(source_classes)
        matrix.extend(source_matrix)
        different = match.loc[
            match["staged_type"].ne(match["reference"]),
            [
                "pand_id",
                "residential_vbos",
                "reference",
                "staged_type",
                "original_report",
                "residential_buffered_groups_wall_count",
                "residential_wall_3m",
                "residential_1m_neighbors",
                "residential_1m_intersecting_neighbors",
            ],
        ].copy()
        different["amsterdam_bag_plus"] = digits(different["pand_id"]).map(
            municipality_labels
        )
        different.insert(0, "dataset", name)
        disagreements.append(different)
    if not scores:
        raise ValueError(
            "No reference dataset has usable matches in the scoring cohort."
        )
    pd.concat(disagreements, ignore_index=True).to_csv(
        output / "dwelling-disagreements.csv.gz",
        index=False,
    )
    for filename, rows in (
        ("dwelling-agreement.csv", scores),
        ("dwelling-by-class.csv", class_scores),
        ("dwelling-confusion.csv", matrix),
    ):
        pd.DataFrame(rows).to_csv(output / filename, index=False)
    published_tile, export_checks = read_exports(source, replay)
    floors = None
    if (source / "floor-model.joblib").is_file():
        floors = evaluate_floors(
            source, cohort, bag_plus, output, policies, published_tile
        )
    summary = {
        "as_of": settings.as_of.isoformat(),
        "archive_as_of": settings.archive_as_of.isoformat(),
        "bbox_rd": settings.bbox,
        "cohort_before_baseline": cohort_before_baseline,
        "scoring_pands": len(cohort),
        "baseline_snapshot": str(settings.baseline) if settings.baseline else None,
        "coverage": coverage,
        "reference_audits": audits,
        "cases": case_refs,
        "floor_model": floors,
        "export_checks": export_checks,
    }
    (output / "benchmark-summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
