"""Render a concise Markdown summary from the benchmark outputs."""

import json
from pathlib import Path

import pandas as pd

POLICY_TITLES = {
    "staged_type": "Deployment",
    "baseline_deployed": "Previous deployment",
    "original_report": "Wijklabels",
    "residential_buffered_groups_wall_count": "Buffered groups + 1 m count",
    "residential_wall_3m": "Shared 3 m rule",
}


def percentage(value: float) -> str:
    return f"{value:.2%}" if pd.notna(value) else "—"


def write_report(output: Path, metadata: dict) -> None:
    results = json.loads(
        (output / "benchmark-summary.json").read_text(encoding="utf-8")
    )
    replay = json.loads((output / "replay-summary.json").read_text(encoding="utf-8"))
    agreement = pd.read_csv(output / "dwelling-agreement.csv")
    classes = pd.read_csv(output / "dwelling-by-class.csv")
    heading = (
        f"# Housing-type quality for {metadata.get('release', 'the supplied snapshot')}"
    )
    lines = [
        heading,
        "",
        (
            f"EP-Online labels valid on **{results['as_of']}**. "
            f"The scoring cohort contains **{results['scoring_pands']:,}** residential BAG buildings."
        ),
        "",
    ]
    if results["bbox_rd"]:
        bounds = ", ".join(map(str, results["bbox_rd"]))
        lines += [
            f"The scoring bounds are `{bounds}` (RD). Replay uses the full staging footprint extract.",
            "",
        ]
    if results["baseline_snapshot"]:
        lines += [
            (
                f"The paired comparison retained {results['scoring_pands']:,} of "
                f"{results['cohort_before_baseline']:,} current Pand records by matching Pand ID, "
                "construction year and residential VBO count across snapshots."
            ),
            "",
        ]
    policies = [name for name in POLICY_TITLES if name in agreement["policy"].values]
    headers = [
        "Reference",
        "Matched Pand records",
        *(POLICY_TITLES[name] for name in policies),
    ]
    lines += [
        "## Agreement by reference",
        "",
        "The table covers buildings with one residential VBO. Esri rates use the sample weights.",
        "",
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---", *["---:"] * (len(headers) - 1)]) + " |",
    ]
    single = agreement.loc[agreement["group"].eq("one_vbo")]
    for name in results["coverage"]:
        rows = single.loc[single["reference"].eq(name)].set_index("policy")
        count = int(rows["matched_pands"].iloc[0]) if not rows.empty else 0
        values = [
            percentage(rows.at[policy, "agreement"]) if policy in rows.index else "—"
            for policy in policies
        ]
        lines.append("| " + " | ".join([name, f"{count:,}", *values]) + " |")
    lines += [
        "",
        (
            "See the [complete agreement table](dwelling-agreement.csv) for all cohort sizes, replay variants "
            "and 95% spatial block intervals. The rates measure agreement on matched records in this area."
        ),
        "",
    ]
    reference = next(
        (
            name
            for name in results["coverage"]
            if "NTA 8800" in name and results["coverage"][name]["pands"]
        ),
        None,
    )
    if reference is None:
        reference = next(
            (
                name
                for name in results["coverage"]
                if name.startswith("EP Amsterdam")
                and name.endswith("paired IDs")
                and results["coverage"][name]["pands"]
            ),
            None,
        )
    if reference is not None:
        selected = classes.loc[
            classes["reference"].eq(reference) & classes["policy"].eq("staged_type")
        ]
        table = selected.pivot(index="type", columns="metric", values="rate")
        lines += [
            "## Deployment precision and recall",
            "",
            f"{reference}. Precision is the share of assigned labels that agree. Recall is the share of reference labels found.",
            "",
            "| Label | Precision | Recall |",
            "| --- | ---: | ---: |",
        ]
        for label, row in table.iterrows():
            lines.append(
                f"| `{label}` | {percentage(row.get('precision'))} | {percentage(row.get('recall'))} |"
            )
        lines.append("")
    lines += [
        "## Pipeline and export checks",
        "",
        f"- **{replay['eligible_pands_with_null_type']:,}** residential buildings in reconstruction input received a null position.",
        f"- **{replay['reconstruction_mismatches']:,}** buildings differed in position or dwelling count between classification and reconstruction input.",
        (
            f"- The 3 m replay differed from the deployed position for **{replay['position_replay_mismatches']:,}** buildings. "
            f"The deployed dwelling count differed from the BAG extracts for **{replay['vbo_count_replay_mismatches']:,}** buildings."
        ),
    ]
    if exports := results["export_checks"]:
        lines.append(
            f"- In tile `{metadata.get('tile') or 'supplied export tile'}`, CityJSON and GeoPackage disagreed on "
            f"the position for **{exports['position_disagreements_between_formats']:,}** buildings and "
            f"the dwelling count for **{exports['vbo_count_disagreements_between_formats']:,}** of {exports['pands']:,} buildings."
        )
    if floors := results["floor_model"]:
        lines.append(
            f"- The floor replay evaluated {floors['model_rows']:,} rows. "
            f"{floors['ground_to_top_count_same_year']:,} had comparable municipal floor counts in the scoring area. "
            "See the [floor comparison](floor-comparison.csv), including the output sensitivity to each label policy."
        )
    if replay["cases"]:
        lines += [
            "",
            "## Reported buildings",
            "",
            "| BAG Pand | Deployment | Shared 3 m rule |",
            "| --- | --- | --- |",
        ]
        for pand, variants in replay["cases"].items():
            # The replay summary compares the deployment separately from historical rules.
            actual = variants["deployed"]["type"] or "null"
            candidate = variants["residential_wall_3m"]["type"] or "null"
            lines.append(
                f"| `{pand.rsplit('.', 1)[-1]}` | `{actual}` | `{candidate}` |"
            )
        if (output / "reported-buildings.png").is_file():
            lines += [
                "",
                "![Aerial photo with the reported BAG footprints](reported-buildings.png)",
            ]
    lines += [
        "",
        (
            "[Per-class metrics](dwelling-by-class.csv) · [Confusion matrices](dwelling-confusion.csv) · "
            "[Disagreements by Pand](dwelling-disagreements.csv.gz) · [Reference audits](benchmark-summary.json) · "
            "[Replay checks](replay-summary.json)"
        ),
        "",
    ]
    if metadata:
        lines += ["[Input snapshot provenance and checksums](sources.json)", ""]
    (output / "report.md").write_text("\n".join(lines), encoding="utf-8")
