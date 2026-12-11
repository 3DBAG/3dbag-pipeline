# Rerun the dwelling-type quality evaluation

Use a completed **Amsterdam-area staging run**. Finish the classifier and reconstruction-input assets before taking the snapshot. Include the floor and export stages if you want to check those outputs. The two commands below read the deployment and public reference services, then produce a local Markdown report and CSVs. They do not materialize Dagster assets or alter the database.

## Set up

From this directory, create a Python 3.12 environment. The snapshot command also needs SSH access to the staging host, including Docker access there for the staging containers. Fetching fresh references requires internet access.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

For floor inference, install `requirements-floors.txt` instead. Its scikit-learn version matches the deployment used for issue #610. The archived model was serialized with 1.9.0 and produces a version warning when loaded in the deployment's 1.9.1 environment. If the deployed model changes, match its Python and library versions. Only run floor inference on a model taken from a trusted deployment.

You can also use the pipeline's existing virtual environments. Run `evaluate.py` with the floors-estimation Python and pass `--geometry-python /absolute/path/to/packages/party_walls/.venv/bin/python` for Shapely and plotting. `snapshot.py` uses only the standard library.

## Snapshot a deployment and evaluate it

```sh
.venv/bin/python snapshot.py .runs/current/inputs \
  --host gilfoyle --project b3d-stg --as-of 2026-12-11

.venv/bin/python evaluate.py .runs/current/inputs .runs/current/results
```

Set `--as-of` to the date used to decide which EP-Online registrations are valid. The command discovers the release ID from the running deployment. Pass `--release stg_6ecbe2eb`, for example, to require a specific release. Choose a new directory for each snapshot and evaluation.

The snapshot includes the active BAG footprints, reconstruction selection, materialized building positions and dwelling counts, and linked residential VBOs. It exports these through one read-only database transaction. It also saves the Amsterdam EP-Online and BAG Plus CSVs and queries Esri for up to 500 Pands per comparison class with a fixed seed. `sources.json` records the release, dates, source locations and SHA-256 checksums. The evaluator verifies those checksums when a manifest is present.

Add these options as needed when taking the snapshot:

| Option | Data collected |
|---|---|
| `--ep-archive /data/work/bdukai/wijklabels/v20231101_v2_csv.csv` | November 2023 EP-Online records for municipalities in the staging footprint extract. This path is on the SSH host. Use `--archive-as-of` to set a different validity date for a compatible historical CSV. |
| `--floors` | Input features and the deployed floor-estimation model. |
| `--tile 3/12/4` | An exported tile for the CityJSON/GeoPackage comparison and published floor check. Choose an existing tile in the release. |
| `--aerial` | The PDOK aerial image for the two issue #610 buildings. |

## Compare a later classification on the same reference records

Freeze the reference snapshot and use the same validity date. The new snapshot still reads the classifications from the running deployment.

```sh
.venv/bin/python snapshot.py .runs/new/inputs \
  --as-of 2026-12-11 --reference-dir .runs/current/inputs

.venv/bin/python evaluate.py .runs/new/inputs .runs/new/results \
  --baseline .runs/current/inputs
```

`--baseline` scores both deployments on the same Pand IDs with the same construction year and residential VBO count. The report shows how many current records remain after that join. The frozen Esri sample keeps its original weights. Use a fresh reference snapshot when you want to compare against current registrations instead.

To score a smaller area, pass `--bbox WEST SOUTH EAST NORTH` to `evaluate.py` using RD coordinates (EPSG:28992). It selects buildings by footprint centroid. The full staging footprint extract is still used to find neighbors, including those just outside the scoring area. Prefer the Amsterdam staging preset to extracting a nationwide database. The Amsterdam reference sources cover their own service area, and the report gives the number of usable matches for each source.

## Read and reproduce the results

Open `report.md` in the results directory. Each evaluation saves:

- `dwelling-agreement.csv`, `dwelling-by-class.csv` and `dwelling-confusion.csv` with counts, rates and spatial block intervals where available.
- `dwelling-disagreements.csv.gz` with BAG Pand IDs, conflicting labels, Amsterdam BAG Plus labels and the direct and exact-intersection neighbor counts from the 1 m replay for inspection.
- `replay-summary.json` and `benchmark-summary.json` with coverage, reference exclusions, class counts, the two reported buildings and optional export checks.
- `floor-comparison.csv` when floor inputs were collected. It holds the other features and model fixed while changing dwelling type. Amsterdam counts may overlap with model training.
- `replay.csv.gz` with the materialized positions and counts and the comparison classes for each replayed rule. The default variants include the historical grouping and neighbor rules, the fixed Wijklabels rule, the buffered grouping with 1 m neighbor counting, and the current shared 3 m rule. Add `evaluate.py --experiments` for the extra trials with narrower extensions removed, a wider gap, a stricter neighbor count, and a footprint-area gate.

EP-Online is matched by Pand and VBO IDs. The CSVs also include a check allowing VBO-only matches where the Pand ID is blank, and a strict NTA 8800 comparison when the calculation method is available. The comparison groups reference apartment subtypes and deployed buildings with `b3_aantal_vbo > 1` under `appartement`. It matches the remaining buildings by `b3_gebouwpositie` and omits ambiguous combined single-family labels. The rates measure agreement with each reference, whose coverage and definitions differ. [Mapping and join logic](benchmark.py)

Keep the input snapshots for offline reruns. Rerunning `evaluate.py` makes no network requests and writes to a new results directory. Live public services and the active staging database can change, so fresh snapshots cannot recreate historical inputs byte for byte. The files beside this guide are the original report and aggregate results, with new runs saved under `.runs/` by the examples above.
