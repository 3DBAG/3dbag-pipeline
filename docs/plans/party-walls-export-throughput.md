# Worker throughput in party walls and export

## Implementation and related asset review

Party walls now accepts tiles in completion order. The default queue holds four
outstanding buildings per worker. A separate limit bounds partial tiles, and
one background writer publishes completed tiles atomically. See the
[party walls README](../../packages/party_walls/README.md#building-task-window)
for the bounds. These choices have correctness coverage only. No throughput
measurements were taken for the changes.

### Floor estimation

The two thread pools in [floors_estimation.py](../../packages/floors_estimation/src/bag3d/floors_estimation/assets/floors_estimation.py)
both submit the whole input before collecting futures.

- **`save_cjfiles`** retains a future per building and all modified features
  through the end of the run. Group lightweight references by tile using the
  paged source paths before loading geometry. Then bound submissions and hand
  completed tiles to a bounded writer. Index pages are ordered by record ID,
  so a change of source path alone cannot establish that a tile is complete.
- **`bag3d_features`** can collect completed inserts as it reads pages, limiting
  queued lists of 1,000 attribute dictionaries. Report the chunk ID stored in
  the future map on failure. The current enumeration counts completions and can
  name the wrong chunk. Close the index on failure in both assets.

The other selected floor assets run SQL or operate on a full data frame.
They have no equivalent queue of independent tasks.

### Export

- The conversion and compression workers already write their own artifacts.
  Limit submitted futures and aggregate counts on completion. Associate each
  IFC future with its source path and select example failures by input position
  to keep diagnostics reproducible.
- Bound validation submissions while preserving CSV row order, first failures
  and atomic report replacement. The national GeoPackage merge assigns IDs
  across tiles in a single SQLite database, so keep its writes sequential.
- [Feature evaluation](../../packages/export/src/bag3d/export/assets/export/metadata.py)
  holds every feature row before CSV output. Streaming rows would require
  preserving the current handling of duplicate IDs and missing buildings.
  The export index already streams rows to an atomic writer.

## Original proposal

**First experiment:** replay the same tiles with 20 workers and `pending_per_worker` set to 2, 4 and 8. This tests whether a larger queue keeps workers busy without changing output code. Keep the production default until measured.

## Production observations, 14 December 2026

At 21:48 CET, `building_surfaces` had completed 358,900 buildings at 212/s with zero failures. Container anonymous memory stayed near 19.3 GiB. A short earlier sample showed about 12 CPU cores in use across the container, with some workers waiting. Progress logs appeared every 30 seconds and totalled about 68 KiB at 21:36. Logging is a low-priority suspect.

Tile writes occupied 208 of 1,693 seconds in the parent (12%). Workers can compute while the parent writes, so this fraction is an upper bound on time directly recoverable by overlapping those writes. Neither this sample nor the comparison with the earlier four-worker run isolates the bottleneck. Building complexity and implementation changed between runs.

## Three experiments for party walls

In [party_walls.py](../../packages/party_walls/src/bag3d/party_walls/assets/party_walls.py), `_ordered_results` waits for the oldest future before refilling the queue. The tile consumer pulls results in order and writes each tile synchronously.

1. **Increase the bounded queue.** At 20 workers the proposed settings allow 40, 80 and 160 outstanding buildings. One slow building can otherwise hold up replenishment while later tasks finish. Count running tasks separately from completed results awaiting collection. The logged submitted-minus-completed value includes both.
2. **Collect whichever task finishes first.** If workers still wait, use `wait(..., return_when=FIRST_COMPLETED)` and refill available slots. Tag results by tile and input position. Keep a separate bounded reorder buffer, count skips toward tile completion and preserve deterministic feature order. Apply backpressure when buffered results reach their limit, even if an early building stalls.
3. **Overlap tile writing with computation.** If queue depth drops during writes, try one writer with space for one or two waiting tiles and a byte limit. Keep atomic replacement, propagate writer errors, and drain the queue before reporting success. Count a tile as written only after publication.

## Applicability to export

The [export assets](../../packages/export/src/bag3d/export/assets/export/) use several scheduling models. No export slowdown has been measured. Python's current eager `executor.map` calls can keep workers supplied even when the consumer waits for an earlier result. Bounding submissions here primarily controls memory.

| Path | Experiment and safeguards |
| --- | --- |
| `convert.py` (OBJ and GeoPackage), `archive.py` | Try bounded, completion-order collection for independent tile jobs. Preserve counts and propagate errors. Workers already write artifacts, so avoid an extra writer stage. |
| `ifc.py` | Associate each future with its source path before changing collection order. The current ordered zip identifies failed tiles. Keep failure samples deterministic. |
| `validate.py` | Measure CSV writing and buffered results first. Preserve input order for rows, first failures and missing-artifact lists, and retain atomic report publication. |
| `tile.py` | Tyler uses Rayon. Benchmark its thread count separately from Python queue settings. |

## Decision criteria

Replay a fixed mix of small, dense and slow tiles, including missing LoDs and cross-tile neighbours, in isolated output directories. Repeat each variant three times under comparable cache and host load. Change one variable at a time. Compare median wall time, completed buildings or tiles per second, worker CPU and idle time, parent wait time, write time, peak memory and disk activity. Only adopt a change if gains exceed run-to-run variation, memory remains bounded and output contents, ordering, counts and failure behaviour match the baseline. Include a deliberately slow first task and a failed write in correctness tests.
