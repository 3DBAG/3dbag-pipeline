# bag3d-party-walls 

Workflow for calculating the party walls from the 3D BAG

The workflow reads adjacency relations from `reconstruction_input.bag_adjacency`,
which stores one directed pair per row as
`(identificatie, adjacent_identificatie)`.

## License

Licensed under Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0).

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be licensed as above, without any
additional terms or conditions.

### Building task window

The Dagster setting `pending_per_worker` defaults to 2. At most
`concurrency * pending_per_worker` tasks are outstanding, including completed
results waiting for an earlier building. A slow building can pause submission
once the window fills. Results retain tile and building order.

For issue #630, a local test with four workers configured and a stand-in
executor returning completed Python Futures measured eight outstanding tasks
at both 1,000 and 100,000 buildings. Peak parent allocations traced with
`tracemalloc` during iteration were 16,832 and 15,182 bytes respectively.
The test generated IDs lazily and discarded results. It isolates the task
window and excludes geometry, worker processes, lookup tables and output.

### Tile output

Completed tiles are written in input order using atomic file replacement.
Skipped buildings count toward tile completion. A wholly skipped tile produces
no file. If processing fails, earlier completed tiles can remain on disk and
Dagster reports the failure.

For issue #631, a local `tracemalloc` run fed ten synthetic 4 KiB payloads
per tile to the output loop with serialization stubbed out. Peak allocations
above the retained output paths were 43,776 bytes for 100 tiles and 43,862
bytes for 10,000 tiles. The retained paths grew from 31,352 to 3,775,162
bytes. Actual peak memory also includes the largest tile's serialization,
pending tasks, lookup tables and optional profiling records.

### Worker memory

The parent resolves neighbours across tile boundaries and sends only the
matching package references with each task. Workers open their own index.
The default remains four workers. Under `fork`, workers still inherit the
parent address space, but no longer traverse its full lookup dictionaries.

For #632 a local Linux `fork` microbenchmark used 50,000 synthetic references
without bounds, two neighbours each and 5,000 evenly spaced lookup tasks.
The pairs compare worker dictionary lookup with parent-resolved neighbours.
Startup includes submission until all initializers reached a barrier. Memory
comes from `/proc/PID/smaps_rollup` after processing and before pool shutdown.

| Workers | Startup ms | Tasks/s | Worker PSS MiB | Worker private dirty MiB | Parent + workers PSS MiB |
| --- | --- | --- | --- | --- | --- |
| 1 | 38 → 30 | 41,501 → 33,817 | 25.6 → 33.9 | 19.8 → 27.9 | 61.5 → 69.7 |
| 2 | 30 → 31 | 34,830 → 33,381 | 49.5 → 37.3 | 26.8 → 4.0 | 82.5 → 71.2 |
| 4 | 44 → 30 | 41,193 → 35,904 | 78.3 → 44.1 | 53.6 → 7.9 | 110.8 → 76.5 |

All lookup checksums matched. The first pickled task grew from 93 to 193
bytes. The previous dictionaries would require 3,798,970 pickled bytes per
spawned worker. Fork inherits them directly. These single runs isolate lookup
and IPC, excluding geometry, index opening and output. They show a throughput
cost and no consistent memory saving at one worker. Measure representative
geometry and total PSS before raising concurrency.

### Building surface progress

Dagster receives JSON phase events for index preparation, reference loading,
adjacency, grouping, workers and output. Reference events every 100 pages
separate fetch, path lookup and dictionary insertion times. Worker reports
check the 30-second interval every 100 consumed results. Completed counts
include skipped buildings. Missing LoD 2.2 produces null attributes and still
counts toward features written. Individual diagnostics are available at debug
level. Worker throughput includes time spent flushing tiles. Output reports
share the worker clock and include cumulative write time and committed counts.
