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

The Dagster setting `pending_per_worker` defaults to 4. At most
`concurrency * pending_per_worker` building futures are outstanding. The parent
collects whichever futures finish first and refills the pool. At 20 workers,
the default allows 80 outstanding futures.

A second limit covers both outstanding futures and results held in partial
tiles. It is the larger of the task limit and twice the building count of
the largest input tile. Buildings are submitted in groups by tile, so a slow
building in one tile leaves room to finish another. Submission pauses when
either limit is reached.

### Tile output

Completed tiles go to a single background writer. Tile publication and returned
path order can vary between runs. Within a file the common CityJSONSeq writer
sorts features by ID. Skips count toward completion and a wholly skipped tile
produces no file.

The writer accepts one active tile and one waiting tile. Their combined encoded
feature payload is limited by `writer_max_bytes` (64 MiB by default). A larger
tile runs alone. This budget excludes partial tiles, native serialization
buffers, lookup tables and optional profiling records.

The writer replaces each file atomically. Counts advance only after publication
and the asset waits for all writes before reporting success. A write failure
stops subsequent publication and fails the asset. Previously published tiles
remain on disk.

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
check the 30-second interval every 100 collected results. They distinguish
queued futures, futures marked running by the executor, completed futures
awaiting collection and results buffered in partial tiles. Completed counts
include skipped buildings. Missing LoD 2.2 produces null attributes and still
counts toward features written. Individual diagnostics are available at debug
level. Worker throughput includes time spent flushing tiles. Output reports
share the worker clock and include cumulative write time and committed counts.
