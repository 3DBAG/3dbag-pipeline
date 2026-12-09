# ADR 0006 Release identity and lineage

**Status** Accepted

**Date** 2026-12-09

## Context

Tiling and archive validation need the public edition early. The published `metadata.json` needs lineage from those steps and from the inputs each step used. Today the file supplies the edition before those steps run, creates a new UUID on each write, and looks up the latest materialization of each upstream asset. [Issue #570](https://github.com/3DBAG/3dbag-pipeline/issues/570)

## Decision

1. **Initialize the release identity once.** Persist the public edition, UUID, and citation date under a stable internal release key. Read the same record on retries and provide it to tiling, archive validation, and deployment. Keep the public edition explicit because the current version resource also identifies staging directories. Use a small Dagster asset for initialization unless the release launcher already owns a durable record with a distinct key for each release.
2. **Capture provenance at the stage handoffs.** Record the materializations whose outputs each stage actually consumed. Keep enough information to resolve the exact Dagster event, including the asset and partition where applicable. This covers reused inputs, such as a BAG extract from an earlier run, and individual reconstruction partitions. Capture available feature counts, input versions, and tool versions from the contributing runs. Include sources such as AHN6 when they contributed to the release.
3. **Write the publication document after validation.** Render the Dutch ISO-profile `metadata.json` from the saved identity and the captured input, reconstruction, post-processing, export, and validation lineage. Write it before packaging. Tiling and validation depend on the early identity, and packaging depends on the final document. The public process steps summarize contributing production jobs in order and include their descriptions. Each release keeps the exact contributing Dagster materializations in its internal state.

The release metadata test should retry across a date boundary and verify that the edition, UUID, and citation date match. The lineage test should materialize a newer input after the release consumed an earlier one and verify that the release state retains the exact earlier event and the public source uses its edition.

## Related export artifacts

`reconstructed_features.csv` will carry an explicit reconstruction status and replace the separate `not_reconstructed_buildings.txt` list. Set `not_reconstructed` for input building IDs absent from the reconstruction index and `reconstructed` for rows from the reconstruction output. The LoD and geometry fields continue to describe the content of existing models. [Issue #567](https://github.com/3DBAG/3dbag-pipeline/issues/567) and the [export artifact inventory](../data_flow.md#export-artifact-inventory) describe the files and their consumers.

The FlatGeobuf download index is handled by [issue #584](https://github.com/3DBAG/3dbag-pipeline/issues/584). The [publication branch review](../plans/flatgeobuf-publication-review.md) records the changes needed in the existing writer.
