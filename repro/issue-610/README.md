# Is `b3_woningtypering` reliable?

This is the historical issue #610 report. The evaluation code at commit `fbf03e27` reads the deployment format used for these comparisons. For a deployment with building positions and dwelling counts, use the [current snapshot and evaluation instructions](REPRODUCE.md).

**Use the same neighbor rule for grouping and counting buildings, then test it outside Amsterdam.** The fix resolves the two reported cases. Its effect on agreement with external labels is small.

## Why the two buildings were flagged

The houses are in the same terrace, but their BAG footprints are **4.6 cm apart**. Staging bridges that gap when it groups buildings. It then counts only footprints that actually touch or overlap. That gives both houses one neighbor too few. [Issue #610](https://github.com/3DBAG/3dbag-pipeline/issues/610#issuecomment-7600486244)

| BAG Pand ID | Staging label | Label supported by imagery and Amsterdam BAG Plus |
|---|---|---|
| `0363100012108961` | `rijwoning` | `hoekwoning` |
| `0363100012148793` | `hoekwoning` | `tussenwoning/geschakeld` |

![Aerial photo showing the flagged buildings at the end of one terrace and the gap in their BAG footprints](reported-buildings.png)

## Staging labels

Staging uses `vrijstaande woning`, `twee-onder-een-kap`, `hoekwoning`, `tussenwoning/geschakeld`, `appartement`, and `rijwoning`. Here `appartement` means the Pand contains multiple residential BAG units. `rijwoning` is a fallback for a group of three or more buildings when the exact neighbor count is zero. It appeared 28 times in staging and disappears when both steps use the same connections.

## What the sources say

The original Wijklabels method grouped residential footprints that touch or overlap. Its report found **87%** agreement for single-family dwelling types and **26%** for detailed apartment subtypes. Staging uses a single building-level `appartement` label, so the 26% is about a different classification. [Wijklabels method](https://dev.3dgi.xyz/wijklabels/report/report_nl.html#sec-woningtype) · [Wijklabels results](https://dev.3dgi.xyz/wijklabels/report/report_nl.html#woningtypes)

| Amsterdam-area comparison | Staging | Fixed Wijklabels rules | Shared length for both steps, all filtered buildings | Fixed Wijklabels plus buffered groups and shared-length counts |
|---|---:|---:|---:|---:|
| EP-Online 2026, 51,336 Pand/VBO matches | 95.68% | 96.04% | 95.76% | 96.08% |
| EP-Online 2026, 10,424 one-dwelling matches | 85.76% | 87.54% | 86.18% | 87.76% |
| EP-Online 2023, 4,192 one-dwelling matches | 86.45% | 87.95% | 86.81% | 88.10% |
| Esri, 2,517 matches, weighted | 95.80% | 96.96% | 95.93% | 97.11% |
| Esri, 2,017 one-dwelling matches, weighted | 90.21% | 93.28% | 90.56% | 93.68% |
| Amsterdam BAG Plus, 32,429 one-dwelling matches | 99.07% | 94.14% | 99.49% | 94.38% |

The last column uses only residential BAG footprints, as in the fixed Wijklabels SQL. It buffers each footprint by 10 cm for grouping and uses the shared-length rule below for counts. It matched 208 more of the 10,424 current EP-Online one-dwelling records than staging and 23 more than fixed Wijklabels alone. It yields the labels supported by municipal records for both flagged houses, while 15 buildings still receive the `rijwoning` fallback. [Wijklabels SQL fix](https://github.com/3DGI/wijklabels/commit/b8451578936076a54de922d41d5a8b1927b2822a) · [Replay results](replay-summary.json)

Esri derives types from BAG and gives both flagged houses the same labels as the Wijklabels replay. Amsterdam BAG Plus and the aerial photo support the labels produced by the fix. EP-Online 2026 also records `…48793` as a middle house. In the full EP-Online comparison, staging identified **67%** of recorded corner houses, and **62%** of its semi-detached labels matched EP-Online. [Amsterdam EP-Online data](https://api.data.amsterdam.nl/v1/docs/datasets/duurzaamheid.html) · [Esri method](https://storymaps.arcgis.com/stories/ea107e4d4cad4f09bbdb752fc2e88f4e) · [Agreement by class](dwelling-by-class.csv)

## What I would change

Use one rule for both steps. Require at least **one metre** of each footprint’s boundary within **10 cm** of the other footprint. Exclude overlaps greater than **10% of the smaller footprint’s area**. The read-only replay changed **212 of 91,428** residential labels and **two of 90,562** published floor-estimate values. [Comparison](dwelling-agreement.csv) · [Floor estimates](floor-comparison.csv)

Test the rule on terraces, attached garages and narrow alleys outside Amsterdam before adopting it nationally. [Reproduction and sources](REPRODUCE.md)
