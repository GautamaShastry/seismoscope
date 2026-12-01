# ML-001 Poisson development evaluation

Run from the repository root with the `geo` dependencies installed. The input is the verified, locally stored all-magnitude development backfill and the [EDA-001 development study](../tickets/evidence/EDA-001.md). Both commands use local files. Keep inputs and outputs under the ignored `data/` directory.

```sh
python -m forecasting.prepare --snapshot-root data/a23 --batch-id 33b2e8084b54448fa0a561235c1a9b23 --output data/ml01/catalog.json
python -m forecasting.development --catalog data/ml01/catalog.json --catalog-sha256 13dab339245c831c72600ef9f4a92469dda056bfb5eab69620ccc3c7ea14abfe --study data/a23/study.json --study-sha256 24783c45ed9f456df395a1fa2d129a9b238f8c555bb25ad013a1142168225d71 --reference-root data/reference/dbx-003 --output data/ml01/evaluation.json
```

The preparer verifies occurrence coverage and object integrity, applies Silver canonicalization, then retains all unknown-magnitude events and known events of M3 or higher for the feature and target calculations. The full all-magnitude catalog remains the source for descriptive analytics. The evaluator validates both input checksums and their shared manifest lineage, exact geometry versions, and target screens. Each command replaces only its requested output after processing succeeds.

The development approval covers H3 resolution 3 and annual origins from January 2019 through January 2022. For each origin and threshold, the rate is `(known events + 365 × cell area × pooled density) / (verified exposure days + 365)`, where pooled density is the training event count divided by the training area-days across the fixed grid. Sensitivity rates include unknown magnitudes in the cell and the pool. The Poisson probability for a horizon of `h` days is `1 - exp(-rate × h)`.

Features use the 7-, 30- and 365-day intervals ending exclusively at the issue time, with sensitivity at M3, M3.5 and M4. The recorded occurrence label covers `(issue, issue + h]`. Each issue needs a contiguous 365-day warm-up and its label endpoint must precede its fold end. Known qualifying observations make a positive label. A window with missing magnitudes and no known qualifying observation has an unknown label.

The report contains known-label point scores and conservative bounds for unknown outcomes and fitted rates. It uses 2,000 seeded temporal-block resamples that keep all cells on a date together, with lengths of `max(28, h)` and twice that width. Blocks with every issue day and at least one known label count toward the support floor. Nonempty incomplete blocks still contribute to the intervals. The intervals approximate sampling uncertainty for overlapping labels. Broad-region sensitivity re-scores after omitting cells assigned by the representative point of their clipped H3 geometry and keeps the fitted rates fixed.

Evaluation is conditional on screens selected using the same development labels. It measures the retrospectively revised observed catalog. Cell-level detection completeness and prospective as-known performance remain unverified. The output suppresses every release probability and the 2023–2025 holdout remains sealed. [Evaluation evidence](../tickets/evidence/ML-001.md)
