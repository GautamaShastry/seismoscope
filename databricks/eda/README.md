# Development catalog profile

Run EDA against committed occurrence backfills copied to a private local snapshot root. Install the project with the `geo` extra and use the pinned [Gold reference archives](../gold/README.md#reference-inputs).

```powershell
python -m seismoscope_eda --snapshot-root data/a19 --batch-id fe170800c40a44de94591bdfd2080515 --reference-root data/reference/dbx-003 --output data/a19/profile.json
```

Replace the example batch with an available committed all-magnitude development batch. Repeat `--batch-id` for additional verified windows. The profiler checks each manifest's dates and exact acquisition scope before reading raw files. It rejects legacy M2.5+ manifests and acquisition outside January 1, 2000 through December 31, 2022 UTC. Report version 1.1.0 records a null acquisition minimum and separate bins for negative and small magnitudes. The report includes manifest digests, Silver digest, Gold release IDs, and geography versions. Retain the JSON and its sources in private storage.

The profiler uses the existing Bronze verification, Silver projection, and Gold builder. It reports acquisition spans, monthly full UTC days fetched and event counts, magnitude bands and missingness, observed revision history and rejection counts, county counts, and cell-level coverage for H3 resolutions 3–5. It compares all candidates against the same active Silver population.

Sample counts cover M4+ and M5+ with 7-, 30-, and 365-day label horizons. One issue date occurs at each eligible UTC midnight. The full label interval `(issue, issue + horizon]` must fit inside one continuous verified acquisition span and the same development split. Every eligible grid cell appears, including cells with no recorded events. An unavailable issue date contributes to neither class. A recorded negative means the profiled catalog contains no qualifying record in that cell and interval. Overlapping horizons and nearby cells create dependent observations.

Acquisition coverage certifies what was fetched. Detection completeness, the effect of unresolved record errors on labels, and seasonal or spatial stability need separate evidence. A single occurrence backfill provides limited evidence about catalog revisions. The report leaves the selected resolution and completeness magnitude unset until the development study and human review.

See the [evaluation proposal](../../specs/evidence/eda-001-evaluation-proposal.md) and [pilot evidence](../../tickets/evidence/EDA-001.md).

## Full development study

Use `--study` for a development catalog too large for the in-memory profile. The study applies the same manifest and holdout guards, verifies each leaf's bytes and occurrence window, and projects all observations of the same source ID together with the Silver implementation. The temporary scratch files are private and live next to the output until the run finishes. Allow room for a transient copy of raw features plus observation metadata.

```powershell
python -m seismoscope_eda --study --snapshot-root data/a23 --batch-id 33b2e8084b54448fa0a561235c1a9b23 --reference-root data/reference/dbx-003 --output data/a23/study.json
```

The study reports 0.1-unit signed magnitude histograms, frequency peaks and tail fits by year, region and magnitude type. It compares H3 resolutions 3–5 over the same catalog. Nonoverlapping issue windows provide a sample support diagnostic. Unknown magnitudes make a window ambiguous when no known event already proves a positive. Eligible zero-event cells are included. The output records the manifest digest and geography versions and identifies a candidate resolution when the screen supports one.
