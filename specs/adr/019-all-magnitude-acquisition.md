# ADR-019 — All-magnitude earthquake acquisition

**Status** Accepted by the project owner on November 30, 2026. This decision supersedes the M2.5 acquisition floor in the v1.0.0 baseline.

**Date** 2026-11-30

## Context

The v1.0.0 baseline used an M2.5 acquisition floor for historical and daily new-arrival queries. The expanded catalog includes smaller earthquakes. Updating the selection changes what a committed manifest and its coverage claim certify. See [system design](../system-design.md) and [ingestion design](../ingestion-design.md).

## Decision

- Acquire every earthquake returned by USGS ComCat for the existing California study rectangle (32–42° N, 125–114° W) from January 1, 2000 UTC onward. Omit `minmagnitude` from historical and daily new-arrival queries. Keep `eventtype=earthquake` for those queries. Keep revision queries free of magnitude and event-type filters. [USGS event service](https://earthquake.usgs.gov/fdsnws/event/1/)
- Preserve the magnitude USGS reports, including negative values. Retain unknown magnitude as missing and expose missing counts in catalog diagnostics. Use the source's earthquake classification and existing revision and deletion policies to derive canonical events.
- Include all catalog magnitudes in descriptive analytics. Estimate completeness by region, time, and magnitude type before choosing thresholds for catalog-derived model features. Keep M4+ and M5+ outcomes at 7, 30, and 365 days. The catalog reflects reporting and detection capabilities that vary over time and location. [Mignan and Woessner](https://doi.org/10.5078/corssa-00180805)

## Live count comparison

On November 30, 2026, the USGS `/count` endpoint returned 3,659 earthquakes across all magnitudes and 138 at M2.5+ for the study rectangle in December 2022 UTC. The two queries differed only by `minmagnitude`. This 26.5× record-count ratio describes that month. Disk and runtime estimates for the full run require measured payloads and counts over representative periods. [All-magnitude count](https://earthquake.usgs.gov/fdsnws/event/1/count?starttime=2022-12-01T00%3A00%3A00.000&endtime=2022-12-31T23%3A59%3A59.999&minlatitude=32&maxlatitude=42&minlongitude=-125&maxlongitude=-114&eventtype=earthquake) · [M2.5+ count](https://earthquake.usgs.gov/fdsnws/event/1/count?starttime=2022-12-01T00%3A00%3A00.000&endtime=2022-12-31T23%3A59%3A59.999&minlatitude=32&maxlatitude=42&minlongitude=-125&maxlongitude=-114&eventtype=earthquake&minmagnitude=2.5)

## Migration and verification

1. Record the approved policy in the system and ingestion designs and the ADR register. Update the historical and incremental query builders, coverage checks, and EDA scope and completeness diagnostics. Review downstream magnitude validation and analytics filters.
2. Record exact query filters in committed manifests and verify them before resuming, reconciling or advancing incremental state. The existing manifest format represents both scopes. Preserve the M2.5+ snapshots for provenance. Start the all-magnitude backfill in its own storage root so older manifests and watermarks cannot certify the expanded scope.
3. Run a bounded local pilot after approval. Verify that the count and query agree, partition coverage is contiguous, raw bytes pass hash checks, and small or negative magnitudes survive normalization. Measure disk use, rate of retrieval, and the work needed to split large intervals under the USGS query cap. Use the pilot to size the full local run. [USGS query limit](https://earthquake.usgs.gov/fdsnws/event/1/#parameters)
4. Obtain approval for the expanded 2000–2022 local backfill. Keep the 2023–2025 holdout sealed until the evaluation protocol is approved. Use the resulting development evidence to decide H3 resolution, feature thresholds and lookbacks, and the numerical forecast support and evaluation gates.
