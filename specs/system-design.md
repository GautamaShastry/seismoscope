# SeismoScope — System Design v1.1.0
**Baseline amended November 30, 2026** by [ADR-019](adr/019-all-magnitude-acquisition.md). Empirical gates remain open.

## 1. Product and exclusions
A public read-only research website and five-page Power BI report for historical seismicity and experimental probabilities of at least one earthquake of magnitude >= M in a region during (issue time, issue time + horizon]. Not exact prediction, shaking hazard, warning, emergency guidance or disaster risk. No login, streaming, live inference, arbitrary server queries, population exposure, ETAS or other seismic catalog integrations in MVP. USGS attribution and official alert link on forecast pages.

## 2. Scope
- Study area WGS84 bounding rectangle: latitude [32,42], longitude [-125,-114]; explicitly call it California-region study area, not California state. Includes neighboring states and offshore areas. County analysis restricted to California TIGER/Line polygons; outside/unassigned explicit. Use a pinned boundary vintage and deterministic spatial tie-break for boundary points.
- Acquire all earthquakes USGS reports in the study area from 2000-01-01 UTC. Preserve negative magnitudes and record missing magnitudes explicitly. Assess acquisition coverage and catalog completeness before training. Forecast targets are M4+ and M5+ over 7, 30 and 365 days. Unsupported configurations remain null.
- H3 resolution 4 is an initial experimental setting, compare 3–5 on development data only; production choice pinned before final testing. H3 cell polygons clipped to study area for visualization; target is within cell AND study rectangle. All eligible cells including zero-event cells. County forecasts optional only if separately trained and validated; county historical reporting required. Never aggregate probability by sum or average.
- Daily pipeline; scheduled issue time is actual committed inference issuance timestamp, not a backdated clock. Separate source extraction cutoff, feature cutoff, model issue time and release time. UTC throughout.

## 3. Logical architecture
```mermaid
flowchart TD
 A[USGS ComCat] --> B[Python CLI or Azure Function]
 B --> C[Private ADLS landing and committed manifests]
 C --> D[Bronze observations]
 D --> E[Silver canonical events and history]
 E --> F[Gold analytics and feature tables]
 F --> G[Batch forecasts and MLflow]
 G --> H[Validated versioned Gold release]
 F --> H
 H --> I[Databricks SQL warehouse]
 H --> J[Separate public Blob snapshots]
 I --> K[Power BI Import]
 J --> L[React TypeScript on Azure Static Web Apps]
 K -. optional public embed .-> L
```
Azure Function timer owns daily start; Lakeflow owns downstream dependencies; manual backfill CLI owns historical runs. No independent periodic notebook schedules. Function dispatches only committed batch IDs and retries pending dispatch. One active processing job; sequential publication. Unity Catalog and managed identities for storage, dedicated job principal, Bicep, GitHub Actions. No paid provisioning until explicit approval and estimate. Free Edition is a separate development environment with file uploads, quotas and restricted internet; local CLI + local filesystem, uploaded snapshots, local Power BI CSV/Parquet exports, local React. Local adapters must preserve contracts. Production tests only after Azure approval.

## 4. Data contracts and grain
| Table | Unique logical grain | Key contents |
|---|---|---|
| bronze.raw_events | run_id + partition_id + row_index | exact raw feature, payload SHA256, source id, source updated timestamp, observed time, file reference |
| bronze.ingestion_audit | batch_id | counts, file hashes, coverage, status |
| silver.earthquakes | canonical_event_id | current active/status, occurrence UTC, mag, mag_type, lat, lon, depth_km, H3, county, source revision |
| silver.earthquake_history | canonical_event_id + observed version | source updated and first observed timestamps, prior state, payload hash, provenance |
| silver.event_aliases | source_id + validity interval | canonical id, mapping provenance |
| silver.rejected_records | raw observation id | validation failures, provenance |
| gold.dim_date | UTC calendar date | calendar attributes |
| gold.dim_h3 | cell id + grid version | geometry, area |
| gold.dim_county | county FIPS + boundary version | name, geometry |
| gold.fact_earthquake | release_id + canonical_event_id | current accepted facts, dimensions |
| gold.regional_daily_activity | release_id + region type/id + date | event counts, depth and magnitude statistics |
| gold.forecasting_features | feature version + region type/id + cutoff | point-in-time feature values, source versions |
| gold.fact_forecast | release_id + region type/id + issue UTC + horizon + M threshold + model version | probability nullable, status, model, cutoff, config |
| gold.model_evaluation | model version + config + evaluation window + metric | value, sample count, method, uncertainty |

Bronze retains repeated raw observations; Silver resolves revisions by source update time and explicit alias mapping; identical observations do not duplicate current records; ties with conflicting hashes quarantine for reconciliation. Mark confirmed deletion inactive (tombstone); never erase history. Missing ID/time or invalid geometry quarantine; missing magnitude excluded from magnitude analytics; negative depth flagged, not automatically discarded. Non-earthquake types excluded in Silver, not silently lost in revision lookup. Incomplete batches block publication. Delta MERGE only from deterministic deduplicated input. Gold uses immutable release IDs; independent dimensions for H3 and counties to avoid double counting. Model features and public datasets record source and schema versions.

## 5. Scientific design
Target Y=1 when at least one eligible event occurs within region and horizon after issue time. Poisson baseline P=1-exp(-lambda*h), historical qualifying count / eligible observation duration, with documented smoothing and training-only choices. Zero observed events does not establish zero probability. ML challengers logistic regression then XGBoost. Candidate features: recent counts, max magnitude, mean depth, time since event, neighboring H3 counts, long-term rate. No fault-derived features in MVP. Evaluate catalog completeness by region/time/magnitude; exclude unsupported coverage. Fit/calibrate on training/validation only, hold out 2023–2025 provisionally (2000–2018 training, 2019–2022 validation, warm-up and purge at split boundaries for each horizon); adjust only before opening test results. Rolling origin validation; include all zero-event windows. Purge labels crossing split boundaries, account for overlapping forecasts and spatial correlation via blocked resampling. Retrospective backtest on revised present-day catalog explicitly labeled; cannot claim historical as-known inputs without archived snapshots. Prospective evaluation starts after ingestion launch, using stored observed times. Freeze H3 resolution, features, calibration, comparator and gates before held-out test. Gate: sufficient coverage and samples, finite bounded probabilities, horizon and magnitude monotonicity within same supported config or suppress inconsistent outputs, no leakage; ML must improve Brier skill against baseline in validation and independent test, with no materially worse calibration/log loss under pre-registered tolerances. Numerical sample/tolerance settings determined in EDA, recorded before testing. Baseline must itself meet absolute calibration/coverage requirements; otherwise no published estimate. Report uncertainty in evaluation; do not imply prediction confidence. MLflow track dataset versions, code, parameters, artifacts and metrics; daily batch inference, monthly review, retrain only with evidence. No serving endpoint.

## 6. BI and serving
Power BI pages: Overview, Geospatial, Seismic Patterns, Forecasts, Evaluation. Import from Gold release-pinned tables through Databricks SQL in Azure; local export adapter while free-first. DAX handles filter-dependent reporting only; no probability recomputation or aggregation. Forecast measure returns blank if context has multiple forecast configurations/regions; display issue/cutoff/release. Native website has overview, explore, historical catalog, forecasts, methodology, model evaluation, status and about. React + TypeScript, MapLibre with properly licensed basemap and attribution. Partition event snapshots by year/month or region; lazy load. Public serving account separate from restricted lakehouse. Release directory immutable, manifest lists filenames/hashes/schema version, one conditional pointer update `latest.json` after all files and tests pass; frontend pins release ID throughout page load; cache immutable assets, revalidate latest pointer. Public forecast records include region, issue, cutoff, horizon, threshold, probability/null, model version, catalog version, validation status, reason, release ID. Show stale warning after 36 hours since last successful release; expired forecasts not represented as current. Power BI refresh independent, with own release ID. Optional Publish to web only with permission, licensing and intentionally public semantic model. No secrets or raw operational logs in public data.

## 7. Operations and security
Restricted ADLS, UC external locations, access connector managed identity, least-privilege RBAC, job service principal. Separate Functions host storage if required by plan. GitHub OIDC where supported, Bicep for Azure, Databricks bundle for jobs. Public read-only export, HTTPS, CORS scoped to website where applicable. No credentials in code/logs. Raw snapshots retained through project unless documented lifecycle change. Monitor batch success, source failures, lag, counts, quarantines, stale releases and cost; never advance ingestion watermark on partial extraction. Previous release remains when failure occurs; no false freshness. Cloud budget alerts are not caps; resource plan/estimate, teardown and approval required before any paid deployment.

## 8. Acceptance targets (unmeasured)
Daily refresh; 36h stale warning; pipeline under 30min excluding backfill (benchmark before claiming); initial page under 3s on stated browser/network fixture; local filter under 500ms; zero duplicate canonical active IDs; probabilities in [0,1]; reproducible data/model versions; WCAG 2.2 AA target. Unit, integration, data quality, contract, leakage, calibration, DAX reconciliation, frontend and end-to-end tests. Project done requires cloud deployment, reproducible full data path, five report pages, scientifically honest evaluation (including possible rejection of all forecasts), website, runbook and cost evidence. Free-first development does not guarantee free cloud hosting.

## References
- USGS API: https://earthquake.usgs.gov/fdsnws/event/1/
- USGS forecast vs prediction: https://www.usgs.gov/faqs/what-difference-between-earthquake-early-warning-earthquake-forecasts-earthquake-probabilities
- Databricks Free Edition limitations: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- Azure Databricks Power BI: https://learn.microsoft.com/en-us/azure/databricks/partners/bi/power-bi-desktop
- H3: https://h3geo.org/docs/core-library/overview/
- Azure Blob conditional concurrency: https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage
