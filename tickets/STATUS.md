# Ticket status

Human acceptance is required before starting dependent work. Initial prototype is not v1-compliant.

| Ticket | Title | Status | Evidence |
|---|---|---|---|
| ING-001 | USGS client and configuration | ACCEPTED (user "go", 2026-11-29; no independent review recorded) | `tickets/evidence/ING-001.md`: 46 mock tests pass; 2 live tests pass; finding: GeoJSON empty result is 200, not 204 |
| ING-002 | Adaptive temporal partitioning | READY FOR REVIEW | `tickets/evidence/ING-002.md`: 74 mock tests pass (24 new); 2 live tests pass (1-month + forced-split parity) |
| ING-003 | Immutable local storage and manifests | READY FOR REVIEW | `tickets/evidence/ING-003.md`: local filesystem and mocked-source tests cover interruption, resume, corruption, and concurrent writes |
| ING-004 | Historical backfill CLI | ACCEPTED (PR #7 merged; user directed work to ING-005) | `tickets/evidence/ING-004.md`: 7 new local tests pass, live one-day and one-month CLI samples verified; full historical run pending |
| ING-005 | Dual-watermark incremental ingestion | ACCEPTED (PR #8 merged; user directed work to ING-006) | `tickets/evidence/ING-005.md`: 13 new local tests pass, quality gate passes, bounded USGS GeoJSON probe returned deleted records |
| ING-006 | Catalog reconciliation | ACCEPTED (PR #9 merged) | `tickets/evidence/ING-006.md`: 9 new local tests pass, quality gate passes, bounded exact USGS lookup confirms documented deletion behavior |
| ING-007 | Durable downstream dispatch | ACCEPTED (PR #10 merged) | `tickets/evidence/ING-007.md`: 10 dispatch tests pass; verified checkpoint recovery, token reuse, active-job gating, and explicit repair |
| ING-008 | All-magnitude USGS acquisition | READY FOR REVIEW | Owner approved ADR-019. Default CLI and EDA verified on 3,659 December 2022 records. See `tickets/evidence/ING-008.md`. |
| DBX-001 | Bronze Delta observations | ACCEPTED (PR #11 merged) | `tickets/evidence/DBX-001.md`: 11 Bronze tests pass. Free Edition retained one synthetic observation and one complete audit after replay. |
| DBX-002 | Silver canonical events and history | ACCEPTED (PR #12 merged) | `tickets/evidence/DBX-002.md`: 12 Silver tests pass. Free Edition retained one synthetic current event and one history row after replay. |
| DBX-003 | Geospatial dimensions and Gold analytics | ACCEPTED (human acceptance: owner merged PR #13, 2026-11-30, `68f7594`) | `tickets/evidence/DBX-003.md`: 7 Gold tests pass. Free Edition retained one synthetic fact and one release marker after replay. County and H3 totals reconciled independently. |
| EDA-001 | Catalog completeness and experimental design | READY FOR REVIEW | `tickets/evidence/EDA-001.md`: all 1,253,941 development events verified. Owner approved the H3 resolution 3 protocol for ML-001 development only. The 2023–2025 holdout is sealed. |
| BI-001 | Power BI semantic model and report scaffold | READY FOR REVIEW | `tickets/evidence/BI-001.md`: five-page PBIP refreshed in Desktop. SQL and DAX both verified 3,659 December 2022 events. |
| ML-001 | Poisson baseline and evaluation harness | READY FOR REVIEW | `tickets/evidence/ML-001.md`: 35 forecasting tests added. Three targets scored, three had no screened cells, and all six release probabilities are null. |
| ML-002 | ML challengers and MLflow | NOT STARTED | — |
| PUB-001 | Validated immutable release contract | NOT STARTED | — |
| WEB-001 | Public website locally | NOT STARTED | — |
| AZ-001 | Azure cost and infrastructure readiness | NOT STARTED | — |
| AZ-002 | Approved Azure end-to-end integration | NOT STARTED | — |
| OPS-001 | Monitoring and operational handoff | NOT STARTED | — |
