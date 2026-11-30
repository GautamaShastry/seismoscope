# Engineering backlog — sequential implementation
Each ticket must include tests, review and demonstrated acceptance evidence before closing. No cloud provisioning without approval.

| Ticket | Deliverable | Dependencies / acceptance |
|---|---|---|
| ING-001 | Audit starter; isolate client and config; correct nodata=204 and exact bytes | T01, T02, T05–T07 mock tests; live small sample |
| ING-002 | Integer-ms adaptive partitions | ING-001; T03–T04; explicit coverage |
| ING-003 | Local storage, manifest, stable run ID, resume | ING-002; T08, T15; no partial commit |
| ING-004 | Local integration and historical backfill | ING-003; T16; checksum audit; count differences documented |
| ING-005 | Dual watermark and revision extraction | ING-004; T09–T11, T14; cutover tests |
| ING-006 | Reconciliation and alias/deletion evidence | ING-005; T12; unresolved discrepancies tracked |
| ING-007 | Durable dispatch contract and local mock adapter | ING-005; T13; actual cloud integration later |
| DBX-001 | Free Edition file import and Bronze observations | ingestion local gate; T17 |
| DBX-002 | Silver schema, MERGE, history and alias resolution | DBX-001; uniqueness and revision tests |
| DBX-003 | H3 and county reference data; Gold analytical schema | DBX-002; GIS boundary tests, no double count |
| EDA-001 | Completeness, sample sufficiency and H3 resolution study | DBX-003; lock empirical choices before testing |
| BI-001 | Five-page Power BI model/report from local exports | DBX-003, EDA-001; reconcile DAX/SQL; forecast pages initially pending |
| ML-001 | Poisson baseline, rolling backtests | EDA-001; preregister gates, zero-event handling |
| ML-002 | Logistic and XGBoost, calibration, MLflow | ML-001; leakage tests; holdout evaluation and honest rejection policy |
| PUB-001 | Versioned validated releases, schema tests | ML-002; immutable assets and pointer atomicity |
| WEB-001 | React explorer, forecast, model/status/methodology pages | PUB-001; no unapproved probabilities; no live warehouse access |
| AZ-001 | Azure price estimate and approval, Bicep, identity setup | all local components tested; approval before paid provisioning |
| AZ-002 | ADLS, Function, Lakeflow, Databricks SQL, BI, public storage/SWA | AZ-001; T18, managed identity and end-to-end tests |
| OPS-001 | Monitoring, freshness, cost, deployment/runbook | AZ-002; recovery demonstration and measured performance |

## Starter-code audit (existing Phase 1 ZIP)
- Good: requests session and retry policy, count preflight, adaptive date splitting, raw-shaped JSON and checksum, progress manifest; 3 mock tests from prior turn.
- Gaps: nodata=200 is not a documented option (204/404 are); empty response path not handled; response is parsed/reserialized instead of exact original bytes; adjacent inclusive endpoints overlap; fractional midpoint truncation risk; count mismatch fails immediately; every execution creates new run ID (no resume); no stable partition IDs, commit marker/checkpoint, incremental update query, deletion/alias reconciliation, storage adapter or dispatch; mocks omit realistic response fields.
- Keep the extraction logic and test scaffolding. Implement ING-001 first, not an entire cloud pipeline at once.
