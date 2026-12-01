# ADR register — v1.1.0
All entries are accepted for the v1 baseline; user explicitly approved the seven scope decisions and Azure/Databricks. Remaining selections are implementation defaults derived from the preceding design, changeable only through an ADR amendment. Empirical settings marked provisional are not measured results.

| ID | Decision and context | Alternatives rejected/deferred | Consequences |
|---|---|---|---|
| 001 | Azure target; free-first local development | immediate paid cloud; multi-cloud | separate adapters; cloud approval gate |
| 002 | Databricks Lakehouse + Delta; integrated BI/ML workflow | PostgreSQL, Synapse, separate warehouse | educational value outweighs dataset scale; compute cost |
| 003 | Daily batch | streaming, hourly | lower cost; up to daily latency; no early warning |
| 004 | Python shared extraction core + local CLI / Azure Functions timer | ADF, direct Spark HTTP extraction | portable tests; manage retries and job dispatch |
| 005 | Original GeoJSON response bytes + private ADLS + Delta | CSV-only, overwriting records | raw preservation; extra storage and audit |
| 006 | Lakeflow dependencies, one timer, durable dispatch | independently scheduled notebooks, Event Hubs | recoverable batch handoff; one active run |
| 007 | California bounding study area; H3 + California counties | global, rectangular grid, county-only | H3 resolution experiment; explicit offshore/outside; no aggregated probabilities |
| 008 | Poisson baseline + logistic/XGBoost challengers | deep learning or ETAS first | independent validation; model may be rejected |
| 009 | MLflow + batch inference | real-time endpoint, daily retraining | versioning and monitoring; promotion gate |
| 010 | Power BI Import; optional public embedding | mandatory embed or DirectQuery | refresh can lag; separate release identifiers |
| 011 | Versioned snapshots and conditional latest pointer | per-visit warehouse queries, dedicated API | cheap serving; limited queries; release consistency |
| 012 | React + TypeScript + MapLibre; Azure Static Web Apps | backend-rendered site, mandatory Azure Maps | portable map rendering; licensed basemap required |
| 013 | Bicep for Azure; Databricks bundle for jobs | manual production provisioning, Terraform | reproducible deployments, IaC tests |
| 014 | GitHub Actions | manual-only CI | PR checks, OIDC where supported, protected deployment |
| 015 | Restricted lakehouse + separate public serving account; least privilege | public lakehouse, embedded secrets | explicit export allowlist; identity integration tests |
| 016 | Revision-aware dual extraction + reconciliation | occurrence-only daily filter | late revisions, filter exits, deletions require explicit resolution |
| 017 | Versioned release data contract with null unsupported probability | arbitrary chart-generated probabilities | scientific integrity and reproducibility |
| [019](019-all-magnitude-acquisition.md) | Acquire all USGS earthquake magnitudes in the California study area | M2.5+ acquisition floor | Separate backfill and cutover state, completeness assessment before model use |

Change procedure: create proposed ADR with context, alternatives, compatibility/migration, risks, cost and test impact; approve, then update spec version. Never silently change the frozen scope or empirical gates after opening held-out results.
