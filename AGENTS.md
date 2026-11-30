# SeismoScope — repository instructions for coding agents
Baseline: frozen architecture v1.0.0, 2026-11-29. Applies to all agents and all directories.

## Mission and authority
Build a reproducible California-region earthquake analytics and experimental probabilistic forecasting platform, with Azure Databricks, Power BI and a public static website. It is NOT an earthquake warning, exact prediction or disaster-risk product.
Read `specs/system-design.md`, `specs/adr/README.md`, `specs/ingestion-design.md` (for ingestion) and the assigned file in `tickets/`. The frozen specs and ADRs govern architecture; tickets refine implementation but cannot override them. In conflicts, stop the affected change, document the conflict and propose an ADR amendment; continue safe independent work. Do not modify approved specs without human approval. `specs/implementation-tickets.md` is the original backlog; `tickets/` elaborates it. `tickets/STATUS.md` tracks actual progress, not claims.

## Non-negotiable architecture
- Azure target, Databricks Lakehouse: raw GeoJSON landing, Bronze observations, Silver canonical/current + history, Gold analytics/features/forecasts. Delta Lake, Unity Catalog, Lakeflow Jobs, MLflow. No redundant warehouse, ADF, Kafka, Kubernetes, dedicated serving backend or model endpoint.
- Local Python ingestion and filesystem first; Free Edition via file upload where feasible. No paid resource provisioning, cloud deployments, public publishing, credential creation, or broad historical download without explicit human authorization. Free Edition is not an Azure workspace. Azure adapters are deferred to their tickets.
- California acquisition bbox 32–42 latitude and -125–-114 longitude inclusive; M2.5+ historical acquisition beginning 2000, subject to completeness; revisions must not filter by magnitude/type. H3 forecast cells, counties for historical BI; H3 resolution 4 is an experiment, not a frozen empirical result. County forecasts only if separately validated. Daily UTC batch, one coordinator and committed-manifest handoff.
- Forecast targets: at least one M4+ or M5+ event in 7/30/365 days. Poisson baseline mandatory; logistic regression and XGBoost challengers. Never invent results, claim exact prediction, use future information, tune on held-out test, or aggregate probabilities across cells. Null unsupported probabilities; clear limitations and timestamps. Distinguish retrospective revised-catalog analysis from prospective as-known forecasts.
- Power BI Import and five report pages; DAX does not independently calculate or aggregate forecast probabilities. Optional public embedding only with approval and permissions. React/TypeScript/MapLibre website reads immutable versioned public snapshots with a single conditional latest pointer; no visitor access to Databricks. Raw landing and internal logs remain private.

## Work protocol (every ticket)
1. Inspect repository tree, existing changes, current ticket and dependencies. Preserve user changes; do not reset, clean, force push, or overwrite unrelated files.
2. Report a short implementation plan: requirements, affected files, tests, assumptions. If dependencies are incomplete, mark blocked; do not fabricate them.
3. Implement only the assigned ticket, preferably test-first. Keep changes minimal. Add typed interfaces, structured safe errors/logging, documentation and deterministic fixtures. Follow existing style; avoid new dependencies unless justified and pinned in the project's dependency manifest. Avoid unnecessary refactors.
4. Run targeted tests, then applicable regression checks. Mock external calls in ordinary CI; opt-in live integration only with bounded scope and network access. Do not suppress failures, weaken assertions, hardcode expected outputs or use generated fake data as evidence. Record actual commands, exit status, test counts and whether evidence is mock/live/manual. If unable to run a check, mark NOT RUN with reason. Before handing off, `python scripts/check.py` (ruff lint + format, mypy strict, unit tests; same gate as CI) must pass; fix findings rather than adding ignores, and justify any unavoidable `noqa`/`type: ignore` inline.
5. Review the diff against specs, security, error paths, backward compatibility and edge cases. If a required test fails, leave ticket open. Human reviews and accepts before next ticket. Do not push, commit, deploy or edit unrelated resources unless explicitly requested.
6. Update STATUS with evidence and open blockers, not an invented completion. Provide handoff summary including files, tests, risks, decisions, status and next ticket. Never claim a PBIX/report or cloud deployment exists unless it was actually produced and verified.

## Engineering conventions
Python core: explicit UTC timestamps, millisecond precision for source intervals, type hints, injected HTTP/clock/storage dependencies where useful; avoid global mutable state. Keep requests as initial HTTP dependency and unittest as starter test framework unless a justified change is approved. Tests use temporary paths and no cloud access. Spark/Delta: explicit schemas and deterministic deduplicated MERGE inputs; no destructive table resets. Frontend: typed contracts, accessible controls, safe text rendering, error/stale/loading/empty states, map attribution, no secrets. Git: ignore data/raw, local credentials, .venv, caches, build outputs; use small synthetic test fixtures explicitly labeled. CI has no paid deployment by default. Bicep and Databricks bundle validate before any approved apply. Keep credentials out of logs and files; least-privilege managed identities in Azure.

## Output format
- Ticket ID and status: IMPLEMENTED / PARTIAL / BLOCKED / READY FOR REVIEW (human acceptance is separate)
- Summary of changes and exact files
- Commands and actual results, evidence location; mock vs live vs manual
- Acceptance criteria: PASS / FAIL / NOT RUN, with evidence
- Known limitations, spec conflicts, security/cost implications
- Next ticket, without implementing it
