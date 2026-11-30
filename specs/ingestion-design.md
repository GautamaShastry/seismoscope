# Detailed ingestion design — v1.0.0
Status: implementation-ready design; API edge semantics and cloud connectivity must pass integration tests. No live integration has been executed for this specification.

## 1. Contract and responsibilities
Input: USGS FDSN event service (`https://earthquake.usgs.gov/fdsnws/event/1/`), historical start, study bounds, acquisition threshold, persistent control state. Output: immutable exact HTTP response bytes, partition metadata, a completed manifest, durable dispatch state. Ingestion does not flatten records, calculate H3, deduplicate canonical events or forecast. Bronze consumes only committed manifests. UTC timestamps, milliseconds at API boundaries; preserve source values. No API key required for this public source.

## 2. Configuration defaults
| Setting | Value |
|---|---|
| start | 2000-01-01T00:00:00Z |
| bounds | lat 32–42, lon -125–-114 (inclusive) |
| historical acquisition magnitude | 2.5 |
| daily trigger | 08:00 UTC |
| occurrence partitions | calendar months, split adaptively |
| split threshold | 19,000; API limit 20,000 |
| update overlap | 72 hours (initial default, evaluate from data) |
| new occurrence overlap | 7 days (initial default) |
| request timeouts | 10s connect, 90s read |
| retry policy | at most 5 attempts per request, exponential jitter, respect Retry-After; overall execution deadline |
| concurrency | one active extraction/dispatch coordinator, sequential API requests initially |
| reconciliation | weekly recent 90 days + rotating historical month checks and per-event lookups for discrepancies |
| paths | local filesystem initially; Azure ADLS adapter later |

## 3. Query construction and coverage
Use `/count` as preflight where compatible; `/query?format=geojson&orderby=time-asc&limit=20000&nodata=204`. USGS documents inclusive occurrence boundaries, strict updatedafter, default start now minus 30 days, and a 20,000 cap. Always specify explicit occurrence bounds, including for updates. Internally use half-open intervals [start,end) at millisecond precision; translate inclusive endpoint to end minus 1ms or deliberately overfetch and record boundary duplicates (select the former for v1). Preserve unmodified source bytes regardless of boundary duplicates; downstream checks and deduplication. Split windows at integer epoch milliseconds; if unsplittable saturated range, fail without a complete manifest. For ordinary queries compare count and result length; moving catalog can cause mismatch, retry partition boundedly then fail. A count match is not a transactional snapshot guarantee. For deleted-inclusive queries validate format support; do not assume count supports deletion filters; use capped query and split on saturation or documented range-limit error, test metadata count and 204. Never treat arbitrary HTTP 400/404 as empty or a split signal. 204 is successful empty partition with zero-byte response marker. Validate GeoJSON envelope/feature list and metadata count when present; malformed response blocks partition. Capture HTTP status, fetch time, URL parameters and SHA256 of exact response bytes. Use `/version` and response headers where useful; no credentials or entire exception bodies in logs.

## 4. Workflows
### Historical backfill
1. Record baseline start-of-extraction UTC T0; choose frozen occurrence cutoff C0=T0, create durable run and partition plan from 2000 to C0.
2. Query monthly with minmagnitude=2.5 and eventtype=earthquake, split as needed. Keep raw snapshot per leaf. Historical count/record equality and coverage must pass. Commit empty partitions explicitly.
3. Resume by run ID, verify checksums and reuse successful partitions; failed partitions can be retried. Never silently overwrite data. Abort on irrecoverable partition or deadline; continue later.
4. Commit final manifest only after all requested partitions covered; then run revision catch-up from T0 minus overlap, and recent occurrence catch-up. Initialize watermarks only after both committed. Backfill may take multiple sessions; it is not run in one cloud function invocation.

### Daily incremental extraction
1. Acquire coordinator lock/lease; read separate occurrence watermark and revision watermark; recover pending dispatch before new ingestion. Freeze run start C, record parameters, input watermark state and code version.
2. New arrivals: occurrence range [last occurrence watermark - 7d, C), California bounding box, M2.5+, earthquake type. Backfill cutover catches events occurring after C0. Late events with older occurrence times should also be captured by revisions.
3. Revisions: query `updatedafter=last_revision_watermark-72h`, with explicit historical occurrence partitions from 2000 to C. Use bounded study box, no magnitude/eventtype filter on update path, `includedeleted=true` with GeoJSON after live compatibility test. This allows magnitude/type changes and some tombstones. If unsupported, implement a separate `includedeleted=only` query plus active updates; mark deletion coverage unresolved if unavailable. Source update filter has no upper bound; records updated after C may appear. Retain them with actual observation time; do not label them as available at C or discard them. Advance watermark only to run-start C, not max returned updated time, and only once commit succeeds. Queries are non-atomic; overlaps and reconciliation reduce, not eliminate, missed revisions.
4. For prior in-scope IDs disappearing from filtered queries (e.g. coordinates outside bbox, event type change, merge/deletion), use reconciliation and event-ID detail lookup without spatial/magnitude/type filter. Do not infer deletion from absence, 404 or a transient error alone. Explicit deleted status / documented 409 or validated alias mapping must be interpreted with source provenance; ambiguous cases flagged for review. Reconciliation outputs raw observations with same envelope, no direct Silver mutation.
5. Commit all raw leaves and final manifest. Update control state via compare-and-set to point to committed manifest, C watermarks and pending dispatch atomically within one control document. After a crash between manifest and control update, recover orphan committed batch and reapply once. A failed extraction must not advance either watermark. Dispatch committed batch via Lakeflow Jobs Run Now, deterministic idempotency token derived from batch ID, persist job run ID and status. On network ambiguity retry same token; on confirmed failed job use repair/retry with explicit attempt tracking (not a second blind dispatch). Bronze verifies manifest/hash and deduplicates already applied batch IDs. One active job and no publication of incomplete or out-of-order release.
6. Weekly reconciliation: compare IDs for prior 90 days and rotate older monthly coverage, investigate missing IDs via exact lookup (also maintain alias list). Treat all discrepancies as unresolved until source evidence. Track reconciliation coverage and age; this does not guarantee capturing every historical mutation immediately.

## 5. State and storage
```
landing/usgs/{mode}/{batch_id}/part-{partition_id}-{attempt}.geojson
control/runs/{batch_id}/progress.json
control/committed/{batch_id}.json
control/checkpoint.json
```
Successful file writes use create-only semantics; local temporary file + atomic replacement for mutable progress/checkpoint; cloud conditional writes using ETag/lease. Manifest is written last and never mutated. Partial files/failed attempts are never consumed. Run ID stable across resume; partition IDs deterministic from mode and filter set; raw object includes unique attempt or content hash. Manifest schema v1:
```json
{
  "schema_version": "1.0.0",
  "batch_id": "example-only",
  "mode": "backfill",
  "status": "complete",
  "started_at": "2025-02-01T08:00:00Z",
  "committed_at": "2025-02-01T08:02:00Z",
  "coverage": {"start_inclusive": "2025-01-01T00:00:00Z", "end_exclusive": "2025-02-01T00:00:00Z"},
  "source": "USGS ComCat",
  "code_version": "example-commit",
  "partitions": [],
  "raw_record_count": 0
}
```
This example is structural, not a valid completed nonempty-range manifest: real manifest must enumerate every leaf including empty responses. Each partition: id, query parameters, requested half-open bounds, HTTP status, retrieved_at, path, bytes, sha256, count_preflight (nullable), feature_count, attempts, mode, coverage/reconciliation notes. Control state: revision and occurrence watermark, last batch ID, manifest URI, pending dispatch, dispatch token, job run ID, ETag/version. No advance if any required stream incomplete. Raw record count counts observations, not unique earthquakes. Preserve time/updated/ids/net/code/status/type/mag/magType/place/geometry and all other payload fields for Bronze; do not discard missing values at ingestion.

## 6. Interfaces and repo layout
```
ingestion/
  clients/usgs.py        # requests, retries, status and envelope checks
  config.py              # explicit scope and defaults
  partitioning.py        # deterministic half-open windows
  storage/base.py        # put_once, read, list, compare_and_set
  storage/local.py       # local implementation
  storage/adls.py        # deferred until cloud approval
  manifests.py           # progress, commit, hash validation
  backfill.py            # historical extraction and resume
  incremental.py         # occurrence and revision streams
  reconcile.py           # catalog drift and event lookup
  dispatch.py            # durable outbox / Databricks adapter
  cli.py                 # local entrypoint
  function_app.py        # thin timer adapter, deferred deployment
```
Core code independent of Azure imports and scheduler; dependency-inject clock, HTTP session, store and dispatcher. CLI proposed: `python -m ingestion.cli backfill --start 2025-01-01 --end 2025-02-01 --output data/raw`; `resume --batch-id ...`; `incremental`; `verify --batch-id ...`. These are intended commands, not yet implemented. Azure Function runtime plan/deadline, identity and RBAC require verification; if full update scan exceeds execution deadline, partition via durable continuation before committing, not a partial success.

## 7. Test matrix and exit criteria
| ID | Case | Expected |
|---|---|---|
| T01 | valid month | exact bytes, count, checksum and manifest match |
| T02 | zero events/204 | explicit successful empty leaf |
| T03 | oversized / saturated request | split to safe integer-ms leaf coverage |
| T04 | equal boundary event | no gap; exact half-open logical assignment |
| T05 | count changes | bounded partition retry, then fail if unstable |
| T06 | 429 Retry-After / transient 5xx / timeout | bounded retry, no duplicate commit |
| T07 | malformed GeoJSON / unexpected status | fail leaf; no committed manifest |
| T08 | crash after successful leaf | resume same run; verify and skip completed leaves |
| T09 | crash after manifest before checkpoint | recover committed batch once |
| T10 | duplicate run / stale ETag | prevent competing checkpoint advance |
| T11 | updated old event / magnitude drops below M2.5 | captured via revision stream; Silver can inactivate or update |
| T12 | moved-out, deleted, alias change | reconciliation and lookup; do not infer from absence |
| T13 | crash after checkpoint before dispatch | recover pending batch; deterministic token |
| T14 | late update during scan | retain observation; next overlapped run covers boundary |
| T15 | corrupted partition | verify refuses commit/consume |
| T16 | live one-day and one-month requests | compare source count and output; verify 204/deletion semantics as feasible |
| T17 | duplicate replay | Bronze consumes each committed batch idempotently |
| T18 | storage adapter parity | same manifest bytes/schema semantics locally and in Azure |

Phase 1 local gate: T01–T10, T14–T16 for implemented backfill path; incremental/reconciliation/dispatch tests added before ingestion phase closure; T17–T18 integration deferred to Bronze/Azure phases. Mock tests do not count as live integration. No forecast implementation until ingestion, Silver and EDA quality gates pass.

## References
USGS API https://earthquake.usgs.gov/fdsnws/event/1/ ; Azure Blob concurrency https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage ; Jobs API https://learn.microsoft.com/en-us/azure/databricks/dev-tools/api/latest/jobs .
