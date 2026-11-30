# Silver earthquake catalog

Run Silver after Bronze has committed its audit. Use the same private catalog, a prepared `silver` schema, and the private volume root that contains any reconciliation reports and their artifacts. The notebook needs access to read Bronze and the volume and to create, read, and modify the four Silver tables. Install the project wheel as described in the [Bronze runbook](../bronze/README.md).

```python
from pathlib import Path

from seismoscope_silver.delta import load_silver

root = Path("/Volumes/catalog/schema/files/synthetic-snapshot")
counts = load_silver(spark, root, catalog="catalog")
assert counts.input_count == counts.accepted_count + counts.rejected_count
```

| Table | Grain | Use |
|---|---|---|
| `silver.earthquakes` | `canonical_event_id` | Current status, revision, and typed event fields. Filter to `is_active` for the active catalog. Superseded aliases retain their replacement ID. |
| `silver.earthquake_history` | `canonical_event_id, version_id` | Observed versions, source timestamps, first observation, payload or response hash, and raw provenance. Older versions and prior accepted versions are retained. |
| `silver.event_aliases` | `source_id, valid_from` | Direct links confirmed by exact reconciliation evidence. Follow confirmed links transitively over half-open validity intervals. |
| `silver.rejected_records` | `observation_id` | Validation reasons and Bronze provenance. Filter to `currently_rejected` to reconcile against the current projection's counts. |

Silver orders revisions by source update time. A replay of an identical revision for a source ID keeps its earliest observation. Divergent payload hashes with the same source ID and update timestamp are quarantined. After a confirmed alias, a preferred-ID record takes precedence when the linked source IDs report the same revision time. Each audited Bronze observation contributes to either the accepted or rejected count. Identical observations still count individually even when they share a history version.

Missing ID, occurrence or update time, and invalid coordinates or depth are quarantined. Missing or invalid magnitude remains null. Negative depth is retained with a flag. A known earthquake that moves outside the study bounds or changes type has an inactive current state. A magnitude revision below the historical acquisition threshold is retained. DBX-003 assigns geography at the [Gold release grain](../gold/README.md) so candidate H3 resolutions and boundary versions can coexist. The scalar H3 and county fields in Silver are nullable.

A documented HTTP 409 or verified explicit deleted feature can provide a tombstone even when the feature's geometry or times fail validation. When a source update time is unavailable, the tombstone uses the verified lookup time for ordering and preserves the latest unambiguous prior fields where available. Absence and HTTP 404 leave the current event unchanged. A lookup against an already superseded alias cannot by itself deactivate its preferred ID.

Use one coordinator and keep all completed Bronze runs available. This implementation projects the complete audited Bronze catalog in driver memory. Use bounded synthetic batches in Free Edition. Silver merges history, aliases, rejections, and current state in that order. Each table write commits separately. If a run stops partway through, retry Silver from the same audited Bronze catalog before publishing downstream outputs. The [Free Edition smoke run](../../tickets/evidence/DBX-003.md#databricks-free-edition-smoke) verified a Delta write and replay with one synthetic event.
