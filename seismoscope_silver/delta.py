"""Load all audited Bronze runs and merge the resulting private Silver tables."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple, cast
from uuid import uuid4

from ingestion.clients.usgs import sha256_hex
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.delta import SparkSession
from seismoscope_bronze.source import Observation
from seismoscope_silver.catalog import Projection, Revision, SilverError, project_silver
from seismoscope_silver.evidence import reconciliation_decisions

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_AUDITS = (
    "SELECT batch_id, manifest_uri, manifest_sha256, mode, expected_count, observed_count "
    "FROM IDENTIFIER(:audit) WHERE status = 'complete'"
)
_OBSERVATIONS = (
    "SELECT r.run_id, r.partition_id, r.row_index, r.observation_id, r.raw_feature, r.payload_sha256, "
    "r.source_event_id, unix_millis(r.source_updated_at), unix_millis(r.observed_at), r.source_file, r.file_sha256 "
    "FROM IDENTIFIER(:raw) AS r LEFT SEMI JOIN IDENTIFIER(:audit) AS a "
    "ON r.run_id = a.batch_id AND a.status = 'complete'"
)
_REVISION_SCHEMA = (
    "canonical_event_id STRING NOT NULL, version_id STRING NOT NULL, source_event_id STRING NOT NULL, "
    "source_updated_at TIMESTAMP_LTZ, first_observed_at TIMESTAMP_LTZ NOT NULL, revision_at TIMESTAMP_LTZ NOT NULL, "
    "payload_sha256 STRING NOT NULL, source_file STRING NOT NULL, observation_id STRING, replacement_id STRING, "
    "occurred_at TIMESTAMP_LTZ, magnitude DOUBLE, mag_type STRING, latitude DOUBLE, longitude DOUBLE, depth_km DOUBLE, "
    "negative_depth BOOLEAN NOT NULL, event_type STRING, source_status STRING, is_active BOOLEAN NOT NULL, "
    "state STRING NOT NULL"
)
_ALIAS_SCHEMA = (
    "source_id STRING NOT NULL, canonical_event_id STRING NOT NULL, valid_from TIMESTAMP_LTZ NOT NULL, "
    "valid_to TIMESTAMP_LTZ, evidence_sha256 STRING NOT NULL, report_uri STRING NOT NULL, confirmed BOOLEAN NOT NULL"
)
_REJECTION_SCHEMA = (
    "observation_id STRING NOT NULL, run_id STRING NOT NULL, source_file STRING NOT NULL, "
    "payload_sha256 STRING NOT NULL, reason STRING NOT NULL, currently_rejected BOOLEAN NOT NULL"
)
_HISTORY_MERGE = (
    "MERGE INTO IDENTIFIER(:target) AS t USING (SELECT * FROM IDENTIFIER(:source)) AS s "
    "ON t.canonical_event_id = s.canonical_event_id AND t.version_id = s.version_id "
    "WHEN MATCHED AND s.first_observed_at < t.first_observed_at THEN UPDATE SET * "
    "WHEN NOT MATCHED THEN INSERT *"
)
_ALIAS_MERGE = (
    "MERGE INTO IDENTIFIER(:target) AS t USING (SELECT * FROM IDENTIFIER(:source)) AS s "
    "ON t.source_id = s.source_id AND t.valid_from = s.valid_from "
    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * "
    "WHEN NOT MATCHED BY SOURCE AND t.confirmed THEN UPDATE SET confirmed = false"
)
_REJECT_MERGE = (
    "MERGE INTO IDENTIFIER(:target) AS t USING (SELECT * FROM IDENTIFIER(:source)) AS s "
    "ON t.observation_id = s.observation_id "
    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * "
    "WHEN NOT MATCHED BY SOURCE AND t.currently_rejected THEN UPDATE SET currently_rejected = false"
)
_CURRENT_MERGE = (
    "MERGE INTO IDENTIFIER(:target) AS t USING (SELECT * FROM IDENTIFIER(:source)) AS s "
    "ON t.canonical_event_id = s.canonical_event_id "
    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * "
    "WHEN NOT MATCHED BY SOURCE AND t.state <> 'superseded_projection' THEN UPDATE SET "
    "is_active = false, state = 'superseded_projection', replacement_id = NULL"
)


class _Audit(NamedTuple):
    batch_id: str
    manifest_uri: str
    manifest_sha256: str
    mode: str
    expected_count: int
    observed_count: int


class SilverCounts(NamedTuple):
    input_count: int
    accepted_count: int
    rejected_count: int
    current_count: int
    history_count: int
    alias_count: int


def load_silver(spark: SparkSession, snapshot_root: Path, *, catalog: str) -> SilverCounts:
    """Reconcile a complete audited Bronze catalog before one-coordinator Silver writes."""
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", catalog):
        raise SilverError("invalid Silver catalog name")
    prefix = f"`{catalog}`"
    try:
        audits, rows = _read_bronze(spark, prefix)
        storage = LocalStorage(snapshot_root)
        decisions = [
            decision
            for audit in audits
            if audit.mode == "reconciliation"
            for decision in reconciliation_decisions(
                storage, audit.manifest_uri, audit.manifest_sha256, rows[audit.batch_id]
            )
        ]
        projection = project_silver((row for batch in rows.values() for row in batch), decisions)
        _write(spark, prefix, projection)
    except SilverError:
        raise
    except Exception:
        # Spark failures can include raw data or workspace details.
        raise SilverError("Silver Delta operation failed") from None
    return SilverCounts(
        projection.input_count,
        projection.accepted_count,
        len(projection.rejected),
        len(projection.current),
        len(projection.history),
        len(projection.aliases),
    )


def _read_bronze(spark: SparkSession, prefix: str) -> tuple[tuple[_Audit, ...], dict[str, list[Observation]]]:
    audit_table = f"{prefix}.bronze.ingestion_audit"
    raw_table = f"{prefix}.bronze.raw_events"
    audits = tuple(
        _Audit(*cast(tuple[str, str, str, str, int, int], record))
        for record in spark.sql(_AUDITS, args={"audit": audit_table}).collect()
    )
    expected = {audit.batch_id: audit.observed_count for audit in audits}
    if not audits:
        raise SilverError("Silver requires at least one completed Bronze audit")
    if len(expected) != len(audits) or any(audit.expected_count != audit.observed_count for audit in audits):
        raise SilverError("Bronze audits do not reconcile")
    records = spark.sql(_OBSERVATIONS, args={"raw": raw_table, "audit": audit_table}).collect()
    rows: dict[str, list[Observation]] = defaultdict(list)
    identities: set[str] = set()
    grains: set[tuple[str, str, int]] = set()
    for record in records:
        row = _observation(cast(Sequence[object], record))
        grain = (row.run_id, row.partition_id, row.row_index)
        if row.observation_id in identities or grain in grains:
            raise SilverError("duplicate audited Bronze observation")
        if sha256_hex(row.raw_feature.encode()) != row.payload_sha256:
            raise SilverError("audited Bronze payload hash differs from its feature")
        identities.add(row.observation_id)
        grains.add(grain)
        rows[row.run_id].append(row)
    if Counter({key: len(value) for key, value in rows.items()}) != Counter(expected):
        raise SilverError("audited Bronze observations do not reconcile")
    return audits, rows


def _observation(record: Sequence[object]) -> Observation:
    run, partition, index, key, raw, digest, source, updated, observed, path, file_digest = record
    return Observation(
        cast(str, run),
        cast(str, partition),
        cast(int, index),
        cast(str, key),
        cast(str, raw),
        cast(str, digest),
        cast(str | None, source),
        None if updated is None else _EPOCH + timedelta(milliseconds=cast(int, updated)),
        _EPOCH + timedelta(milliseconds=cast(int, observed)),
        cast(str, path),
        cast(str, file_digest),
    )


def _row(revision: Revision) -> tuple[object, ...]:
    return (*revision[:-1], *revision.event)


def _write(spark: SparkSession, prefix: str, projection: Projection) -> None:
    with ExitStack() as cleanup:
        _merge(
            spark,
            cleanup,
            f"{prefix}.silver.earthquake_history",
            _REVISION_SCHEMA,
            (_row(row) for row in projection.history),
            _HISTORY_MERGE,
        )
        _merge(
            spark,
            cleanup,
            f"{prefix}.silver.event_aliases",
            _ALIAS_SCHEMA,
            ((*row, True) for row in projection.aliases),
            _ALIAS_MERGE,
        )
        _merge(
            spark,
            cleanup,
            f"{prefix}.silver.rejected_records",
            _REJECTION_SCHEMA,
            ((*row, True) for row in projection.rejected),
            _REJECT_MERGE,
        )
        _merge(
            spark,
            cleanup,
            f"{prefix}.silver.earthquakes",
            _REVISION_SCHEMA + ", h3_cell STRING, county_fips STRING",
            ((*_row(row), None, None) for row in projection.current),
            _CURRENT_MERGE,
        )


def _merge(
    spark: SparkSession,
    cleanup: ExitStack,
    table: str,
    schema: str,
    rows: Iterable[tuple[object, ...]],
    query: str,
) -> None:
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS IDENTIFIER(:target) ({schema}) USING DELTA", args={"target": table}
    ).collect()
    name = f"_silver_{uuid4().hex}"
    cleanup.callback(spark.catalog.dropTempView, name)
    spark.createDataFrame([tuple(record) for record in rows], schema).createOrReplaceTempView(name)
    spark.sql(query, args={"target": table, "source": name}).collect()
