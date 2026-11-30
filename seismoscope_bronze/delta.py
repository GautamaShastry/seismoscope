"""Databricks entry point for the private Bronze Delta tables."""

from __future__ import annotations

import re
from collections.abc import Iterable
from contextlib import ExitStack
from pathlib import Path
from typing import Protocol
from uuid import uuid4

from ingestion.storage.local import LocalStorage
from seismoscope_bronze.loader import apply_snapshot
from seismoscope_bronze.source import Audit, BronzeError, Snapshot, read_snapshot

_RAW_SCHEMA = (
    "run_id STRING NOT NULL, partition_id STRING NOT NULL, row_index BIGINT NOT NULL, "
    "observation_id STRING NOT NULL, raw_feature STRING NOT NULL, payload_sha256 STRING NOT NULL, "
    "source_event_id STRING, source_updated_at TIMESTAMP_LTZ, observed_at TIMESTAMP_LTZ NOT NULL, "
    "source_file STRING NOT NULL, file_sha256 STRING NOT NULL"
)
_AUDIT_SCHEMA = (
    "batch_id STRING NOT NULL, manifest_uri STRING NOT NULL, manifest_sha256 STRING NOT NULL, "
    "mode STRING NOT NULL, status STRING NOT NULL, committed_at TIMESTAMP_LTZ NOT NULL, coverage_json STRING NOT NULL, "
    "expected_count BIGINT NOT NULL, observed_count BIGINT NOT NULL, file_count BIGINT NOT NULL, "
    "files_json STRING NOT NULL"
)
_MERGE = "MERGE INTO IDENTIFIER(:target) AS t USING (SELECT * FROM IDENTIFIER(:source)) AS s ON "
_INSERT = " WHEN NOT MATCHED THEN INSERT *"
_RAW_MERGE = _MERGE + "t.run_id = s.run_id AND t.partition_id = s.partition_id AND t.row_index = s.row_index" + _INSERT
_AUDIT_MERGE = _MERGE + "t.batch_id = s.batch_id" + _INSERT
_EXTRA = (
    "SELECT 1 FROM (SELECT * FROM IDENTIFIER(:target) WHERE IDENTIFIER(:scope) = :batch "
    "EXCEPT ALL SELECT * FROM IDENTIFIER(:source)) AS diff LIMIT 1"
)
_MISSING = (
    "SELECT 1 FROM (SELECT * FROM IDENTIFIER(:source) EXCEPT ALL "
    "SELECT * FROM IDENTIFIER(:target) WHERE IDENTIFIER(:scope) = :batch) AS diff LIMIT 1"
)


class _Frame(Protocol):
    def collect(self) -> list[object]: ...

    def createOrReplaceTempView(self, name: str, /) -> None: ...


class _Catalog(Protocol):
    def dropTempView(self, viewName: str, /) -> bool: ...


class SparkSession(Protocol):
    """The runtime supplies Spark, so the ingestion package has no Spark dependency."""

    @property
    def catalog(self) -> _Catalog: ...

    def sql(self, sqlQuery: str, /, *, args: dict[str, str]) -> _Frame: ...

    def createDataFrame(self, data: Iterable[tuple[object, ...]], schema: str, /) -> _Frame: ...


def load_delta_batch(spark: SparkSession, snapshot_root: Path, manifest_uri: str, *, catalog: str) -> Audit:
    """Apply one committed batch from a local or uploaded Unity Catalog volume root."""
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", catalog):
        raise BronzeError("invalid Bronze catalog name")
    snapshot = read_snapshot(LocalStorage(snapshot_root), manifest_uri)
    try:
        with ExitStack() as cleanup:
            raw = _Table(
                spark,
                f"`{catalog}`.bronze.raw_events",
                "run_id",
                _RAW_MERGE,
                snapshot.audit.batch_id,
            )
            audit = _Table(
                spark,
                f"`{catalog}`.bronze.ingestion_audit",
                "batch_id",
                _AUDIT_MERGE,
                snapshot.audit.batch_id,
            )
            raw.stage(snapshot.observations, _RAW_SCHEMA, cleanup)
            audit.stage((snapshot.audit,), _AUDIT_SCHEMA, cleanup)
            apply_snapshot(_DeltaTarget(raw, audit), snapshot)
    except BronzeError:
        raise
    except Exception:
        # Spark diagnostics can echo private table data or environment details.
        raise BronzeError("Bronze Delta operation failed") from None
    return snapshot.audit


class _Table:
    def __init__(self, spark: SparkSession, name: str, scope: str, merge_query: str, batch_id: str) -> None:
        self.spark = spark
        self.name = name
        self.merge_query = merge_query
        self.view = f"_bronze_{uuid4().hex}"
        self.args = {"target": name, "source": self.view, "scope": scope, "batch": batch_id}

    def stage(self, rows: Iterable[tuple[object, ...]], schema: str, cleanup: ExitStack) -> None:
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS IDENTIFIER(:target) ({schema}) USING DELTA", args={"target": self.name}
        ).collect()
        cleanup.callback(self.spark.catalog.dropTempView, self.view)
        self.spark.createDataFrame([tuple(row) for row in rows], schema).createOrReplaceTempView(self.view)

    def missing(self) -> bool:
        if self.spark.sql(_EXTRA, args=self.args).collect():
            raise BronzeError("conflicting or duplicate rows in Bronze target")
        return bool(self.spark.sql(_MISSING, args=self.args).collect())

    def merge(self) -> None:
        self.spark.sql(self.merge_query, args={"target": self.name, "source": self.view}).collect()


class _DeltaTarget:
    def __init__(self, raw: _Table, audit: _Table) -> None:
        self.raw = raw
        self.audit = audit

    def audit_exists(self, snapshot: Snapshot) -> bool:
        return not self.audit.missing()

    def observations_missing(self, snapshot: Snapshot) -> bool:
        return self.raw.missing()

    def insert_observations(self, snapshot: Snapshot) -> None:
        self.raw.merge()

    def insert_audit(self, snapshot: Snapshot) -> None:
        self.audit.merge()
