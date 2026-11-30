"""Checkpoint and resume extraction, and publish verified immutable manifests."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TypedDict, cast
from uuid import uuid4

from ingestion.clients.usgs import MalformedResponseError, sha256_hex, validate_feature_collection
from ingestion.config import ConfigError, QueryFilters, format_api_time, require_utc
from ingestion.partitioning import (
    NON_ATOMIC_COUNT_NOTE,
    FilterFactory,
    LeafResult,
    Partitioner,
    TimeWindow,
    leaf_id,
    month_windows,
    normalized_filter_params,
    validate_mode,
)
from ingestion.storage.base import ObjectExistsError, Storage

SCHEMA_VERSION = "1.0.0"
SOURCE = "USGS ComCat"
_QUERY_CONTROLS = {"starttime", "endtime", "format", "orderby", "limit", "nodata"}
_BATCH_ID = re.compile(r"[0-9a-f]{32}")
_UTC_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class ManifestError(Exception):
    """A run, partition record, or stored object failed verification."""


class RunDeadlineExceededError(ManifestError):
    """The extraction session exhausted its time budget."""


class Coverage(TypedDict):
    start_inclusive: str
    end_exclusive: str


class PartitionRecord(TypedDict):
    partition_id: str
    mode: str
    query_params: dict[str, str]
    coverage: Coverage
    http_status: int
    retrieved_at: str
    path: str
    bytes: int
    sha256: str
    count_preflight: int | None
    feature_count: int
    attempts: int
    http_attempts: int
    notes: list[str]


class _RunHeader(TypedDict):
    schema_version: str
    batch_id: str
    mode: str
    started_at: str
    coverage: Coverage
    source: str
    code_version: str
    partitions: list[PartitionRecord]


class CommittedManifest(_RunHeader):
    status: str
    committed_at: str
    raw_record_count: int


class ManifestStore:
    """Local-first run workflow over the storage contract, with injectable time."""

    def __init__(
        self,
        storage: Storage,
        *,
        clock: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] | None = None,
    ) -> None:
        self._storage = storage
        self._clock = clock or (lambda: datetime.now(UTC))
        self._monotonic = monotonic or time.monotonic

    def start(
        self,
        mode: str,
        requested: TimeWindow,
        make_filters: FilterFactory,
        *,
        code_version: str,
        started_at: datetime | None = None,
    ) -> str:
        """Create a progress document before fetching anything and return its batch ID."""
        validate_mode(mode)
        if not isinstance(code_version, str) or not code_version.strip():
            raise ManifestError("code_version is required")
        filters = _filters_for(requested, make_filters)
        batch_id = uuid4().hex
        self._storage.compare_and_set(
            _progress_key(batch_id),
            None,
            {
                "schema_version": SCHEMA_VERSION,
                "batch_id": batch_id,
                "mode": mode,
                "status": "in_progress",
                "started_at": _timestamp(started_at if started_at is not None else self._clock()),
                "coverage": _coverage(requested),
                "source": SOURCE,
                "code_version": code_version,
                "filter_params": normalized_filter_params(filters),
                "partitions": [],
                "pending_partition": None,
            },
        )
        return batch_id

    def extract(
        self,
        batch_id: str,
        partitioner: Partitioner,
        make_filters: FilterFactory,
        *,
        deadline: float | None = None,
        expected_mode: str | None = None,
    ) -> CommittedManifest:
        """Resume a run, fetching only unverified gaps, then commit and return it."""
        committed_key = _committed_key(batch_id)
        try:
            committed = self._storage.read(committed_key)
        except FileNotFoundError:
            pass
        else:
            return self._verify_for_resume(batch_id, committed, expected_mode, deadline)

        self._check_deadline(deadline)
        progress_key = _progress_key(batch_id)
        progress = _decode(self._storage.read(progress_key))
        header, requested = _header(progress, batch_id, expected_mode)
        stored_version = progress.get("version")
        scope = _string_mapping(progress.get("filter_params"), "filter_params")
        if progress.get("status") != "in_progress" or not isinstance(stored_version, str) or not stored_version:
            raise ManifestError("invalid progress state or version")
        version: str = stored_version
        if normalized_filter_params(_filters_for(requested, make_filters)) != scope:
            raise ManifestError("run filters changed since start")

        progress_fields = {key: value for key, value in progress.items() if key != "version"}
        parts = header["partitions"]
        mode = header["mode"]
        gaps = self._check_parts(batch_id, mode, requested, parts, scope)

        def checkpoint(pending: PartitionRecord | None) -> None:
            nonlocal version
            self._check_deadline(deadline)
            version = self._storage.compare_and_set(
                progress_key,
                version,
                {
                    **progress_fields,
                    "partitions": parts,
                    "pending_partition": pending,
                },
            )

        pending = progress.get("pending_partition")
        if pending is not None:
            if not isinstance(pending, dict):
                raise ManifestError("pending partition must be an object")
            pending_record = cast(PartitionRecord, pending)
            window = _partition_window(pending_record, batch_id, mode, scope)
            if not any(gap.start_ms <= window.start_ms < window.end_ms <= gap.end_ms for gap in gaps):
                raise ManifestError("pending partition is outside the unfilled coverage")
            try:
                raw = self._storage.read(pending_record["path"])
            except FileNotFoundError:
                # The previous process terminated before publishing the raw data.
                checkpoint(None)
            else:
                _check_payload(pending_record, raw)
                parts.append(pending_record)
                checkpoint(None)
                gaps = self._check_parts(batch_id, mode, requested, parts, scope)

        def checked_filters(start: datetime, end: datetime) -> QueryFilters:
            filters = make_filters(start, end)
            if normalized_filter_params(filters) != scope:
                raise ManifestError("partition filters differ from the run filters")
            return filters

        def save_leaf(leaf: LeafResult) -> None:
            record = _record(batch_id, leaf)
            _partition_window(record, batch_id, mode, scope)
            raw = leaf.query.raw_bytes
            _check_payload(record, raw)
            # Persist provenance before the raw write so a restart can finish the
            # checkpoint without querying an already published leaf.
            checkpoint(record)
            self._check_deadline(deadline)
            try:
                self._storage.put_once(record["path"], raw)
            except ObjectExistsError:
                _check_payload(record, self._storage.read(record["path"]))
            parts.append(record)
            # A competing resume loses the CAS and can retry from saved progress.
            checkpoint(None)

        for gap in gaps:
            for month in month_windows(gap):
                partitioner.extract(
                    mode,
                    month,
                    checked_filters,
                    deadline=deadline,
                    on_leaf=save_leaf,
                )

        parts.sort(key=lambda part: part["coverage"]["start_inclusive"])
        if self._check_parts(batch_id, mode, requested, parts, scope):
            raise ManifestError("cannot commit a run with incomplete coverage")
        committed_at = _timestamp(self._clock())
        if _parse_time(committed_at) < _parse_time(header["started_at"]):
            raise ManifestError("commit time precedes the start of the run")
        manifest: CommittedManifest = {
            **header,
            "status": "complete",
            "committed_at": committed_at,
            "raw_record_count": sum(part["feature_count"] for part in parts),
        }
        try:
            data = json.dumps(manifest, sort_keys=True, allow_nan=False).encode("utf-8")
            self._check_deadline(deadline)
            self._storage.put_once(committed_key, data)
        except ObjectExistsError:
            return self._verify_for_resume(
                batch_id,
                self._storage.read(committed_key),
                expected_mode,
                deadline,
            )
        return manifest

    def _check_deadline(self, deadline: float | None) -> None:
        if deadline is not None and self._monotonic() >= deadline:
            raise RunDeadlineExceededError("execution deadline reached; resume the saved batch")

    def _verify_for_resume(
        self,
        batch_id: str,
        raw: bytes,
        expected_mode: str | None,
        deadline: float | None,
    ) -> CommittedManifest:
        self._check_deadline(deadline)
        manifest = self._verify(batch_id, raw, expected_mode)
        self._check_deadline(deadline)
        return manifest

    def verify(self, batch_id: str) -> CommittedManifest:
        """Read committed evidence, checking the schema, coverage, and raw bytes."""
        return self._verify(batch_id, self._storage.read(_committed_key(batch_id)))

    def _verify(
        self,
        batch_id: str,
        raw: bytes,
        expected_mode: str | None = None,
    ) -> CommittedManifest:
        document = _decode(raw)
        header, requested = _header(document, batch_id, expected_mode)
        if document.get("status") != "complete":
            raise ManifestError("manifest status must be complete")
        if _parse_time(document.get("committed_at")) < _parse_time(header["started_at"]):
            raise ManifestError("commit time precedes the start of the run")
        parts = header["partitions"]
        if self._check_parts(batch_id, header["mode"], requested, parts):
            raise ManifestError("manifest coverage is incomplete")
        if _integer(document.get("raw_record_count"), "raw_record_count") != sum(
            part["feature_count"] for part in parts
        ):
            raise ManifestError("raw_record_count does not match the partition counts")
        return cast(CommittedManifest, document)

    def _check_parts(
        self,
        batch_id: str,
        mode: str,
        requested: TimeWindow,
        parts: list[PartitionRecord],
        scope: dict[str, str] | None = None,
    ) -> list[TimeWindow]:
        gaps: list[TimeWindow] = []
        windows = []
        for record in parts:
            window = _partition_window(record, batch_id, mode, scope)
            if scope is None:
                scope = _scope(record["query_params"])
            windows.append((window, record))
        cursor = requested.start_ms
        for window, record in sorted(windows, key=lambda pair: pair[0]):
            if window.start_ms < cursor or window.end_ms > requested.end_ms:
                raise ManifestError("partition coverage overlaps or exceeds the requested period")
            if window.start_ms != cursor:
                gaps.append(TimeWindow(cursor, window.start_ms))
            try:
                raw = self._storage.read(record["path"])
            except FileNotFoundError:
                raise ManifestError(f"missing raw object for {record['partition_id']}") from None
            _check_payload(record, raw)
            cursor = window.end_ms
        if cursor < requested.end_ms:
            gaps.append(TimeWindow(cursor, requested.end_ms))
        return gaps


def _batch_key(batch_id: str) -> str:
    if not isinstance(batch_id, str) or not _BATCH_ID.fullmatch(batch_id):
        raise ManifestError("invalid batch ID")
    return batch_id


def _progress_key(batch_id: str) -> str:
    return f"control/runs/{_batch_key(batch_id)}/progress.json"


def _committed_key(batch_id: str) -> str:
    return f"control/committed/{_batch_key(batch_id)}.json"


def _raw_key(batch_id: str, mode: str, partition_id: str, digest: str) -> str:
    return f"landing/usgs/{mode}/{batch_id}/part-{partition_id}-{digest}.geojson"


def _timestamp(value: datetime) -> str:
    millis = value.replace(microsecond=value.microsecond // 1000 * 1000)
    return require_utc(millis, "storage timestamp").isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _parse_time(value: object) -> datetime:
    if isinstance(value, str) and _UTC_TIMESTAMP.fullmatch(value):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    raise ManifestError("invalid UTC timestamp in run document")


def _coverage(window: TimeWindow) -> Coverage:
    return {"start_inclusive": _timestamp(window.start), "end_exclusive": _timestamp(window.end)}


def _window(value: object) -> TimeWindow:
    if not isinstance(value, dict):
        raise ManifestError("missing coverage object")
    start, end = _parse_time(value.get("start_inclusive")), _parse_time(value.get("end_exclusive"))
    if start >= end:
        raise ManifestError("coverage start must precede its end")
    return TimeWindow.from_datetimes(start, end)


def _filters_for(window: TimeWindow, make_filters: FilterFactory) -> QueryFilters:
    filters = make_filters(window.start, window.api_end_inclusive)
    if filters.starttime != window.start or filters.endtime != window.api_end_inclusive:
        raise ManifestError("filter factory must preserve occurrence bounds")
    return filters


def _scope(query_params: Mapping[str, str]) -> dict[str, str]:
    return {key: value for key, value in query_params.items() if key not in _QUERY_CONTROLS}


def _decode(raw: bytes) -> dict[str, object]:
    try:
        document = json.loads(raw)
    except (ValueError, RecursionError):
        raise ManifestError("invalid JSON in run document") from None
    if not isinstance(document, dict):
        raise ManifestError("run document must be an object")
    return document


def _header(
    document: Mapping[str, object],
    batch_id: str,
    expected_mode: str | None = None,
) -> tuple[_RunHeader, TimeWindow]:
    if document.get("schema_version") != SCHEMA_VERSION or document.get("source") != SOURCE:
        raise ManifestError("unsupported run schema or source")
    if document.get("batch_id") != batch_id:
        raise ManifestError("batch ID differs from the run document")
    mode, code_version = document.get("mode"), document.get("code_version")
    if not isinstance(mode, str) or not isinstance(code_version, str) or not code_version.strip():
        raise ManifestError("invalid mode or code version")
    if expected_mode is not None and mode != expected_mode:
        raise ManifestError(f"batch mode does not match {expected_mode}")
    try:
        validate_mode(mode)
    except ConfigError:
        raise ManifestError("invalid mode") from None
    _parse_time(document.get("started_at"))
    window = _window(document.get("coverage"))
    parts = document.get("partitions")
    if not isinstance(parts, list) or any(not isinstance(part, dict) for part in parts):
        raise ManifestError("partitions must be a list of objects")
    return {
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "mode": mode,
        "source": SOURCE,
        "started_at": cast(str, document["started_at"]),
        "code_version": code_version,
        "coverage": _coverage(window),
        "partitions": cast(list[PartitionRecord], parts),
    }, window


def _string_mapping(value: object, field: str) -> dict[str, str]:
    if not isinstance(value, dict) or any(
        not isinstance(key, str) or not isinstance(item, str) for key, item in value.items()
    ):
        raise ManifestError(f"{field} must map strings to strings")
    return value


def _integer(value: object, field: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ManifestError(f"invalid {field}")
    return value


def _partition_window(
    record: PartitionRecord,
    batch_id: str,
    mode: str,
    scope: Mapping[str, str] | None,
) -> TimeWindow:
    window = _window(record.get("coverage"))
    params = _string_mapping(record.get("query_params"), "query_params")
    actual_scope = _scope(params)
    expected_id = leaf_id(mode, window, actual_scope)
    if scope is not None and actual_scope != scope:
        raise ManifestError("stored partition filters differ from the run filters")
    if record.get("partition_id") != expected_id or record.get("mode") != mode:
        raise ManifestError("invalid partition ID or mode")
    if (
        params.get("starttime") != format_api_time(window.start)
        or params.get("endtime") != format_api_time(window.api_end_inclusive)
        or params.get("format") != "geojson"
        or params.get("orderby") != "time-asc"
        or params.get("nodata") != "204"
        or not re.fullmatch(r"[1-9][0-9]{0,4}", params.get("limit", ""))
    ):
        raise ManifestError("invalid query window, format, or extraction controls")
    digest = record.get("sha256")
    if not isinstance(digest, str) or not _SHA256.fullmatch(digest):
        raise ManifestError("invalid partition SHA-256")
    if record.get("path") != _raw_key(batch_id, mode, expected_id, digest):
        raise ManifestError("invalid raw object path")
    status = _integer(record.get("http_status"), "http_status")
    features = _integer(record.get("feature_count"), "feature_count")
    if status not in (200, 204):
        raise ManifestError("invalid partition HTTP status")
    if "includedeleted" in params:
        if params["includedeleted"] not in ("true", "only") or record.get("count_preflight", False) is not None:
            raise ManifestError("invalid deletion-inclusive query or count_preflight")
    elif _integer(record.get("count_preflight"), "count_preflight") != features:
        raise ManifestError("count_preflight differs from feature_count")
    _integer(record.get("bytes"), "bytes")
    _integer(record.get("attempts"), "attempts", 1)
    _integer(record.get("http_attempts"), "http_attempts", 1)
    _parse_time(record.get("retrieved_at"))
    notes = record.get("notes")
    if not isinstance(notes, list) or any(not isinstance(note, str) for note in notes):
        raise ManifestError("partition notes must be a list of strings")
    return window


def _record(batch_id: str, leaf: LeafResult) -> PartitionRecord:
    query = leaf.query
    notes = list(leaf.notes)
    if leaf.count_preflight is not None:
        notes.append(NON_ATOMIC_COUNT_NOTE)
    return {
        "partition_id": leaf.leaf_id,
        "mode": leaf.mode,
        "coverage": _coverage(leaf.window),
        "query_params": dict(query.params),
        "http_status": query.status,
        "retrieved_at": _timestamp(query.retrieved_at),
        "path": _raw_key(batch_id, leaf.mode, leaf.leaf_id, query.sha256),
        "bytes": len(query.raw_bytes),
        "sha256": query.sha256,
        "count_preflight": leaf.count_preflight,
        "feature_count": leaf.feature_count,
        "attempts": leaf.partition_attempts,
        "http_attempts": query.attempts,
        "notes": notes,
    }


def _check_payload(record: PartitionRecord, raw: bytes) -> None:
    partition_id = record["partition_id"]
    if len(raw) != record["bytes"] or sha256_hex(raw) != record["sha256"]:
        raise ManifestError(f"size or SHA-256 mismatch for {partition_id}")
    if record["http_status"] == 204:
        if raw or record["feature_count"] != 0:
            raise ManifestError(f"nonempty 204 partition {partition_id}")
        return
    try:
        feature_count, _ = validate_feature_collection(raw)
    except MalformedResponseError:
        raise ManifestError(f"invalid GeoJSON envelope for {partition_id}") from None
    if feature_count != record["feature_count"]:
        raise ManifestError(f"feature count differs from raw object for {partition_id}")
