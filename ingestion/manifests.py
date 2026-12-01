"""Checkpoint and resume extraction, and publish verified immutable manifests."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from functools import partial
from typing import Literal, NotRequired, TypedDict, cast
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


DeletionCoverage = Literal["inclusive", "separate", "unresolved"]


class IncrementalInputs(TypedDict):
    base_batch_id: str
    checkpoint_version: str | None
    occurrence_watermark: str
    revision_watermark: str
    deletion_coverage: DeletionCoverage


class StreamCoverage(TypedDict):
    coverage: Coverage
    filter_params: dict[str, str]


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
    incremental: NotRequired[IncrementalInputs]
    streams: NotRequired[dict[str, StreamCoverage]]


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
        if mode == "incremental":
            raise ManifestError("incremental runs require a multi-stream plan")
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

    def start_incremental(
        self,
        batch_id: str,
        requested: TimeWindow,
        streams: Mapping[str, tuple[TimeWindow, FilterFactory]],
        inputs: IncrementalInputs,
        *,
        code_version: str,
    ) -> None:
        """Freeze every stream's window and filters in the same progress document."""
        header: _RunHeader = {
            "schema_version": SCHEMA_VERSION,
            "batch_id": batch_id,
            "mode": "incremental",
            "started_at": _timestamp(requested.end),
            "coverage": _coverage(requested),
            "source": SOURCE,
            "code_version": code_version,
            "partitions": [],
            "incremental": inputs,
            "streams": {
                name: {
                    "coverage": _coverage(window),
                    "filter_params": normalized_filter_params(_filters_for(window, factory)),
                }
                for name, (window, factory) in streams.items()
            },
        }
        _header(header, batch_id, "incremental")
        self._storage.compare_and_set(
            _progress_key(batch_id),
            None,
            {**header, "status": "in_progress", "pending_partition": None},
        )

    def incremental_plan(self, batch_id: str) -> _RunHeader:
        """Read the frozen plan from progress or an already committed manifest."""
        try:
            raw = self._storage.read(_committed_key(batch_id))
        except FileNotFoundError:
            raw = self._storage.read(_progress_key(batch_id))
        header, _ = _header(_decode(raw), batch_id, "incremental")
        return header

    def change_deletion_coverage(self, batch_id: str, deletion: DeletionCoverage) -> None:
        """Switch an uncommitted plan only if all its saved observations remain in scope."""
        try:
            self._storage.read(_committed_key(batch_id))
        except FileNotFoundError:
            pass
        else:
            raise ManifestError("cannot change deletion coverage of a committed batch")
        key = _progress_key(batch_id)
        document = _decode(self._storage.read(key))
        header, requested = _header(document, batch_id, "incremental")
        version = document.pop("version", None)
        if document.get("status") != "in_progress" or not isinstance(version, str) or not version:
            raise ManifestError("invalid progress state or version")
        previous = header["streams"]
        active = {k: v for k, v in previous["revision"]["filter_params"].items() if k != "includedeleted"}
        layouts: dict[str, StreamCoverage] = {
            "occurrence": previous["occurrence"],
            "revision": {
                "coverage": _coverage(requested),
                "filter_params": {**active, "includedeleted": "true"} if deletion == "inclusive" else active,
            },
        }
        if deletion == "separate":
            layouts["deletions"] = {
                "coverage": _coverage(requested),
                "filter_params": {**active, "includedeleted": "only"},
            }
        saved = list(header["partitions"])
        pending = document.get("pending_partition")
        if pending is not None:
            if not isinstance(pending, dict):
                raise ManifestError("pending partition must be an object")
            saved.append(cast(PartitionRecord, pending))
        for part in saved:
            name = _partition_stream(part, previous)
            if layouts.get(name) != previous[name]:
                raise ManifestError("deletion coverage change would discard saved revision observations")
        document["incremental"] = {**header["incremental"], "deletion_coverage": deletion}
        document["streams"] = layouts
        _header(document, batch_id, "incremental")
        self._storage.compare_and_set(key, version, document)

    def extract(
        self,
        batch_id: str,
        partitioner: Partitioner,
        make_filters: FilterFactory | None = None,
        *,
        deadline: float | None = None,
        expected_mode: str | None = None,
        stream_filters: Mapping[str, FilterFactory] | None = None,
    ) -> CommittedManifest:
        """Resume a run, fetching only unverified gaps, then commit and return it."""
        committed_key = _committed_key(batch_id)
        try:
            committed = self._storage.read(committed_key)
        except FileNotFoundError:
            pass
        else:
            return self._verify_for_resume(batch_id, committed, expected_mode, deadline, make_filters, stream_filters)

        self._check_deadline(deadline)
        progress_key = _progress_key(batch_id)
        progress = _decode(self._storage.read(progress_key))
        header, requested = _header(progress, batch_id, expected_mode)
        stored_version = progress.get("version")
        if progress.get("status") != "in_progress" or not isinstance(stored_version, str) or not stored_version:
            raise ManifestError("invalid progress state or version")
        version: str = stored_version
        if "streams" in header:
            layouts = header["streams"]
        else:
            mode = header["mode"]
            layouts = {
                mode: StreamCoverage(
                    coverage=_coverage(requested),
                    filter_params=_string_mapping(progress.get("filter_params"), "filter_params"),
                )
            }
        factories = _matching_factories(header["mode"], layouts, make_filters, stream_filters)

        progress_fields = {key: value for key, value in progress.items() if key != "version"}
        parts = header["partitions"]
        gaps = self._check_streams(batch_id, layouts, parts)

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
            name = _partition_stream(pending_record, layouts)
            window = _partition_window(pending_record, batch_id, name, layouts[name]["filter_params"])
            if not any(gap.start_ms <= window.start_ms < window.end_ms <= gap.end_ms for gap in gaps[name]):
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
                gaps = self._check_streams(batch_id, layouts, parts)

        def save_leaf(leaf: LeafResult) -> None:
            record = _record(batch_id, leaf)
            _partition_window(record, batch_id, leaf.mode, layouts[leaf.mode]["filter_params"])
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

        for name, missing in gaps.items():
            checked_filters = partial(_checked_filters, factory=factories[name], scope=layouts[name]["filter_params"])
            for gap in missing:
                for month in month_windows(gap):
                    partitioner.extract(name, month, checked_filters, deadline=deadline, on_leaf=save_leaf)

        parts.sort(key=lambda part: (part["mode"], part["coverage"]["start_inclusive"]))
        if any(self._check_streams(batch_id, layouts, parts).values()):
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
                make_filters,
                stream_filters,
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
        make_filters: FilterFactory | None,
        stream_filters: Mapping[str, FilterFactory] | None,
    ) -> CommittedManifest:
        self._check_deadline(deadline)
        manifest = self._verify(batch_id, raw, expected_mode, verify_payload=False)
        mode = manifest["mode"]
        if "streams" in manifest:
            layouts = manifest["streams"]
        else:
            layouts = {
                mode: StreamCoverage(
                    coverage=manifest["coverage"],
                    filter_params=partition_scope(manifest["partitions"][0]["query_params"]),
                )
            }
        _matching_factories(mode, layouts, make_filters, stream_filters)
        for record in manifest["partitions"]:
            self._check_deadline(deadline)
            self.read_partition(record)
        self._check_deadline(deadline)
        return manifest

    def verify(self, batch_id: str) -> CommittedManifest:
        """Read committed evidence, checking the schema, coverage, and raw bytes."""
        return self._verify(batch_id, self._storage.read(_committed_key(batch_id)))

    def read_metadata(self, batch_id: str) -> CommittedManifest:
        """Verify the committed metadata. Call read_partition before using any selected raw bytes."""
        return self.parse_metadata(batch_id, self._storage.read(_committed_key(batch_id)))

    def parse_metadata(self, batch_id: str, raw: bytes) -> CommittedManifest:
        """Validate bytes read from the committed key, without reading the referenced raw objects."""
        return self._verify(_batch_key(batch_id), raw, verify_payload=False)

    def read_partition(self, record: PartitionRecord) -> bytes:
        """Verify and return the exact bytes of a partition from a validated manifest."""
        try:
            raw = self._storage.read(record["path"])
        except FileNotFoundError:
            raise ManifestError(f"missing raw object for {record['partition_id']}") from None
        _check_payload(record, raw)
        return raw

    def _verify(
        self,
        batch_id: str,
        raw: bytes,
        expected_mode: str | None = None,
        *,
        verify_payload: bool = True,
    ) -> CommittedManifest:
        document = _decode(raw)
        header, requested = _header(document, batch_id, expected_mode)
        if document.get("status") != "complete":
            raise ManifestError("manifest status must be complete")
        if _parse_time(document.get("committed_at")) < _parse_time(header["started_at"]):
            raise ManifestError("commit time precedes the start of the run")
        parts = header["partitions"]
        if "streams" in header:
            incomplete = any(
                self._check_streams(
                    batch_id,
                    header["streams"],
                    parts,
                    verify_payload=verify_payload,
                ).values()
            )
        else:
            incomplete = bool(
                self._check_parts(
                    batch_id,
                    header["mode"],
                    requested,
                    parts,
                    verify_payload=verify_payload,
                )
            )
        if incomplete:
            raise ManifestError("manifest coverage is incomplete")
        if _integer(document.get("raw_record_count"), "raw_record_count") != sum(
            part["feature_count"] for part in parts
        ):
            raise ManifestError("raw_record_count does not match the partition counts")
        return cast(CommittedManifest, document)

    def _check_streams(
        self,
        batch_id: str,
        layouts: Mapping[str, StreamCoverage],
        parts: list[PartitionRecord],
        *,
        verify_payload: bool = True,
    ) -> dict[str, list[TimeWindow]]:
        grouped: dict[str, list[PartitionRecord]] = {name: [] for name in layouts}
        for part in parts:
            grouped[_partition_stream(part, layouts)].append(part)
        return {
            name: self._check_parts(
                batch_id,
                name,
                _window(layout["coverage"]),
                grouped[name],
                layout["filter_params"],
                verify_payload=verify_payload,
            )
            for name, layout in layouts.items()
        }

    def _check_parts(
        self,
        batch_id: str,
        mode: str,
        requested: TimeWindow,
        parts: list[PartitionRecord],
        scope: dict[str, str] | None = None,
        *,
        verify_payload: bool = True,
    ) -> list[TimeWindow]:
        gaps: list[TimeWindow] = []
        windows = []
        for record in parts:
            window = _partition_window(record, batch_id, mode, scope)
            if scope is None:
                scope = partition_scope(record["query_params"])
            windows.append((window, record))
        cursor = requested.start_ms
        for window, record in sorted(windows, key=lambda pair: pair[0]):
            if window.start_ms < cursor or window.end_ms > requested.end_ms:
                raise ManifestError("partition coverage overlaps or exceeds the requested period")
            if window.start_ms != cursor:
                gaps.append(TimeWindow(cursor, window.start_ms))
            if verify_payload:
                self.read_partition(record)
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


def _matching_factories(
    mode: str,
    layouts: Mapping[str, StreamCoverage],
    make_filters: FilterFactory | None,
    stream_filters: Mapping[str, FilterFactory] | None,
) -> Mapping[str, FilterFactory]:
    if mode == "incremental":
        factories = stream_filters or {}
    elif make_filters is not None:
        factories = {mode: make_filters}
    else:
        raise ManifestError("single-stream extraction requires a filter factory")
    if factories.keys() != layouts.keys():
        raise ManifestError("extraction stream names differ from the saved plan")
    for name, layout in layouts.items():
        params = normalized_filter_params(_filters_for(_window(layout["coverage"]), factories[name]))
        if params != layout["filter_params"]:
            raise ManifestError("run filters changed since start")
    return factories


def _checked_filters(
    start: datetime,
    end: datetime,
    *,
    factory: FilterFactory,
    scope: Mapping[str, str],
) -> QueryFilters:
    filters = factory(start, end)
    if normalized_filter_params(filters) != scope:
        raise ManifestError("partition filters differ from the run filters")
    return filters


def partition_scope(query_params: Mapping[str, str]) -> dict[str, str]:
    """Return source filters without occurrence bounds and transport controls."""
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
    header: _RunHeader = {
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "mode": mode,
        "source": SOURCE,
        "started_at": cast(str, document["started_at"]),
        "code_version": code_version,
        "coverage": _coverage(window),
        "partitions": cast(list[PartitionRecord], parts),
    }
    if mode == "incremental":
        inputs, streams = _incremental_layout(document, window)
        header["incremental"] = inputs
        header["streams"] = streams
    elif "incremental" in document or "streams" in document:
        raise ManifestError("stream metadata requires incremental mode")
    return header, window


def _incremental_layout(
    document: Mapping[str, object],
    requested: TimeWindow,
) -> tuple[IncrementalInputs, dict[str, StreamCoverage]]:
    inputs = document.get("incremental")
    streams = document.get("streams")
    if not isinstance(inputs, dict) or not isinstance(streams, dict):
        raise ManifestError("incremental manifest requires stream and checkpoint metadata")
    deletion = inputs.get("deletion_coverage")
    if deletion not in ("inclusive", "separate", "unresolved"):
        raise ManifestError("invalid deletion coverage")
    base_id = inputs.get("base_batch_id")
    version = inputs.get("checkpoint_version")
    if not isinstance(base_id, str) or not _BATCH_ID.fullmatch(base_id):
        raise ManifestError("invalid incremental base batch ID")
    if "checkpoint_version" not in inputs or (version is not None and (not isinstance(version, str) or not version)):
        raise ManifestError("invalid input checkpoint version")
    occurrence_watermark = _parse_time(inputs.get("occurrence_watermark"))
    revision_watermark = _parse_time(inputs.get("revision_watermark"))
    if max(occurrence_watermark, revision_watermark) >= requested.end:
        raise ManifestError("incremental cutoff must advance both input watermarks")
    if _parse_time(document.get("started_at")) != requested.end:
        raise ManifestError("incremental cutoff must match the frozen run start")
    names = ("occurrence", "revision", "deletions") if deletion == "separate" else ("occurrence", "revision")
    if streams.keys() != set(names):
        raise ManifestError("missing or unexpected required incremental streams")
    result: dict[str, StreamCoverage] = {}
    for name in names:
        stream = streams[name]
        if not isinstance(stream, dict):
            raise ManifestError("invalid stream metadata")
        window = _window(stream.get("coverage"))
        if window.end != requested.end or window.start < requested.start:
            raise ManifestError("stream coverage exceeds the incremental batch bounds")
        scope = _string_mapping(stream.get("filter_params"), "filter_params")
        if name == "occurrence":
            if window.start > occurrence_watermark:
                raise ManifestError("occurrence stream omits part of its watermark interval")
            if "eventtype" not in scope or {"updatedafter", "includedeleted"} & scope.keys():
                raise ManifestError("invalid occurrence stream filters")
        else:
            expected = "only" if name == "deletions" else ("true" if deletion == "inclusive" else None)
            if window != requested or scope.get("includedeleted") != expected:
                raise ManifestError("revision stream does not match occurrence bounds or deletion policy")
            if {"minmagnitude", "maxmagnitude", "eventtype"} & scope.keys() or "updatedafter" not in scope:
                raise ManifestError("revision stream must use updatedafter without magnitude or type filters")
            if _parse_time(scope["updatedafter"] + "Z") > revision_watermark:
                raise ManifestError("revision query starts after the saved watermark")
        result[name] = {"coverage": _coverage(window), "filter_params": scope}
    return cast(IncrementalInputs, inputs), result


def _partition_stream(record: PartitionRecord, layouts: Mapping[str, StreamCoverage]) -> str:
    name = record.get("mode")
    if not isinstance(name, str) or name not in layouts:
        raise ManifestError("partition names an unknown stream")
    return name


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
    actual_scope = partition_scope(params)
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
