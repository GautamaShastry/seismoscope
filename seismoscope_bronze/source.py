"""Read committed manifests and retain the original UTF-8 feature spans."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

from ingestion.clients.usgs import MalformedResponseError, is_event_id, parse_event_feature, sha256_hex
from ingestion.manifests import ManifestError, ManifestStore, PartitionRecord
from ingestion.reconcile import ReconciliationError, verify_detail
from ingestion.storage.base import Storage, StorageError

_ID = r"[0-9a-f]{32}"
_STANDARD = re.compile(rf"control/committed/({_ID})\.json")
_REPORT = re.compile(rf"control/reconciliation/committed/({_ID})/({_ID})\.json")
_STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", re.ASCII)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_UNRESOLVED = {"unresolved", "lookup_failed", "alias_conflict"}
_CLASSIFICATIONS = _UNRESOLVED | {"deleted", "alias_merge", "moved_out", "scope_changed"}


class BronzeError(Exception):
    """A snapshot or its Bronze target failed validation."""


class Observation(NamedTuple):
    run_id: str
    partition_id: str
    row_index: int
    observation_id: str
    raw_feature: str
    payload_sha256: str
    source_event_id: str | None
    source_updated_at: datetime | None
    observed_at: datetime
    source_file: str
    file_sha256: str


class Audit(NamedTuple):
    batch_id: str
    manifest_uri: str
    manifest_sha256: str
    mode: str
    status: str
    committed_at: datetime
    coverage_json: str
    expected_count: int
    observed_count: int
    file_count: int
    files_json: str


class Snapshot(NamedTuple):
    observations: tuple[Observation, ...]
    audit: Audit


def read_snapshot(storage: Storage, manifest_uri: str, *, expected_manifest_sha256: str | None = None) -> Snapshot:
    """Verify all referenced input before returning a batch staged for Bronze."""
    standard = _STANDARD.fullmatch(manifest_uri)
    report = _REPORT.fullmatch(manifest_uri)
    match = standard or report
    if match is None:
        raise BronzeError("expected a relative committed manifest URI")
    try:
        raw = storage.read(manifest_uri)
        if expected_manifest_sha256 is not None and sha256_hex(raw) != expected_manifest_sha256:
            raise BronzeError("committed manifest differs from its expected digest")
        if report is not None:
            return _reconciliation(storage, manifest_uri, raw, report[1], report[2])
        return _standard(storage, manifest_uri, raw, match[1])
    except (FileNotFoundError, StorageError):
        raise BronzeError("committed manifest or referenced object is missing or inaccessible") from None
    except (ManifestError, ReconciliationError, MalformedResponseError, ValueError, RecursionError):
        raise BronzeError("invalid committed manifest or referenced raw payload") from None


def _standard(storage: Storage, uri: str, raw: bytes, batch: str) -> Snapshot:
    store = ManifestStore(storage)
    manifest = store.parse_metadata(batch, raw)
    rows: list[Observation] = []
    files = []
    for part in manifest["partitions"]:
        rows.extend(iter_partition_observations(store, batch, part))
        files.append(_file_evidence(part))
    coverage: dict[str, object] = {
        "window": manifest["coverage"],
        "streams": manifest.get("streams", {}),
        "incremental": manifest.get("incremental"),
    }
    return _snapshot(
        rows, files, batch, uri, raw, manifest["mode"], manifest["committed_at"], coverage, manifest["raw_record_count"]
    )


def iter_partition_observations(store: ManifestStore, batch: str, part: PartitionRecord) -> Iterator[Observation]:
    """Verify a leaf from validated manifest metadata and yield its exact Bronze rows."""
    body = store.read_partition(part)
    if part["http_status"] == 200:
        yield from _observations(body, batch, part["partition_id"], part["path"], part["sha256"], part["retrieved_at"])


def _reconciliation(storage: Storage, uri: str, raw: bytes, anchor: str, run: str) -> Snapshot:
    report = json.loads(raw)
    if (
        not isinstance(report, dict)
        or report.get("mode") != "reconciliation"
        or report.get("source") != "USGS ComCat"
        or report.get("schema_version") != "1.0.0"
        or report.get("status") != "complete"
        or report.get("run_id") != run
        or report.get("anchor_batch_id") != anchor
        or not isinstance(report.get("baseline_batch_id"), str)
        or not re.fullmatch(_ID, report["baseline_batch_id"])
        or not isinstance(report.get("code_version"), str)
        or not report["code_version"]
    ):
        raise BronzeError("invalid committed reconciliation identity")
    if _time(report.get("checked_at")) < _time(report.get("cutoff")):
        raise BronzeError("reconciliation check predates its cutoff")
    scans = _scan_coverage(storage, report.get("scans"))
    discrepancies = report.get("discrepancies")
    if not isinstance(discrepancies, list):
        raise BronzeError("invalid reconciliation discrepancies")
    rows: list[Observation] = []
    files = []
    seen: set[str] = set()
    missing: Counter[str] = Counter()
    unresolved = 0
    for item in discrepancies:
        if not isinstance(item, dict) or not is_event_id(item.get("event_id")):
            raise BronzeError("invalid reconciliation lookup")
        event_id = item["event_id"]
        if event_id in seen:
            raise BronzeError("duplicate reconciliation lookup")
        seen.add(event_id)
        names, kind, entries = item.get("scans"), item.get("classification"), item.get("details")
        if (
            not isinstance(names, list)
            or not names
            or any(not isinstance(name, str) or name not in scans for name in names)
            or len(set(names)) != len(names)
            or not isinstance(kind, str)
            or kind not in _CLASSIFICATIONS
            or not isinstance(entries, list)
            or (not entries and not _valid_lookup_error(item.get("lookup_error")))
        ):
            raise BronzeError("invalid reconciliation discrepancy metadata")
        missing.update(names)
        unresolved += kind in _UNRESOLVED
        seen_requests: set[str] = set()
        for entry in entries:
            body = verify_detail(storage, run, event_id, entry)
            request = _json(entry["query_params"])
            if request in seen_requests:
                raise BronzeError("duplicate reconciliation detail request")
            seen_requests.add(request)
            _time(entry.get("retrieved_at"))
            files.append(_file_evidence(entry))
            if entry["http_status"] == 200:
                parse_event_feature(body)
                path = entry["path"]
                rows.extend(
                    _observations(
                        body, run, sha256_hex(path.encode()), path, entry["sha256"], entry["retrieved_at"], detail=True
                    )
                )
    if type(report.get("unresolved_count")) is not int or report["unresolved_count"] != unresolved:
        raise BronzeError("reconciliation unresolved count differs from discrepancies")
    if any(scan["missing_ids"] != missing[name] for name, scan in scans.items()):
        raise BronzeError("linked scan missing count differs from discrepancies")
    coverage = {
        "cutoff": report["cutoff"],
        "anchor_batch_id": anchor,
        "baseline_batch_id": report["baseline_batch_id"],
        "scans": scans,
    }
    return _snapshot(
        rows, files, run, uri, raw, report["mode"], report["checked_at"], coverage, report.get("raw_record_count")
    )


def _valid_lookup_error(error: object) -> bool:
    return (
        isinstance(error, dict)
        and isinstance(error.get("kind"), str)
        and bool(error["kind"])
        and type(error.get("attempts")) is int
        and error["attempts"] >= 0
        and (error.get("http_status") is None or type(error["http_status"]) is int)
    )


def _scan_coverage(storage: Storage, scans: object) -> dict[str, dict[str, object]]:
    if not isinstance(scans, dict) or set(scans) not in ({"recent"}, {"recent", "historical"}):
        raise BronzeError("invalid reconciliation scan coverage")
    store = ManifestStore(storage)
    result: dict[str, dict[str, object]] = {}
    for name, scan in scans.items():
        if not isinstance(scan, dict) or type(scan.get("missing_ids")) is not int:
            raise BronzeError("invalid reconciliation scan")
        batch = scan.get("batch_id")
        if not isinstance(batch, str) or not re.fullmatch(_ID, batch):
            raise BronzeError("invalid linked scan batch ID")
        raw = storage.read(f"control/committed/{batch}.json")
        manifest = store.parse_metadata(batch, raw)
        if manifest["mode"] != f"reconcile-{name}" or manifest["coverage"] != scan.get("coverage"):
            raise BronzeError("linked scan differs from reconciliation coverage")
        for part in manifest["partitions"]:
            store.read_partition(part)
        result[name] = {**scan, "manifest_sha256": sha256_hex(raw)}
    return result


def _file_evidence(entry: Mapping[str, object]) -> dict[str, object]:
    return {key: entry[key] for key in ("path", "bytes", "sha256", "http_status", "feature_count")}


def _snapshot(
    rows: list[Observation],
    files: list[dict[str, object]],
    batch: str,
    uri: str,
    raw: bytes,
    mode: str,
    committed_at: object,
    coverage: Mapping[str, object],
    expected: object,
) -> Snapshot:
    if type(expected) is not int or expected != len(rows):
        raise BronzeError("observation count differs from the committed manifest")
    if len({entry["path"] for entry in files}) != len(files) or len({row.observation_id for row in rows}) != len(rows):
        raise BronzeError("duplicate raw artifact or logical observation in committed manifest")
    audit = Audit(
        batch,
        uri,
        sha256_hex(raw),
        mode,
        "complete",
        _time(committed_at),
        _json(dict(coverage)),
        expected,
        len(rows),
        len(files),
        _json(files),
    )
    return Snapshot(tuple(rows), audit)


def _time(value: object) -> datetime:
    if not isinstance(value, str) or not _STAMP.fullmatch(value):
        raise BronzeError("invalid committed UTC millisecond timestamp")
    return datetime.fromisoformat(value)


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _observations(
    raw: bytes, run: str, partition: str, path: str, digest: str, retrieved_at: str, *, detail: bool = False
) -> Iterator[Observation]:
    observed_at = _time(retrieved_at)
    for index, (feature, span) in enumerate(_features(raw, detail=detail)):
        source_id = feature.get("id")
        props = feature.get("properties")
        updated = props.get("updated") if isinstance(props, dict) else None
        updated_at = None
        if type(updated) is int:
            with suppress(OverflowError):
                updated_at = _EPOCH + timedelta(milliseconds=updated)
        yield Observation(
            run,
            partition,
            index,
            sha256_hex(_json([run, partition, index]).encode()),
            span,
            sha256_hex(span.encode()),
            source_id if is_event_id(source_id) else None,
            updated_at,
            observed_at,
            path,
            digest,
        )


def _space(text: str, pos: int) -> int:
    while pos < len(text) and text[pos] in " \t\r\n":
        pos += 1
    return pos


def _features(raw: bytes, *, detail: bool) -> Iterator[tuple[dict[str, object], str]]:
    """Locate top-level array items in an envelope already validated by the ingestion parser."""
    text = raw.decode("utf-8")
    decoder = json.JSONDecoder()
    start = _space(text, 0)
    if detail:
        obj, end = decoder.raw_decode(text, start)
        if obj["type"] == "Feature":
            yield obj, text[start:end]
            return

    pos = _space(text, start + 1)
    seen = False
    while text[pos] != "}":
        name, end = decoder.raw_decode(text, pos)
        pos = _space(text, _space(text, end) + 1)
        if name == "features":
            if seen or text[pos] != "[":
                raise BronzeError("ambiguous top-level features array")
            seen = True
            pos = _space(text, pos + 1)
            while text[pos] != "]":
                feature, end = decoder.raw_decode(text, pos)
                if not isinstance(feature, dict):
                    raise BronzeError("feature array contains a non-object value")
                yield feature, text[pos:end]
                pos = _space(text, end)
                if text[pos] == ",":
                    pos = _space(text, pos + 1)
            pos += 1
        else:
            _, pos = decoder.raw_decode(text, pos)
        pos = _space(text, pos)
        if text[pos] == ",":
            pos = _space(text, pos + 1)
