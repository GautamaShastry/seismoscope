"""Compare prior USGS IDs with weekly scans and retain exact lookup evidence."""

from __future__ import annotations

import json
import math
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import NotRequired, TypedDict, TypeGuard, cast

from ingestion.clients.usgs import (
    DeadlineExceededError,
    EventDetailResult,
    USGSClient,
    USGSClientError,
    is_event_id,
    parse_event_feature,
    sha256_hex,
)
from ingestion.config import IngestionConfig, historical_filters, require_utc
from ingestion.incremental import CHECKPOINT_KEY, CoordinatedStorage
from ingestion.manifests import CommittedManifest, Coverage, ManifestStore, partition_scope
from ingestion.partitioning import Partitioner, TimeWindow, month_windows, normalized_filter_params
from ingestion.storage.base import ObjectExistsError, Storage

_REPORT_PREFIX = "control/reconciliation/committed"
_PLAN_PREFIX = "control/reconciliation/plans"
_LOOKUP_PREFIX = "control/reconciliation/lookups"
_UNRESOLVED = {"unresolved", "lookup_failed", "alias_conflict"}
_Feature = dict[str, object]


class ReconciliationError(Exception):
    """Reconciliation could not establish or verify the required evidence."""


class _ScanPlan(TypedDict):
    batch_id: str
    coverage: Coverage


class ScanCoverage(_ScanPlan):
    checked_at: str
    compared_through: str | None
    known_ids: int
    current_ids: int
    missing_ids: int


class _Plan(TypedDict):
    run_id: str
    anchor_batch_id: str
    baseline_batch_id: str
    cutoff: str
    code_version: str
    scans: dict[str, _ScanPlan]


class _Prior(TypedDict):
    batch_id: str
    partition_id: str


class DetailEvidence(TypedDict):
    path: str
    bytes: int
    sha256: str
    http_status: int
    query_params: dict[str, str]
    retrieved_at: str
    attempts: int
    feature_count: int


class _LookupError(TypedDict):
    kind: str
    http_status: int | None
    attempts: int


class _AliasClaim(TypedDict):
    preferred_id: str
    source: str


class Discrepancy(TypedDict):
    event_id: str
    preferred_id: str | None
    classification: str
    reason: str
    scans: list[str]
    baseline: list[_Prior]
    details: list[DetailEvidence]
    alias_claims: list[_AliasClaim]
    lookup_error: NotRequired[_LookupError]


class ReconciliationReport(TypedDict):
    schema_version: str
    mode: str
    source: str
    status: str
    run_id: str
    anchor_batch_id: str
    baseline_batch_id: str
    cutoff: str
    checked_at: str
    code_version: str
    scans: dict[str, ScanCoverage]
    discrepancies: list[Discrepancy]
    unresolved_count: int
    raw_record_count: int


@dataclass
class _Lookup:
    details: list[DetailEvidence] = field(default_factory=list)
    feature: _Feature | None = None
    deleted_by_status: bool = False
    error: _LookupError | None = None


class CatalogReconciler:
    def __init__(
        self,
        storage: CoordinatedStorage,
        client: USGSClient,
        config: IngestionConfig,
        *,
        clock: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] | None = None,
    ) -> None:
        self._storage = storage
        self._client = client
        self._config = config
        self._clock = clock or (lambda: datetime.now(UTC))
        self._timer = monotonic or time.monotonic
        self._runs = ManifestStore(storage, clock=self._clock, monotonic=self._timer)
        self._partitioner = Partitioner(client, split_threshold=config.split_threshold, api_limit=config.api_limit)
        self._filters = partial(historical_filters, config=config)

    def run(
        self,
        *,
        code_version: str,
        baseline_batch_id: str | None = None,
        deadline: float | None = None,
    ) -> ReconciliationReport:
        """Run or resume one UTC week for a verified backfill lineage."""
        with self._storage.coordinator_lock():
            cutoff = _time(_stamp(self._clock()))
            lineage = self._lineage(baseline_batch_id or self._checkpoint_head(), deadline)
            anchor = lineage[-1]["batch_id"]
            week = cutoff.isocalendar()
            run_id = sha256_hex(f"reconciliation:{anchor}:{week.year}:{week.week}".encode())[:32]
            run_id = self._unfinished_run(anchor, deadline) or run_id
            plan_key = f"{_PLAN_PREFIX}/{anchor}/{run_id}.json"
            report_key = f"{_REPORT_PREFIX}/{anchor}/{run_id}.json"
            self._check_deadline(deadline)
            try:
                plan = self._read_plan(plan_key, run_id, anchor)
            except FileNotFoundError:
                try:
                    self._storage.read(report_key)
                except FileNotFoundError:
                    pass
                else:
                    raise ReconciliationError("committed reconciliation is missing its saved plan") from None
                plan = self._new_plan(lineage[0], anchor, run_id, cutoff, code_version)
                self._storage.put_once(plan_key, _json_bytes(plan))
            try:
                report = self._read_report(report_key, plan, deadline)
            except FileNotFoundError:
                pass
            else:
                self._check_deadline(deadline)
                return report
            if lineage[0]["batch_id"] != plan["baseline_batch_id"]:
                lineage = self._lineage(plan["baseline_batch_id"], deadline)
                if lineage[-1]["batch_id"] != anchor:
                    raise ReconciliationError("saved reconciliation plan changed backfill lineage")
            report = self._reconcile(plan, lineage, deadline)
            self._check_deadline(deadline)
            self._storage.put_once(report_key, _json_bytes(report))
            return report

    def _unfinished_run(self, anchor: str, deadline: float | None) -> str | None:
        """Recover the oldest unfinished plan before preparing a later weekly comparison."""
        completed = {key.rsplit("/", 1)[1] for key in self._storage.list(f"{_REPORT_PREFIX}/{anchor}/")}
        pending = []
        for key in self._storage.list(f"{_PLAN_PREFIX}/{anchor}/"):
            self._check_deadline(deadline)
            filename = key.rsplit("/", 1)[1]
            if filename not in completed:
                plan = self._read_plan(key, filename.removesuffix(".json"), anchor)
                pending.append((_time(plan["cutoff"]), plan["run_id"]))
        return min(pending)[1] if pending else None

    def _check_deadline(self, deadline: float | None) -> None:
        if deadline is not None and self._timer() >= deadline:
            raise ReconciliationError("reconciliation deadline reached; retry the saved week")

    def _checkpoint_head(self) -> str:
        try:
            state = _object(self._storage.read(CHECKPOINT_KEY))
        except FileNotFoundError:
            raise ReconciliationError("provide --baseline-batch-id before a daily checkpoint exists") from None
        return _required_text(state, "last_batch_id")

    def _lineage(self, head: str, deadline: float | None) -> list[CommittedManifest]:
        result = []
        seen: set[str] = set()
        scope = normalized_filter_params(self._filters(self._config.historical_start, self._config.historical_start))
        while head not in seen:
            self._check_deadline(deadline)
            seen.add(head)
            manifest = self._runs.read_metadata(head)
            result.append(manifest)
            if manifest["mode"] == "backfill":
                if (
                    _time(manifest["coverage"]["start_inclusive"]) != self._config.historical_start
                    or partition_scope(manifest["partitions"][0]["query_params"]) != scope
                ):
                    raise ReconciliationError("baseline backfill does not match the configured historical scope")
                return result
            if manifest["mode"] != "incremental" or "incremental" not in manifest or "streams" not in manifest:
                raise ReconciliationError("baseline must reference a committed backfill or incremental batch")
            if manifest["streams"]["occurrence"]["filter_params"] != scope:
                raise ReconciliationError("incremental baseline does not match the configured historical scope")
            head = manifest["incremental"]["base_batch_id"]
        raise ReconciliationError("cycle in the committed baseline lineage")

    def _new_plan(
        self,
        baseline: CommittedManifest,
        anchor: str,
        run_id: str,
        cutoff: datetime,
        code_version: str,
    ) -> _Plan:
        known_end = _time(baseline["coverage"]["end_exclusive"])
        if cutoff < known_end or cutoff <= self._config.historical_start:
            raise ReconciliationError("reconciliation cutoff precedes its baseline or historical scope")
        recent = TimeWindow.from_datetimes(max(self._config.historical_start, cutoff - timedelta(days=90)), cutoff)
        windows = {"recent": recent}
        historical = self._historical_window(anchor, min(recent.start, known_end))
        if historical is not None:
            windows["historical"] = historical
        scans = {
            name: _ScanPlan(
                batch_id=self._runs.start(
                    f"reconcile-{name}",
                    window,
                    self._filters,
                    code_version=code_version,
                    started_at=cutoff,
                ),
                coverage=_coverage(window),
            )
            for name, window in windows.items()
        }
        return {
            "run_id": run_id,
            "anchor_batch_id": anchor,
            "baseline_batch_id": baseline["batch_id"],
            "cutoff": _stamp(cutoff),
            "code_version": code_version,
            "scans": scans,
        }

    def _historical_window(self, anchor: str, before: datetime) -> TimeWindow | None:
        start = self._config.historical_start
        if before <= start:
            return None
        months = [
            window
            for window in month_windows(TimeWindow.from_datetimes(start, before))
            if _month_start(window.start) and _month_start(window.end)
        ]
        last_checked: dict[str, str] = {}
        for key in self._storage.list(f"{_REPORT_PREFIX}/{anchor}/"):
            doc = _object(self._storage.read(key))
            if doc.get("status") != "complete" or doc.get("anchor_batch_id") != anchor:
                raise ReconciliationError("invalid committed reconciliation coverage history")
            scans = doc.get("scans")
            historical = scans.get("historical") if isinstance(scans, dict) else None
            if isinstance(historical, dict):
                month = _stamp(_window(historical.get("coverage")).start)
                checked = _stamp(_time(historical.get("checked_at")))
                last_checked[month] = max(last_checked.get(month, ""), checked)
        return min(months, key=lambda w: (last_checked.get(_stamp(w.start), ""), w.start_ms), default=None)

    def _read_plan(self, key: str, run_id: str, anchor: str) -> _Plan:
        doc = _object(self._storage.read(key))
        if doc.get("run_id") != run_id or doc.get("anchor_batch_id") != anchor:
            raise ReconciliationError("saved reconciliation plan identity changed")
        _required_text(doc, "baseline_batch_id")
        _required_text(doc, "code_version")
        cutoff = _time(doc.get("cutoff"))
        scans = doc.get("scans")
        if not isinstance(scans, dict) or "recent" not in scans or set(scans) - {"recent", "historical"}:
            raise ReconciliationError("saved reconciliation plan has invalid scans")
        for name, item in scans.items():
            if not isinstance(item, dict):
                raise ReconciliationError("invalid saved scan plan")
            _required_text(item, "batch_id")
            window = _window(item.get("coverage"))
            if name == "recent" and window.end != cutoff:
                raise ReconciliationError("saved recent scan differs from its cutoff")
        return cast(_Plan, doc)

    def _reconcile(
        self,
        plan: _Plan,
        lineage: list[CommittedManifest],
        deadline: float | None,
    ) -> ReconciliationReport:
        windows = {name: _window(item["coverage"]) for name, item in plan["scans"].items()}
        known: dict[str, dict[str, _Prior]] = {name: {} for name in windows}
        known_sources = [*reversed(lineage), *self._prior_scans(plan, list(windows.values()), deadline)]
        for manifest in known_sources:
            for item, partition_id in self._features(manifest, list(windows.values()), deadline):
                event_id = item.get("id")
                occurred = _properties(item).get("time")
                if (
                    not is_event_id(event_id)
                    or type(occurred) is not int
                    or _properties(item).get("status") == "deleted"
                ):
                    continue
                for name, window in windows.items():
                    if window.contains_ms(occurred) and self._scope_change(item, [window])[0] is None:
                        known[name][event_id] = {"batch_id": manifest["batch_id"], "partition_id": partition_id}
        scopes: dict[str, ScanCoverage] = {}
        missing: dict[str, list[str]] = defaultdict(list)
        owners: dict[str, dict[str, str]] = defaultdict(dict)
        known_end = _time(lineage[0]["coverage"]["end_exclusive"])
        for name, scan in plan["scans"].items():
            manifest = self._runs.extract(
                scan["batch_id"],
                self._partitioner,
                self._filters,
                deadline=deadline,
                expected_mode=f"reconcile-{name}",
            )
            _check_scan(name, scan, manifest)
            current: set[str] = set()
            for item, partition_id in self._features(manifest, [windows[name]], deadline):
                event_id = item.get("id")
                if (
                    is_event_id(event_id)
                    and _properties(item).get("status") != "deleted"
                    and self._scope_change(item, [windows[name]])[0] is None
                ):
                    current.add(event_id)
                    _add_claims(owners, item, f"control/committed/{manifest['batch_id']}.json#{partition_id}")
            absent = known[name].keys() - current
            for event_id in absent:
                missing[event_id].append(name)
            compared_end = min(known_end, windows[name].end)
            scopes[name] = {
                **scan,
                "checked_at": manifest["committed_at"],
                "compared_through": _stamp(compared_end) if compared_end > windows[name].start else None,
                "known_ids": len(known[name]),
                "current_ids": len(current),
                "missing_ids": len(absent),
            }
        lookups = {}
        for event_id in sorted(missing):
            self._check_deadline(deadline)
            lookup = self._lookup(plan["run_id"], event_id, deadline)
            lookups[event_id] = lookup
            if lookup.feature is not None:
                _add_claims(owners, lookup.feature, lookup.details[-1]["path"])
        discrepancies = [
            self._discrepancy(
                eid,
                names,
                [known[name][eid] for name in names],
                [windows[name] for name in names],
                owners,
                lookups[eid],
            )
            for eid, names in sorted(missing.items())
        ]
        return {
            "schema_version": "1.0.0",
            "mode": "reconciliation",
            "source": "USGS ComCat",
            "status": "complete",
            "run_id": plan["run_id"],
            "anchor_batch_id": plan["anchor_batch_id"],
            "baseline_batch_id": plan["baseline_batch_id"],
            "cutoff": plan["cutoff"],
            "code_version": plan["code_version"],
            "checked_at": _stamp(self._clock()),
            "scans": scopes,
            "discrepancies": discrepancies,
            "unresolved_count": sum(d["classification"] in _UNRESOLVED for d in discrepancies),
            "raw_record_count": sum(item["feature_count"] for d in discrepancies for item in d["details"]),
        }

    def _features(
        self,
        manifest: CommittedManifest,
        windows: list[TimeWindow],
        deadline: float | None,
    ) -> Iterator[tuple[_Feature, str]]:
        for entry in manifest["partitions"]:
            leaf = _window(entry["coverage"])
            if not any(leaf.start_ms < window.end_ms and window.start_ms < leaf.end_ms for window in windows):
                continue
            self._check_deadline(deadline)
            raw = self._runs.read_partition(entry)
            if entry["feature_count"]:
                for item in json.loads(raw)["features"]:
                    yield item, entry["partition_id"]

    def _prior_scans(
        self,
        plan: _Plan,
        windows: list[TimeWindow],
        deadline: float | None,
    ) -> Iterable[CommittedManifest]:
        for key in self._storage.list(f"{_REPORT_PREFIX}/{plan['anchor_batch_id']}/"):
            self._check_deadline(deadline)
            prior = _object(self._storage.read(key))
            if _time(prior.get("cutoff")) >= _time(plan["cutoff"]):
                continue
            scans = prior.get("scans")
            if (
                prior.get("status") != "complete"
                or prior.get("anchor_batch_id") != plan["anchor_batch_id"]
                or not isinstance(scans, dict)
            ):
                raise ReconciliationError("invalid previous reconciliation scan references")
            for name, scan in scans.items():
                if not isinstance(scan, dict):
                    raise ReconciliationError("invalid previous reconciliation scan")
                scanned = _window(scan.get("coverage"))
                if not any(scanned.start < w.end and w.start < scanned.end for w in windows):
                    continue
                manifest = self._runs.read_metadata(_required_text(scan, "batch_id"))
                _check_scan(name, cast(_ScanPlan, scan), manifest)
                yield manifest

    def _lookup(self, run_id: str, event_id: str, deadline: float | None) -> _Lookup:
        key = f"{_LOOKUP_PREFIX}/{run_id}/{sha256_hex(event_id.encode())}.json"
        try:
            saved = _object(self._storage.read(key))
        except FileNotFoundError:
            pass
        else:
            if saved.get("event_id") != event_id:
                raise ReconciliationError("saved exact lookup has the wrong event ID")
            return self._restore_lookup(run_id, event_id, saved)
        lookup = _Lookup()
        try:
            result = self._client.event_detail(event_id, deadline=deadline)
            lookup.details.append(self._save_detail(run_id, result))
            lookup.deleted_by_status = result.status == 409
            if lookup.deleted_by_status:
                result = self._client.event_detail(event_id, include_deleted=True, deadline=deadline)
                lookup.details.append(self._save_detail(run_id, result))
            lookup.feature = result.feature
        except DeadlineExceededError:
            raise
        except USGSClientError as error:
            lookup.error = {"kind": type(error).__name__, "http_status": error.status, "attempts": error.attempts}
        self._storage.put_once(
            key,
            _json_bytes(
                {
                    "event_id": event_id,
                    "details": lookup.details,
                    "lookup_error": lookup.error,
                }
            ),
        )
        return lookup

    def _restore_lookup(self, run_id: str, event_id: str, data: Mapping[str, object]) -> _Lookup:
        entries = data.get("details")
        error = data.get("lookup_error")
        if not isinstance(entries, list) or (error is not None and not isinstance(error, dict)):
            raise ReconciliationError("invalid saved lookup metadata")
        lookup = _Lookup(error=cast(_LookupError | None, error))
        for entry in entries:
            raw = verify_detail(self._storage, run_id, event_id, entry)
            lookup.details.append(entry)
            if entry["http_status"] == 409 and "includedeleted" not in entry["query_params"]:
                lookup.deleted_by_status = True
            if entry["http_status"] == 200:
                lookup.feature = parse_event_feature(raw)
        if not lookup.details and lookup.error is None:
            raise ReconciliationError("saved lookup is missing both evidence and an error")
        return lookup

    def _save_detail(self, run_id: str, result: EventDetailResult) -> DetailEvidence:
        params = dict(result.params)
        path = _detail_key(run_id, params, result.sha256, result.status)
        try:
            self._storage.put_once(path, result.raw_bytes)
        except ObjectExistsError:
            if self._storage.read(path) != result.raw_bytes:
                raise ReconciliationError("conflicting exact lookup artifact") from None
        return {
            "path": path,
            "bytes": len(result.raw_bytes),
            "sha256": result.sha256,
            "http_status": result.status,
            "query_params": params,
            "retrieved_at": _stamp(result.retrieved_at),
            "attempts": result.attempts,
            "feature_count": int(result.feature is not None),
        }

    def _discrepancy(
        self,
        event_id: str,
        names: list[str],
        prior: list[_Prior],
        windows: list[TimeWindow],
        owners: Mapping[str, dict[str, str]],
        lookup: _Lookup,
    ) -> Discrepancy:
        feature = lookup.feature or {}
        candidate = feature.get("id")
        preferred = candidate if is_event_id(candidate) else None
        status = _properties(feature).get("status")
        plausible = preferred is not None and (preferred == event_id or event_id in _aliases(feature))
        claims = owners.get(event_id, {})
        competing = claims.keys() - {preferred or event_id}
        if competing and (plausible or lookup.deleted_by_status):
            kind, reason = "alias_conflict", "independent source evidence names conflicting preferred IDs"
        elif lookup.feature is not None and not plausible:
            kind, reason = "alias_conflict", "returned feature does not claim the requested source ID"
        elif lookup.deleted_by_status and lookup.feature is not None and status != "deleted":
            kind, reason = "unresolved", "deleted lookup status conflicts with the returned feature"
        elif lookup.deleted_by_status or (plausible and status == "deleted"):
            kind, reason = "deleted", "documented exact HTTP 409 or explicit deleted feature status"
        elif lookup.error is not None:
            kind, reason = "lookup_failed", "exact lookup could not be verified"
        elif plausible and preferred != event_id:
            kind, reason = "alias_merge", "exact lookup explicitly links the requested ID to a different preferred ID"
        elif plausible:
            change, explanation = self._scope_change(feature, windows)
            kind, reason = (
                change or "unresolved",
                explanation or "exact lookup found an in-scope event absent from scan",
            )
        else:
            kind, reason = "unresolved", "missing or empty exact lookup is insufficient deletion evidence"
        item: Discrepancy = {
            "event_id": event_id,
            "preferred_id": preferred,
            "classification": kind,
            "reason": reason,
            "scans": names,
            "baseline": prior,
            "details": lookup.details,
            "alias_claims": [
                {"preferred_id": owner, "source": reference} for owner, reference in sorted(claims.items())
            ],
        }
        if lookup.error is not None:
            item["lookup_error"] = lookup.error
        return item

    def _scope_change(self, feature: _Feature, windows: list[TimeWindow]) -> tuple[str | None, str]:
        props = _properties(feature)
        geometry = feature.get("geometry")
        coords = geometry.get("coordinates") if isinstance(geometry, dict) and geometry.get("type") == "Point" else None
        area = self._config.area
        if not isinstance(coords, list) or len(coords) < 2 or not all(_number(x) for x in coords[:2]):
            return "unresolved", "lookup is missing valid geographic coordinates"
        lon, lat = coords[:2]
        if not -180 <= lon <= 180 or not -90 <= lat <= 90:
            return "unresolved", "lookup has invalid geographic coordinates"
        if not (area.min_longitude <= lon <= area.max_longitude and area.min_latitude <= lat <= area.max_latitude):
            return "moved_out", "preferred coordinates are outside the study bounds"
        mag, typ, observed = props.get("mag"), props.get("type"), props.get("time")
        if not isinstance(typ, str) or type(observed) is not int:
            return "unresolved", "lookup is missing occurrence or event type"
        min_magnitude = self._config.historical_min_magnitude
        if min_magnitude is not None:
            if not _number(mag):
                return "unresolved", "lookup is missing a magnitude required by the acquisition filter"
            if mag < min_magnitude:
                return "scope_changed", "preferred magnitude is outside the acquisition filter"
        if typ != self._config.event_type:
            return "scope_changed", "preferred event type is outside the acquisition filter"
        if not any(w.contains_ms(observed) for w in windows):
            return "scope_changed", "preferred occurrence moved outside the comparison window"
        return None, ""

    def _read_report(self, key: str, plan: _Plan, deadline: float | None) -> ReconciliationReport:
        report = _object(self._storage.read(key))
        if (
            report.get("status") != "complete"
            or report.get("schema_version") != "1.0.0"
            or report.get("mode") != "reconciliation"
            or report.get("source") != "USGS ComCat"
            or any(report.get(name) != value for name, value in plan.items() if name != "scans")
        ):
            raise ReconciliationError("committed reconciliation report does not match its plan")
        if _time(report.get("checked_at")) < _time(plan["cutoff"]):
            raise ReconciliationError("committed reconciliation check predates its cutoff")
        scans = report.get("scans")
        if not isinstance(scans, dict) or scans.keys() != plan["scans"].keys():
            raise ReconciliationError("committed reconciliation coverage is incomplete")
        for name, scan in plan["scans"].items():
            self._check_deadline(deadline)
            item = scans[name]
            if (
                not isinstance(item, dict)
                or item.get("batch_id") != scan["batch_id"]
                or item.get("coverage") != scan["coverage"]
            ):
                raise ReconciliationError("committed scan does not match its plan")
            try:
                manifest = self._runs.verify(scan["batch_id"])
            except FileNotFoundError:
                raise ReconciliationError("committed reconciliation is missing a scan manifest") from None
            _check_scan(name, scan, manifest)
        issues = report.get("discrepancies")
        if not isinstance(issues, list):
            raise ReconciliationError("invalid committed discrepancy evidence")
        seen: set[str] = set()
        missing: dict[str, int] = defaultdict(int)
        observations = unresolved = 0
        for discrepancy in issues:
            self._check_deadline(deadline)
            if not isinstance(discrepancy, dict) or not is_event_id(discrepancy.get("event_id")):
                raise ReconciliationError("invalid committed lookup evidence")
            event_id = discrepancy["event_id"]
            names = discrepancy.get("scans")
            claims = discrepancy.get("alias_claims")
            if event_id in seen or not isinstance(names, list) or not names or not isinstance(claims, list):
                raise ReconciliationError("invalid committed discrepancy metadata")
            if any(not isinstance(name, str) or name not in scans for name in names) or len(names) != len(set(names)):
                raise ReconciliationError("committed discrepancy refers to an invalid scan")
            seen.add(event_id)
            for name in names:
                missing[name] += 1
            owners = {}
            for claim in claims:
                if not isinstance(claim, dict) or not is_event_id(claim.get("preferred_id")):
                    raise ReconciliationError("invalid alias claim provenance")
                owners[claim["preferred_id"]] = _required_text(claim, "source")
            lookup = self._restore_lookup(plan["run_id"], event_id, discrepancy)
            windows = [_window(plan["scans"][name]["coverage"]) for name in names]
            expected = self._discrepancy(event_id, names, [], windows, {event_id: owners}, lookup)
            if (
                discrepancy.get("classification") != expected["classification"]
                or discrepancy.get("preferred_id") != expected["preferred_id"]
            ):
                raise ReconciliationError("committed classification does not match exact lookup evidence")
            observations += sum(entry["feature_count"] for entry in lookup.details)
            unresolved += expected["classification"] in _UNRESOLVED
        if report.get("raw_record_count") != observations or report.get("unresolved_count") != unresolved:
            raise ReconciliationError("committed reconciliation counts do not match its evidence")
        if any(scans[name]["missing_ids"] != missing[name] for name in scans):
            raise ReconciliationError("committed scan missing counts do not match its discrepancies")
        return cast(ReconciliationReport, report)


def verify_detail(storage: Storage, run_id: str, event_id: object, entry: object) -> bytes:
    """Read the verified bytes for an exact lookup referenced by a reconciliation report."""
    if not isinstance(entry, dict) or not is_event_id(event_id):
        raise ReconciliationError("invalid lookup evidence metadata")
    params = entry.get("query_params")
    digest, status = entry.get("sha256"), entry.get("http_status")
    if (
        params
        not in (
            {"eventid": event_id, "format": "geojson"},
            {"eventid": event_id, "format": "geojson", "includedeleted": "true"},
        )
        or not isinstance(digest, str)
        or len(digest) != 64
        or type(status) is not int
        or status not in (200, 204, 404, 409)
    ):
        raise ReconciliationError("invalid exact lookup provenance")
    path = _detail_key(run_id, params, digest, status)
    if entry.get("path") != path:
        raise ReconciliationError("invalid exact lookup evidence path")
    try:
        raw = storage.read(path)
    except FileNotFoundError:
        raise ReconciliationError("missing exact lookup evidence") from None
    if type(entry.get("bytes")) is not int or entry["bytes"] != len(raw) or sha256_hex(raw) != digest:
        raise ReconciliationError("corrupt exact lookup evidence")
    if type(entry.get("feature_count")) is not int or entry["feature_count"] != int(status == 200):
        raise ReconciliationError("invalid exact lookup observation count")
    if status == 204 and raw:
        raise ReconciliationError("nonempty 204 lookup response")
    return raw


def _properties(feature: _Feature) -> dict[str, object]:
    value = feature.get("properties")
    return value if isinstance(value, dict) else {}


def _aliases(feature: _Feature) -> set[str]:
    ids = _properties(feature).get("ids")
    return {name for name in ids.split(",") if is_event_id(name)} if isinstance(ids, str) else set()


def _add_claims(owners: dict[str, dict[str, str]], item: _Feature, source: str) -> None:
    preferred = item.get("id")
    if is_event_id(preferred):
        for alias in _aliases(item) | {preferred}:
            owners[alias][preferred] = source


def _number(value: object) -> TypeGuard[int | float]:
    return type(value) is int or (isinstance(value, float) and math.isfinite(value))


def _detail_key(run_id: str, params: Mapping[str, str], digest: str, status: int) -> str:
    key = sha256_hex(_json_bytes(params))[:24]
    extension = "geojson" if status == 200 else "response"
    return f"landing/usgs/reconcile-detail/{run_id}/{key}-{status}-{digest}.{extension}"


def _check_scan(name: str, plan: _ScanPlan, manifest: CommittedManifest) -> None:
    if manifest["mode"] != f"reconcile-{name}" or manifest["coverage"] != plan["coverage"]:
        raise ReconciliationError("scan manifest differs from planned scope")


def _json_bytes(data: Mapping[str, object]) -> bytes:
    return json.dumps(dict(data), sort_keys=True, allow_nan=False).encode("utf-8")


def _object(raw: bytes) -> dict[str, object]:
    try:
        result = json.loads(raw)
    except (ValueError, RecursionError):
        raise ReconciliationError("invalid reconciliation JSON") from None
    if not isinstance(result, dict):
        raise ReconciliationError("invalid reconciliation document")
    return result


def _required_text(data: Mapping[str, object], name: str) -> str:
    value = data.get(name)
    if not isinstance(value, str) or not value:
        raise ReconciliationError(f"invalid reconciliation field {name}")
    return value


def _month_start(value: datetime) -> bool:
    return value.day == 1 and not (value.hour or value.minute or value.second or value.microsecond)


def _stamp(value: datetime) -> str:
    milliseconds = value.replace(microsecond=value.microsecond // 1000 * 1000)
    return require_utc(milliseconds, "reconciliation time").isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _time(value: object) -> datetime:
    if isinstance(value, str):
        try:
            return require_utc(datetime.fromisoformat(value), "reconciliation time")
        except ValueError:
            pass
    raise ReconciliationError("invalid UTC timestamp in reconciliation evidence")


def _coverage(window: TimeWindow) -> Coverage:
    return {"start_inclusive": _stamp(window.start), "end_exclusive": _stamp(window.end)}


def _window(value: object) -> TimeWindow:
    if not isinstance(value, dict):
        raise ReconciliationError("invalid reconciliation coverage")
    return TimeWindow.from_datetimes(_time(value.get("start_inclusive")), _time(value.get("end_exclusive")))
