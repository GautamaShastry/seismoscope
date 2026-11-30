"""Silver catalog, revision history, alias intervals, and rejection accounting."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from itertools import groupby
from typing import Literal, NamedTuple

from ingestion.clients.usgs import is_event_id, sha256_hex
from ingestion.config import StudyArea
from seismoscope_bronze.source import Observation

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_AREA = StudyArea()


class SilverError(Exception):
    """Silver could not safely project or persist its audited input."""


class Event(NamedTuple):
    occurred_at: datetime | None
    magnitude: float | None
    mag_type: str | None
    latitude: float | None
    longitude: float | None
    depth_km: float | None
    negative_depth: bool
    event_type: str | None
    source_status: str | None
    is_active: bool
    state: str


class Revision(NamedTuple):
    canonical_event_id: str
    version_id: str
    source_event_id: str
    source_updated_at: datetime | None
    first_observed_at: datetime
    revision_at: datetime
    payload_sha256: str
    source_file: str
    observation_id: str | None
    replacement_id: str | None
    event: Event


class Decision(NamedTuple):
    """An explicit alias, deletion, or conflicting alias claim from verified reconciliation."""

    action: Literal["alias", "deleted", "conflict"]
    source_id: str
    preferred_id: str | None
    observed_at: datetime
    observation_id: str | None
    evidence_sha256: str
    report_uri: str


class Alias(NamedTuple):
    source_id: str
    canonical_event_id: str
    valid_from: datetime
    valid_to: datetime | None
    evidence_sha256: str
    report_uri: str


class Rejection(NamedTuple):
    observation_id: str
    run_id: str
    source_file: str
    payload_sha256: str
    reason: str


class Projection(NamedTuple):
    current: tuple[Revision, ...]
    history: tuple[Revision, ...]
    aliases: tuple[Alias, ...]
    rejected: tuple[Rejection, ...]
    input_count: int
    accepted_count: int


def project_silver(observations: Iterable[Observation], decisions: Iterable[Decision] = ()) -> Projection:
    """Project all completed Bronze rows, independently of arrival order or replay."""
    unique: dict[str, Observation] = {}
    for row in observations:
        if unique.setdefault(row.observation_id, row) != row:
            raise SilverError("conflicting Bronze observation identity")

    invalid: dict[str, str] = {}
    valid: dict[str, Revision] = {}
    for row in unique.values():
        parsed = _parse(row)
        if isinstance(parsed, str):
            invalid[row.observation_id] = parsed
        else:
            valid[row.observation_id] = parsed
    hashes: dict[tuple[str, datetime], set[str]] = defaultdict(set)
    for version in valid.values():
        hashes[version.source_event_id, version.revision_at].add(version.payload_sha256)
    for key, version in valid.items():
        if len(hashes[version.source_event_id, version.revision_at]) > 1:
            invalid[key] = "revision_conflict"

    ordered = sorted(
        set(decisions),
        key=lambda d: (
            d.observed_at,
            d.source_id,
            d.evidence_sha256,
            d.report_uri,
            d.action,
            d.preferred_id or "",
            d.observation_id or "",
        ),
    )
    aliases = _alias_intervals(ordered, unique, invalid)
    latest_map = {entry.source_id: entry.canonical_event_id for entry in aliases if entry.valid_to is None}
    versions = _versions(valid, invalid, ordered, aliases)
    history, current = _catalog(versions, latest_map, invalid)
    rejected = tuple(
        Rejection(key, unique[key].run_id, unique[key].source_file, unique[key].payload_sha256, reason)
        for key, reason in sorted(invalid.items())
    )
    return Projection(current, history, aliases, rejected, len(unique), len(unique) - len(rejected))


def _alias_intervals(
    decisions: list[Decision], observations: Mapping[str, Observation], invalid: dict[str, str]
) -> tuple[Alias, ...]:
    intervals: dict[str, list[Alias]] = defaultdict(list)
    active: dict[str, str] = {}
    for decision in decisions:
        key = decision.observation_id
        if decision.action == "conflict" and key is not None and key in observations:
            invalid.setdefault(key, "alias_conflict")
    for instant, group in groupby(decisions, key=lambda d: d.observed_at):
        proposals: dict[str, list[Decision]] = defaultdict(list)
        for decision in group:
            key = decision.observation_id or ""
            if decision.action != "alias" or invalid.get(key) in ("alias_conflict", "revision_conflict"):
                continue
            row = observations.get(key)
            if row is None:
                continue
            if (
                not is_event_id(decision.preferred_id)
                or row.source_event_id != decision.preferred_id
                or decision.source_id == decision.preferred_id
            ):
                raise SilverError("alias decision does not match its Bronze observation")
            proposals[decision.source_id].append(decision)
        candidate = active.copy()
        for source, proof in proposals.items():
            if len({d.preferred_id for d in proof}) == 1 and proof[0].preferred_id is not None:
                candidate[source] = proof[0].preferred_id
        for source, proof in proposals.items():
            if len({d.preferred_id for d in proof}) != 1 or _resolve(source, candidate) is None:
                for d in proof:
                    if d.observation_id is not None:
                        invalid[d.observation_id] = "alias_conflict"
                continue
            target = candidate[source]
            if active.get(source) == target:
                continue
            prior = intervals[source]
            if prior:
                prior[-1] = prior[-1]._replace(valid_to=instant)
            prior.append(Alias(source, target, instant, None, proof[0].evidence_sha256, proof[0].report_uri))
            active[source] = target
    return tuple(entry for source in sorted(intervals) for entry in intervals[source])


def _resolve(event_id: str, mapping: Mapping[str, str]) -> str | None:
    visited: set[str] = set()
    while event_id in mapping:
        if event_id in visited:
            return None
        visited.add(event_id)
        event_id = mapping[event_id]
    return event_id


def _canonical_at(event_id: str, instant: datetime, aliases: tuple[Alias, ...]) -> str:
    links = {
        edge.source_id: edge.canonical_event_id
        for edge in aliases
        if edge.valid_from <= instant and (edge.valid_to is None or instant < edge.valid_to)
    }
    return _resolve(event_id, links) or event_id


def _versions(
    valid: Mapping[str, Revision], invalid: dict[str, str], decisions: list[Decision], aliases: tuple[Alias, ...]
) -> list[tuple[Revision, tuple[str, ...]]]:
    groups: dict[tuple[str, datetime, str], list[tuple[str, Revision]]] = defaultdict(list)
    for key, row in valid.items():
        if key not in invalid or invalid[key] == "revision_conflict":
            groups[row.source_event_id, row.revision_at, row.payload_sha256].append((key, row))
    result = []
    for members in groups.values():
        key, row = min(members, key=lambda item: (item[1].first_observed_at, item[0]))
        canonical = _canonical_at(row.source_event_id, row.first_observed_at, aliases)
        if row.event.state == "deleted":
            canonical = row.source_event_id
        result.append((row._replace(canonical_event_id=canonical), tuple(key for key, _ in members)))

    response_versions: set[tuple[str, datetime]] = set()
    for decision in decisions:
        if decision.action != "deleted":
            continue
        detail = valid.get(decision.observation_id or "")
        if (
            detail is not None
            and decision.observation_id not in invalid
            and detail.source_event_id == decision.source_id
            and detail.event.state == "deleted"
        ):
            continue
        # A documented response with no source revision supersedes revisions dated before the lookup.
        canonical = _canonical_at(decision.source_id, decision.observed_at, aliases)
        if canonical != decision.source_id:
            continue  # Deletion of an already linked source ID is insufficient evidence about its preferred ID.
        response_key = (decision.source_id, decision.observed_at)
        if response_key in response_versions:
            continue
        response_versions.add(response_key)
        known = [
            row
            for row, _ in result
            if row.source_updated_at is not None
            and row.first_observed_at <= decision.observed_at
            and row.revision_at <= decision.observed_at
            and _canonical_at(row.source_event_id, decision.observed_at, aliases) == canonical
        ]
        prior = _prior_event(known)
        event = prior._replace(state="deleted", is_active=False, source_status=None)
        revision = Revision(
            canonical,
            _version_id(decision.source_id, decision.observed_at, decision.evidence_sha256, "response"),
            decision.source_id,
            None,
            decision.observed_at,
            decision.observed_at,
            decision.evidence_sha256,
            decision.report_uri,
            None,
            None,
            event,
        )
        result.append((revision, ()))
    return result


def _prior_event(known: list[Revision]) -> Event:
    for _, versions in groupby(sorted(known, key=_order, reverse=True), key=lambda row: row.revision_at):
        rows = list(versions)
        if len({row.payload_sha256 for row in rows}) == 1:
            return rows[0].event
    return _empty_event("deleted")


def _catalog(
    versions: list[tuple[Revision, tuple[str, ...]]], latest_map: Mapping[str, str], invalid: dict[str, str]
) -> tuple[tuple[Revision, ...], tuple[Revision, ...]]:
    groups: dict[tuple[datetime, bool, str, str], list[tuple[Revision, tuple[str, ...]]]] = defaultdict(list)
    for row, members in versions:
        canonical = _resolve(row.source_event_id, latest_map) or row.source_event_id
        if row.event.state == "deleted":
            canonical = row.source_event_id
        groups[row.revision_at, row.source_updated_at is None, row.source_event_id, canonical].append((row, members))

    history: list[Revision] = []
    current: dict[str, Revision] = {}
    previous: dict[str, Revision] = {}
    conflicted: set[str] = set()
    known_quakes: set[str] = set()
    for (_, _, _, canonical), rows in sorted(groups.items()):
        if len({row.payload_sha256 for row, _ in rows}) > 1 or any(
            invalid.get(key) == "revision_conflict" for _, members in rows for key in members
        ):
            for _, members in rows:
                invalid.update((key, "revision_conflict") for key in members)
            if canonical not in current or canonical in conflicted:
                marker = max((row for row, _ in rows), key=_order)
                current[canonical] = marker._replace(
                    canonical_event_id=canonical, event=_empty_event("revision_conflict")
                )
                conflicted.add(canonical)
            continue
        for row, members in rows:
            if row.event.state == "excluded_type" and canonical not in known_quakes:
                invalid.update((key, "non_earthquake") for key in members)
                continue
            history.append(row)
            if row.event.event_type == "earthquake" and row.event.state != "deleted":
                known_quakes.add(canonical)
            if row.source_event_id not in previous or _order(previous[row.source_event_id]) < _order(row):
                previous[row.source_event_id] = row
            if (
                canonical not in current
                or canonical in conflicted
                or _current_order(current[canonical], canonical) < _current_order(row, canonical)
            ):
                current[canonical] = row._replace(canonical_event_id=canonical)
                conflicted.discard(canonical)
    for source in sorted(latest_map.keys() & previous.keys()):
        target = _resolve(source, latest_map)
        if target is not None and target != source:
            row = previous[source]
            current[source] = row._replace(
                canonical_event_id=source,
                replacement_id=target,
                event=row.event._replace(state="superseded_alias", is_active=False),
            )
    history.sort(key=lambda row: (row.canonical_event_id, *_order(row)))
    return tuple(history), tuple(current[key] for key in sorted(current))


def _order(row: Revision) -> tuple[datetime, bool, datetime, str]:
    return row.revision_at, row.source_updated_at is None, row.first_observed_at, row.version_id


def _current_order(row: Revision, canonical: str) -> tuple[datetime, bool, bool, datetime, str]:
    epoch, response, seen, version = _order(row)
    return epoch, response, row.source_event_id == canonical, seen, version


def _version_id(source: str, instant: datetime, digest: str, kind: str) -> str:
    return sha256_hex(json.dumps([kind, source, instant.isoformat(), digest], separators=(",", ":")).encode())


def _time(value: object) -> datetime | None:
    if type(value) is int:
        try:
            return _EPOCH + timedelta(milliseconds=value)
        except OverflowError:
            return None
    return None


def _numeric(value: object) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            number = float(value)
        except OverflowError:
            return None
        if math.isfinite(number):
            return number
    return None


def _text(value: object) -> str | None:
    if isinstance(value, str) and value:
        try:
            value.encode("utf-8")
        except UnicodeError:
            return None
        return value
    return None


def _empty_event(state: str) -> Event:
    return Event(None, None, None, None, None, None, False, None, None, False, state)


def _parse(row: Observation) -> Revision | str:
    try:
        feature = json.loads(row.raw_feature)
    except (ValueError, RecursionError):
        return "invalid_feature"
    if not isinstance(feature, dict) or feature.get("type") != "Feature":
        return "invalid_feature"
    source = feature.get("id")
    if not is_event_id(source):
        return "invalid_id"
    props = feature.get("properties")
    if not isinstance(props, dict):
        return "invalid_time"
    occurred = _time(props.get("time"))
    updated = _time(props.get("updated"))
    if occurred is None or updated is None:
        return "invalid_time"
    geometry = feature.get("geometry")
    coords = geometry.get("coordinates") if isinstance(geometry, dict) and geometry.get("type") == "Point" else None
    if not isinstance(coords, list) or len(coords) < 3:
        return "invalid_coordinates"
    lon, lat, depth = (_numeric(value) for value in coords[:3])
    if lon is None or lat is None or depth is None or not (-180 <= lon <= 180 and -90 <= lat <= 90):
        return "invalid_coordinates"
    kind, status = _text(props.get("type")), _text(props.get("status"))
    state = _state(lon, lat, kind, status)
    event = Event(
        occurred,
        _numeric(props.get("mag")),
        _text(props.get("magType")),
        lat,
        lon,
        depth,
        depth < 0,
        kind,
        status,
        state == "active",
        state,
    )
    return Revision(
        source,
        _version_id(source, updated, row.payload_sha256, "feature"),
        source,
        updated,
        row.observed_at,
        updated,
        row.payload_sha256,
        row.source_file,
        row.observation_id,
        None,
        event,
    )


def _state(lon: float, lat: float, kind: str | None, status: str | None) -> str:
    if status == "deleted":
        return "deleted"
    if kind != "earthquake":
        return "excluded_type"
    if not (_AREA.min_longitude <= lon <= _AREA.max_longitude and _AREA.min_latitude <= lat <= _AREA.max_latitude):
        return "outside_study_area"
    return "active"
