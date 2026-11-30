"""Derive release-keyed event and daily activity facts from active Silver."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal, NamedTuple

from seismoscope_gold.geography import (
    CountyDimension,
    CountyStatus,
    Geography,
    GeographyError,
    Grid,
    H3Cell,
    fingerprint,
)

_CATALOG_START = date(2000, 1, 1)
_SCHEMA_VERSION = "1.0.0"
RegionType = Literal["county", "h3"]


class SilverEvent(NamedTuple):
    canonical_event_id: str
    version_id: str
    occurred_at: datetime
    source_updated_at: datetime
    first_observed_at: datetime
    payload_sha256: str
    latitude: float
    longitude: float
    magnitude: float | None
    mag_type: str | None
    depth_km: float
    negative_depth: bool


class DateDimension(NamedTuple):
    calendar_date: date
    calendar_year: int
    calendar_month: int
    day_of_month: int
    iso_year: int
    iso_week: int
    iso_weekday: int


class EarthquakeFact(NamedTuple):
    release_id: str
    canonical_event_id: str
    version_id: str
    occurred_at: datetime
    calendar_date: date
    source_updated_at: datetime
    first_observed_at: datetime
    payload_sha256: str
    latitude: float
    longitude: float
    magnitude: float | None
    mag_type: str | None
    depth_km: float
    negative_depth: bool
    cell_id: str
    grid_version: str
    county_fips: str | None
    county_status: CountyStatus
    boundary_version: str
    ocean_version: str


class DailyActivity(NamedTuple):
    release_id: str
    region_type: RegionType
    region_id: str
    calendar_date: date
    event_count: int
    magnitude_count: int
    mean_magnitude: float | None
    max_magnitude: float | None
    mean_depth_km: float
    negative_depth_count: int


class ReleaseMetadata(NamedTuple):
    release_id: str
    schema_version: str
    silver_sha256: str
    grid_version: str
    boundary_version: str
    ocean_version: str
    ocean_source_vintage: str
    ocean_source_sha256: str
    ocean_source_url: str
    resolution: int
    date_start: date
    date_end: date
    event_count: int
    daily_activity_count: int
    eligible_cell_count: int
    county_count: int


@dataclass(frozen=True)
class GoldRelease:
    metadata: ReleaseMetadata
    dates: tuple[DateDimension, ...]
    cells: tuple[H3Cell, ...]
    counties: tuple[CountyDimension, ...]
    facts: tuple[EarthquakeFact, ...]
    activity: tuple[DailyActivity, ...]

    @property
    def release_id(self) -> str:
        return self.metadata.release_id

    def activity_for(self, region_type: RegionType) -> tuple[DailyActivity, ...]:
        if region_type not in ("county", "h3"):
            raise GeographyError("choose one daily activity region type")
        return tuple(row for row in self.activity if row.region_type == region_type)


def build_release(events: Iterable[SilverEvent], geography: Geography, grid: Grid, *, date_end: date) -> GoldRelease:
    """Make one immutable candidate release and reconcile each reporting view."""
    if type(date_end) is not date or date_end < _CATALOG_START:
        raise GeographyError("release calendar ends before the catalog start")
    rows = sorted(events, key=lambda row: row.canonical_event_id)
    if len(rows) != len({event.canonical_event_id for event in rows}):
        raise GeographyError("duplicate Silver canonical ID")
    for event in rows:
        _validate(event, date_end)
    silver_digest = fingerprint(
        [(*event[:2], *(instant.isoformat() for instant in event[2:5]), *event[5:]) for event in rows]
    )
    release_id = "gold-" + fingerprint(
        (
            _SCHEMA_VERSION,
            silver_digest,
            grid.version,
            geography.boundary_version,
            geography.ocean_version,
            _CATALOG_START.isoformat(),
            date_end.isoformat(),
        )
    )
    facts = tuple(_fact(event, geography, grid, release_id) for event in rows)
    activity = _daily(facts, release_id)
    for kind in ("county", "h3"):
        if sum(row.event_count for row in activity if row.region_type == kind) != len(facts):
            raise GeographyError("regional activity counts differ from active Silver")
    counties = geography.dimensions()
    cells = tuple(grid.cells.values())
    metadata = ReleaseMetadata(
        release_id,
        _SCHEMA_VERSION,
        silver_digest,
        grid.version,
        geography.boundary_version,
        geography.ocean_version,
        *geography.ocean_source,
        grid.resolution,
        _CATALOG_START,
        date_end,
        len(facts),
        len(activity),
        len(cells),
        len(counties),
    )
    return GoldRelease(metadata, _dates(date_end), cells, counties, facts, activity)


def _validate(event: SilverEvent, date_end: date) -> None:
    if not event.canonical_event_id or not event.version_id or not event.payload_sha256:
        raise GeographyError("active Silver event is missing identity or revision provenance")
    if any(instant.tzinfo is None or instant.utcoffset() != timedelta(0) for instant in event[2:5]):
        raise GeographyError("active Silver timestamps must be UTC")
    if not _CATALOG_START <= event.occurred_at.astimezone(UTC).date() <= date_end:
        raise GeographyError("active Silver event falls outside the release calendar")
    if not (math.isfinite(event.latitude) and math.isfinite(event.longitude)):
        raise GeographyError("active Silver coordinates must be finite")
    if (
        not math.isfinite(event.depth_km)
        or (event.depth_km < 0) != event.negative_depth
        or (event.magnitude is not None and not math.isfinite(event.magnitude))
    ):
        raise GeographyError("active Silver magnitude or depth is invalid")


def _fact(event: SilverEvent, geography: Geography, grid: Grid, release_id: str) -> EarthquakeFact:
    status, fips = geography.classify(event.longitude, event.latitude)
    cell = grid.assign(event.longitude, event.latitude)
    return EarthquakeFact(
        release_id,
        event.canonical_event_id,
        event.version_id,
        event.occurred_at,
        event.occurred_at.astimezone(UTC).date(),
        event.source_updated_at,
        event.first_observed_at,
        event.payload_sha256,
        event.latitude,
        event.longitude,
        event.magnitude,
        event.mag_type,
        event.depth_km,
        event.negative_depth,
        cell,
        grid.version,
        fips,
        status,
        geography.boundary_version,
        geography.ocean_version,
    )


def _dates(end: date) -> tuple[DateDimension, ...]:
    result = []
    for offset in range((end - _CATALOG_START).days + 1):
        day = _CATALOG_START + timedelta(days=offset)
        iso = day.isocalendar()
        result.append(DateDimension(day, day.year, day.month, day.day, iso.year, iso.week, iso.weekday))
    return tuple(result)


def _daily(facts: tuple[EarthquakeFact, ...], release_id: str) -> tuple[DailyActivity, ...]:
    groups: dict[tuple[RegionType, str, date], list[EarthquakeFact]] = defaultdict(list)
    for fact in facts:
        groups["county", fact.county_fips or fact.county_status, fact.calendar_date].append(fact)
        groups["h3", fact.cell_id, fact.calendar_date].append(fact)
    return tuple(_activity(release_id, key, rows) for key, rows in sorted(groups.items()))


def _activity(release_id: str, key: tuple[RegionType, str, date], rows: list[EarthquakeFact]) -> DailyActivity:
    magnitudes = [row.magnitude for row in rows if row.magnitude is not None]
    return DailyActivity(
        release_id,
        *key,
        len(rows),
        len(magnitudes),
        math.fsum(magnitudes) / len(magnitudes) if magnitudes else None,
        max(magnitudes, default=None),
        math.fsum(row.depth_km for row in rows) / len(rows),
        sum(row.negative_depth for row in rows),
    )
