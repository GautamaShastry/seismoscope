"""Typed, validated ingestion configuration and USGS query filters.

All timestamps are timezone-aware UTC with at most millisecond precision.
Filters are explicit: nothing (magnitude, event type, deletion handling) is
added unless the caller sets it. Use :func:`historical_filters` for the
backfill/new-occurrence path and :func:`revision_filters` for the update path,
which by design carries no magnitude or event-type filter
(specs/ingestion-design.md section 4).

Interval semantics: ``QueryFilters`` holds the *API* bounds, which USGS treats
as inclusive. Translating internal half-open ``[start, end)`` windows to
``end - 1 ms`` belongs to partitioning (ING-002), not to this module.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal

USGS_FDSN_EVENT_BASE_URL = "https://earthquake.usgs.gov/fdsnws/event/1/"

IncludeDeleted = Literal["true", "only"]


class ConfigError(ValueError):
    """Raised when configuration or filter values are invalid."""


def require_utc(value: datetime, name: str) -> datetime:
    """Return ``value`` if it is an aware UTC datetime at millisecond precision.

    Naive datetimes and non-zero offsets are rejected rather than silently
    interpreted, and sub-millisecond precision is rejected rather than
    truncated, so that source interval boundaries stay exact.
    """
    if not isinstance(value, datetime):
        raise ConfigError(f"{name} must be a datetime, got {type(value).__name__}")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ConfigError(f"{name} must be timezone-aware UTC (naive datetime given)")
    if value.utcoffset() != timedelta(0):
        raise ConfigError(f"{name} must be UTC (offset {value.utcoffset()} given)")
    if value.microsecond % 1000 != 0:
        raise ConfigError(f"{name} has sub-millisecond precision; use whole milliseconds")
    return value.astimezone(UTC)


def format_api_time(value: datetime) -> str:
    """Format a UTC datetime for the FDSN API with explicit milliseconds.

    USGS assumes UTC when no zone designator is given, so none is appended.
    """
    value = require_utc(value, "time")
    return value.strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}"


def _require_finite(value: float, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number")
    if not math.isfinite(value):
        raise ConfigError(f"{name} must be finite")
    return float(value)


def _format_number(value: float) -> str:
    return repr(float(value))


@dataclass(frozen=True)
class StudyArea:
    """WGS84 bounding rectangle; bounds are inclusive at the API."""

    min_latitude: float = 32.0
    max_latitude: float = 42.0
    min_longitude: float = -125.0
    max_longitude: float = -114.0

    def __post_init__(self) -> None:
        for name in ("min_latitude", "max_latitude", "min_longitude", "max_longitude"):
            _require_finite(getattr(self, name), name)
        if not -90.0 <= self.min_latitude < self.max_latitude <= 90.0:
            raise ConfigError("latitude bounds must satisfy -90 <= min < max <= 90")
        if not -180.0 <= self.min_longitude < self.max_longitude <= 180.0:
            raise ConfigError("longitude bounds must satisfy -180 <= min < max <= 180")

    def to_params(self) -> dict[str, str]:
        return {
            "minlatitude": _format_number(self.min_latitude),
            "maxlatitude": _format_number(self.max_latitude),
            "minlongitude": _format_number(self.min_longitude),
            "maxlongitude": _format_number(self.max_longitude),
        }


@dataclass(frozen=True)
class HttpPolicy:
    """Transport and retry policy. The client is the single retry owner."""

    connect_timeout_s: float = 10.0
    read_timeout_s: float = 90.0
    max_attempts: int = 5
    backoff_base_s: float = 1.0
    backoff_cap_s: float = 60.0
    request_deadline_s: float = 600.0
    user_agent: str = "seismoscope-ingestion/0.1"

    def __post_init__(self) -> None:
        for name in (
            "connect_timeout_s",
            "read_timeout_s",
            "backoff_base_s",
            "backoff_cap_s",
            "request_deadline_s",
        ):
            if _require_finite(getattr(self, name), name) <= 0:
                raise ConfigError(f"{name} must be positive")
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int):
            raise ConfigError("max_attempts must be an integer")
        if not 1 <= self.max_attempts <= 5:
            raise ConfigError("max_attempts must be between 1 and 5 (spec limit)")
        if not self.user_agent.strip():
            raise ConfigError("user_agent must be non-empty")


@dataclass(frozen=True)
class IngestionConfig:
    """Explicit ingestion scope and defaults (specs/ingestion-design.md section 2)."""

    base_url: str = USGS_FDSN_EVENT_BASE_URL
    historical_start: datetime = datetime(2000, 1, 1, tzinfo=UTC)
    area: StudyArea = field(default_factory=StudyArea)
    historical_min_magnitude: float | None = None
    event_type: str = "earthquake"
    split_threshold: int = 19_000
    api_limit: int = 20_000
    update_overlap: timedelta = timedelta(hours=72)
    occurrence_overlap: timedelta = timedelta(days=7)
    http: HttpPolicy = field(default_factory=HttpPolicy)

    def __post_init__(self) -> None:
        if not self.base_url.startswith("https://") or not self.base_url.endswith("/"):
            raise ConfigError("base_url must be an https URL ending with '/'")
        require_utc(self.historical_start, "historical_start")
        if self.historical_min_magnitude is not None:
            _require_finite(self.historical_min_magnitude, "historical_min_magnitude")
        if not self.event_type.strip():
            raise ConfigError("event_type must be non-empty")
        for name in ("split_threshold", "api_limit"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ConfigError(f"{name} must be a positive integer")
        if self.split_threshold >= self.api_limit:
            raise ConfigError("split_threshold must be below api_limit")
        for name in ("update_overlap", "occurrence_overlap"):
            if getattr(self, name) < timedelta(0):
                raise ConfigError(f"{name} must be non-negative")


@dataclass(frozen=True)
class QueryFilters:
    """Explicit FDSN event filters. Only fields that are set are sent."""

    starttime: datetime
    endtime: datetime
    area: StudyArea
    min_magnitude: float | None = None
    event_type: str | None = None
    updated_after: datetime | None = None
    include_deleted: IncludeDeleted | None = None

    def __post_init__(self) -> None:
        require_utc(self.starttime, "starttime")
        require_utc(self.endtime, "endtime")
        if self.starttime > self.endtime:
            raise ConfigError("starttime must not be after endtime")
        if not isinstance(self.area, StudyArea):
            raise ConfigError("area must be a StudyArea")
        if self.min_magnitude is not None:
            _require_finite(self.min_magnitude, "min_magnitude")
        if self.event_type is not None and not self.event_type.strip():
            raise ConfigError("event_type must be non-empty when set")
        if self.updated_after is not None:
            require_utc(self.updated_after, "updated_after")
        if self.include_deleted not in (None, "true", "only"):
            raise ConfigError("include_deleted must be None, 'true' or 'only'")

    def to_params(self) -> dict[str, str]:
        params: dict[str, str] = {
            "starttime": format_api_time(self.starttime),
            "endtime": format_api_time(self.endtime),
        }
        params.update(self.area.to_params())
        if self.min_magnitude is not None:
            params["minmagnitude"] = _format_number(self.min_magnitude)
        if self.event_type is not None:
            params["eventtype"] = self.event_type
        if self.updated_after is not None:
            params["updatedafter"] = format_api_time(self.updated_after)
        if self.include_deleted is not None:
            params["includedeleted"] = self.include_deleted
        return params


def historical_filters(starttime: datetime, endtime: datetime, config: IngestionConfig) -> QueryFilters:
    """Backfill and new-arrival filters with an optional minimum magnitude."""
    return QueryFilters(
        starttime=starttime,
        endtime=endtime,
        area=config.area,
        min_magnitude=config.historical_min_magnitude,
        event_type=config.event_type,
    )


def revision_filters(
    starttime: datetime,
    endtime: datetime,
    updated_after: datetime,
    config: IngestionConfig,
    include_deleted: IncludeDeleted | None = None,
) -> QueryFilters:
    """Revision-stream filters: study area and updatedafter only.

    Deliberately no magnitude or event-type filter, so magnitude drops below
    the acquisition threshold and type changes remain observable.
    """
    return QueryFilters(
        starttime=starttime,
        endtime=endtime,
        area=config.area,
        updated_after=updated_after,
        include_deleted=include_deleted,
    )
