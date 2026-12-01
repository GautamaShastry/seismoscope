"""UTC occurrence-time features for a retrospective revised catalog."""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import fsum, isfinite

from seismoscope_eda.windows import HORIZONS, THRESHOLDS, IssuePlan


def _utc(instant: datetime) -> None:
    if instant.utcoffset() != timedelta(0):
        raise ValueError("forecast timestamps must be UTC")


@dataclass(frozen=True)
class Event:
    occurred_at: datetime
    magnitude: float | None
    depth_km: float

    def __post_init__(self) -> None:
        _utc(self.occurred_at)
        if not isfinite(self.depth_km) or (self.magnitude is not None and not isfinite(self.magnitude)):
            raise ValueError("event magnitude and depth must be finite when present")


@dataclass(frozen=True)
class Features:
    events: int
    unknown_magnitudes: int
    max_magnitude: float | None
    mean_depth_km: float | None
    days_since_event: float | None


class Timeline:
    """Index one cell's canonical observations in occurrence order."""

    def __init__(self, events: Iterable[Event]) -> None:
        self._events = tuple(sorted(events, key=lambda row: row.occurred_at))
        self._dates = tuple(row.occurred_at for row in self._events)
        self._unknown = tuple(row.occurred_at for row in self._events if row.magnitude is None)
        self._qualifying = {
            threshold: tuple(
                row.occurred_at for row in self._events if row.magnitude is not None and row.magnitude >= threshold
            )
            for threshold in THRESHOLDS
        }

    def features(self, cutoff: datetime, *, lookback_days: int, threshold: float) -> Features:
        """Use [cutoff-lookback, cutoff) and report ambiguous magnitudes separately."""
        _utc(cutoff)
        if type(lookback_days) is not int or lookback_days <= 0 or not isfinite(threshold):
            raise ValueError("invalid lookback or feature magnitude threshold")
        start = cutoff - timedelta(days=lookback_days)
        left, right = bisect_left(self._dates, start), bisect_left(self._dates, cutoff)
        magnitudes: list[float] = []
        depths: list[float] = []
        recent = None
        for row in self._events[left:right]:
            if row.magnitude is not None and row.magnitude >= threshold:
                magnitudes.append(row.magnitude)
                depths.append(row.depth_km)
                recent = row.occurred_at
        return Features(
            len(magnitudes),
            bisect_left(self._unknown, cutoff) - bisect_left(self._unknown, start),
            max(magnitudes, default=None),
            fsum(depths) / len(depths) if depths else None,
            (cutoff - recent) / timedelta(days=1) if recent is not None else None,
        )

    def outcome(self, issue: datetime, *, horizon_days: int, threshold: int) -> int | None:
        """Label (issue, issue+horizon], letting a known positive override ambiguity."""
        _utc(issue)
        if type(horizon_days) is not int or horizon_days not in HORIZONS or threshold not in THRESHOLDS:
            raise ValueError("unknown forecast horizon or magnitude threshold")
        end = issue + timedelta(days=horizon_days)
        dates = self._qualifying[threshold]
        if bisect_right(dates, end) > bisect_right(dates, issue):
            return 1
        if bisect_right(self._unknown, end) > bisect_right(self._unknown, issue):
            return None
        return 0

    def training_counts(self, start: datetime, end: datetime, *, threshold: int) -> tuple[int, int]:
        """Return known qualifying and missing counts in the half-open fitting interval."""
        _utc(start)
        _utc(end)
        if start >= end or threshold not in THRESHOLDS:
            raise ValueError("invalid training window or magnitude threshold")
        dates = self._qualifying[threshold]
        return bisect_left(dates, end) - bisect_left(dates, start), (
            bisect_left(self._unknown, end) - bisect_left(self._unknown, start)
        )


def issue_dates(plan: IssuePlan) -> Iterator[datetime]:
    """Expand the verified development issue schedule from EDA."""
    for start, end in plan.ranges:
        for index in range(start, end):
            yield datetime.fromordinal(plan.anchor + index * plan.stride).replace(tzinfo=UTC)
