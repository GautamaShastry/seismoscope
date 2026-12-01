"""Coverage-bounded UTC issue dates for (issue, issue + horizon] labels."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import NamedTuple, Self

HORIZONS = (7, 30, 365)
THRESHOLDS = (4, 5)


class EdaError(Exception):
    """A catalog input or evaluation window failed the development contract."""


class Span(NamedTuple):
    start: datetime
    end: datetime


class Split(NamedTuple):
    name: str
    start: datetime
    end: datetime


DEVELOPMENT_SPLITS = (
    Split("training", datetime(2000, 1, 1, tzinfo=UTC), datetime(2019, 1, 1, tzinfo=UTC)),
    Split("validation", datetime(2019, 1, 1, tzinfo=UTC), datetime(2023, 1, 1, tzinfo=UTC)),
)
VALIDATION_FOLDS = tuple(
    Split(f"validation-{year}", datetime(year, 1, 1, tzinfo=UTC), datetime(year + 1, 1, 1, tzinfo=UTC))
    for year in range(DEVELOPMENT_SPLITS[1].start.year, DEVELOPMENT_SPLITS[1].end.year)
)


class WindowCounts(NamedTuple):
    eligible: int
    positive: int
    negative: int


def combine_coverage(spans: Iterable[Span]) -> tuple[Span, ...]:
    """Union overlap and adjacency, preserving every gap."""
    checked = tuple(spans)
    for span in checked:
        if span.start.utcoffset() != timedelta(0) or span.end.utcoffset() != timedelta(0) or span.start >= span.end:
            raise EdaError("coverage must be a nonempty half-open UTC interval")
    combined: list[Span] = []
    for span in sorted(checked):
        if combined and span.start <= combined[-1].end:
            last = combined[-1]
            combined[-1] = Span(last.start, max(last.end, span.end))
        else:
            combined.append(span)
    return tuple(combined)


def ceil_day(instant: datetime) -> int:
    if instant.utcoffset() != timedelta(0):
        raise EdaError("issue and event timestamps must be UTC")
    ordinal = instant.date().toordinal()
    return ordinal + int(instant != datetime.fromordinal(ordinal).replace(tzinfo=UTC))


def _union(ranges: Iterable[tuple[int, int]]) -> tuple[tuple[int, int], ...]:
    combined: list[tuple[int, int]] = []
    for start, end in sorted(ranges):
        if start >= end:
            continue
        if combined and start <= combined[-1][1]:
            last_start, last_end = combined[-1]
            combined[-1] = (last_start, max(last_end, end))
        else:
            combined.append((start, end))
    return tuple(combined)


@dataclass(frozen=True)
class IssuePlan:
    horizon: int
    ranges: tuple[tuple[int, int], ...]
    eligible: int
    potential: int
    anchor: int
    stride: int

    @classmethod
    def build(
        cls, coverage: Iterable[Span], split: Split, horizon: int, *, warmup_days: int = 0, stride: int = 1
    ) -> Self:
        if (
            horizon not in HORIZONS
            or split not in (*DEVELOPMENT_SPLITS, *VALIDATION_FOLDS)
            or warmup_days < 0
            or stride not in (1, horizon)
        ):
            raise EdaError("invalid development schedule")
        length = timedelta(days=horizon)
        warmup = timedelta(days=warmup_days)
        anchor = ceil_day(split.start)

        def index(instant: datetime) -> int:
            return (ceil_day(instant) - anchor + stride - 1) // stride

        split_first = index(max(split.start, DEVELOPMENT_SPLITS[0].start + warmup))
        split_last = index(split.end - length)
        ranges = _union(
            (index(max(span.start + warmup, split.start)), index(min(span.end, split.end) - length))
            for span in combine_coverage(coverage)
            if span.start < split.end and span.end > split.start
        )
        return cls(
            horizon, ranges, sum(end - start for start, end in ranges), max(0, split_last - split_first), anchor, stride
        )

    def count(self, events: Iterable[datetime]) -> WindowCounts:
        # An event at e labels UTC issue days in [ceil(e-h), ceil(e)).
        # This includes events at the right endpoint and excludes events at issue time.
        def index(instant: datetime) -> int:
            return (ceil_day(instant) - self.anchor + self.stride - 1) // self.stride

        length = timedelta(days=self.horizon)
        positives = _union((index(event - length), index(event)) for event in events)
        left = right = count = 0
        while left < len(self.ranges) and right < len(positives):
            first, last = self.ranges[left]
            positive_start, positive_end = positives[right]
            count += max(0, min(last, positive_end) - max(first, positive_start))
            if last <= positive_end:
                left += 1
            else:
                right += 1
        return WindowCounts(self.eligible, count, self.eligible - count)
