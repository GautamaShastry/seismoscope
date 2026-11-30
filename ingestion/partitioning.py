"""Deterministic half-open temporal partitioning with adaptive splitting (ING-002).

Internal windows are half-open ``[start_ms, end_ms)`` in integer epoch
milliseconds (UTC). USGS occurrence bounds are inclusive, so a window is sent
as ``starttime=start`` and ``endtime=end - 1 ms``; adjacent windows therefore
neither overlap nor leave a gap, and an event exactly at a boundary belongs to
the later window only.

Splitting:
- preflight ``/count`` (skipped for deleted-inclusive queries, whose count
  support is not assumed); split when count > split_threshold;
- otherwise query; split when the response is saturated (>= api_limit);
- when preflight count and returned feature count differ, retry the leaf a
  bounded number of times, then fail;
- a window of a single millisecond cannot be split: fail.

HTTP/validation errors from the client propagate unchanged: they are never
interpreted as "empty" or "split".

Limitation: ``/count`` and ``/query`` are separate, non-atomic reads of a moving
catalog. A matching count is not a transactional snapshot guarantee; it only
bounds the observable drift between the two requests.

No persistence here: results are returned in memory (ING-003 persists them).
"""

from __future__ import annotations

import hashlib
import itertools
import json
import logging
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from ingestion.clients.usgs import CountResult, QueryResult
from ingestion.config import ConfigError, QueryFilters, require_utc

LOGGER = logging.getLogger("ingestion.partitioning")

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
ONE_MS = timedelta(milliseconds=1)
_MODE_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
_TIME_PARAMS = frozenset({"starttime", "endtime"})

NON_ATOMIC_COUNT_NOTE = "count and query are separate non-atomic reads; a match is not a snapshot guarantee"


# --------------------------------------------------------------------------
# Errors
# --------------------------------------------------------------------------


class PartitionError(Exception):
    """Base class for partitioning failures (no complete coverage produced)."""


class UnsplittableIntervalError(PartitionError):
    """A saturated or over-threshold window cannot be split further."""


class CountMismatchError(PartitionError):
    """Preflight count and returned features kept disagreeing after bounded retries."""


class CoverageError(PartitionError):
    """Leaf windows do not exactly cover the requested window."""


# --------------------------------------------------------------------------
# Time helpers and windows
# --------------------------------------------------------------------------


def to_epoch_ms(value: datetime) -> int:
    """Exact integer epoch milliseconds of an aware UTC, ms-precision datetime."""
    value = require_utc(value, "time")
    return (value - EPOCH) // ONE_MS


def from_epoch_ms(value: int) -> datetime:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError("epoch milliseconds must be an integer")
    return EPOCH + timedelta(milliseconds=value)


@dataclass(frozen=True, order=True)
class TimeWindow:
    """Half-open occurrence window ``[start_ms, end_ms)``."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        for name in ("start_ms", "end_ms"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise ConfigError(f"{name} must be an integer")
        if self.start_ms >= self.end_ms:
            raise ConfigError("window start must be before end (half-open, non-empty)")

    @classmethod
    def from_datetimes(cls, start: datetime, end: datetime) -> TimeWindow:
        return cls(to_epoch_ms(start), to_epoch_ms(end))

    @property
    def start(self) -> datetime:
        return from_epoch_ms(self.start_ms)

    @property
    def end(self) -> datetime:
        return from_epoch_ms(self.end_ms)

    @property
    def api_end_inclusive(self) -> datetime:
        """Inclusive API endtime: end minus one millisecond."""
        return from_epoch_ms(self.end_ms - 1)

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def can_split(self) -> bool:
        return self.duration_ms >= 2

    def split(self) -> tuple[TimeWindow, TimeWindow]:
        """Split at the integer-millisecond midpoint (no float arithmetic)."""
        if not self.can_split():
            raise UnsplittableIntervalError(f"window [{self.start_ms}, {self.end_ms}) is a single millisecond")
        mid = self.start_ms + self.duration_ms // 2
        return TimeWindow(self.start_ms, mid), TimeWindow(mid, self.end_ms)

    def contains_ms(self, value_ms: int) -> bool:
        return self.start_ms <= value_ms < self.end_ms

    def __str__(self) -> str:
        return f"[{self.start.isoformat()}, {self.end.isoformat()})"


def _next_month_start(value: datetime) -> datetime:
    if value.month == 12:
        return value.replace(year=value.year + 1, month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    return value.replace(month=value.month + 1, day=1, hour=0, minute=0, second=0, microsecond=0)


def month_windows(requested: TimeWindow) -> list[TimeWindow]:
    """Calendar-month (UTC) half-open windows clipped to ``requested``."""
    windows: list[TimeWindow] = []
    cursor = requested.start
    end = requested.end
    while cursor < end:
        boundary = min(_next_month_start(cursor), end)
        windows.append(TimeWindow(to_epoch_ms(cursor), to_epoch_ms(boundary)))
        cursor = boundary
    return windows


def verify_coverage(requested: TimeWindow, windows: Sequence[TimeWindow]) -> None:
    """Raise CoverageError unless ``windows`` tile ``requested`` exactly."""
    if not windows:
        raise CoverageError("no windows")
    ordered = sorted(windows)
    if ordered[0].start_ms != requested.start_ms:
        raise CoverageError("gap at start of requested window")
    if ordered[-1].end_ms != requested.end_ms:
        raise CoverageError("gap or overrun at end of requested window")
    for left, right in itertools.pairwise(ordered):
        if left.end_ms < right.start_ms:
            raise CoverageError(f"gap between {left.end_ms} and {right.start_ms}")
        if left.end_ms > right.start_ms:
            raise CoverageError(f"overlap between {right.start_ms} and {left.end_ms}")


# --------------------------------------------------------------------------
# Leaf identity
# --------------------------------------------------------------------------


def normalized_filter_params(filters: QueryFilters) -> dict[str, str]:
    """Filter parameters without the time bounds, sorted for hashing."""
    return {k: v for k, v in sorted(filters.to_params().items()) if k not in _TIME_PARAMS}


def leaf_id(mode: str, window: TimeWindow, filter_params: Mapping[str, str]) -> str:
    """Deterministic leaf ID from mode, normalized filters and window bounds."""
    validate_mode(mode)
    canonical = json.dumps(
        {
            "mode": mode,
            "filters": dict(sorted(filter_params.items())),
            "start_ms": window.start_ms,
            "end_ms": window.end_ms,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f"{mode}-{window.start_ms}-{window.end_ms}-{digest}"


def validate_mode(mode: str) -> None:
    if not isinstance(mode, str) or not _MODE_PATTERN.fullmatch(mode):
        raise ConfigError("mode must be a lowercase slug, e.g. 'backfill'")


# --------------------------------------------------------------------------
# Adaptive extraction
# --------------------------------------------------------------------------


class EventClient(Protocol):
    def count(self, filters: QueryFilters, *, deadline: float | None = None) -> CountResult: ...

    def query(self, filters: QueryFilters, *, deadline: float | None = None) -> QueryResult: ...


FilterFactory = Callable[[datetime, datetime], QueryFilters]
"""Builds filters for inclusive API bounds (start, end - 1 ms)."""


@dataclass(frozen=True)
class LeafResult:
    leaf_id: str
    mode: str
    window: TimeWindow
    filter_params: Mapping[str, str]
    count_preflight: int | None
    query: QueryResult
    partition_attempts: int
    notes: tuple[str, ...]

    @property
    def feature_count(self) -> int:
        return self.query.feature_count


@dataclass(frozen=True)
class PartitionedExtraction:
    mode: str
    requested: TimeWindow
    leaves: tuple[LeafResult, ...]
    split_count: int
    notes: tuple[str, ...]

    @property
    def raw_record_count(self) -> int:
        """Observations returned (not unique earthquakes)."""
        return sum(leaf.feature_count for leaf in self.leaves)

    @property
    def windows(self) -> tuple[TimeWindow, ...]:
        return tuple(leaf.window for leaf in self.leaves)


class Partitioner:
    """Adaptive splitter over a USGS-like client. Stateless between calls."""

    def __init__(
        self,
        client: EventClient,
        *,
        split_threshold: int = 19_000,
        api_limit: int = 20_000,
        max_mismatch_retries: int = 2,
        logger: logging.Logger | None = None,
    ) -> None:
        for name, value in (("split_threshold", split_threshold), ("api_limit", api_limit)):
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ConfigError(f"{name} must be a positive integer")
        if split_threshold >= api_limit:
            raise ConfigError("split_threshold must be below api_limit")
        if (
            isinstance(max_mismatch_retries, bool)
            or not isinstance(max_mismatch_retries, int)
            or not 0 <= max_mismatch_retries <= 5
        ):
            raise ConfigError("max_mismatch_retries must be an integer in [0, 5]")
        self._client = client
        self._split_threshold = split_threshold
        self._api_limit = api_limit
        self._max_mismatch_retries = max_mismatch_retries
        self._log = logger or LOGGER

    def extract(
        self,
        mode: str,
        requested: TimeWindow,
        make_filters: FilterFactory,
        *,
        deadline: float | None = None,
        deadline: Optional[float] = None,
        on_leaf: Callable[[LeafResult], None] | None = None,
    ) -> PartitionedExtraction:
        """Extract ``requested`` as calendar months, split adaptively, in time order.

        Raises PartitionError (or a client error) without returning partial
        coverage; callers must not treat a raised extraction as complete.
        If supplied, on_leaf receives each successful leaf before the next request.
        """
        validate_mode(mode)
        leaves: list[LeafResult] = []
        splits = 0
        for month in month_windows(requested):
            stack = [month]
            while stack:
                window = stack.pop()
                outcome = self._process(mode, window, make_filters, deadline)
                if isinstance(outcome, LeafResult):
                    if on_leaf is not None:
                        on_leaf(outcome)
                    leaves.append(outcome)
                else:
                    left, right = outcome
                    splits += 1
                    stack.append(right)
                    stack.append(left)  # left processed first: chronological order
        verify_coverage(requested, [leaf.window for leaf in leaves])
        return PartitionedExtraction(
            mode=mode,
            requested=requested,
            leaves=tuple(leaves),
            split_count=splits,
            notes=(NON_ATOMIC_COUNT_NOTE,),
        )

    def _split_or_fail(self, window: TimeWindow, reason: str) -> tuple[TimeWindow, TimeWindow]:
        if not window.can_split():
            raise UnsplittableIntervalError(f"{reason}; window {window} cannot be split further")
        self._log.info("splitting window %s: %s", window, reason)
        return window.split()

    def _process(
        self,
        mode: str,
        window: TimeWindow,
        make_filters: FilterFactory,
        deadline: float | None,
    ) -> LeafResult | tuple[TimeWindow, TimeWindow]:
        filters = make_filters(window.start, window.api_end_inclusive)
        if filters.starttime != window.start or filters.endtime != window.api_end_inclusive:
            raise ConfigError("filter factory must use the given window bounds unchanged")
        use_preflight = filters.include_deleted is None
        params = normalized_filter_params(filters)
        notes: list[str] = []
        if not use_preflight:
            notes.append("count preflight skipped: deletion-inclusive query; saturation-only splitting")

        attempts = 0
        while True:
            attempts += 1
            preflight: int | None = None
            if use_preflight:
                preflight = self._client.count(filters, deadline=deadline).count
                if preflight > self._split_threshold:
                    return self._split_or_fail(window, f"count {preflight} > threshold {self._split_threshold}")
            result = self._client.query(filters, deadline=deadline)
            if result.feature_count >= self._api_limit:
                return self._split_or_fail(window, f"response saturated at {result.feature_count}")
            if preflight is None or preflight == result.feature_count:
                return LeafResult(
                    leaf_id=leaf_id(mode, window, params),
                    mode=mode,
                    window=window,
                    filter_params=params,
                    count_preflight=preflight,
                    query=result,
                    partition_attempts=attempts,
                    notes=tuple(notes),
                )
            note = f"attempt {attempts}: preflight count {preflight} != returned {result.feature_count}"
            notes.append(note)
            self._log.warning("count mismatch for %s: %s", window, note)
            if attempts > self._max_mismatch_retries:
                raise CountMismatchError(f"window {window}: count/query mismatch persisted after {attempts} attempts")
