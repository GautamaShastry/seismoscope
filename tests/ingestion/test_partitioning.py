"""Partitioning tests (T03, T04, T05). No network.

Uses a SYNTHETIC in-memory catalog behind a fake HTTP session, driven through
the real USGSClient, so API time-string formatting and USGS inclusive-bound
semantics are exercised end to end. Event data is invented.
"""

from __future__ import annotations

import io
import json
import random
import unittest
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import requests

from ingestion.clients.usgs import UnexpectedStatusError, USGSClient
from ingestion.config import ConfigError, IngestionConfig, QueryFilters, StudyArea, historical_filters, revision_filters
from ingestion.partitioning import (
    CountMismatchError,
    CoverageError,
    Partitioner,
    TimeWindow,
    UnsplittableIntervalError,
    from_epoch_ms,
    leaf_id,
    month_windows,
    to_epoch_ms,
    verify_coverage,
)

UTC = timezone.utc


def ms(*args: int) -> int:
    """Epoch ms for datetime(*args, tzinfo=UTC); trailing arg may be milliseconds via microsecond*1000."""
    return to_epoch_ms(datetime(*args, tzinfo=UTC))


def parse_api_time(value: str) -> int:
    return to_epoch_ms(datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=UTC))


def response(status: int, body: bytes = b"") -> requests.Response:
    r = requests.Response()
    r.status_code = status
    r._content = body
    r.raw = io.BytesIO(body)
    return r


class SyntheticCatalogSession:
    """SYNTHETIC USGS-like service: inclusive starttime/endtime, limit truncation.

    count_drift: per-count-call offsets added to the true count (simulates a
    moving catalog between count and query). fail_query: optional status to
    return for every query.
    """

    def __init__(self, event_times_ms: list[int], *, count_drift: Optional[list[int]] = None,
                 fail_query: Optional[int] = None) -> None:
        self.events = [(f"syn{i:06d}", t) for i, t in enumerate(sorted(event_times_ms))]
        self.count_drift = list(count_drift or [])
        self.fail_query = fail_query
        self.adapters: dict[str, Any] = {}
        self.count_calls: list[dict[str, str]] = []
        self.query_calls: list[dict[str, str]] = []

    def _select(self, params: dict[str, str]) -> list[tuple[str, int]]:
        lo, hi = parse_api_time(params["starttime"]), parse_api_time(params["endtime"])
        return [e for e in self.events if lo <= e[1] <= hi]  # USGS bounds are inclusive

    def get(self, url: str, *, params: dict[str, str], **_: Any) -> requests.Response:
        selected = self._select(params)
        if url.endswith("/count"):
            self.count_calls.append(params)
            drift = self.count_drift.pop(0) if self.count_drift else 0
            return response(200, json.dumps({"count": len(selected) + drift, "maxAllowed": 3}).encode())
        self.query_calls.append(params)
        if self.fail_query is not None:
            return response(self.fail_query, b"error detail")
        selected = selected[: int(params["limit"])]
        body = {
            "type": "FeatureCollection",
            "metadata": {"title": "SYNTHETIC"},
            "features": [
                {"type": "Feature", "id": eid, "properties": {"time": t}, "geometry": None}
                for eid, t in selected
            ],
        }
        return response(200, json.dumps(body).encode())


SMALL = IngestionConfig(split_threshold=2, api_limit=3)


def make(session: SyntheticCatalogSession, max_mismatch_retries: int = 2) -> Partitioner:
    client = USGSClient(session, config=SMALL, sleep=lambda _: None, rng=random.Random(0))  # type: ignore[arg-type]
    return Partitioner(client, split_threshold=SMALL.split_threshold, api_limit=SMALL.api_limit,
                       max_mismatch_retries=max_mismatch_retries)


def hist(start: datetime, end: datetime) -> QueryFilters:
    return historical_filters(start, end, SMALL)


def returned_ids(extraction: Any) -> list[str]:
    ids: list[str] = []
    for leaf in extraction.leaves:
        if leaf.query.raw_bytes:
            ids.extend(f["id"] for f in json.loads(leaf.query.raw_bytes)["features"])
    return ids


class WindowTests(unittest.TestCase):
    def test_epoch_ms_round_trip_exact(self) -> None:
        value = datetime(2024, 2, 29, 23, 59, 59, 999000, tzinfo=UTC)
        self.assertEqual(from_epoch_ms(to_epoch_ms(value)), value)
        self.assertEqual(to_epoch_ms(datetime(1970, 1, 1, tzinfo=UTC)), 0)
        self.assertEqual(to_epoch_ms(datetime(1969, 12, 31, 23, 59, 59, 999000, tzinfo=UTC)), -1)

    def test_api_end_is_end_minus_one_ms(self) -> None:
        window = TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1))
        self.assertEqual(window.api_end_inclusive, datetime(2024, 1, 31, 23, 59, 59, 999000, tzinfo=UTC))

    def test_invalid_windows_rejected(self) -> None:
        for args in ((5, 5), (6, 5), (1.0, 2), (True, 2)):
            with self.subTest(args=args), self.assertRaises(ConfigError):
                TimeWindow(*args)  # type: ignore[arg-type]

    def test_integer_midpoint_split(self) -> None:
        self.assertEqual(TimeWindow(0, 3).split(), (TimeWindow(0, 1), TimeWindow(1, 3)))
        self.assertEqual(TimeWindow(-3, 0).split(), (TimeWindow(-3, -2), TimeWindow(-2, 0)))
        self.assertEqual(TimeWindow(10, 12).split(), (TimeWindow(10, 11), TimeWindow(11, 12)))
        with self.assertRaises(UnsplittableIntervalError):
            TimeWindow(10, 11).split()

    def test_month_windows_leap_year_and_rollover(self) -> None:
        requested = TimeWindow(ms(2023, 12, 15), ms(2024, 3, 10, 12))
        windows = month_windows(requested)
        self.assertEqual(
            [(w.start, w.end) for w in windows],
            [
                (datetime(2023, 12, 15, tzinfo=UTC), datetime(2024, 1, 1, tzinfo=UTC)),
                (datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 2, 1, tzinfo=UTC)),
                (datetime(2024, 2, 1, tzinfo=UTC), datetime(2024, 3, 1, tzinfo=UTC)),
                (datetime(2024, 3, 1, tzinfo=UTC), datetime(2024, 3, 10, 12, tzinfo=UTC)),
            ],
        )
        self.assertEqual(windows[2].duration_ms, 29 * 86_400_000)  # 2024 leap February
        verify_coverage(requested, windows)

    def test_month_window_within_single_month(self) -> None:
        requested = TimeWindow(ms(2023, 2, 3), ms(2023, 2, 4))
        self.assertEqual(month_windows(requested), [requested])

    def test_verify_coverage_detects_gaps_and_overlaps(self) -> None:
        requested = TimeWindow(0, 10)
        verify_coverage(requested, [TimeWindow(5, 10), TimeWindow(0, 5)])
        for windows in (
            [TimeWindow(0, 4), TimeWindow(5, 10)],
            [TimeWindow(0, 6), TimeWindow(5, 10)],
            [TimeWindow(1, 10)],
            [TimeWindow(0, 9)],
            [TimeWindow(0, 11)],
            [],
        ):
            with self.subTest(windows=windows), self.assertRaises(CoverageError):
                verify_coverage(requested, windows)


class LeafIdTests(unittest.TestCase):
    def test_deterministic_and_order_independent(self) -> None:
        window = TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1))
        a = leaf_id("backfill", window, {"minmagnitude": "2.5", "eventtype": "earthquake"})
        b = leaf_id("backfill", window, {"eventtype": "earthquake", "minmagnitude": "2.5"})
        self.assertEqual(a, b)
        self.assertTrue(a.startswith(f"backfill-{window.start_ms}-{window.end_ms}-"))

    def test_differs_by_mode_filters_and_window(self) -> None:
        window = TimeWindow(0, 10)
        base = leaf_id("backfill", window, {"minmagnitude": "2.5"})
        self.assertNotEqual(base, leaf_id("revision", window, {"minmagnitude": "2.5"}))
        self.assertNotEqual(base, leaf_id("backfill", window, {"minmagnitude": "3.0"}))
        self.assertNotEqual(base, leaf_id("backfill", TimeWindow(0, 11), {"minmagnitude": "2.5"}))

    def test_invalid_mode_rejected(self) -> None:
        for mode in ("", "Backfill", "back fill", "a/b", "x" * 40):
            with self.subTest(mode=mode), self.assertRaises(ConfigError):
                leaf_id(mode, TimeWindow(0, 1), {})


class AdaptiveSplitTests(unittest.TestCase):
    """T03 / T04."""

    def test_boundary_events_assigned_exactly_once(self) -> None:
        jan, feb, mar = ms(2024, 1, 1), ms(2024, 2, 1), ms(2024, 3, 1)
        requested = TimeWindow(jan, mar)
        events = [
            jan,                     # requested start: included
            feb - 1,                 # last ms of January
            feb, feb,                # exactly at month boundary (belongs to February)
            feb + 1,
            jan + (feb - jan) // 2,  # first split midpoint of January
            jan + (feb - jan) // 4,
            mar - 1,                 # last ms of requested range
            mar,                     # requested end: excluded (half-open)
            jan - 1,                 # before range: excluded
        ]
        session = SyntheticCatalogSession(events)
        extraction = make(session).extract("backfill", requested, hist)

        verify_coverage(requested, extraction.windows)
        ids = returned_ids(extraction)
        self.assertEqual(len(ids), len(set(ids)), "an event was returned by two leaves")
        expected = {eid for eid, t in session.events if requested.contains_ms(t)}
        self.assertEqual(set(ids), expected)
        self.assertEqual(extraction.raw_record_count, 8)
        # Each event lands in the leaf whose half-open window contains it.
        for leaf in extraction.leaves:
            for feature in (json.loads(leaf.query.raw_bytes)["features"] if leaf.query.raw_bytes else []):
                self.assertTrue(leaf.window.contains_ms(feature["properties"]["time"]))
        self.assertGreater(extraction.split_count, 0)
        self.assertEqual(list(extraction.windows), sorted(extraction.windows))
        self.assertEqual(len({leaf.leaf_id for leaf in extraction.leaves}), len(extraction.leaves))

    def test_endtime_sent_as_end_minus_one_ms(self) -> None:
        session = SyntheticCatalogSession([])
        make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 3, 1)), hist)
        self.assertEqual(
            [(c["starttime"], c["endtime"]) for c in session.query_calls],
            [("2024-01-01T00:00:00.000", "2024-01-31T23:59:59.999"),
             ("2024-02-01T00:00:00.000", "2024-02-29T23:59:59.999")],
        )

    def test_dense_cluster_splits_to_millisecond_leaves(self) -> None:
        base = ms(2024, 6, 1)
        events = [base + i for i in range(9)]  # 9 consecutive ms
        session = SyntheticCatalogSession(events)
        requested = TimeWindow(ms(2024, 6, 1), ms(2024, 7, 1))
        extraction = make(session).extract("backfill", requested, hist)
        verify_coverage(requested, extraction.windows)
        self.assertEqual(sorted(returned_ids(extraction)), sorted(e for e, _ in session.events))
        self.assertTrue(all(leaf.feature_count <= 2 for leaf in extraction.leaves))

    def test_over_threshold_count_splits_without_querying(self) -> None:
        events = [ms(2024, 1, 10), ms(2024, 1, 11), ms(2024, 1, 25)]
        session = SyntheticCatalogSession(events)
        extraction = make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), hist)
        whole_month = [c for c in session.query_calls if c["starttime"] == "2024-01-01T00:00:00.000"
                       and c["endtime"] == "2024-01-31T23:59:59.999"]
        self.assertEqual(whole_month, [])
        self.assertEqual(extraction.raw_record_count, 3)

    def test_zero_result_months_are_explicit_leaves(self) -> None:
        session = SyntheticCatalogSession([])
        requested = TimeWindow(ms(2024, 1, 1), ms(2024, 4, 1))
        extraction = make(session).extract("backfill", requested, hist)
        self.assertEqual(len(extraction.leaves), 3)
        self.assertTrue(all(leaf.feature_count == 0 and leaf.count_preflight == 0 for leaf in extraction.leaves))
        verify_coverage(requested, extraction.windows)

    def test_unsplittable_over_threshold_fails(self) -> None:
        t = ms(2024, 1, 5)
        session = SyntheticCatalogSession([t, t, t])  # 3 events in the same millisecond
        with self.assertRaises(UnsplittableIntervalError):
            make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), hist)

    def test_saturated_response_without_preflight_splits(self) -> None:
        events = [ms(2024, 1, d) for d in (2, 9, 16, 23, 30)]
        session = SyntheticCatalogSession(events)
        requested = TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1))
        updated = datetime(2023, 12, 1, tzinfo=UTC)
        extraction = make(session).extract(
            "revision", requested, lambda s, e: revision_filters(s, e, updated, SMALL, include_deleted="true")
        )
        self.assertEqual(session.count_calls, [], "count must not be assumed for deleted-inclusive queries")
        self.assertEqual(sorted(returned_ids(extraction)), sorted(e for e, _ in session.events))
        self.assertGreater(extraction.split_count, 0)
        self.assertTrue(all(leaf.count_preflight is None for leaf in extraction.leaves))
        self.assertTrue(all(leaf.notes for leaf in extraction.leaves))

    def test_saturated_single_ms_without_preflight_fails(self) -> None:
        t = ms(2024, 1, 5)
        session = SyntheticCatalogSession([t, t, t, t])
        updated = datetime(2023, 12, 1, tzinfo=UTC)
        with self.assertRaises(UnsplittableIntervalError):
            make(session).extract("revision", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)),
                                  lambda s, e: revision_filters(s, e, updated, SMALL, include_deleted="true"))


class CountMismatchTests(unittest.TestCase):
    """T05."""

    def test_mismatch_then_success_is_bounded_and_recorded(self) -> None:
        session = SyntheticCatalogSession([ms(2024, 1, 10)], count_drift=[+1])
        extraction = make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), hist)
        (leaf,) = extraction.leaves
        self.assertEqual(leaf.partition_attempts, 2)
        self.assertEqual(leaf.count_preflight, 1)
        self.assertIn("preflight count 2 != returned 1", leaf.notes[0])

    def test_persistent_mismatch_fails_after_bound(self) -> None:
        session = SyntheticCatalogSession([ms(2024, 1, 10)], count_drift=[-1] * 10)
        with self.assertRaises(CountMismatchError):
            make(session, max_mismatch_retries=2).extract(
                "backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), hist)
        self.assertEqual(len(session.count_calls), 3)
        self.assertEqual(len(session.query_calls), 3)

    def test_catalog_growth_to_saturation_splits(self) -> None:
        # Count says 2 (within threshold) but query sees 3 = api_limit: saturated -> split.
        events = [ms(2024, 1, 3), ms(2024, 1, 13), ms(2024, 1, 23)]
        session = SyntheticCatalogSession(events, count_drift=[-1])
        extraction = make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), hist)
        self.assertGreater(extraction.split_count, 0)
        self.assertEqual(extraction.raw_record_count, 3)


class ErrorPropagationTests(unittest.TestCase):
    def test_http_errors_are_not_treated_as_split_or_empty(self) -> None:
        for status in (400, 404):
            with self.subTest(status=status):
                session = SyntheticCatalogSession([ms(2024, 1, 10)], fail_query=status)
                with self.assertRaises(UnexpectedStatusError):
                    make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), hist)
                self.assertEqual(len(session.query_calls), 1)

    def test_filter_factory_must_not_change_bounds(self) -> None:
        session = SyntheticCatalogSession([])
        bad: Callable[[datetime, datetime], QueryFilters] = lambda s, e: QueryFilters(
            starttime=s, endtime=from_epoch_ms(to_epoch_ms(e) + 1), area=StudyArea())
        with self.assertRaises(ConfigError):
            make(session).extract("backfill", TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1)), bad)

    def test_partitioner_config_validation(self) -> None:
        client = USGSClient(SyntheticCatalogSession([]), config=SMALL)  # type: ignore[arg-type]
        for kwargs in ({"split_threshold": 3, "api_limit": 3}, {"split_threshold": 0, "api_limit": 3},
                       {"split_threshold": 2, "api_limit": 3, "max_mismatch_retries": -1},
                       {"split_threshold": 2, "api_limit": 3, "max_mismatch_retries": 9}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ConfigError):
                Partitioner(client, **kwargs)


if __name__ == "__main__":
    unittest.main()
